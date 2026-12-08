"""Unit tests for invalid instruction quarantine vault and stream resynchronization."""

from __future__ import annotations

import tempfile
import unittest
from decimal import Decimal
from pathlib import Path

from custody_settle_fsm.custody_sqlite_wal.service import CustodyWalStore
from custody_settle_fsm.headroom_limit_guard.contracts import HeadroomVerdict
from custody_settle_fsm.invalid_instr_vault.contracts import VaultConfig
from custody_settle_fsm.invalid_instr_vault.service import InvalidInstrVault
from custody_settle_fsm.settlement_flow_fsm.contracts import (
    FsmFaultEvent,
    InstructionType,
    LifecycleState,
    ParsedInstructionFrame,
)


def _sample_frame(cl_ord_id: str = "ORD-V1") -> ParsedInstructionFrame:
    return ParsedInstructionFrame(
        frame_seq=3,
        msg_type=InstructionType.TRANSFER,
        fix_action_code="D",
        account_id="CUST-V1",
        clearing_house="CSD_SH",
        cl_ord_id=cl_ord_id,
        security_code="600519.SH",
        currency="CNY",
        account_display_name="隔离核验户",
        account_name_char_span=(12, 17),
        headers={"8": "CUST", "49": "CUST-V1", "11": cl_ord_id},
        body={"amount": "9000000.00"},
        char_start=100,
        char_end=210,
        byte_start=104,
        byte_end=220,
        segment_index=1,
        is_readonly=False,
        prev_state=LifecycleState.LOCKED,
        target_state=LifecycleState.SETTLED,
        from_locked_reserve=True,
    )


class TestInvalidInstrVault(unittest.TestCase):
    """Verify quarantine persistence, resync marker scanning, and bounded session rings."""

    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory(prefix="test_vault_")
        self.wal = CustodyWalStore(Path(self._tmp.name) / "vault.sqlite3")
        self.vault = InvalidInstrVault(self.wal, VaultConfig(max_memory_records_per_session=4))

    def tearDown(self) -> None:
        self.wal.close()
        self._tmp.cleanup()

    def test_quarantine_truncated_eof_fault_persists_offsets_and_resync_directive(self) -> None:
        fault = FsmFaultEvent(
            reason_code="TRUNCATED_EOF_FRAME",
            detail="EOF reached inside JSON body",
            account_id="CUST-V1",
            cl_ord_id="ORD-HALF",
            raw_snippet='<MSG type=TRANSFER>8=CUST|BODY={"amount":"12',
            byte_start=48,
            byte_end=92,
            char_start=45,
            char_end=89,
        )
        rec, directive = self.vault.quarantine_fault(session_id="SES-1", fault=fault, rule_version=1)
        self.assertTrue(directive.should_resync)
        self.assertEqual(directive.marker, "<MSG")
        self.assertEqual(rec.byte_start, 48)
        self.assertEqual(rec.byte_end, 92)
        persisted = self.vault.persisted_records(session_id="SES-1")
        self.assertEqual(len(persisted), 1)
        self.assertEqual(persisted[0].reason_code, "TRUNCATED_EOF_FRAME")

    def test_quarantine_rejected_overlimit_frame_records_decimal_metadata(self) -> None:
        frame = _sample_frame("ORD-CAP")
        verdict = HeadroomVerdict(
            approved=False,
            reason_code="SINGLE_CAP_EXCEEDED",
            detail="Exceeds 5,000,000 cap",
            account_id="CUST-V1",
            cl_ord_id="ORD-CAP",
            currency="CNY",
            principal=Decimal("9000000.00"),
            fee=Decimal("2250.00"),
            net_amount=Decimal("9002250.00"),
            available_before=Decimal("10000000.00"),
            available_after_est=Decimal("10000000.00"),
            rule_version=1,
            expected_account_revision=1,
            counterparty="CSD_SH",
            idem_key="IDEM-CAP",
        )
        rec = self.vault.quarantine_rejected_frame(session_id="SES-2", frame=frame, verdict=verdict)
        self.assertEqual(rec.reason_code, "SINGLE_CAP_EXCEEDED")
        self.assertEqual(rec.metadata["principal"], "9000000.00")
        self.assertEqual(rec.metadata["idem_key"], "IDEM-CAP")

    def test_quarantine_stale_buffered_frame_and_conflict_replay(self) -> None:
        frame = _sample_frame("ORD-STALE")
        r1 = self.vault.quarantine_stale_buffered_frame(
            session_id="SES-3",
            frame=frame,
            bound_version=1,
            active_version=2,
        )
        self.assertEqual(r1.reason_code, "STALE_RULE_VERSION")
        self.assertEqual(r1.metadata["active_version"], 2)

        r2 = self.vault.quarantine_conflict_replay(
            session_id="SES-3",
            frame=frame,
            idem_key="IDEM-CONFLICT",
            rule_version=2,
            reason_code="DUPLICATE_IDEM_CONFLICT",
            detail="Conflicting principal for same idem_key",
        )
        self.assertEqual(r2.reason_code, "DUPLICATE_IDEM_CONFLICT")
        summary = self.vault.session_summary("SES-3")
        self.assertEqual(summary.total_quarantined, 2)
        self.assertEqual(summary.counts_by_reason["STALE_RULE_VERSION"], 1)
        self.assertEqual(summary.counts_by_reason["DUPLICATE_IDEM_CONFLICT"], 1)

    def test_locate_next_frame_marker_skips_garbage_and_false_prefixes(self) -> None:
        corrupt = b"junk <MSGX bad <MS half <MSG type=BALANCE_QUERY>8=CUST</MSG>"
        idx = self.vault.locate_next_frame_marker(corrupt)
        self.assertGreater(idx, 0)
        self.assertTrue(corrupt[idx:].startswith(b"<MSG type=BALANCE_QUERY>"))

        discarded, tail = self.vault.resync_slice(corrupt)
        self.assertEqual(discarded, corrupt[:idx])
        self.assertEqual(tail, corrupt[idx:])

    def test_resync_slice_returns_empty_tail_when_no_valid_marker_exists(self) -> None:
        corrupt = b"partial garbage <MSGX without valid delimiter"
        self.assertEqual(self.vault.locate_next_frame_marker(corrupt), -1)
        discarded, tail = self.vault.resync_slice(corrupt)
        self.assertEqual(discarded, corrupt)
        self.assertEqual(tail, b"")

    def test_memory_ring_is_bounded_while_total_counters_stay_exact(self) -> None:
        for i in range(7):
            fault = FsmFaultEvent(
                reason_code="LEX_MALFORMED_SYNTAX",
                detail=f"Malformed frame {i}",
                account_id="CUST-V1",
                cl_ord_id=f"BAD-{i}",
                raw_snippet="broken",
                byte_start=i * 10,
                byte_end=i * 10 + 6,
                char_start=i * 10,
                char_end=i * 10 + 6,
            )
            self.vault.quarantine_fault(session_id="SES-RING", fault=fault, rule_version=1)

        in_mem = self.vault.session_records("SES-RING")
        self.assertEqual(len(in_mem), 4)
        self.assertEqual(in_mem[0].cl_ord_id, "BAD-3")
        self.assertEqual(in_mem[-1].cl_ord_id, "BAD-6")
        summary = self.vault.session_summary("SES-RING")
        self.assertEqual(summary.total_quarantined, 7)
        self.assertEqual(len(self.vault.persisted_records(session_id="SES-RING")), 7)


if __name__ == "__main__":
    unittest.main()
