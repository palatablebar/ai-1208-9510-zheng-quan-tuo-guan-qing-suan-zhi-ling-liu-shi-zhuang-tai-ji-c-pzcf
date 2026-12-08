"""Regression tests for read-only early-emit freshness under rule switches."""

from __future__ import annotations

import tempfile
import unittest
from decimal import Decimal
from pathlib import Path

from custody_settle_fsm.custody_sqlite_wal.service import CustodyWalStore
from custody_settle_fsm.headroom_limit_guard.service import HeadroomLimitGuard
from custody_settle_fsm.settlement_flow_fsm.contracts import (
    InstructionType,
    LifecycleState,
    ParsedInstructionFrame,
)
from custody_settle_fsm.invalid_instr_vault.service import InvalidInstrVault
from custody_settle_fsm.transfer_buffer_policy.contracts import DispatchLane
from custody_settle_fsm.transfer_buffer_policy.service import TransferBufferPolicy


def _query(cl_ord_id: str = "Q-1") -> ParsedInstructionFrame:
    return ParsedInstructionFrame(
        frame_seq=1,
        msg_type=InstructionType.BALANCE_QUERY,
        fix_action_code="Q",
        account_id="CUST-RO-1",
        clearing_house="CSD_SH",
        cl_ord_id=cl_ord_id,
        security_code="CASH",
        currency="CNY",
        account_display_name="只读查询户",
        account_name_char_span=None,
        headers={"8": "CUST", "49": "CUST-RO-1", "11": cl_ord_id},
        body={},
        char_start=0,
        char_end=40,
        byte_start=0,
        byte_end=48,
        segment_index=1,
        is_readonly=True,
        prev_state=LifecycleState.IDLE,
        target_state=LifecycleState.IDLE,
    )


class TestReadOnlyEarlyEmissionFreshness(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory(prefix="test_early_emit_")
        self.wal = CustodyWalStore(Path(self._tmp.name) / "readonly.sqlite3")
        self.wal.upsert_account(
            account_id="CUST-RO-1",
            account_name="只读查询户",
            currency="CNY",
            cash_balance=Decimal("2000000.00"),
        )
        self.guard = HeadroomLimitGuard(self.wal)
        self.vault = InvalidInstrVault(self.wal)
        self.policy = TransferBufferPolicy(self.wal, self.guard, self.vault)

    def tearDown(self) -> None:
        self.wal.close()
        self._tmp.cleanup()

    def test_inspect_headroom_always_uses_current_effective_rule(self) -> None:
        # Tighten limits on a newer generation.
        self.wal.publish_rule_version(
            label="tight-v2",
            single_transfer_cap=Decimal("12345.00"),
            intraday_account_cap=Decimal("99999.00"),
            fee_bps=Decimal("7.00"),
        )
        active = self.wal.get_active_rule()
        # Query while pretending to be bound to the stale baseline generation 1.
        snap = self.guard.inspect_headroom(
            "CUST-RO-1",
            session_rule_version=1,
            session_rule_generation=1,
        )
        assert snap is not None
        self.assertEqual(snap.rule_version, active.version)
        self.assertEqual(snap.rule_generation, active.generation)
        self.assertEqual(snap.single_transfer_cap, Decimal("12345.00"))
        self.assertEqual(snap.remaining_intraday_cap, Decimal("99999.00"))

    def test_stale_session_balance_query_still_early_emits_with_live_limits(self) -> None:
        self.wal.publish_rule_version(
            label="tight-v2",
            single_transfer_cap=Decimal("22222.00"),
            intraday_account_cap=Decimal("88888.00"),
            fee_bps=Decimal("8.00"),
        )
        active = self.wal.get_active_rule()
        # Stage a mutating frame first to prove queries bypass the write buffer.
        lock_frame = ParsedInstructionFrame(
            frame_seq=2,
            msg_type=InstructionType.LOCK,
            fix_action_code="L",
            account_id="CUST-RO-1",
            clearing_house="CSD_SH",
            cl_ord_id="ORD-1",
            security_code="600519.SH",
            currency="CNY",
            account_display_name="只读查询户",
            account_name_char_span=None,
            headers={"8": "CUST", "49": "CUST-RO-1", "11": "ORD-1"},
            body={"amount": "10000.00", "idem_key": "K-1"},
            char_start=0,
            char_end=64,
            byte_start=0,
            byte_end=72,
            segment_index=1,
            is_readonly=False,
            prev_state=LifecycleState.IDLE,
            target_state=LifecycleState.LOCKED,
        )
        self.policy.stage_mutating_frame(
            session_id="SES-RO",
            bound_rule_version=1,
            frame=lock_frame,
            bound_rule_generation=1,
        )
        self.assertEqual(self.policy.pending_count("SES-RO"), 1)

        # Read-only query from a stale generation: must still early-emit, never
        # block, and report the CURRENT rule rather than the expired baseline.
        ev = self.policy.arbitrate_frame(
            session_id="SES-RO",
            bound_rule_version=1,
            frame=_query("Q-NOW"),
            bound_rule_generation=1,
        )
        self.assertEqual(ev.lane, DispatchLane.EARLY_EMIT)
        self.assertTrue(ev.accepted)
        assert ev.headroom_snapshot is not None
        self.assertEqual(ev.headroom_snapshot.single_transfer_cap, Decimal("22222.00"))
        self.assertEqual(ev.headroom_snapshot.rule_generation, active.generation)
        # Pending mutating frame is untouched by the read-only query.
        self.assertEqual(self.policy.pending_count("SES-RO"), 1)

    def test_unknown_account_query_is_quarantined_not_emitted(self) -> None:
        ev = self.policy.arbitrate_frame(
            session_id="SES-RO",
            bound_rule_version=1,
            frame=ParsedInstructionFrame(
                frame_seq=1,
                msg_type=InstructionType.BALANCE_QUERY,
                fix_action_code="Q",
                account_id="MISSING-ACCT",
                clearing_house="CSD_SH",
                cl_ord_id="Q-X",
                security_code="CASH",
                currency="CNY",
                account_display_name="",
                account_name_char_span=None,
                headers={"8": "CUST", "49": "MISSING-ACCT", "11": "Q-X"},
                body={},
                char_start=0,
                char_end=40,
                byte_start=0,
                byte_end=48,
                segment_index=1,
                is_readonly=True,
                prev_state=LifecycleState.IDLE,
                target_state=LifecycleState.IDLE,
            ),
        )
        self.assertFalse(ev.accepted)
        self.assertEqual(ev.reason_code, "ACCOUNT_NOT_FOUND")
        self.assertEqual(ev.lane, DispatchLane.QUARANTINED)


if __name__ == "__main__":
    unittest.main()
