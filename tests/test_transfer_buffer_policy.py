"""Unit tests for early-emit vs buffered-validation transfer arbitration policy."""

from __future__ import annotations

import tempfile
import unittest
from decimal import Decimal
from pathlib import Path

from custody_settle_fsm.custody_sqlite_wal.service import CustodyWalStore
from custody_settle_fsm.headroom_limit_guard.service import HeadroomLimitGuard
from custody_settle_fsm.invalid_instr_vault.service import InvalidInstrVault
from custody_settle_fsm.settlement_flow_fsm.contracts import (
    InstructionType,
    LifecycleState,
    ParsedInstructionFrame,
)
from custody_settle_fsm.transfer_buffer_policy.contracts import BufferPolicyConfig, DispatchLane
from custody_settle_fsm.transfer_buffer_policy.service import TransferBufferPolicy


def _mk_frame(
    *,
    msg_type: InstructionType,
    cl_ord_id: str,
    amount: str | None = None,
    idem_key: str | None = None,
    from_locked: bool = False,
) -> ParsedInstructionFrame:
    is_ro = msg_type in (InstructionType.BALANCE_QUERY, InstructionType.POSITION_INQUIRY, InstructionType.STATUS_PING)
    body = {}
    if amount is not None:
        body["amount"] = amount
    if idem_key is not None:
        body["idem_key"] = idem_key
    return ParsedInstructionFrame(
        frame_seq=1,
        msg_type=msg_type,
        fix_action_code="Q" if is_ro else "D",
        account_id="CUST-P1",
        clearing_house="CSD_SH",
        cl_ord_id=cl_ord_id,
        security_code="600519.SH",
        currency="CNY",
        account_display_name="缓冲裁决托管户",
        account_name_char_span=(0, 7),
        headers={"8": "CUST", "49": "CUST-P1", "11": cl_ord_id},
        body=body,
        char_start=0,
        char_end=80,
        byte_start=0,
        byte_end=90,
        segment_index=1,
        is_readonly=is_ro,
        prev_state=LifecycleState.LOCKED if from_locked else LifecycleState.IDLE,
        target_state=LifecycleState.SETTLED,
        from_locked_reserve=from_locked,
    )


class TestTransferBufferPolicy(unittest.TestCase):
    """Verify early-emit queries, buffered atomic commits, stale blocking, and idempotency."""

    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory(prefix="test_policy_")
        self.wal = CustodyWalStore(Path(self._tmp.name) / "policy.sqlite3")
        self.wal.upsert_account(
            account_id="CUST-P1",
            account_name="缓冲裁决托管户",
            currency="CNY",
            cash_balance=Decimal("1000000.00"),
        )
        self.guard = HeadroomLimitGuard(self.wal)
        self.vault = InvalidInstrVault(self.wal)
        self.policy = TransferBufferPolicy(
            self.wal,
            self.guard,
            self.vault,
            BufferPolicyConfig(max_pending_frames_per_session=2),
        )

    def tearDown(self) -> None:
        self.wal.close()
        self._tmp.cleanup()

    def test_balance_query_early_emits_even_while_transfers_are_staged(self) -> None:
        staged = self.policy.stage_mutating_frame(
            session_id="SES-A",
            bound_rule_version=1,
            frame=_mk_frame(msg_type=InstructionType.LOCK, cl_ord_id="ORD-1", amount="200000.00"),
        )
        self.assertEqual(staged.lane, DispatchLane.BUFFERED_STAGED)
        self.assertEqual(self.policy.pending_count("SES-A"), 1)

        qry = self.policy.stage_mutating_frame(
            session_id="SES-A",
            bound_rule_version=1,
            frame=_mk_frame(msg_type=InstructionType.BALANCE_QUERY, cl_ord_id="Q-1"),
        )
        self.assertEqual(qry.lane, DispatchLane.EARLY_EMIT)
        self.assertTrue(qry.accepted)
        assert qry.headroom_snapshot is not None
        self.assertEqual(qry.headroom_snapshot.available_cash, Decimal("1000000.00"))
        self.assertEqual(self.policy.pending_count("SES-A"), 1)

    def test_buffered_validation_commits_precheck_lock_transfer_atomically(self) -> None:
        ev_p = self.policy.arbitrate_frame(
            session_id="SES-B",
            bound_rule_version=1,
            frame=_mk_frame(msg_type=InstructionType.PRECHECK, cl_ord_id="ORD-2", amount="200000.00"),
        )
        self.assertTrue(ev_p.accepted)
        self.assertTrue(ev_p.should_confirm_fsm)
        self.assertIsNone(ev_p.voucher)

        ev_l = self.policy.arbitrate_frame(
            session_id="SES-B",
            bound_rule_version=1,
            frame=_mk_frame(msg_type=InstructionType.LOCK, cl_ord_id="ORD-2", amount="200000.00", idem_key="ID-L2"),
        )
        self.assertTrue(ev_l.accepted)
        self.assertEqual(ev_l.lane, DispatchLane.BUFFERED_COMMIT)
        assert ev_l.voucher is not None
        self.assertEqual(ev_l.voucher.net_amount, Decimal("200050.00"))

        ev_d = self.policy.arbitrate_frame(
            session_id="SES-B",
            bound_rule_version=1,
            frame=_mk_frame(
                msg_type=InstructionType.TRANSFER,
                cl_ord_id="ORD-2",
                amount="200000.00",
                idem_key="ID-D2",
                from_locked=True,
            ),
        )
        self.assertTrue(ev_d.accepted)
        acct = self.wal.get_account("CUST-P1")
        assert acct is not None
        self.assertEqual(acct.cash_balance, Decimal("799950.00"))
        self.assertEqual(acct.reserved_cash, Decimal("0.00"))

    def test_overlimit_frame_quarantined_without_blocking_subsequent_valid_frame(self) -> None:
        ev_bad = self.policy.arbitrate_frame(
            session_id="SES-C",
            bound_rule_version=1,
            frame=_mk_frame(msg_type=InstructionType.LOCK, cl_ord_id="ORD-BIG", amount="4000000.00"),
        )
        self.assertFalse(ev_bad.accepted)
        self.assertEqual(ev_bad.lane, DispatchLane.QUARANTINED)
        self.assertEqual(ev_bad.reason_code, "HEADROOM_EXCEEDED")

        ev_ok = self.policy.arbitrate_frame(
            session_id="SES-C",
            bound_rule_version=1,
            frame=_mk_frame(msg_type=InstructionType.LOCK, cl_ord_id="ORD-SMALL", amount="50000.00"),
        )
        self.assertTrue(ev_ok.accepted)
        acct = self.wal.get_account("CUST-P1")
        assert acct is not None
        self.assertEqual(acct.reserved_cash, Decimal("50012.50"))

    def test_rule_version_switch_blocks_and_quarantines_stale_staged_frames(self) -> None:
        self.policy.stage_mutating_frame(
            session_id="SES-STALE",
            bound_rule_version=1,
            frame=_mk_frame(msg_type=InstructionType.LOCK, cl_ord_id="ORD-S1", amount="100000.00"),
        )
        new_rule = self.wal.publish_rule_version(
            label="tight-v2",
            single_transfer_cap=Decimal("500000.00"),
            intraday_account_cap=Decimal("2000000.00"),
            fee_bps=Decimal("4.00"),
        )
        blocked = self.policy.invalidate_stale_buffers(new_rule.version)
        self.assertEqual(len(blocked), 1)
        self.assertEqual(blocked[0].lane, DispatchLane.STALE_BLOCKED)
        self.assertEqual(blocked[0].reason_code, "STALE_RULE_VERSION")
        self.assertEqual(self.policy.pending_count("SES-STALE"), 0)

        acct = self.wal.get_account("CUST-P1")
        assert acct is not None
        self.assertEqual(acct.reserved_cash, Decimal("0.00"))
        self.assertEqual(len(self.vault.persisted_records(session_id="SES-STALE")), 1)

    def test_idempotent_retry_replays_voucher_while_conflicting_retry_quarantines(self) -> None:
        f1 = _mk_frame(msg_type=InstructionType.LOCK, cl_ord_id="ORD-R1", amount="10000.00", idem_key="SAME-KEY")
        ev1 = self.policy.arbitrate_frame(session_id="SES-R", bound_rule_version=1, frame=f1)
        self.assertTrue(ev1.accepted)
        self.assertFalse(ev1.replayed)

        ev2 = self.policy.arbitrate_frame(session_id="SES-R", bound_rule_version=1, frame=f1)
        self.assertTrue(ev2.accepted)
        self.assertTrue(ev2.replayed)
        assert ev1.voucher is not None and ev2.voucher is not None
        self.assertEqual(ev1.voucher.voucher_id, ev2.voucher.voucher_id)

        f_conflict = _mk_frame(msg_type=InstructionType.LOCK, cl_ord_id="ORD-R1", amount="20000.00", idem_key="SAME-KEY")
        ev3 = self.policy.arbitrate_frame(session_id="SES-R", bound_rule_version=1, frame=f_conflict)
        self.assertFalse(ev3.accepted)
        self.assertEqual(ev3.reason_code, "DUPLICATE_IDEM_CONFLICT")
        acct = self.wal.get_account("CUST-P1")
        assert acct is not None
        self.assertEqual(acct.reserved_cash, Decimal("10002.50"))

    def test_staging_buffer_capacity_limit_quarantines_overflow_frame(self) -> None:
        self.policy.stage_mutating_frame(
            session_id="SES-CAP",
            bound_rule_version=1,
            frame=_mk_frame(msg_type=InstructionType.LOCK, cl_ord_id="C1", amount="1000.00"),
        )
        self.policy.stage_mutating_frame(
            session_id="SES-CAP",
            bound_rule_version=1,
            frame=_mk_frame(msg_type=InstructionType.LOCK, cl_ord_id="C2", amount="1000.00"),
        )
        overflow = self.policy.stage_mutating_frame(
            session_id="SES-CAP",
            bound_rule_version=1,
            frame=_mk_frame(msg_type=InstructionType.LOCK, cl_ord_id="C3", amount="1000.00"),
        )
        self.assertFalse(overflow.accepted)
        self.assertEqual(overflow.reason_code, "PENDING_BUFFER_FULL")
        flushed = self.policy.flush_pending("SES-CAP")
        self.assertEqual(len(flushed), 2)
        self.assertTrue(all(ev.accepted for ev in flushed))


if __name__ == "__main__":
    unittest.main()
