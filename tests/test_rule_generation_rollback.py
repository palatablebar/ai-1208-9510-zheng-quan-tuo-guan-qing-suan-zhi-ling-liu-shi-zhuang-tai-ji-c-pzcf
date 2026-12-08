"""Regression tests for rule-generation boundaries across publish and rollback.

These cover the defect where rolling risk-control rules back to an old version
number revived stale sessions, because freshness was decided by version equality
alone. A monotonic, never-reused rule generation now arbitrates the boundary.
"""

from __future__ import annotations

import tempfile
import unittest
from decimal import Decimal
from pathlib import Path

from custody_settle_fsm.custody_sqlite_wal.contracts import (
    SessionCheckpoint,
    StaleRuleVersionError,
)
from custody_settle_fsm.custody_sqlite_wal.service import CustodyWalStore
from custody_settle_fsm.headroom_limit_guard.service import HeadroomLimitGuard
from custody_settle_fsm.settlement_flow_fsm.contracts import (
    InstructionType,
    LifecycleState,
    ParsedInstructionFrame,
)
from custody_settle_fsm.transfer_buffer_policy.service import TransferBufferPolicy
from custody_settle_fsm.invalid_instr_vault.service import InvalidInstrVault
from custody_settle_fsm.clearing_feed_intake.service import ClearingFeedIntake


def _frame(amount: str, cl_ord_id: str = "ORD-G") -> ParsedInstructionFrame:
    return ParsedInstructionFrame(
        frame_seq=1,
        msg_type=InstructionType.LOCK,
        fix_action_code="L",
        account_id="CUST-RB-1",
        clearing_house="CSD_SH",
        cl_ord_id=cl_ord_id,
        security_code="600519.SH",
        currency="CNY",
        account_display_name="回滚核验户",
        account_name_char_span=(0, 4),
        headers={"8": "CUST", "49": "CUST-RB-1", "11": cl_ord_id},
        body={"amount": amount, "idem_key": f"IDEM-{cl_ord_id}"},
        char_start=0,
        char_end=64,
        byte_start=0,
        byte_end=72,
        segment_index=1,
        is_readonly=False,
        prev_state=LifecycleState.IDLE,
        target_state=LifecycleState.LOCKED,
    )


class TestRuleGenerationRollbackBoundary(unittest.TestCase):
    """Generation, not version number, must decide staleness on rollback."""

    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory(prefix="test_rollback_")
        self.wal = CustodyWalStore(Path(self._tmp.name) / "rollback.sqlite3")
        self.wal.upsert_account(
            account_id="CUST-RB-1",
            account_name="回滚核验户",
            currency="CNY",
            cash_balance=Decimal("5000000.00"),
        )
        self.guard = HeadroomLimitGuard(self.wal)
        self.vault = InvalidInstrVault(self.wal)
        self.policy = TransferBufferPolicy(self.wal, self.guard, self.vault)
        self.intake = ClearingFeedIntake(self.wal)

    def tearDown(self) -> None:
        self.wal.close()
        self._tmp.cleanup()

    def test_generation_monotonic_on_publish_and_rollback(self) -> None:
        base = self.wal.get_active_rule()
        self.assertEqual((base.version, base.generation), (1, 1))

        v2 = self.wal.publish_rule_version(
            label="v2",
            single_transfer_cap=Decimal("4000000.00"),
            intraday_account_cap=Decimal("10000000.00"),
            fee_bps=Decimal("3.00"),
        )
        self.assertEqual((v2.version, v2.generation), (2, 2))

        rolled = self.wal.rollback_rule_version(1)
        # Version number goes backwards, but the boundary generation advances.
        self.assertEqual(rolled.version, 1)
        self.assertEqual(rolled.generation, 3)

        v3 = self.wal.publish_rule_version(
            label="v3",
            single_transfer_cap=Decimal("3000000.00"),
            intraday_account_cap=Decimal("9000000.00"),
            fee_bps=Decimal("4.00"),
        )
        self.assertEqual((v3.version, v3.generation), (3, 4))

    def test_rollback_to_same_version_keeps_old_session_stale(self) -> None:
        # Session opened under generation 1 / version 1.
        env = self.intake.open_session("CUST-RB-1", session_id="SES-G1")
        self.assertEqual(env.bound_rule_generation, 1)

        self.wal.publish_rule_version(
            label="v2",
            single_transfer_cap=Decimal("4000000.00"),
            intraday_account_cap=Decimal("10000000.00"),
            fee_bps=Decimal("3.00"),
        )
        self.intake.propagate_rule_version_switch(2)
        self.assertTrue(self.intake.get_session("SES-G1").stale_version)

        # Rollback to version 1: the version now matches the session's bound
        # version, but the generation boundary (3) does not.
        self.wal.rollback_rule_version(1)
        stale_ids = self.intake.propagate_rule_version_switch(1)
        self.assertIn("SES-G1", stale_ids)
        slot_env = self.intake.get_session("SES-G1")
        self.assertTrue(slot_env.stale_version)
        self.assertEqual(slot_env.status, "STALE_VERSION")

        cp = self.wal.get_session_checkpoint("SES-G1")
        assert cp is not None
        self.assertEqual(cp.status, "STALE_VERSION")
        self.assertEqual(cp.bound_rule_generation, 1)

    def test_guard_rejects_old_generation_even_when_version_matches_after_rollback(self) -> None:
        self.wal.publish_rule_version(
            label="v2",
            single_transfer_cap=Decimal("4000000.00"),
            intraday_account_cap=Decimal("10000000.00"),
            fee_bps=Decimal("3.00"),
        )
        self.wal.rollback_rule_version(1)
        active = self.wal.get_active_rule()
        self.assertEqual(active.version, 1)
        self.assertEqual(active.generation, 3)

        # Session claims version 1 (equal to active) but the stale generation 1.
        verdict = self.guard.evaluate_instruction(
            _frame("10000.00"),
            session_rule_version=1,
            session_rule_generation=1,
        )
        self.assertFalse(verdict.approved)
        self.assertEqual(verdict.reason_code, "STALE_RULE_VERSION")

    def test_wal_commit_rejects_same_version_old_generation(self) -> None:
        self.wal.publish_rule_version(
            label="v2",
            single_transfer_cap=Decimal("4000000.00"),
            intraday_account_cap=Decimal("10000000.00"),
            fee_bps=Decimal("3.00"),
        )
        self.wal.rollback_rule_version(1)
        acct = self.wal.get_account("CUST-RB-1")
        assert acct is not None
        with self.assertRaises(StaleRuleVersionError) as ctx:
            self.wal.apply_atomic_mutation(
                idem_key="STALE-COMMIT-1",
                session_id="SES-G1",
                account_id="CUST-RB-1",
                cl_ord_id="ORD-S",
                action="LOCK",
                security_code="600519.SH",
                currency="CNY",
                principal=Decimal("1000.00"),
                fee=Decimal("0.25"),
                counterparty="CSD",
                bound_rule_version=1,
                expected_revision=acct.revision,
                bound_rule_generation=1,
            )
        self.assertEqual(ctx.exception.reason_code, "STALE_RULE_VERSION")
        self.assertEqual(ctx.exception.active_generation, 3)
        # Account must remain untouched.
        again = self.wal.get_account("CUST-RB-1")
        assert again is not None
        self.assertEqual(again.reserved_cash, Decimal("0.00"))
        self.assertEqual(again.revision, acct.revision)

    def test_staged_frames_blocked_at_flush_after_rollback_and_ledgered(self) -> None:
        self.policy.stage_mutating_frame(
            session_id="SES-STAGE",
            bound_rule_version=1,
            frame=_frame("100000.00", "ORD-A"),
            bound_rule_generation=1,
        )
        self.wal.publish_rule_version(
            label="v2",
            single_transfer_cap=Decimal("4000000.00"),
            intraday_account_cap=Decimal("10000000.00"),
            fee_bps=Decimal("3.00"),
        )
        # First staged frame evicted at the publish boundary.
        blocked_publish = self.policy.invalidate_stale_buffers(2)
        self.assertEqual(len(blocked_publish), 1)

        # A second frame staged while stale, then rollback to version 1.
        self.policy.stage_mutating_frame(
            session_id="SES-STAGE",
            bound_rule_version=1,
            frame=_frame("50000.00", "ORD-B"),
            bound_rule_generation=1,
        )
        self.wal.rollback_rule_version(1)
        blocked_rollback = self.policy.invalidate_stale_buffers(1)
        self.assertEqual(len(blocked_rollback), 1)
        self.assertEqual(blocked_rollback[0].reason_code, "STALE_RULE_VERSION")
        self.assertEqual(self.policy.pending_count("SES-STAGE"), 0)

        records = self.vault.persisted_records(session_id="SES-STAGE")
        self.assertEqual(len(records), 2)
        self.assertTrue(all(r.reason_code == "STALE_RULE_VERSION" for r in records))
        # The rollback ledger entry proves the version matched but generation did not.
        rollback_rec = next(r for r in records if r.metadata.get("active_version") == 1)
        self.assertEqual(rollback_rec.metadata["bound_generation"], 1)
        self.assertEqual(rollback_rec.metadata["active_generation"], 3)
        self.assertEqual(rollback_rec.rule_generation, 1)
        # No money moved.
        acct = self.wal.get_account("CUST-RB-1")
        assert acct is not None
        self.assertEqual(acct.reserved_cash, Decimal("0.00"))

    def test_persisted_checkpoint_generation_survives_reopen(self) -> None:
        self.wal.save_session_checkpoint(
            SessionCheckpoint(
                session_id="SES-CP",
                account_id="CUST-RB-1",
                bound_rule_version=1,
                bound_rule_generation=1,
                status="OPEN",
                bytes_consumed=10,
                frames_committed=0,
                frames_quarantined=0,
                segment_count=1,
                updated_at="2026-12-08T00:00:00Z",
            )
        )
        cp = self.wal.get_session_checkpoint("SES-CP")
        assert cp is not None
        self.assertEqual(cp.bound_rule_generation, 1)


if __name__ == "__main__":
    unittest.main()
