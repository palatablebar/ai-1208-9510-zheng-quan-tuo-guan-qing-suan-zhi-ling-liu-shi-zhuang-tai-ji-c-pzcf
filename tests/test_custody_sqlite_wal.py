"""Unit tests for the SQLite WAL custody ledger, optimistic locking, and idempotency."""

from __future__ import annotations

import tempfile
import unittest
from decimal import Decimal
from pathlib import Path

from custody_settle_fsm.custody_sqlite_wal.contracts import (
    DuplicateIdempotencyConflictError,
    OptimisticLockConflictError,
    SessionCheckpoint,
    StaleRuleVersionError,
)
from custody_settle_fsm.custody_sqlite_wal.service import CustodyWalStore


class TestCustodySqliteWal(unittest.TestCase):
    """Verify WAL persistence, optimistic locking, rule versioning, and idempotency."""

    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory(prefix="test_wal_")
        self.store = CustodyWalStore(Path(self._tmp.name) / "ledger.sqlite3")
        self.acct = self.store.upsert_account(
            account_id="CUST-01",
            account_name="华东托管资金户",
            currency="CNY",
            cash_balance=Decimal("500000.00"),
        )

    def tearDown(self) -> None:
        self.store.close()
        self._tmp.cleanup()

    def test_wal_journal_mode_and_baseline_rule_seeded(self) -> None:
        summary = self.store.health_summary()
        self.assertEqual(summary["journal_mode"].lower(), "wal")
        self.assertEqual(summary["active_rule_version"], 1)
        rule = self.store.get_active_rule()
        self.assertEqual(rule.single_transfer_cap, Decimal("5000000.00"))
        self.assertEqual(rule.fee_bps, Decimal("2.50"))

    def test_atomic_lock_transfer_reversal_decimal_conservation(self) -> None:
        v_lock, a1 = self.store.apply_atomic_mutation(
            idem_key="K-LOCK-1",
            session_id="S-1",
            account_id="CUST-01",
            cl_ord_id="ORD-1",
            action="LOCK",
            security_code="600519.SH",
            currency="CNY",
            principal=Decimal("100000.00"),
            fee=Decimal("25.00"),
            counterparty="中登上海",
            bound_rule_version=1,
            expected_revision=self.acct.revision,
        )
        self.assertEqual(a1.reserved_cash, Decimal("100025.00"))
        self.assertEqual(a1.available_cash, Decimal("399975.00"))
        self.assertEqual(v_lock.net_amount, Decimal("100025.00"))

        v_xfer, a2 = self.store.apply_atomic_mutation(
            idem_key="K-XFER-1",
            session_id="S-1",
            account_id="CUST-01",
            cl_ord_id="ORD-1",
            action="TRANSFER",
            security_code="600519.SH",
            currency="CNY",
            principal=Decimal("100000.00"),
            fee=Decimal("25.00"),
            counterparty="中登上海",
            bound_rule_version=1,
            expected_revision=a1.revision,
            from_locked_reserve=True,
        )
        self.assertEqual(a2.cash_balance, Decimal("399975.00"))
        self.assertEqual(a2.reserved_cash, Decimal("0.00"))
        self.assertEqual(a2.intraday_settled, Decimal("100000.00"))
        self.assertEqual(v_xfer.account_revision, a2.revision)

        _v_rev, a3 = self.store.apply_atomic_mutation(
            idem_key="K-REV-1",
            session_id="S-1",
            account_id="CUST-01",
            cl_ord_id="ORD-1",
            action="REVERSAL",
            security_code="600519.SH",
            currency="CNY",
            principal=Decimal("100000.00"),
            fee=Decimal("25.00"),
            counterparty="中登上海",
            bound_rule_version=1,
            expected_revision=a2.revision,
        )
        self.assertEqual(a3.cash_balance, Decimal("500000.00"))
        self.assertEqual(a3.intraday_settled, Decimal("0.00"))

    def test_optimistic_lock_rejects_stale_revision_commit(self) -> None:
        _, updated = self.store.apply_atomic_mutation(
            idem_key="K-LOCK-A",
            session_id="S-1",
            account_id="CUST-01",
            cl_ord_id="ORD-A",
            action="LOCK",
            security_code="000001.SZ",
            currency="CNY",
            principal=Decimal("10000.00"),
            fee=Decimal("2.50"),
            counterparty="CSD",
            bound_rule_version=1,
            expected_revision=self.acct.revision,
        )
        self.assertEqual(updated.revision, self.acct.revision + 1)
        with self.assertRaises(OptimisticLockConflictError) as ctx:
            self.store.apply_atomic_mutation(
                idem_key="K-LOCK-B",
                session_id="S-2",
                account_id="CUST-01",
                cl_ord_id="ORD-B",
                action="LOCK",
                security_code="000001.SZ",
                currency="CNY",
                principal=Decimal("20000.00"),
                fee=Decimal("5.00"),
                counterparty="CSD",
                bound_rule_version=1,
                expected_revision=self.acct.revision,
            )
        self.assertEqual(ctx.exception.reason_code, "OPTIMISTIC_LOCK_CONFLICT")
        persisted = self.store.get_account("CUST-01")
        assert persisted is not None
        self.assertEqual(persisted.reserved_cash, Decimal("10002.50"))

    def test_idempotent_replay_and_conflicting_digest_detection(self) -> None:
        v1, a1 = self.store.apply_atomic_mutation(
            idem_key="IDEM-DUP-1",
            session_id="S-1",
            account_id="CUST-01",
            cl_ord_id="ORD-9",
            action="LOCK",
            security_code="600036.SH",
            currency="CNY",
            principal=Decimal("5000.00"),
            fee=Decimal("1.25"),
            counterparty="CSD",
            bound_rule_version=1,
            expected_revision=self.acct.revision,
        )
        v_replay, a_replay = self.store.apply_atomic_mutation(
            idem_key="IDEM-DUP-1",
            session_id="S-1",
            account_id="CUST-01",
            cl_ord_id="ORD-9",
            action="LOCK",
            security_code="600036.SH",
            currency="CNY",
            principal=Decimal("5000.00"),
            fee=Decimal("1.25"),
            counterparty="CSD",
            bound_rule_version=1,
            expected_revision=self.acct.revision,
        )
        self.assertTrue(v_replay.replayed)
        self.assertEqual(v_replay.voucher_id, v1.voucher_id)
        self.assertEqual(a_replay.reserved_cash, a1.reserved_cash)

        with self.assertRaises(DuplicateIdempotencyConflictError):
            self.store.apply_atomic_mutation(
                idem_key="IDEM-DUP-1",
                session_id="S-1",
                account_id="CUST-01",
                cl_ord_id="ORD-9",
                action="LOCK",
                security_code="600036.SH",
                currency="CNY",
                principal=Decimal("9999.00"),
                fee=Decimal("2.50"),
                counterparty="CSD",
                bound_rule_version=1,
                expected_revision=a1.revision,
            )

    def test_rule_publish_rollback_marks_stale_sessions_and_blocks_old_commits(self) -> None:
        self.store.save_session_checkpoint(
            SessionCheckpoint(
                session_id="SES-OLD",
                account_id="CUST-01",
                bound_rule_version=1,
                status="OPEN",
                bytes_consumed=120,
                frames_committed=0,
                frames_quarantined=0,
                segment_count=1,
                updated_at="2026-12-08T00:00:00Z",
            )
        )
        v2 = self.store.publish_rule_version(
            label="tight-v2",
            single_transfer_cap=Decimal("200000.00"),
            intraday_account_cap=Decimal("1000000.00"),
            fee_bps=Decimal("5.00"),
        )
        self.assertEqual(v2.version, 2)
        cp = self.store.get_session_checkpoint("SES-OLD")
        assert cp is not None
        self.assertEqual(cp.status, "STALE_VERSION")

        with self.assertRaises(StaleRuleVersionError):
            self.store.apply_atomic_mutation(
                idem_key="K-STALE",
                session_id="SES-OLD",
                account_id="CUST-01",
                cl_ord_id="ORD-STALE",
                action="LOCK",
                security_code="600519.SH",
                currency="CNY",
                principal=Decimal("1000.00"),
                fee=Decimal("0.25"),
                counterparty="CSD",
                bound_rule_version=1,
                expected_revision=self.acct.revision,
            )

        rolled = self.store.rollback_rule_version(1)
        self.assertEqual(rolled.version, 1)
        self.assertEqual(len(self.store.list_rule_versions()), 2)

    def test_quarantine_and_voucher_queries_persist_across_reopen(self) -> None:
        self.store.record_quarantine(
            session_id="SES-Q",
            account_id="CUST-01",
            cl_ord_id="BAD-1",
            reason_code="TRUNCATED_EOF_FRAME",
            detail="EOF inside JSON",
            raw_snippet="<MSG type=TRANSFER>",
            byte_start=10,
            byte_end=29,
            rule_version=1,
        )
        db_file = self.store.db_path
        self.store.close()

        reopened = CustodyWalStore(db_file)
        try:
            records = reopened.list_quarantine(session_id="SES-Q")
            self.assertEqual(len(records), 1)
            self.assertEqual(records[0].reason_code, "TRUNCATED_EOF_FRAME")
            self.assertEqual(records[0].byte_start, 10)
        finally:
            reopened.close()
        self.store = CustodyWalStore(db_file)


if __name__ == "__main__":
    unittest.main()
