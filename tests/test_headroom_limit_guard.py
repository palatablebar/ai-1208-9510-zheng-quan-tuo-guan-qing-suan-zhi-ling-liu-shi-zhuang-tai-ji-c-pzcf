"""Unit tests for Decimal headroom verification, fee pricing, and cap circuit breakers."""

from __future__ import annotations

import tempfile
import unittest
from decimal import Decimal
from pathlib import Path

from custody_settle_fsm.custody_sqlite_wal.service import CustodyWalStore
from custody_settle_fsm.headroom_limit_guard.contracts import DecimalParseError
from custody_settle_fsm.headroom_limit_guard.service import (
    HeadroomLimitGuard,
    compute_clearing_fee,
    parse_strict_decimal,
)
from custody_settle_fsm.settlement_flow_fsm.contracts import (
    InstructionType,
    LifecycleState,
    ParsedInstructionFrame,
)


def _frame(
    *,
    msg_type: InstructionType,
    amount: object,
    account_id: str = "CUST-G1",
    currency: str = "CNY",
    cl_ord_id: str = "ORD-G1",
    from_locked: bool = False,
    extra_body: dict | None = None,
) -> ParsedInstructionFrame:
    body = {"amount": amount, "counterparty": "CSD_SH"}
    if extra_body:
        body.update(extra_body)
    return ParsedInstructionFrame(
        frame_seq=1,
        msg_type=msg_type,
        fix_action_code="D",
        account_id=account_id,
        clearing_house="CSD_SH",
        cl_ord_id=cl_ord_id,
        security_code="600519.SH",
        currency=currency,
        account_display_name="核验账户",
        account_name_char_span=(0, 4),
        headers={"8": "CUST", "49": account_id},
        body=body,
        char_start=0,
        char_end=64,
        byte_start=0,
        byte_end=72,
        segment_index=1,
        is_readonly=False,
        prev_state=LifecycleState.LOCKED if from_locked else LifecycleState.IDLE,
        target_state=LifecycleState.SETTLED,
        from_locked_reserve=from_locked,
    )


class TestHeadroomLimitGuard(unittest.TestCase):
    """Verify strict Decimal parsing, exact fees, caps, headroom, and version guards."""

    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory(prefix="test_guard_")
        self.wal = CustodyWalStore(Path(self._tmp.name) / "guard.sqlite3")
        self.wal.upsert_account(
            account_id="CUST-G1",
            account_name="限额核验托管户",
            currency="CNY",
            cash_balance=Decimal("2000000.00"),
            reserved_cash=Decimal("100025.00"),
        )
        self.guard = HeadroomLimitGuard(self.wal)

    def tearDown(self) -> None:
        self.wal.close()
        self._tmp.cleanup()

    def test_strict_decimal_parser_and_exact_fee_rounding(self) -> None:
        self.assertEqual(parse_strict_decimal("1,250,000.50"), Decimal("1250000.50"))
        self.assertEqual(parse_strict_decimal("888"), Decimal("888.00"))
        self.assertEqual(compute_clearing_fee(Decimal("100000.00"), Decimal("2.50")), Decimal("25.00"))
        self.assertEqual(compute_clearing_fee(Decimal("333.33"), Decimal("3.00")), Decimal("0.10"))

        with self.assertRaises(DecimalParseError) as ctx_f:
            parse_strict_decimal(125.5)
        self.assertEqual(ctx_f.exception.reason_code, "DECIMAL_FLOAT_REJECTED")

        with self.assertRaises(DecimalParseError) as ctx_s:
            parse_strict_decimal("100.005")
        self.assertEqual(ctx_s.exception.reason_code, "DECIMAL_SCALE_EXCEEDED")

        with self.assertRaises(DecimalParseError):
            parse_strict_decimal("1,23.45")
        with self.assertRaises(DecimalParseError):
            parse_strict_decimal("-50.00")

    def test_single_transfer_cap_circuit_breaker(self) -> None:
        f = _frame(msg_type=InstructionType.PRECHECK, amount="5,000,000.01")
        verdict = self.guard.evaluate_instruction(f, session_rule_version=1)
        self.assertFalse(verdict.approved)
        self.assertEqual(verdict.reason_code, "SINGLE_CAP_EXCEEDED")

    def test_available_headroom_and_locked_reserve_checks(self) -> None:
        # Cash 2,000,000 - Reserved 100,025 = Available 1,899,975
        over_avail = _frame(msg_type=InstructionType.LOCK, amount="1,900,000.00")
        v_over = self.guard.evaluate_instruction(over_avail, session_rule_version=1)
        self.assertFalse(v_over.approved)
        self.assertEqual(v_over.reason_code, "HEADROOM_EXCEEDED")

        from_res = _frame(msg_type=InstructionType.TRANSFER, amount="100,000.00", from_locked=True)
        v_ok = self.guard.evaluate_instruction(from_res, session_rule_version=1)
        self.assertTrue(v_ok.approved)
        self.assertEqual(v_ok.fee, Decimal("25.00"))
        self.assertEqual(v_ok.net_amount, Decimal("100025.00"))

    def test_intraday_cumulative_cap_circuit_breaker(self) -> None:
        v2 = self.wal.publish_rule_version(
            label="tight-intraday",
            single_transfer_cap=Decimal("500000.00"),
            intraday_account_cap=Decimal("600000.00"),
            fee_bps=Decimal("2.00"),
        )
        acct = self.wal.get_account("CUST-G1")
        assert acct is not None
        self.wal.apply_atomic_mutation(
            idem_key="SEED-INTRADAY",
            session_id="S-SEED",
            account_id="CUST-G1",
            cl_ord_id="ORD-SEED",
            action="TRANSFER",
            security_code="600519.SH",
            currency="CNY",
            principal=Decimal("400000.00"),
            fee=Decimal("80.00"),
            counterparty="CSD",
            bound_rule_version=v2.version,
            expected_revision=acct.revision,
            from_locked_reserve=False,
        )
        f = _frame(msg_type=InstructionType.PRECHECK, amount="250000.00")
        verdict = self.guard.evaluate_instruction(f, session_rule_version=v2.version)
        self.assertFalse(verdict.approved)
        self.assertEqual(verdict.reason_code, "INTRADAY_CAP_EXCEEDED")

    def test_stale_rule_version_and_optimistic_revision_hint_rejected(self) -> None:
        v2 = self.wal.publish_rule_version(
            label="v2-fee",
            single_transfer_cap=Decimal("4000000.00"),
            intraday_account_cap=Decimal("10000000.00"),
            fee_bps=Decimal("4.00"),
        )
        f_stale = _frame(msg_type=InstructionType.LOCK, amount="10000.00")
        verdict_stale = self.guard.evaluate_instruction(f_stale, session_rule_version=1)
        self.assertFalse(verdict_stale.approved)
        self.assertEqual(verdict_stale.reason_code, "STALE_RULE_VERSION")

        f_bad_rev = _frame(
            msg_type=InstructionType.LOCK,
            amount="10000.00",
            extra_body={"expected_revision": 999},
        )
        verdict_rev = self.guard.evaluate_instruction(f_bad_rev, session_rule_version=v2.version)
        self.assertFalse(verdict_rev.approved)
        self.assertEqual(verdict_rev.reason_code, "OPTIMISTIC_LOCK_CONFLICT")

    def test_currency_mismatch_and_inspect_headroom_snapshot(self) -> None:
        f_fx = _frame(msg_type=InstructionType.PRECHECK, amount="1000.00", currency="USD")
        verdict = self.guard.evaluate_instruction(f_fx, session_rule_version=1)
        self.assertFalse(verdict.approved)
        self.assertEqual(verdict.reason_code, "CURRENCY_MISMATCH")

        snap = self.guard.inspect_headroom("CUST-G1", session_rule_version=1)
        self.assertIsNotNone(snap)
        assert snap is not None
        self.assertEqual(snap.available_cash, Decimal("1899975.00"))
        self.assertEqual(snap.remaining_intraday_cap, Decimal("20000000.00"))


if __name__ == "__main__":
    unittest.main()
