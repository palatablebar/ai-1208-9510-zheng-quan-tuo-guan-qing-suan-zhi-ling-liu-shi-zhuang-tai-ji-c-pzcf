"""Unit tests for custody settlement lifecycle FSM transitions and duplicate batch headers."""

from __future__ import annotations

import unittest
from decimal import Decimal

from custody_settle_fsm.custody_sqlite_wal.contracts import RuleVersionSnapshot
from custody_settle_fsm.pipe_json_lexer.service import PipeJsonLexer
from custody_settle_fsm.settlement_flow_fsm.contracts import InstructionType, LifecycleState
from custody_settle_fsm.settlement_flow_fsm.service import SettlementFlowFsm
from custody_settle_fsm.utf8_swift_decoder.service import SwiftUtf8Decoder


def _rule(*, allow_direct: bool = False) -> RuleVersionSnapshot:
    return RuleVersionSnapshot(
        version=1,
        label="test-rule",
        single_transfer_cap=Decimal("5000000.00"),
        intraday_account_cap=Decimal("20000000.00"),
        fee_bps=Decimal("2.50"),
        small_ticket_direct_limit=Decimal("50000.00"),
        allow_direct_transfer=allow_direct,
        supported_currencies=("CNY", "HKD", "USD"),
        is_active=True,
        created_at="2026-12-08T00:00:00Z",
    )


def _drive_stream(fsm: SettlementFlowFsm, text: str, *, auto_confirm: bool = True):
    dec = SwiftUtf8Decoder()
    lex = PipeJsonLexer()
    sl = dec.feed(text.encode("utf-8"))
    tokens = lex.feed_slice(sl) + lex.finish()
    frames = []
    faults = []
    for tok in tokens:
        out = fsm.consume_token(tok)
        if out.fault is not None:
            faults.append(out.fault)
        elif out.frame is not None:
            frames.append(out.frame)
            if auto_confirm and not out.frame.is_readonly:
                fsm.confirm_transition(out.frame.account_id, out.frame.cl_ord_id, out.frame.target_state)
    return frames, faults


class TestSettlementFlowFsm(unittest.TestCase):
    """Verify custody lifecycle transition matrix, duplicate headers, and protocol validation."""

    def test_valid_full_lifecycle_precheck_lock_transfer_reversal(self) -> None:
        fsm = SettlementFlowFsm("ACCT-1", _rule())
        wire = (
            '<MSG type=PRECHECK>8=CUST|35=P|49=ACCT-1|11=ORD-1|15=CNY|BODY={"amount":"1000.00"}</MSG>'
            '<MSG type=LOCK>8=CUST|35=L|49=ACCT-1|11=ORD-1|15=CNY|BODY={"amount":"1000.00"}</MSG>'
            '<MSG type=TRANSFER>8=CUST|35=D|49=ACCT-1|11=ORD-1|15=CNY|BODY={"amount":"1000.00"}</MSG>'
            '<MSG type=REVERSAL>8=CUST|35=R|49=ACCT-1|11=ORD-1|15=CNY|BODY={"amount":"1000.00"}</MSG>'
        )
        frames, faults = _drive_stream(fsm, wire)
        self.assertEqual(faults, [])
        self.assertEqual([f.target_state for f in frames], [
            LifecycleState.PRECHECKED,
            LifecycleState.LOCKED,
            LifecycleState.SETTLED,
            LifecycleState.REVERSED,
        ])
        self.assertTrue(frames[2].from_locked_reserve)
        self.assertEqual(fsm.get_order_state("ACCT-1", "ORD-1"), LifecycleState.REVERSED)

    def test_illegal_state_jumps_and_duplicate_cycles_blocked(self) -> None:
        fsm = SettlementFlowFsm("ACCT-1", _rule(allow_direct=False))
        wire = (
            # Illegal jump: IDLE -> TRANSFER
            '<MSG type=TRANSFER>8=CUST|35=D|49=ACCT-1|11=ORD-BAD|15=CNY|BODY={"amount":"100.00"}</MSG>'
            # Valid PRECHECK
            '<MSG type=PRECHECK>8=CUST|35=P|49=ACCT-1|11=ORD-BAD|15=CNY|BODY={"amount":"100.00"}</MSG>'
            # Illegal loop: PRECHECKED -> PRECHECK
            '<MSG type=PRECHECK>8=CUST|35=P|49=ACCT-1|11=ORD-BAD|15=CNY|BODY={"amount":"100.00"}</MSG>'
            # Illegal skip: PRECHECKED -> TRANSFER (skipping LOCK)
            '<MSG type=TRANSFER>8=CUST|35=D|49=ACCT-1|11=ORD-BAD|15=CNY|BODY={"amount":"100.00"}</MSG>'
        )
        frames, faults = _drive_stream(fsm, wire)
        self.assertEqual(len(frames), 1)
        self.assertEqual(frames[0].msg_type, InstructionType.PRECHECK)
        self.assertEqual(len(faults), 3)
        self.assertTrue(all(flt.reason_code == "FSM_ILLEGAL_TRANSITION" for flt in faults))
        self.assertEqual(fsm.get_order_state("ACCT-1", "ORD-BAD"), LifecycleState.PRECHECKED)

    def test_lock_release_transition_and_post_release_transfer_blocked(self) -> None:
        fsm = SettlementFlowFsm("ACCT-1", _rule())
        wire = (
            '<MSG type=PRECHECK>8=CUST|35=P|49=ACCT-1|11=ORD-REL|15=CNY|BODY={"amount":"500.00"}</MSG>'
            '<MSG type=LOCK>8=CUST|35=L|49=ACCT-1|11=ORD-REL|15=CNY|BODY={"amount":"500.00"}</MSG>'
            '<MSG type=RELEASE>8=CUST|35=X|49=ACCT-1|11=ORD-REL|15=CNY|BODY={"amount":"500.00"}</MSG>'
            '<MSG type=TRANSFER>8=CUST|35=D|49=ACCT-1|11=ORD-REL|15=CNY|BODY={"amount":"500.00"}</MSG>'
        )
        frames, faults = _drive_stream(fsm, wire)
        self.assertEqual([f.msg_type for f in frames], [
            InstructionType.PRECHECK,
            InstructionType.LOCK,
            InstructionType.RELEASE,
        ])
        self.assertEqual(len(faults), 1)
        self.assertEqual(faults[0].reason_code, "FSM_ILLEGAL_TRANSITION")
        self.assertEqual(fsm.get_order_state("ACCT-1", "ORD-REL"), LifecycleState.RELEASED)

    def test_repeated_batch_headers_counted_and_stripped_across_segments(self) -> None:
        fsm = SettlementFlowFsm("ACCT-1", _rule())
        wire = (
            "<MSG type=BATCH_HEADER>8=CUST|35=0|49=ACCT-1|BATCH=SEG-1</MSG>"
            "<MSG type=BALANCE_QUERY>8=CUST|35=Q|49=ACCT-1|11=Q-1</MSG>"
            "<MSG type=BATCH_HEADER>8=CUST|35=0|49=ACCT-1|BATCH=SEG-2</MSG>"
            "<MSG type=BATCH_HEADER>8=CUST|35=0|49=ACCT-1|BATCH=SEG-3</MSG>"
            "<MSG type=BALANCE_QUERY>8=CUST|35=Q|49=ACCT-1|11=Q-2</MSG>"
        )
        frames, faults = _drive_stream(fsm, wire)
        self.assertEqual(faults, [])
        self.assertEqual(len(frames), 2)
        self.assertEqual(fsm.segment_count, 3)
        self.assertEqual(fsm.duplicate_headers_skipped, 2)
        self.assertEqual([f.segment_index for f in frames], [1, 3])

    def test_protocol_type_mismatch_and_invalid_fix_header_rejected(self) -> None:
        fsm = SettlementFlowFsm("ACCT-1", _rule())
        wire = (
            "<MSG type=LOCK>8=CUST|35=D|49=ACCT-1|11=ORD-MISMATCH</MSG>"
            "<MSG type=BALANCE_QUERY>8=OTHER|35=Q|49=ACCT-1|11=Q-BAD</MSG>"
        )
        frames, faults = _drive_stream(fsm, wire)
        self.assertEqual(frames, [])
        self.assertEqual([f.reason_code for f in faults], ["PROTOCOL_TYPE_MISMATCH", "PROTOCOL_HEADER_INVALID"])

    def test_direct_transfer_permitted_when_rule_enables_small_ticket_lane(self) -> None:
        fsm = SettlementFlowFsm("ACCT-1", _rule(allow_direct=True))
        wire = '<MSG type=TRANSFER>8=CUST|35=D|49=ACCT-1|11=ORD-DIR|15=CNY|58=托管直通户|BODY={"amount":"12000.00"}</MSG>'
        frames, faults = _drive_stream(fsm, wire)
        self.assertEqual(faults, [])
        self.assertEqual(len(frames), 1)
        self.assertEqual(frames[0].target_state, LifecycleState.SETTLED)
        self.assertFalse(frames[0].from_locked_reserve)
        self.assertEqual(frames[0].account_display_name, "托管直通户")
        self.assertIsNotNone(frames[0].account_name_char_span)


if __name__ == "__main__":
    unittest.main()
