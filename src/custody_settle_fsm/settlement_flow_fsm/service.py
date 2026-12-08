"""Settlement lifecycle protocol FSM enforcing valid custody transitions and batch segments."""

from __future__ import annotations

from typing import Any

from custody_settle_fsm.custody_sqlite_wal.contracts import RuleVersionSnapshot
from custody_settle_fsm.pipe_json_lexer.contracts import LexToken, LexTokenKind

from .contracts import (
    FsmFaultEvent,
    FsmStepOutcome,
    InstructionType,
    LifecycleState,
    ParsedInstructionFrame,
)

_FIX_CODE_MAP: dict[str, InstructionType] = {
    "0": InstructionType.BATCH_HEADER,
    "Q": InstructionType.BALANCE_QUERY,
    "I": InstructionType.POSITION_INQUIRY,
    "S": InstructionType.STATUS_PING,
    "P": InstructionType.PRECHECK,
    "L": InstructionType.LOCK,
    "D": InstructionType.TRANSFER,
    "X": InstructionType.RELEASE,
    "R": InstructionType.REVERSAL,
}

_READONLY_TYPES = {
    InstructionType.BALANCE_QUERY,
    InstructionType.POSITION_INQUIRY,
    InstructionType.STATUS_PING,
}

_TRANSITION_TABLE: dict[tuple[LifecycleState, InstructionType], LifecycleState] = {
    (LifecycleState.IDLE, InstructionType.PRECHECK): LifecycleState.PRECHECKED,
    (LifecycleState.PRECHECKED, InstructionType.LOCK): LifecycleState.LOCKED,
    (LifecycleState.LOCKED, InstructionType.TRANSFER): LifecycleState.SETTLED,
    (LifecycleState.LOCKED, InstructionType.RELEASE): LifecycleState.RELEASED,
    (LifecycleState.SETTLED, InstructionType.REVERSAL): LifecycleState.REVERSED,
}


class SettlementFlowFsm:
    """Assembles wire tokens into custody frames and guards lifecycle state transitions."""

    def __init__(self, default_account_id: str, bound_rule: RuleVersionSnapshot) -> None:
        self._default_account_id = default_account_id
        self._bound_rule = bound_rule
        self._frame_seq = 0
        self._segment_count = 0
        self._duplicate_headers_skipped = 0
        self._order_states: dict[tuple[str, str], LifecycleState] = {}

        self._in_frame = False
        self._open_attrs: dict[str, str] = {}
        self._headers: dict[str, str] = {}
        self._header_spans: dict[str, tuple[int, int]] = {}
        self._body: dict[str, Any] = {}
        self._frame_char_start = 0
        self._frame_byte_start = 0

    @property
    def segment_count(self) -> int:
        return max(1, self._segment_count)

    @property
    def duplicate_headers_skipped(self) -> int:
        return self._duplicate_headers_skipped

    def get_order_state(self, account_id: str, cl_ord_id: str) -> LifecycleState:
        return self._order_states.get((account_id, cl_ord_id), LifecycleState.IDLE)

    def confirm_transition(self, account_id: str, cl_ord_id: str, new_state: LifecycleState) -> None:
        """Commit an instruction's lifecycle transition after downstream checks succeed."""
        self._order_states[(account_id, cl_ord_id)] = new_state

    def _clear_partial(self) -> None:
        self._in_frame = False
        self._open_attrs = {}
        self._headers = {}
        self._header_spans = {}
        self._body = {}
        self._frame_char_start = 0
        self._frame_byte_start = 0

    def consume_token(self, token: LexToken) -> FsmStepOutcome:
        """Advance the protocol FSM by one incremental lexeme token."""
        if token.kind == LexTokenKind.LEX_ERROR:
            acct = self._headers.get("49", self._default_account_id)
            ord_id = self._headers.get("11", "")
            self._clear_partial()
            return FsmStepOutcome(
                fault=FsmFaultEvent(
                    reason_code=token.error_code or "LEX_MALFORMED_SYNTAX",
                    detail=token.detail,
                    account_id=acct,
                    cl_ord_id=ord_id,
                    raw_snippet=token.raw_snippet,
                    byte_start=token.byte_start,
                    byte_end=token.byte_end,
                    char_start=token.char_start,
                    char_end=token.char_end,
                ),
                segment_index=self.segment_count,
            )

        if token.kind == LexTokenKind.OPEN_TAG:
            self._clear_partial()
            self._in_frame = True
            self._open_attrs = dict(token.attrs)
            self._frame_char_start = token.char_start
            self._frame_byte_start = token.byte_start
            return FsmStepOutcome(segment_index=self.segment_count)

        if not self._in_frame:
            return FsmStepOutcome(
                fault=FsmFaultEvent(
                    reason_code="PROTOCOL_OUT_OF_FRAME",
                    detail=f"Received {token.kind.value} without active <MSG> open tag",
                    account_id=self._default_account_id,
                    cl_ord_id="",
                    raw_snippet=token.raw_snippet or token.value,
                    byte_start=token.byte_start,
                    byte_end=token.byte_end,
                    char_start=token.char_start,
                    char_end=token.char_end,
                ),
                segment_index=self.segment_count,
            )

        if token.kind == LexTokenKind.HEADER_FIELD:
            self._headers[token.key] = token.value
            if token.key == "58":
                # Value begins after "<key>="
                val_start = token.char_start + len(token.key) + 1
                self._header_spans[token.key] = (val_start, token.char_end)
            else:
                self._header_spans[token.key] = (token.char_start, token.char_end)
            return FsmStepOutcome(segment_index=self.segment_count)

        if token.kind == LexTokenKind.BODY_START:
            return FsmStepOutcome(segment_index=self.segment_count)

        if token.kind == LexTokenKind.JSON_BODY:
            self._body = dict(token.parsed_json or {})
            return FsmStepOutcome(segment_index=self.segment_count)

        if token.kind == LexTokenKind.CLOSE_TAG:
            return self._finalize_frame(token)

        return FsmStepOutcome(segment_index=self.segment_count)

    def _finalize_frame(self, close_tok: LexToken) -> FsmStepOutcome:
        open_attrs = dict(self._open_attrs)
        headers = dict(self._headers)
        header_spans = dict(self._header_spans)
        body = dict(self._body)
        c_start = self._frame_char_start
        b_start = self._frame_byte_start
        c_end = close_tok.char_end
        b_end = close_tok.byte_end
        self._clear_partial()

        acct_id = headers.get("49", self._default_account_id).strip() or self._default_account_id
        cl_ord_id = headers.get("11", "").strip()
        proto = headers.get("8", "").strip()
        if proto != "CUST":
            return FsmStepOutcome(
                fault=FsmFaultEvent(
                    reason_code="PROTOCOL_HEADER_INVALID",
                    detail=f"Expected FIX header 8=CUST, got {proto!r}",
                    account_id=acct_id,
                    cl_ord_id=cl_ord_id,
                    raw_snippet=f"8={proto}",
                    byte_start=b_start,
                    byte_end=b_end,
                    char_start=c_start,
                    char_end=c_end,
                ),
                segment_index=self.segment_count,
            )

        raw_type = open_attrs.get("type", "").strip().upper()
        fix_code = headers.get("35", "").strip().upper()
        msg_type: InstructionType | None = None
        if raw_type:
            try:
                msg_type = InstructionType(raw_type)
            except ValueError:
                return FsmStepOutcome(
                    fault=FsmFaultEvent(
                        reason_code="PROTOCOL_TYPE_INVALID",
                        detail=f"Unsupported <MSG type={raw_type!r}>",
                        account_id=acct_id,
                        cl_ord_id=cl_ord_id,
                        raw_snippet=f"type={raw_type}",
                        byte_start=b_start,
                        byte_end=b_end,
                        char_start=c_start,
                        char_end=c_end,
                    ),
                    segment_index=self.segment_count,
                )
        mapped_fix = _FIX_CODE_MAP.get(fix_code)
        if msg_type is None and mapped_fix is not None:
            msg_type = mapped_fix
        if msg_type is None or (mapped_fix is not None and mapped_fix != msg_type):
            return FsmStepOutcome(
                fault=FsmFaultEvent(
                    reason_code="PROTOCOL_TYPE_MISMATCH",
                    detail=f"Tag type={raw_type!r} disagrees with FIX 35={fix_code!r}",
                    account_id=acct_id,
                    cl_ord_id=cl_ord_id,
                    raw_snippet=f"type={raw_type}|35={fix_code}",
                    byte_start=b_start,
                    byte_end=b_end,
                    char_start=c_start,
                    char_end=c_end,
                ),
                segment_index=self.segment_count,
            )

        if msg_type == InstructionType.BATCH_HEADER:
            self._segment_count += 1
            if self._segment_count > 1:
                self._duplicate_headers_skipped += 1
            return FsmStepOutcome(skipped_batch_header=True, segment_index=self.segment_count)

        is_readonly = msg_type in _READONLY_TYPES
        if not is_readonly and not cl_ord_id:
            return FsmStepOutcome(
                fault=FsmFaultEvent(
                    reason_code="MISSING_CL_ORD_ID",
                    detail=f"Mutating instruction {msg_type.value} requires FIX tag 11 (cl_ord_id)",
                    account_id=acct_id,
                    cl_ord_id="",
                    raw_snippet=f"type={msg_type.value}",
                    byte_start=b_start,
                    byte_end=b_end,
                    char_start=c_start,
                    char_end=c_end,
                ),
                segment_index=self.segment_count,
            )

        prev_state = self.get_order_state(acct_id, cl_ord_id) if cl_ord_id else LifecycleState.IDLE
        target_state = prev_state
        from_locked_reserve = False

        if not is_readonly:
            if prev_state == LifecycleState.IDLE and msg_type == InstructionType.TRANSFER:
                if self._bound_rule.allow_direct_transfer:
                    target_state = LifecycleState.SETTLED
                    from_locked_reserve = False
                else:
                    return FsmStepOutcome(
                        fault=FsmFaultEvent(
                            reason_code="FSM_ILLEGAL_TRANSITION",
                            detail=f"Direct IDLE->TRANSFER forbidden under rule v{self._bound_rule.version}; PRECHECK and LOCK required",
                            account_id=acct_id,
                            cl_ord_id=cl_ord_id,
                            raw_snippet=f"{cl_ord_id}:IDLE->{msg_type.value}",
                            byte_start=b_start,
                            byte_end=b_end,
                            char_start=c_start,
                            char_end=c_end,
                            metadata={"prev_state": prev_state.value, "action": msg_type.value},
                        ),
                        segment_index=self.segment_count,
                    )
            else:
                nxt = _TRANSITION_TABLE.get((prev_state, msg_type))
                if nxt is None:
                    return FsmStepOutcome(
                        fault=FsmFaultEvent(
                            reason_code="FSM_ILLEGAL_TRANSITION",
                            detail=f"Illegal transition {prev_state.value} + {msg_type.value} for {cl_ord_id}",
                            account_id=acct_id,
                            cl_ord_id=cl_ord_id,
                            raw_snippet=f"{cl_ord_id}:{prev_state.value}->{msg_type.value}",
                            byte_start=b_start,
                            byte_end=b_end,
                            char_start=c_start,
                            char_end=c_end,
                            metadata={"prev_state": prev_state.value, "action": msg_type.value},
                        ),
                        segment_index=self.segment_count,
                    )
                target_state = nxt
                from_locked_reserve = prev_state == LifecycleState.LOCKED and msg_type == InstructionType.TRANSFER

        self._frame_seq += 1
        frame = ParsedInstructionFrame(
            frame_seq=self._frame_seq,
            msg_type=msg_type,
            fix_action_code=fix_code,
            account_id=acct_id,
            clearing_house=headers.get("56", "CSD_MAIN").strip(),
            cl_ord_id=cl_ord_id or f"QRY-{self._frame_seq}",
            security_code=headers.get("55", "CASH").strip(),
            currency=headers.get("15", "CNY").strip().upper(),
            account_display_name=headers.get("58", ""),
            account_name_char_span=header_spans.get("58"),
            headers=headers,
            body=body,
            char_start=c_start,
            char_end=c_end,
            byte_start=b_start,
            byte_end=b_end,
            segment_index=self.segment_count,
            is_readonly=is_readonly,
            prev_state=prev_state,
            target_state=target_state,
            from_locked_reserve=from_locked_reserve,
        )
        return FsmStepOutcome(frame=frame, segment_index=self.segment_count)
