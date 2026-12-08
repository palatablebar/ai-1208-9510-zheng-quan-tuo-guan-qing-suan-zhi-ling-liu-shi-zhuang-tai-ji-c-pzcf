"""Contracts for settlement instruction framing and lifecycle transitions."""

from __future__ import annotations

from dataclasses import dataclass, field
from enum import Enum
from typing import Any


class InstructionType(str, Enum):
    """Supported custody clearing wire instruction types."""

    BATCH_HEADER = "BATCH_HEADER"
    BALANCE_QUERY = "BALANCE_QUERY"
    POSITION_INQUIRY = "POSITION_INQUIRY"
    STATUS_PING = "STATUS_PING"
    PRECHECK = "PRECHECK"
    LOCK = "LOCK"
    TRANSFER = "TRANSFER"
    RELEASE = "RELEASE"
    REVERSAL = "REVERSAL"


class LifecycleState(str, Enum):
    """Explicit lifecycle states for a custody settlement order."""

    IDLE = "IDLE"
    PRECHECKED = "PRECHECKED"
    LOCKED = "LOCKED"
    SETTLED = "SETTLED"
    RELEASED = "RELEASED"
    REVERSED = "REVERSED"


@dataclass(frozen=True)
class ParsedInstructionFrame:
    """Complete parsed instruction frame with original span anchors and transition target."""

    frame_seq: int
    msg_type: InstructionType
    fix_action_code: str
    account_id: str
    clearing_house: str
    cl_ord_id: str
    security_code: str
    currency: str
    account_display_name: str
    account_name_char_span: tuple[int, int] | None
    headers: dict[str, str]
    body: dict[str, Any]
    char_start: int
    char_end: int
    byte_start: int
    byte_end: int
    segment_index: int
    is_readonly: bool
    prev_state: LifecycleState
    target_state: LifecycleState
    from_locked_reserve: bool = False

    def to_dict(self) -> dict[str, Any]:
        return {
            "frame_seq": self.frame_seq,
            "msg_type": self.msg_type.value,
            "fix_action_code": self.fix_action_code,
            "account_id": self.account_id,
            "clearing_house": self.clearing_house,
            "cl_ord_id": self.cl_ord_id,
            "security_code": self.security_code,
            "currency": self.currency,
            "account_display_name": self.account_display_name,
            "account_name_char_span": list(self.account_name_char_span) if self.account_name_char_span else None,
            "headers": dict(self.headers),
            "body": dict(self.body),
            "char_start": self.char_start,
            "char_end": self.char_end,
            "byte_start": self.byte_start,
            "byte_end": self.byte_end,
            "segment_index": self.segment_index,
            "is_readonly": self.is_readonly,
            "prev_state": self.prev_state.value,
            "target_state": self.target_state.value,
            "from_locked_reserve": self.from_locked_reserve,
        }


@dataclass(frozen=True)
class FsmFaultEvent:
    """Protocol or state-transition violation intercepted by the settlement FSM."""

    reason_code: str
    detail: str
    account_id: str
    cl_ord_id: str
    raw_snippet: str
    byte_start: int
    byte_end: int
    char_start: int
    char_end: int
    metadata: dict[str, Any] = field(default_factory=dict)

    def to_dict(self) -> dict[str, Any]:
        return {
            "reason_code": self.reason_code,
            "detail": self.detail,
            "account_id": self.account_id,
            "cl_ord_id": self.cl_ord_id,
            "raw_snippet": self.raw_snippet,
            "byte_start": self.byte_start,
            "byte_end": self.byte_end,
            "char_start": self.char_start,
            "char_end": self.char_end,
            "metadata": dict(self.metadata),
        }


@dataclass(frozen=True)
class FsmStepOutcome:
    """Result emitted when consuming one incremental lexeme token."""

    frame: ParsedInstructionFrame | None = None
    fault: FsmFaultEvent | None = None
    skipped_batch_header: bool = False
    segment_index: int = 1
