"""Contracts for early-emit vs buffered-validation transfer arbitration."""

from __future__ import annotations

from dataclasses import dataclass
from decimal import Decimal
from enum import Enum
from typing import Any

from custody_settle_fsm.custody_sqlite_wal.contracts import NetSettlementVoucher, QuarantineRecord
from custody_settle_fsm.headroom_limit_guard.contracts import AccountHeadroomSummary
from custody_settle_fsm.settlement_flow_fsm.contracts import ParsedInstructionFrame


class DispatchLane(str, Enum):
    """Execution lane assigned to a parsed custody clearing frame."""

    EARLY_EMIT = "EARLY_EMIT"
    BUFFERED_STAGED = "BUFFERED_STAGED"
    BUFFERED_COMMIT = "BUFFERED_COMMIT"
    QUARANTINED = "QUARANTINED"
    STALE_BLOCKED = "STALE_BLOCKED"


@dataclass(frozen=True)
class BufferPolicyConfig:
    """Bounded staging limits and large-transfer buffering controls."""

    max_pending_frames_per_session: int = 64
    stage_threshold_amount: Decimal | None = None


@dataclass(frozen=True)
class BufferedTransferEntry:
    """An uncommitted monetary frame held pending full validation and atomic commit."""

    session_id: str
    bound_rule_version: int
    frame: ParsedInstructionFrame
    bound_rule_generation: int = 1


@dataclass(frozen=True)
class ClearingDispatchEvent:
    """Unified output emitted by the transfer arbitration policy for each instruction."""

    lane: DispatchLane
    session_id: str
    account_id: str
    cl_ord_id: str
    msg_type: str
    rule_version: int
    accepted: bool
    reason_code: str
    detail: str
    voucher: NetSettlementVoucher | None = None
    headroom_snapshot: AccountHeadroomSummary | None = None
    quarantine: QuarantineRecord | None = None
    replayed: bool = False
    should_confirm_fsm: bool = False
    rule_generation: int = 1

    def to_dict(self) -> dict[str, Any]:
        return {
            "lane": self.lane.value,
            "session_id": self.session_id,
            "account_id": self.account_id,
            "cl_ord_id": self.cl_ord_id,
            "msg_type": self.msg_type,
            "rule_version": self.rule_version,
            "rule_generation": self.rule_generation,
            "accepted": self.accepted,
            "reason_code": self.reason_code,
            "detail": self.detail,
            "voucher": self.voucher.to_dict() if self.voucher else None,
            "headroom_snapshot": self.headroom_snapshot.to_dict() if self.headroom_snapshot else None,
            "quarantine": self.quarantine.to_dict() if self.quarantine else None,
            "replayed": self.replayed,
        }
