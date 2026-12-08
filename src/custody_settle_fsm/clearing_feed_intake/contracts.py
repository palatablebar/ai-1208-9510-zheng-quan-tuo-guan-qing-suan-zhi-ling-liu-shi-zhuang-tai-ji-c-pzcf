"""Contracts and error types for bounded streaming clearing intake sessions."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any


class SessionIsolationError(RuntimeError):
    """Raised on session lookup, lifecycle, or capacity isolation violations."""

    def __init__(self, reason_code: str, message: str) -> None:
        super().__init__(message)
        self.reason_code = reason_code
        self.message = message


class IntakeBackpressureError(SessionIsolationError):
    """Raised when an incoming byte chunk exceeds a session's bounded buffer limit."""

    def __init__(self, session_id: str, queued_bytes: int, incoming_bytes: int, limit_bytes: int) -> None:
        self.session_id = session_id
        self.queued_bytes = queued_bytes
        self.incoming_bytes = incoming_bytes
        self.limit_bytes = limit_bytes
        super().__init__(
            "BUFFER_BACKPRESSURE",
            f"Session {session_id} buffer limit exceeded: {queued_bytes}+{incoming_bytes} > {limit_bytes}",
        )


@dataclass(frozen=True)
class IntakeConfig:
    """Bounded memory and session isolation parameters for feed intake."""

    max_session_buffer_bytes: int = 65536
    high_water_ratio: float = 0.8
    max_active_sessions: int = 256
    compact_threshold_bytes: int = 8192

    def high_water_bytes(self) -> int:
        return max(1, int(self.max_session_buffer_bytes * self.high_water_ratio))


@dataclass(frozen=True)
class SessionEnvelope:
    """Observable metadata for an isolated custody clearing stream session."""

    session_id: str
    account_id: str
    bound_rule_version: int
    status: str
    buffered_bytes: int
    total_bytes_in: int
    total_bytes_drained: int
    backpressure_active: bool
    stale_version: bool
    bound_rule_generation: int = 1

    def to_dict(self) -> dict[str, Any]:
        return {
            "session_id": self.session_id,
            "account_id": self.account_id,
            "bound_rule_version": self.bound_rule_version,
            "bound_rule_generation": self.bound_rule_generation,
            "status": self.status,
            "buffered_bytes": self.buffered_bytes,
            "total_bytes_in": self.total_bytes_in,
            "total_bytes_drained": self.total_bytes_drained,
            "backpressure_active": self.backpressure_active,
            "stale_version": self.stale_version,
        }


@dataclass(frozen=True)
class IntakeDrainChunk:
    """Contiguous chunk drained from a session's bounded intake buffer."""

    session_id: str
    account_id: str
    bound_rule_version: int
    data: bytes
    stream_byte_offset: int
    stale_version: bool
    bound_rule_generation: int = 1
