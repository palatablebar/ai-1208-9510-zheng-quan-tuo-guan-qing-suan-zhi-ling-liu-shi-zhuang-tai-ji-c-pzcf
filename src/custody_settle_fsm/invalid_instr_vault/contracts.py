"""Contracts for invalid instruction quarantine storage and stream resynchronization."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any


@dataclass(frozen=True)
class VaultConfig:
    """Memory bounds for per-session quarantine ring buffers."""

    max_memory_records_per_session: int = 256
    frame_sync_marker: bytes = b"<MSG"


@dataclass(frozen=True)
class ResyncDirective:
    """Guidance emitted when malformed wire bytes require advancing to the next marker."""

    should_resync: bool
    marker: str
    discarded_byte_start: int
    discarded_byte_end: int
    reason_code: str

    def to_dict(self) -> dict[str, Any]:
        return {
            "should_resync": self.should_resync,
            "marker": self.marker,
            "discarded_byte_start": self.discarded_byte_start,
            "discarded_byte_end": self.discarded_byte_end,
            "reason_code": self.reason_code,
        }


@dataclass(frozen=True)
class VaultSummary:
    """Per-session aggregate counters for quarantined instruction frames."""

    session_id: str
    total_quarantined: int
    counts_by_reason: dict[str, int] = field(default_factory=dict)
    latest_record_id: str = ""

    def to_dict(self) -> dict[str, Any]:
        return {
            "session_id": self.session_id,
            "total_quarantined": self.total_quarantined,
            "counts_by_reason": dict(self.counts_by_reason),
            "latest_record_id": self.latest_record_id,
        }
