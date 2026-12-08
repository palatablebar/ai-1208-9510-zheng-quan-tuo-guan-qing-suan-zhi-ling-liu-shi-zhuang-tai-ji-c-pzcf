"""Contracts for incremental UTF-8 SWIFT/custody stream decoding and offset mapping."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any


@dataclass(frozen=True)
class DecoderConfig:
    """Configuration for incremental UTF-8 decoding and byte-level self-healing."""

    strip_bom: bool = True
    enable_gb18030_fallback: bool = True
    replacement_char: str = "\ufffd"
    max_span_history: int = 16384


@dataclass(frozen=True)
class CharSpanMapping:
    """Exact correspondence between one decoded Unicode code point and source byte range."""

    char_index: int
    char: str
    byte_start: int
    byte_end: int

    def to_dict(self) -> dict[str, Any]:
        return {
            "char_index": self.char_index,
            "char": self.char,
            "byte_start": self.byte_start,
            "byte_end": self.byte_end,
        }


@dataclass(frozen=True)
class ByteRecoveryDiagnostic:
    """Diagnostic record emitted when malformed UTF-8 bytes are self-healed."""

    code: str
    strategy: str
    raw_hex: str
    recovered_text: str
    byte_start: int
    byte_end: int
    char_index: int

    def to_dict(self) -> dict[str, Any]:
        return {
            "code": self.code,
            "strategy": self.strategy,
            "raw_hex": self.raw_hex,
            "recovered_text": self.recovered_text,
            "byte_start": self.byte_start,
            "byte_end": self.byte_end,
            "char_index": self.char_index,
        }


@dataclass(frozen=True)
class DecodedChunkSlice:
    """Incremental output produced from feeding one raw byte chunk."""

    text: str
    char_start: int
    char_end: int
    spans: tuple[CharSpanMapping, ...]
    diagnostics: tuple[ByteRecoveryDiagnostic, ...] = field(default_factory=tuple)
    bom_stripped: bool = False

    def byte_bounds(self) -> tuple[int, int]:
        if not self.spans:
            return (0, 0)
        return (self.spans[0].byte_start, self.spans[-1].byte_end)


@dataclass(frozen=True)
class DecoderStateSnapshot:
    """Observable decoder counters for checkpoints and diagnostics."""

    bytes_received: int
    chars_emitted: int
    pending_bytes: int
    bom_stripped_count: int
    recoveries_count: int
    finalized: bool

    def to_dict(self) -> dict[str, Any]:
        return {
            "bytes_received": self.bytes_received,
            "chars_emitted": self.chars_emitted,
            "pending_bytes": self.pending_bytes,
            "bom_stripped_count": self.bom_stripped_count,
            "recoveries_count": self.recoveries_count,
            "finalized": self.finalized,
        }
