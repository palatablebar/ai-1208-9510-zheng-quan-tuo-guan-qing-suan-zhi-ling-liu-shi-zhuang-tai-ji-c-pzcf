"""Incremental UTF-8 decoder with BOM stripping, bad-byte self-healing, and exact offsets."""

from .contracts import (
    ByteRecoveryDiagnostic,
    CharSpanMapping,
    DecodedChunkSlice,
    DecoderConfig,
    DecoderStateSnapshot,
)
from .service import SwiftUtf8Decoder

__all__ = [
    "ByteRecoveryDiagnostic",
    "CharSpanMapping",
    "DecodedChunkSlice",
    "DecoderConfig",
    "DecoderStateSnapshot",
    "SwiftUtf8Decoder",
]
