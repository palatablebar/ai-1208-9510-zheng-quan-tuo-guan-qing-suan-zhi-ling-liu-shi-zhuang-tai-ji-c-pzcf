"""Data contracts for incremental FIX-JSON wire lexing."""

from __future__ import annotations

from dataclasses import dataclass, field
from enum import Enum
from typing import Any


class LexTokenKind(str, Enum):
    """Token categories produced incrementally by PipeJsonLexer."""

    OPEN_TAG = "OPEN_TAG"
    HEADER_FIELD = "HEADER_FIELD"
    BODY_START = "BODY_START"
    JSON_BODY = "JSON_BODY"
    CLOSE_TAG = "CLOSE_TAG"
    LEX_ERROR = "LEX_ERROR"


@dataclass(frozen=True)
class LexerConfig:
    """Safety limits enforcing bounded memory and nesting protection during lexing."""

    max_json_nesting_depth: int = 12
    max_frame_chars: int = 32768
    max_header_fields: int = 48


@dataclass(frozen=True)
class LexToken:
    """Single incremental token preserving exact character and byte source bounds."""

    kind: LexTokenKind
    char_start: int
    char_end: int
    byte_start: int
    byte_end: int
    key: str = ""
    value: str = ""
    attrs: dict[str, str] = field(default_factory=dict)
    parsed_json: dict[str, Any] | None = None
    error_code: str = ""
    detail: str = ""
    raw_snippet: str = ""

    def to_dict(self) -> dict[str, Any]:
        return {
            "kind": self.kind.value,
            "char_start": self.char_start,
            "char_end": self.char_end,
            "byte_start": self.byte_start,
            "byte_end": self.byte_end,
            "key": self.key,
            "value": self.value,
            "attrs": dict(self.attrs),
            "parsed_json": self.parsed_json,
            "error_code": self.error_code,
            "detail": self.detail,
            "raw_snippet": self.raw_snippet,
        }
