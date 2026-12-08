"""Character-by-character incremental lexer state machine for FIX-JSON custody streams."""

from __future__ import annotations

import json
import re
from typing import Any

from custody_settle_fsm.utf8_swift_decoder.contracts import CharSpanMapping, DecodedChunkSlice

from .contracts import LexerConfig, LexToken, LexTokenKind

_ATTR_RE = re.compile(r'([A-Za-z_][A-Za-z0-9_-]*)\s*=\s*(?:"((?:\\.|[^"\\])*)"|([^\s>]+))')
_HEX_CHARS = set("0123456789abcdefABCDEF")


class PipeJsonLexer:
    """Strict single-character incremental lexer invariant to arbitrary byte splitting."""

    def __init__(self, config: LexerConfig | None = None) -> None:
        self._config = config or LexerConfig()
        self._state = "SEEK_OPEN"
        self._out: list[LexToken] = []
        self._frame_chars = 0
        self._frame_char_start = 0
        self._frame_byte_start = 0
        self._last_char_end = 0
        self._last_byte_end = 0
        self._frame_snippet: list[str] = []

        self._tag_buf: list[CharSpanMapping] = []
        self._attr_quote = ""
        self._attr_escape = False

        self._header_count = 0
        self._key_buf: list[CharSpanMapping] = []
        self._val_buf: list[CharSpanMapping] = []
        self._probe_buf: list[CharSpanMapping] = []
        self._probe_origin = "HEADER_KEY"

        self._json_buf: list[CharSpanMapping] = []
        self._json_stack: list[str] = []
        self._json_in_string = False
        self._json_escape = False
        self._json_unicode_rem = 0
        self._json_started = False

        self._close_buf: list[CharSpanMapping] = []
        self._resync_buf: list[CharSpanMapping] = []

    @property
    def state(self) -> str:
        return self._state

    def feed_slice(self, decoded: DecodedChunkSlice) -> list[LexToken]:
        """Feed a decoded character slice and collect all newly completed tokens."""
        out: list[LexToken] = []
        self._out = out
        spans = decoded.spans
        if len(spans) == 1 and self._state == "SEEK_OPEN":
            span = spans[0]
            ch = span.char
            # Per-byte streaming between frames: whitespace/BOM separators skip
            # the full state dispatch entirely; '<' still enters the open-tag probe.
            if ch in (" ", "\t", "\r", "\n", "﻿"):
                self._last_char_end = span.char_index + 1
                self._last_byte_end = span.byte_end
                self._out = []
                return out
        for span in spans:
            self._step(span)
        self._out = []
        return out

    def feed_single_span(self, span: CharSpanMapping) -> list[LexToken]:
        """Advance the lexer by one already-decoded span without slice wrapping."""
        out: list[LexToken] = []
        self._out = out
        self._step(span)
        self._out = []
        return out

    def finish(self) -> list[LexToken]:
        """Finalize stream at EOF and report any truncated or unclosed frame."""
        self._out = []
        if self._state not in ("SEEK_OPEN", "RESYNC_SEEK"):
            snippet = "".join(self._frame_snippet)[:240]
            self._out.append(
                LexToken(
                    kind=LexTokenKind.LEX_ERROR,
                    char_start=self._frame_char_start,
                    char_end=self._last_char_end,
                    byte_start=self._frame_byte_start,
                    byte_end=self._last_byte_end,
                    error_code="TRUNCATED_EOF_FRAME",
                    detail=f"Stream ended while lexer remained in state {self._state}",
                    raw_snippet=snippet,
                )
            )
            self._reset_frame_state("SEEK_OPEN")
        emitted = self._out
        self._out = []
        return emitted

    def _reset_frame_state(self, next_state: str) -> None:
        self._state = next_state
        self._frame_chars = 0
        self._frame_snippet.clear()
        self._tag_buf.clear()
        self._attr_quote = ""
        self._attr_escape = False
        self._header_count = 0
        self._key_buf.clear()
        self._val_buf.clear()
        self._probe_buf.clear()
        self._json_buf.clear()
        self._json_stack.clear()
        self._json_in_string = False
        self._json_escape = False
        self._json_unicode_rem = 0
        self._json_started = False
        self._close_buf.clear()
        self._resync_buf.clear()

    def _begin_new_frame(self, opening_spans: list[CharSpanMapping]) -> None:
        self._reset_frame_state("OPEN_TAG_ATTRS")
        self._frame_char_start = opening_spans[0].char_index
        self._frame_byte_start = opening_spans[0].byte_start
        self._tag_buf.extend(opening_spans)
        for sp in opening_spans:
            self._record_frame_char(sp)

    def _record_frame_char(self, span: CharSpanMapping) -> bool:
        self._frame_chars += 1
        self._last_char_end = span.char_index + 1
        self._last_byte_end = span.byte_end
        # Hot check first: once the snippet cap is reached stop appending so the
        # per-character cost stays a simple counter update.
        if self._frame_chars <= 256:
            self._frame_snippet.append(span.char)
        if self._frame_chars > self._config.max_frame_chars:
            self._emit_error(
                "LEX_FRAME_TOO_LARGE",
                f"Frame exceeded max_frame_chars={self._config.max_frame_chars}",
                span,
                next_state="RESYNC_SEEK",
            )
            return False
        return True

    def _emit_error(
        self,
        error_code: str,
        detail: str,
        span: CharSpanMapping,
        *,
        next_state: str,
    ) -> None:
        snippet = "".join(self._frame_snippet)[:240]
        self._out.append(
            LexToken(
                kind=LexTokenKind.LEX_ERROR,
                char_start=self._frame_char_start,
                char_end=span.char_index + 1,
                byte_start=self._frame_byte_start,
                byte_end=span.byte_end,
                error_code=error_code,
                detail=detail,
                raw_snippet=snippet,
            )
        )
        self._reset_frame_state(next_state)

    def _step(self, span: CharSpanMapping) -> None:
        ch = span.char
        self._last_char_end = span.char_index + 1
        self._last_byte_end = span.byte_end

        if self._state == "SEEK_OPEN":
            if ch in (" ", "\t", "\r", "\n", "\ufeff"):
                return
            if ch == "<":
                self._frame_char_start = span.char_index
                self._frame_byte_start = span.byte_start
                self._frame_chars = 0
                self._frame_snippet.clear()
                self._tag_buf = [span]
                self._record_frame_char(span)
                self._state = "OPEN_TAG_NAME"
            else:
                self._frame_char_start = span.char_index
                self._frame_byte_start = span.byte_start
                self._frame_snippet = [ch]
                self._emit_error(
                    "LEX_MALFORMED_SYNTAX",
                    f"Unexpected character {ch!r} outside frame",
                    span,
                    next_state="RESYNC_SEEK",
                )
            return

        if self._state == "RESYNC_SEEK":
            self._step_resync(span)
            return

        if not self._record_frame_char(span):
            return

        if self._state == "OPEN_TAG_NAME":
            self._step_open_tag_name(span)
        elif self._state == "OPEN_TAG_ATTRS":
            self._step_open_tag_attrs(span)
        elif self._state == "HEADER_KEY":
            self._step_header_key(span)
        elif self._state == "HEADER_VALUE":
            self._step_header_value(span)
        elif self._state == "TAG_PROBE":
            self._step_tag_probe(span)
        elif self._state == "JSON_VALUE":
            self._step_json_value(span)
        elif self._state == "EXPECT_CLOSE_TAG":
            self._step_expect_close_tag(span)

    def _step_resync(self, span: CharSpanMapping) -> None:
        ch = span.char
        if ch == "<":
            self._resync_buf = [span]
            return
        if not self._resync_buf:
            return
        self._resync_buf.append(span)
        prefix = "".join(s.char for s in self._resync_buf)
        if len(prefix) <= 4:
            if not "<MSG".startswith(prefix):
                self._resync_buf.clear()
            return
        if prefix[:4] == "<MSG" and ch in (" ", "\t", "\r", "\n", ">"):
            captured = list(self._resync_buf)
            self._resync_buf.clear()
            self._begin_new_frame(captured[:-1])
            self._step_open_tag_attrs(captured[-1])
        else:
            self._resync_buf.clear()

    def _step_open_tag_name(self, span: CharSpanMapping) -> None:
        self._tag_buf.append(span)
        prefix = "".join(s.char for s in self._tag_buf)
        if len(prefix) <= 4:
            if not "<MSG".startswith(prefix):
                self._emit_error("LEX_MALFORMED_SYNTAX", f"Invalid opening tag {prefix!r}", span, next_state="RESYNC_SEEK")
            return
        if span.char in (" ", "\t", "\r", "\n", ">"):
            self._tag_buf.pop()
            self._state = "OPEN_TAG_ATTRS"
            self._step_open_tag_attrs(span)
        else:
            self._emit_error("LEX_MALFORMED_SYNTAX", f"Malformed opening tag {prefix!r}", span, next_state="RESYNC_SEEK")

    def _step_open_tag_attrs(self, span: CharSpanMapping) -> None:
        ch = span.char
        if self._attr_quote:
            self._tag_buf.append(span)
            if self._attr_escape:
                self._attr_escape = False
            elif ch == "\\":
                self._attr_escape = True
            elif ch == self._attr_quote:
                self._attr_quote = ""
            return

        if ch in ('"', "'"):
            self._attr_quote = ch
            self._tag_buf.append(span)
            return
        if ch == "<":
            self._emit_error(
                "UNCLOSED_FRAME_RESYNC",
                "Encountered new '<' before closing open tag",
                span,
                next_state="SEEK_OPEN",
            )
            self._step(span)
            return
        if ch == ">":
            self._tag_buf.append(span)
            raw_tag = "".join(s.char for s in self._tag_buf)
            attr_str = raw_tag[4:-1].strip()
            attrs: dict[str, str] = {}
            pos = 0
            for match in _ATTR_RE.finditer(attr_str):
                if attr_str[pos : match.start()].strip():
                    self._emit_error(
                        "LEX_MALFORMED_SYNTAX",
                        f"Invalid attribute syntax in {raw_tag!r}",
                        span,
                        next_state="RESYNC_SEEK",
                    )
                    return
                key = match.group(1)
                val = match.group(2) if match.group(2) is not None else match.group(3)
                attrs[key] = val.replace('\\"', '"').replace("\\\\", "\\")
                pos = match.end()
            if attr_str[pos:].strip():
                self._emit_error(
                    "LEX_MALFORMED_SYNTAX",
                    f"Trailing junk in open tag {raw_tag!r}",
                    span,
                    next_state="RESYNC_SEEK",
                )
                return
            self._out.append(
                LexToken(
                    kind=LexTokenKind.OPEN_TAG,
                    char_start=self._tag_buf[0].char_index,
                    char_end=span.char_index + 1,
                    byte_start=self._tag_buf[0].byte_start,
                    byte_end=span.byte_end,
                    attrs=attrs,
                    raw_snippet=raw_tag,
                )
            )
            self._tag_buf.clear()
            self._state = "HEADER_KEY"
            return
        self._tag_buf.append(span)

    def _flush_header_field(self) -> bool:
        if not self._key_buf:
            return True
        self._header_count += 1
        if self._header_count > self._config.max_header_fields:
            last = self._val_buf[-1] if self._val_buf else self._key_buf[-1]
            self._emit_error(
                "LEX_MALFORMED_SYNTAX",
                f"Header field count exceeded {self._config.max_header_fields}",
                last,
                next_state="RESYNC_SEEK",
            )
            return False
        key_text = "".join(s.char for s in self._key_buf).strip()
        val_text = "".join(s.char for s in self._val_buf)
        first = self._key_buf[0]
        last = self._val_buf[-1] if self._val_buf else self._key_buf[-1]
        self._out.append(
            LexToken(
                kind=LexTokenKind.HEADER_FIELD,
                char_start=first.char_index,
                char_end=last.char_index + 1,
                byte_start=first.byte_start,
                byte_end=last.byte_end,
                key=key_text,
                value=val_text,
            )
        )
        self._key_buf.clear()
        self._val_buf.clear()
        return True

    def _step_header_key(self, span: CharSpanMapping) -> None:
        ch = span.char
        if not self._key_buf and ch in (" ", "\t", "\r", "\n"):
            return
        if ch == "<":
            self._probe_origin = "HEADER_KEY"
            self._probe_buf = [span]
            self._state = "TAG_PROBE"
            return
        if ch == "|":
            if self._key_buf:
                self._emit_error("LEX_MALFORMED_SYNTAX", "Header field missing '=' delimiter", span, next_state="RESYNC_SEEK")
            return
        if ch == "=":
            key_text = "".join(s.char for s in self._key_buf).strip()
            if not key_text:
                self._emit_error("LEX_MALFORMED_SYNTAX", "Empty header key before '='", span, next_state="RESYNC_SEEK")
                return
            if key_text == "BODY":
                self._out.append(
                    LexToken(
                        kind=LexTokenKind.BODY_START,
                        char_start=self._key_buf[0].char_index,
                        char_end=span.char_index + 1,
                        byte_start=self._key_buf[0].byte_start,
                        byte_end=span.byte_end,
                        key="BODY",
                    )
                )
                self._key_buf.clear()
                self._json_buf.clear()
                self._json_stack.clear()
                self._json_in_string = False
                self._json_escape = False
                self._json_unicode_rem = 0
                self._json_started = False
                self._state = "JSON_VALUE"
            else:
                self._val_buf.clear()
                self._state = "HEADER_VALUE"
            return
        self._key_buf.append(span)

    def _step_header_value(self, span: CharSpanMapping) -> None:
        ch = span.char
        if ch == "|":
            if self._flush_header_field():
                self._state = "HEADER_KEY"
            return
        if ch == "<":
            self._probe_origin = "HEADER_VALUE"
            self._probe_buf = [span]
            self._state = "TAG_PROBE"
            return
        self._val_buf.append(span)

    def _step_tag_probe(self, span: CharSpanMapping) -> None:
        self._probe_buf.append(span)
        text = "".join(s.char for s in self._probe_buf)
        if text == "</MSG>":
            captured = list(self._probe_buf)
            self._probe_buf.clear()
            if self._probe_origin == "HEADER_VALUE":
                if not self._flush_header_field():
                    return
            elif self._key_buf:
                self._emit_error("LEX_MALFORMED_SYNTAX", "Dangling header key before </MSG>", span, next_state="SEEK_OPEN")
                return
            self._out.append(
                LexToken(
                    kind=LexTokenKind.CLOSE_TAG,
                    char_start=captured[0].char_index,
                    char_end=captured[-1].char_index + 1,
                    byte_start=captured[0].byte_start,
                    byte_end=captured[-1].byte_end,
                    raw_snippet="</MSG>",
                )
            )
            self._reset_frame_state("SEEK_OPEN")
            return

        if len(text) == 5 and text[:4] == "<MSG" and text[4] in (" ", "\t", "\r", "\n", ">"):
            captured = list(self._probe_buf)
            self._emit_error(
                "UNCLOSED_FRAME_RESYNC",
                "Encountered new <MSG> before previous frame closed",
                captured[0],
                next_state="SEEK_OPEN",
            )
            self._begin_new_frame(captured[:-1])
            self._step_open_tag_attrs(captured[-1])
            return

        if "</MSG>".startswith(text) or "<MSG".startswith(text) or (len(text) == 4 and text == "<MSG"):
            return

        # Not a frame delimiter; restore buffered characters back into header value
        restored = list(self._probe_buf)
        self._probe_buf.clear()
        if self._probe_origin == "HEADER_VALUE":
            self._state = "HEADER_VALUE"
            for idx, sp in enumerate(restored):
                if idx > 0 and sp.char == "<":
                    self._probe_origin = "HEADER_VALUE"
                    self._probe_buf = [sp]
                    self._state = "TAG_PROBE"
                    for rem in restored[idx + 1 :]:
                        self._step_tag_probe(rem)
                    return
                if sp.char == "|":
                    if not self._flush_header_field():
                        return
                    self._state = "HEADER_KEY"
                else:
                    self._val_buf.append(sp)
        else:
            self._emit_error("LEX_MALFORMED_SYNTAX", f"Unexpected tag sequence {text!r}", span, next_state="RESYNC_SEEK")

    def _step_json_value(self, span: CharSpanMapping) -> None:
        ch = span.char
        if not self._json_started:
            if ch in (" ", "\t", "\r", "\n"):
                return
            if ch != "{":
                self._emit_error("LEX_MALFORMED_SYNTAX", f"BODY payload must start with '{{', got {ch!r}", span, next_state="RESYNC_SEEK")
                return
            self._json_started = True
            self._json_buf = [span]
            self._json_stack = ["}"]
            return

        if self._json_in_string:
            self._json_buf.append(span)
            if self._json_unicode_rem > 0:
                if ch not in _HEX_CHARS:
                    self._emit_error("LEX_MALFORMED_SYNTAX", "Invalid \\uXXXX hex escape in JSON string", span, next_state="RESYNC_SEEK")
                    return
                self._json_unicode_rem -= 1
                return
            if self._json_escape:
                self._json_escape = False
                if ch == "u":
                    self._json_unicode_rem = 4
                elif ch not in ('"', "\\", "/", "b", "f", "n", "r", "t"):
                    self._emit_error("LEX_MALFORMED_SYNTAX", f"Illegal escape \\{ch} in JSON string", span, next_state="RESYNC_SEEK")
                return
            if ch == "\\":
                self._json_escape = True
                return
            if ch == '"':
                self._json_in_string = False
                return
            if ord(ch) < 0x20:
                self._emit_error("LEX_MALFORMED_SYNTAX", "Unescaped control char inside JSON string", span, next_state="RESYNC_SEEK")
            return

        if ch == "<":
            self._emit_error(
                "UNCLOSED_FRAME_RESYNC",
                "Encountered '<' inside unclosed JSON payload",
                span,
                next_state="RESYNC_SEEK",
            )
            self._step_resync(span)
            return

        self._json_buf.append(span)
        if ch == '"':
            self._json_in_string = True
        elif ch in ("{", "["):
            expected_close = "}" if ch == "{" else "]"
            self._json_stack.append(expected_close)
            if len(self._json_stack) > self._config.max_json_nesting_depth:
                self._emit_error(
                    "LEX_NESTING_OVERFLOW",
                    f"JSON nesting exceeded limit {self._config.max_json_nesting_depth}",
                    span,
                    next_state="RESYNC_SEEK",
                )
        elif ch in ("}", "]"):
            if not self._json_stack or self._json_stack[-1] != ch:
                self._emit_error("LEX_MALFORMED_SYNTAX", f"Mismatched JSON bracket {ch!r}", span, next_state="RESYNC_SEEK")
                return
            self._json_stack.pop()
            if not self._json_stack:
                raw_json = "".join(s.char for s in self._json_buf)
                try:
                    parsed: Any = json.loads(raw_json, parse_float=str)
                except json.JSONDecodeError as exc:
                    self._emit_error("LEX_MALFORMED_SYNTAX", f"Invalid JSON payload: {exc.msg}", span, next_state="RESYNC_SEEK")
                    return
                if not isinstance(parsed, dict):
                    self._emit_error("LEX_MALFORMED_SYNTAX", "JSON BODY root must be an object", span, next_state="RESYNC_SEEK")
                    return
                self._out.append(
                    LexToken(
                        kind=LexTokenKind.JSON_BODY,
                        char_start=self._json_buf[0].char_index,
                        char_end=span.char_index + 1,
                        byte_start=self._json_buf[0].byte_start,
                        byte_end=span.byte_end,
                        value=raw_json,
                        parsed_json=parsed,
                    )
                )
                self._json_buf.clear()
                self._close_buf.clear()
                self._state = "EXPECT_CLOSE_TAG"

    def _step_expect_close_tag(self, span: CharSpanMapping) -> None:
        ch = span.char
        if not self._close_buf and ch in (" ", "\t", "\r", "\n"):
            return
        self._close_buf.append(span)
        text = "".join(s.char for s in self._close_buf)
        if text == "</MSG>":
            self._out.append(
                LexToken(
                    kind=LexTokenKind.CLOSE_TAG,
                    char_start=self._close_buf[0].char_index,
                    char_end=span.char_index + 1,
                    byte_start=self._close_buf[0].byte_start,
                    byte_end=span.byte_end,
                    raw_snippet="</MSG>",
                )
            )
            self._reset_frame_state("SEEK_OPEN")
            return
        if len(text) == 5 and text[:4] == "<MSG" and text[4] in (" ", "\t", "\r", "\n", ">"):
            captured = list(self._close_buf)
            self._emit_error(
                "UNCLOSED_FRAME_RESYNC",
                "Missing </MSG> before subsequent <MSG>",
                captured[0],
                next_state="SEEK_OPEN",
            )
            self._begin_new_frame(captured[:-1])
            self._step_open_tag_attrs(captured[-1])
            return
        if "</MSG>".startswith(text) or "<MSG".startswith(text) or text == "<MSG":
            return
        self._emit_error("LEX_MALFORMED_SYNTAX", f"Expected </MSG>, got {text!r}", span, next_state="RESYNC_SEEK")
