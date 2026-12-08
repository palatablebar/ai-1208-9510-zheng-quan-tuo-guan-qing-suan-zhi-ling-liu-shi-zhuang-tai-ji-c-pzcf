"""Byte-accurate incremental UTF-8 decoder with BOM stripping and legacy GB18030 recovery."""

from __future__ import annotations

from collections import deque

from .contracts import (
    ByteRecoveryDiagnostic,
    CharSpanMapping,
    DecodedChunkSlice,
    DecoderConfig,
    DecoderStateSnapshot,
)

_UTF8_BOM = b"\xef\xbb\xbf"

_EMPTY_SLICE: "DecodedChunkSlice | None" = None


def _empty_slice() -> "DecodedChunkSlice":
    global _EMPTY_SLICE
    if _EMPTY_SLICE is None:
        _EMPTY_SLICE = DecodedChunkSlice(
            text="",
            char_start=0,
            char_end=0,
            spans=(),
            diagnostics=(),
            bom_stripped=False,
        )
    return _EMPTY_SLICE


def _expected_utf8_len(lead: int) -> int:
    if lead < 0x80:
        return 1
    if 0xC2 <= lead <= 0xDF:
        return 2
    if 0xE0 <= lead <= 0xEF:
        return 3
    if 0xF0 <= lead <= 0xF4:
        return 4
    return 0


def _valid_continuation_at(seq: bytes | bytearray, index: int, byte_val: int) -> bool:
    if index == 1:
        lead = seq[0]
        if lead == 0xE0:
            return 0xA0 <= byte_val <= 0xBF
        if lead == 0xED:
            return 0x80 <= byte_val <= 0x9F
        if lead == 0xF0:
            return 0x90 <= byte_val <= 0xBF
        if lead == 0xF4:
            return 0x80 <= byte_val <= 0x8F
    return 0x80 <= byte_val <= 0xBF


class SwiftUtf8Decoder:
    """Chunk-invariant UTF-8 state machine preserving exact byte and character spans."""

    def __init__(self, config: DecoderConfig | None = None) -> None:
        self._config = config or DecoderConfig()
        self._bom_probe = bytearray()
        self._bom_resolved = not self._config.strip_bom
        self._pending = bytearray()
        self._pending_start_byte = 0
        self._bytes_received = 0
        self._chars_emitted = 0
        self._bom_stripped_count = 0
        self._recoveries_count = 0
        self._finalized = False
        self._recent_spans: deque[CharSpanMapping] = deque(maxlen=self._config.max_span_history)

    def snapshot(self) -> DecoderStateSnapshot:
        return DecoderStateSnapshot(
            bytes_received=self._bytes_received,
            chars_emitted=self._chars_emitted,
            pending_bytes=len(self._pending) + len(self._bom_probe),
            bom_stripped_count=self._bom_stripped_count,
            recoveries_count=self._recoveries_count,
            finalized=self._finalized,
        )

    def has_pending_multibyte(self) -> bool:
        """True while an incomplete UTF-8 lead sequence or BOM probe is buffered."""
        return bool(self._pending) or not self._bom_resolved

    def emit_ascii_span(self, byte_val: int) -> CharSpanMapping | None:
        """Decode one guaranteed-ASCII byte directly, bypassing slice allocation.

        Caller must first check has_pending_multibyte() is False and byte_val < 0x80.
        Mirrors the bookkeeping of the generic feed() fast path exactly.
        """
        if self._finalized or byte_val >= 0x80 or self._pending or not self._bom_resolved:
            return None
        byte_start = self._bytes_received
        self._bytes_received += 1
        mapping = CharSpanMapping(
            char_index=self._chars_emitted,
            char=chr(byte_val),
            byte_start=byte_start,
            byte_end=byte_start + 1,
        )
        self._chars_emitted += 1
        self._recent_spans.append(mapping)
        return mapping

    def lookup_byte_span(self, char_start: int, char_end: int) -> tuple[int, int] | None:
        """Resolve exact original byte bounds [byte_start, byte_end) for a decoded char range."""
        if char_end <= char_start or not self._recent_spans:
            return None
        first_idx = self._recent_spans[0].char_index
        last_idx = self._recent_spans[-1].char_index
        if char_start < first_idx or (char_end - 1) > last_idx:
            return None
        start_map = self._recent_spans[char_start - first_idx]
        end_map = self._recent_spans[char_end - 1 - first_idx]
        return (start_map.byte_start, end_map.byte_end)

    def feed(self, chunk: bytes | bytearray | memoryview) -> DecodedChunkSlice:
        """Feed an arbitrary byte chunk and return deterministically decoded slice."""
        if self._finalized:
            raise RuntimeError("SwiftUtf8Decoder has already been finalized")
        raw = bytes(chunk)
        if not raw:
            return _empty_slice()
        # Hottest streaming case: BOM resolved, no pending multibyte sequence,
        # single ASCII byte. Skip all probe/list setup and return directly.
        if (
            self._bom_resolved
            and not self._pending
            and len(raw) == 1
            and raw[0] < 0x80
        ):
            byte_start = self._bytes_received
            self._bytes_received += 1
            ch = chr(raw[0])
            mapping = CharSpanMapping(
                char_index=self._chars_emitted,
                char=ch,
                byte_start=byte_start,
                byte_end=byte_start + 1,
            )
            self._chars_emitted += 1
            self._recent_spans.append(mapping)
            return DecodedChunkSlice(
                text=ch,
                char_start=mapping.char_index,
                char_end=mapping.char_index + 1,
                spans=(mapping,),
                diagnostics=(),
                bom_stripped=False,
            )
        slice_char_start = self._chars_emitted
        chars: list[str] = []
        spans: list[CharSpanMapping] = []
        diagnostics: list[ByteRecoveryDiagnostic] = []
        bom_stripped_here = False

        offset = 0
        if not self._bom_resolved:
            while offset < len(raw) and len(self._bom_probe) < 3:
                b = raw[offset]
                self._bom_probe.append(b)
                self._bytes_received += 1
                offset += 1
                if self._bom_probe != _UTF8_BOM[: len(self._bom_probe)]:
                    self._bom_resolved = True
                    probe_bytes = bytes(self._bom_probe)
                    self._bom_probe.clear()
                    self._process_stream_bytes(probe_bytes, 0, chars, spans, diagnostics, final=False)
                    break
            if not self._bom_resolved and len(self._bom_probe) == 3:
                self._bom_resolved = True
                self._bom_probe.clear()
                self._bom_stripped_count += 1
                bom_stripped_here = True

        if offset < len(raw):
            stream_start_byte = self._bytes_received
            rem = raw[offset:]
            self._bytes_received += len(rem)
            # Hot fast path: a single ASCII byte with no pending multibyte
            # sequence and BOM already resolved needs no generic scan at all.
            # This is the dominant case for byte-by-byte FIX-JSON streaming.
            if (
                len(rem) == 1
                and not self._pending
                and rem[0] < 0x80
            ):
                self._emit_char(chr(rem[0]), stream_start_byte, stream_start_byte + 1, chars, spans)
            else:
                self._process_stream_bytes(rem, stream_start_byte, chars, spans, diagnostics, final=False)

        return DecodedChunkSlice(
            text="".join(chars),
            char_start=slice_char_start,
            char_end=self._chars_emitted,
            spans=tuple(spans),
            diagnostics=tuple(diagnostics),
            bom_stripped=bom_stripped_here,
        )

    def finish(self) -> DecodedChunkSlice:
        """Flush any trailing incomplete UTF-8 or BOM probe bytes at EOF."""
        if self._finalized:
            return DecodedChunkSlice(
                text="",
                char_start=self._chars_emitted,
                char_end=self._chars_emitted,
                spans=(),
                diagnostics=(),
                bom_stripped=False,
            )
        self._finalized = True
        slice_char_start = self._chars_emitted
        chars: list[str] = []
        spans: list[CharSpanMapping] = []
        diagnostics: list[ByteRecoveryDiagnostic] = []

        if not self._bom_resolved and self._bom_probe:
            self._bom_resolved = True
            probe_bytes = bytes(self._bom_probe)
            self._bom_probe.clear()
            self._process_stream_bytes(probe_bytes, 0, chars, spans, diagnostics, final=True)
        elif self._pending:
            self._process_stream_bytes(b"", self._bytes_received, chars, spans, diagnostics, final=True)

        return DecodedChunkSlice(
            text="".join(chars),
            char_start=slice_char_start,
            char_end=self._chars_emitted,
            spans=tuple(spans),
            diagnostics=tuple(diagnostics),
            bom_stripped=False,
        )

    def _emit_char(
        self,
        ch: str,
        byte_start: int,
        byte_end: int,
        chars: list[str],
        spans: list[CharSpanMapping],
    ) -> None:
        mapping = CharSpanMapping(
            char_index=self._chars_emitted,
            char=ch,
            byte_start=byte_start,
            byte_end=byte_end,
        )
        self._chars_emitted += 1
        self._recent_spans.append(mapping)
        chars.append(ch)
        spans.append(mapping)

    def _try_gb18030_pair(self, b0: int, b1: int) -> str | None:
        if not self._config.enable_gb18030_fallback:
            return None
        if not (0xA1 <= b0 <= 0xFE and 0xA1 <= b1 <= 0xFE):
            return None
        try:
            decoded = bytes((b0, b1)).decode("gb18030", errors="strict")
        except UnicodeDecodeError:
            return None
        return decoded if len(decoded) == 1 else None

    def _process_stream_bytes(
        self,
        incoming: bytes,
        incoming_start_byte: int,
        chars: list[str],
        spans: list[CharSpanMapping],
        diagnostics: list[ByteRecoveryDiagnostic],
        *,
        final: bool,
    ) -> None:
        if not self._pending:
            buf = bytearray(incoming)
            base_byte = incoming_start_byte
        else:
            buf = bytearray(self._pending)
            buf.extend(incoming)
            base_byte = self._pending_start_byte
            self._pending.clear()

        pos = 0
        total = len(buf)
        while pos < total:
            b0 = buf[pos]
            if b0 < 0x80:
                self._emit_char(chr(b0), base_byte + pos, base_byte + pos + 1, chars, spans)
                pos += 1
                continue

            expected = _expected_utf8_len(b0)
            if expected > 1:
                valid_prefix = True
                avail = total - pos
                check_len = min(expected, avail)
                for k in range(1, check_len):
                    if not _valid_continuation_at(buf[pos : pos + k + 1], k, buf[pos + k]):
                        valid_prefix = False
                        break
                if valid_prefix and avail < expected and not final:
                    self._pending = bytearray(buf[pos:])
                    self._pending_start_byte = base_byte + pos
                    return
                if valid_prefix and avail >= expected:
                    seq = bytes(buf[pos : pos + expected])
                    ch = seq.decode("utf-8")
                    if ch == "\ufeff" and self._config.strip_bom and self._chars_emitted == 0:
                        self._bom_stripped_count += 1
                    else:
                        self._emit_char(ch, base_byte + pos, base_byte + pos + expected, chars, spans)
                    pos += expected
                    continue

            # Invalid UTF-8 lead or broken continuation: attempt deterministic 2-byte GB18030 recovery
            if self._config.enable_gb18030_fallback and 0xA1 <= b0 <= 0xFE:
                if pos + 1 >= total and not final:
                    self._pending = bytearray(buf[pos:])
                    self._pending_start_byte = base_byte + pos
                    return
                if pos + 1 < total:
                    gb_char = self._try_gb18030_pair(b0, buf[pos + 1])
                    if gb_char is not None:
                        b_start = base_byte + pos
                        b_end = base_byte + pos + 2
                        diag = ByteRecoveryDiagnostic(
                            code="UTF8_BAD_BYTE_RECOVERED",
                            strategy="gb18030",
                            raw_hex=bytes((b0, buf[pos + 1])).hex(),
                            recovered_text=gb_char,
                            byte_start=b_start,
                            byte_end=b_end,
                            char_index=self._chars_emitted,
                        )
                        diagnostics.append(diag)
                        self._recoveries_count += 1
                        self._emit_char(gb_char, b_start, b_end, chars, spans)
                        pos += 2
                        continue

            b_start = base_byte + pos
            b_end = base_byte + pos + 1
            diag = ByteRecoveryDiagnostic(
                code="UTF8_BAD_BYTE_RECOVERED",
                strategy="replacement",
                raw_hex=f"{b0:02x}",
                recovered_text=self._config.replacement_char,
                byte_start=b_start,
                byte_end=b_end,
                char_index=self._chars_emitted,
            )
            diagnostics.append(diag)
            self._recoveries_count += 1
            self._emit_char(self._config.replacement_char, b_start, b_end, chars, spans)
            pos += 1
