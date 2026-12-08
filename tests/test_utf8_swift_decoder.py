"""Unit tests for cross-chunk UTF-8 decoding, BOM stripping, bad-byte recovery, and offsets."""

from __future__ import annotations

import unittest

from custody_settle_fsm.utf8_swift_decoder.contracts import DecoderConfig
from custody_settle_fsm.utf8_swift_decoder.service import SwiftUtf8Decoder


class TestUtf8SwiftDecoder(unittest.TestCase):
    """Verify byte-accurate UTF-8 stitching, BOM removal, and legacy encoding recovery."""

    def test_single_byte_split_cjk_emoji_and_combining_offsets(self) -> None:
        text = "8=CUST|58=沪深证券托管户🏦💹Re\u0301sume\u0301|15=CNY"
        raw = text.encode("utf-8")

        dec_one = SwiftUtf8Decoder()
        chars_one: list[str] = []
        spans_one = []
        for idx in range(len(raw)):
            sl = dec_one.feed(raw[idx : idx + 1])
            chars_one.append(sl.text)
            spans_one.extend(sl.spans)
        dec_one.finish()

        dec_all = SwiftUtf8Decoder()
        sl_all = dec_all.feed(raw)
        dec_all.finish()

        reconstructed = "".join(chars_one)
        self.assertEqual(reconstructed, text)
        self.assertEqual(sl_all.text, text)
        self.assertEqual(
            [(s.char_index, s.char, s.byte_start, s.byte_end) for s in spans_one],
            [(s.char_index, s.char, s.byte_start, s.byte_end) for s in sl_all.spans],
        )

        # Slice exact substring via decoded char indices and verify original UTF-8 byte round-trip
        c_start = text.index("沪深证券托管户🏦💹")
        c_end = c_start + len("沪深证券托管户🏦💹")
        byte_bounds = dec_one.lookup_byte_span(c_start, c_end)
        self.assertIsNotNone(byte_bounds)
        assert byte_bounds is not None
        self.assertEqual(raw[byte_bounds[0] : byte_bounds[1]].decode("utf-8"), "沪深证券托管户🏦💹")

    def test_bom_stripping_identical_across_one_byte_and_single_shot(self) -> None:
        payload = b"\xef\xbb\xbf<MSG type=BALANCE_QUERY>8=CUST</MSG>"

        dec_one = SwiftUtf8Decoder()
        out_one = []
        bom_flags = []
        for i in range(len(payload)):
            sl = dec_one.feed(payload[i : i + 1])
            out_one.append(sl.text)
            if sl.bom_stripped:
                bom_flags.append(i)
        dec_one.finish()

        dec_all = SwiftUtf8Decoder()
        sl_all = dec_all.feed(payload)
        dec_all.finish()

        self.assertEqual("".join(out_one), "<MSG type=BALANCE_QUERY>8=CUST</MSG>")
        self.assertEqual(sl_all.text, "<MSG type=BALANCE_QUERY>8=CUST</MSG>")
        self.assertEqual(bom_flags, [2])
        self.assertTrue(sl_all.bom_stripped)
        self.assertEqual(sl_all.spans[0].byte_start, 3)
        self.assertEqual(dec_one.snapshot().bom_stripped_count, 1)

    def test_non_bom_ef_prefix_fullwidth_punctuation_preserved(self) -> None:
        text = "（托管清算专户）"
        raw = text.encode("utf-8")  # Starts with \xef\xbc\x88, sharing \xef with BOM
        dec_one = SwiftUtf8Decoder()
        pieces = [dec_one.feed(raw[i : i + 1]).text for i in range(len(raw))]
        pieces.append(dec_one.finish().text)
        self.assertEqual("".join(pieces), text)
        self.assertEqual(dec_one.snapshot().bom_stripped_count, 0)

    def test_gb18030_mixed_bytes_and_invalid_continuation_self_healing(self) -> None:
        gb_name = "中登上海".encode("gb18030")
        raw = b"58=" + gb_name + b"|\x80\xff|15=CNY"

        dec_one = SwiftUtf8Decoder(DecoderConfig(enable_gb18030_fallback=True))
        out_one = []
        diags_one = []
        for i in range(len(raw)):
            sl = dec_one.feed(raw[i : i + 1])
            out_one.append(sl.text)
            diags_one.extend(sl.diagnostics)
        fin = dec_one.finish()
        out_one.append(fin.text)
        diags_one.extend(fin.diagnostics)

        dec_all = SwiftUtf8Decoder(DecoderConfig(enable_gb18030_fallback=True))
        sl_all = dec_all.feed(raw)
        fin_all = dec_all.finish()

        text_one = "".join(out_one)
        text_all = sl_all.text + fin_all.text
        self.assertEqual(text_one, "58=中登上海|\ufffd\ufffd|15=CNY")
        self.assertEqual(text_one, text_all)
        self.assertEqual(len(diags_one), len(sl_all.diagnostics) + len(fin_all.diagnostics))
        strategies = [d.strategy for d in diags_one]
        self.assertEqual(strategies.count("gb18030"), 4)
        self.assertEqual(strategies.count("replacement"), 2)

    def test_overlong_and_surrogate_utf8_sequences_rejected_and_recovered(self) -> None:
        # \xc0\xaf is overlong '/', \xed\xa0\x80 is UTF-16 high surrogate U+D800
        raw = b"A\xc0\xafB\xed\xa0\x80C"
        dec = SwiftUtf8Decoder(DecoderConfig(enable_gb18030_fallback=False))
        sl = dec.feed(raw)
        fin = dec.finish()
        text = sl.text + fin.text
        self.assertTrue(text.startswith("A"))
        self.assertTrue(text.endswith("C"))
        self.assertIn("B", text)
        self.assertEqual(text.count("\ufffd"), 5)
        self.assertEqual(dec.snapshot().recoveries_count, 5)

    def test_truncated_multibyte_sequence_flushed_cleanly_at_eof(self) -> None:
        # First 2 bytes of 3-byte UTF-8 '中' (\xe4\xb8\xad) without final byte
        raw = b"TAG=\xe4\xb8"
        dec = SwiftUtf8Decoder(DecoderConfig(enable_gb18030_fallback=False))
        sl1 = dec.feed(raw)
        self.assertEqual(sl1.text, "TAG=")
        self.assertEqual(dec.snapshot().pending_bytes, 2)
        sl2 = dec.finish()
        self.assertEqual(sl2.text, "\ufffd\ufffd")
        self.assertEqual(len(sl2.diagnostics), 2)
        self.assertTrue(dec.snapshot().finalized)


if __name__ == "__main__":
    unittest.main()
