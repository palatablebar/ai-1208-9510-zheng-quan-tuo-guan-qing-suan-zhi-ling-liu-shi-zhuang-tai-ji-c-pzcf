"""Unit tests for the character-incremental FIX-JSON lexer state machine."""

from __future__ import annotations

import random
import unittest

from custody_settle_fsm.pipe_json_lexer.contracts import LexerConfig, LexToken, LexTokenKind
from custody_settle_fsm.pipe_json_lexer.service import PipeJsonLexer
from custody_settle_fsm.utf8_swift_decoder.service import SwiftUtf8Decoder


def _lex_with_chunks(payload: bytes, chunks: list[bytes], config: LexerConfig | None = None) -> list[LexToken]:
    dec = SwiftUtf8Decoder()
    lex = PipeJsonLexer(config)
    tokens: list[LexToken] = []
    for ch in chunks:
        sl = dec.feed(ch)
        tokens.extend(lex.feed_slice(sl))
    tail = dec.finish()
    if tail.spans:
        tokens.extend(lex.feed_slice(tail))
    tokens.extend(lex.finish())
    return tokens


class TestPipeJsonLexer(unittest.TestCase):
    """Verify arbitrary byte-split equivalence, JSON escapes, nesting limits, and resync."""

    def test_three_way_split_equivalence_with_bom_cjk_emoji_and_json_escapes(self) -> None:
        raw = (
            b"\xef\xbb\xbf"
            + (
                '<MSG type="TRANSFER" ver="1">8=CUST|35=D|49=ACCT-1|11=ORD-1|58=沪深专户🏦|'
                'BODY={"amount":"1,234,567.89","note":"Line1\\n\\"Quoted\\" \\u4e2d\\u767b","meta":{"tags":["A","B"]}}</MSG>\n'
                "<MSG type=BALANCE_QUERY>8=CUST|35=Q|49=ACCT-1|11=Q-1</MSG>"
            ).encode("utf-8")
        )
        one_byte = [raw[i : i + 1] for i in range(len(raw))]
        rng = random.Random(2026)
        rand_chunks: list[bytes] = []
        pos = 0
        while pos < len(raw):
            step = rng.randint(1, 17)
            rand_chunks.append(raw[pos : pos + step])
            pos += step

        tok_one = _lex_with_chunks(raw, one_byte)
        tok_rand = _lex_with_chunks(raw, rand_chunks)
        tok_all = _lex_with_chunks(raw, [raw])

        self.assertEqual([t.to_dict() for t in tok_one], [t.to_dict() for t in tok_rand])
        self.assertEqual([t.to_dict() for t in tok_rand], [t.to_dict() for t in tok_all])

        json_tokens = [t for t in tok_all if t.kind == LexTokenKind.JSON_BODY]
        self.assertEqual(len(json_tokens), 1)
        assert json_tokens[0].parsed_json is not None
        self.assertEqual(json_tokens[0].parsed_json["amount"], "1,234,567.89")
        self.assertEqual(json_tokens[0].parsed_json["note"], 'Line1\n"Quoted" 中登')

    def test_literal_less_than_inside_header_remark_preserved(self) -> None:
        raw = b"<MSG type=BALANCE_QUERY>8=CUST|35=Q|49=ACCT-1|58=Fee<0.05%|11=Q-2</MSG>"
        tokens = _lex_with_chunks(raw, [raw[i : i + 1] for i in range(len(raw))])
        fields = {t.key: t.value for t in tokens if t.kind == LexTokenKind.HEADER_FIELD}
        self.assertEqual(fields["58"], "Fee<0.05%")
        self.assertEqual(fields["11"], "Q-2")
        self.assertEqual(tokens[-1].kind, LexTokenKind.CLOSE_TAG)

    def test_excessive_json_nesting_triggers_overflow_and_resyncs_to_next_frame(self) -> None:
        deep_json = "{" * 8 + '"x":1' + "}" * 8
        raw = (
            f"<MSG type=PRECHECK>8=CUST|35=P|49=A1|11=DEEP|BODY={deep_json}</MSG>"
            "<MSG type=BALANCE_QUERY>8=CUST|35=Q|49=A1|11=NEXT-OK</MSG>"
        ).encode("utf-8")
        tokens = _lex_with_chunks(raw, [raw[i : i + 1] for i in range(len(raw))], config=LexerConfig(max_json_nesting_depth=4))
        errors = [t for t in tokens if t.kind == LexTokenKind.LEX_ERROR]
        self.assertEqual(len(errors), 1)
        self.assertEqual(errors[0].error_code, "LEX_NESTING_OVERFLOW")

        fields = {t.key: t.value for t in tokens if t.kind == LexTokenKind.HEADER_FIELD}
        self.assertEqual(fields.get("11"), "NEXT-OK")
        self.assertEqual(tokens[-1].kind, LexTokenKind.CLOSE_TAG)

    def test_unclosed_frame_resyncs_cleanly_on_subsequent_msg_marker(self) -> None:
        raw = (
            b'<MSG type=LOCK>8=CUST|35=L|49=A1|11=UNCLOSED|BODY={"amount":"100.00"'
            b"<MSG type=BALANCE_QUERY>8=CUST|35=Q|49=A1|11=RECOVERED</MSG>"
        )
        tokens = _lex_with_chunks(raw, [raw[i : i + 1] for i in range(len(raw))])
        errors = [t for t in tokens if t.kind == LexTokenKind.LEX_ERROR]
        self.assertEqual(len(errors), 1)
        self.assertEqual(errors[0].error_code, "UNCLOSED_FRAME_RESYNC")
        self.assertTrue(any(t.kind == LexTokenKind.HEADER_FIELD and t.value == "RECOVERED" for t in tokens))

    def test_truncated_eof_frame_emits_explicit_error_token(self) -> None:
        raw = b'<MSG type=TRANSFER>8=CUST|35=D|49=A1|11=HALF|BODY={"amount":"900'
        tokens = _lex_with_chunks(raw, [raw[i : i + 1] for i in range(len(raw))])
        errors = [t for t in tokens if t.kind == LexTokenKind.LEX_ERROR]
        self.assertEqual(len(errors), 1)
        self.assertEqual(errors[0].error_code, "TRUNCATED_EOF_FRAME")
        self.assertEqual(errors[0].byte_start, 0)
        self.assertEqual(errors[0].byte_end, len(raw))

    def test_invalid_json_syntax_quarantined_without_losing_following_frame(self) -> None:
        raw = (
            b"<MSG type=PRECHECK>8=CUST|35=P|49=A1|11=BADJSON|BODY={broken:json}</MSG>"
            b"<MSG type=BALANCE_QUERY>8=CUST|35=Q|49=A1|11=GOOD-AFTER</MSG>"
        )
        tokens = _lex_with_chunks(raw, [raw[i : i + 1] for i in range(len(raw))])
        errors = [t for t in tokens if t.kind == LexTokenKind.LEX_ERROR]
        self.assertEqual(len(errors), 1)
        self.assertEqual(errors[0].error_code, "LEX_MALFORMED_SYNTAX")
        self.assertTrue(any(t.kind == LexTokenKind.HEADER_FIELD and t.value == "GOOD-AFTER" for t in tokens))


if __name__ == "__main__":
    unittest.main()
