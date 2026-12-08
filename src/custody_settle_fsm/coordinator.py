"""End-to-end coordinator wiring intake, UTF-8 decoder, lexer, FSM, guard, policy, vault, and WAL."""

from __future__ import annotations

import json
import random
import tempfile
import threading
import time
import tracemalloc
from dataclasses import dataclass, field
from decimal import Decimal
from pathlib import Path
from typing import Any

from custody_settle_fsm.clearing_feed_intake.contracts import IntakeConfig, SessionEnvelope
from custody_settle_fsm.clearing_feed_intake.service import ClearingFeedIntake
from custody_settle_fsm.custody_sqlite_wal.contracts import (
    CustodyAccountSnapshot,
    NetSettlementVoucher,
    QuarantineRecord,
    RuleVersionSnapshot,
)
from custody_settle_fsm.custody_sqlite_wal.service import CustodyWalStore
from custody_settle_fsm.headroom_limit_guard.contracts import AccountHeadroomSummary
from custody_settle_fsm.headroom_limit_guard.service import HeadroomLimitGuard
from custody_settle_fsm.invalid_instr_vault.contracts import VaultConfig
from custody_settle_fsm.invalid_instr_vault.service import InvalidInstrVault
from custody_settle_fsm.pipe_json_lexer.contracts import LexerConfig
from custody_settle_fsm.pipe_json_lexer.service import PipeJsonLexer
from custody_settle_fsm.settlement_flow_fsm.service import SettlementFlowFsm
from custody_settle_fsm.transfer_buffer_policy.contracts import (
    BufferPolicyConfig,
    ClearingDispatchEvent,
    DispatchLane,
)
from custody_settle_fsm.transfer_buffer_policy.service import TransferBufferPolicy
from custody_settle_fsm.utf8_swift_decoder.contracts import ByteRecoveryDiagnostic, DecoderConfig
from custody_settle_fsm.utf8_swift_decoder.service import SwiftUtf8Decoder


@dataclass
class _SessionPipeline:
    session_id: str
    account_id: str
    bound_rule_version: int
    bound_rule_generation: int
    decoder: SwiftUtf8Decoder
    lexer: PipeJsonLexer
    fsm: SettlementFlowFsm
    stage_mutating: bool = False
    frames_committed: int = 0
    frames_quarantined: int = 0
    diagnostics: list[ByteRecoveryDiagnostic] = field(default_factory=list)


def _split_bytes_random(payload: bytes, seed: int, min_sz: int = 1, max_sz: int = 17) -> list[bytes]:
    rng = random.Random(seed)
    chunks: list[bytes] = []
    pos = 0
    n = len(payload)
    while pos < n:
        step = rng.randint(min_sz, max_sz)
        chunks.append(payload[pos : pos + step])
        pos += step
    return chunks


class CustodyClearingCoordinator:
    """Orchestrates all eight custody settlement subpackages over a shared SQLite WAL store."""

    def __init__(
        self,
        data_dir: str | Path,
        *,
        intake_config: IntakeConfig | None = None,
        decoder_config: DecoderConfig | None = None,
        lexer_config: LexerConfig | None = None,
        buffer_config: BufferPolicyConfig | None = None,
        vault_config: VaultConfig | None = None,
    ) -> None:
        self._data_dir = Path(data_dir)
        self._data_dir.mkdir(parents=True, exist_ok=True)
        self._wal = CustodyWalStore(self._data_dir / "custody_ledger.sqlite3")
        self._intake = ClearingFeedIntake(self._wal, intake_config or IntakeConfig())
        self._decoder_cfg = decoder_config or DecoderConfig()
        self._lexer_cfg = lexer_config or LexerConfig()
        self._guard = HeadroomLimitGuard(self._wal)
        self._vault = InvalidInstrVault(self._wal, vault_config or VaultConfig())
        self._policy = TransferBufferPolicy(self._wal, self._guard, self._vault, buffer_config or BufferPolicyConfig())
        self._lock = threading.RLock()
        self._pipelines: dict[str, _SessionPipeline] = {}

    @property
    def wal(self) -> CustodyWalStore:
        return self._wal

    @property
    def intake(self) -> ClearingFeedIntake:
        return self._intake

    @property
    def guard(self) -> HeadroomLimitGuard:
        return self._guard

    @property
    def vault(self) -> InvalidInstrVault:
        return self._vault

    @property
    def policy(self) -> TransferBufferPolicy:
        return self._policy

    def close(self) -> None:
        self._wal.close()

    def seed_account(
        self,
        *,
        account_id: str,
        account_name: str,
        currency: str,
        cash_balance: Decimal,
        reserved_cash: Decimal = Decimal("0.00"),
    ) -> CustodyAccountSnapshot:
        return self._wal.upsert_account(
            account_id=account_id,
            account_name=account_name,
            currency=currency,
            cash_balance=cash_balance,
            reserved_cash=reserved_cash,
        )

    def open_session(
        self,
        account_id: str,
        session_id: str | None = None,
        *,
        stage_mutating: bool = False,
    ) -> SessionEnvelope:
        with self._lock:
            env = self._intake.open_session(account_id, session_id=session_id)
            rule = self._wal.get_rule_version(env.bound_rule_version) or self._wal.get_active_rule()
            self._pipelines[env.session_id] = _SessionPipeline(
                session_id=env.session_id,
                account_id=env.account_id,
                bound_rule_version=env.bound_rule_version,
                bound_rule_generation=env.bound_rule_generation,
                decoder=SwiftUtf8Decoder(self._decoder_cfg),
                lexer=PipeJsonLexer(self._lexer_cfg),
                fsm=SettlementFlowFsm(env.account_id, rule),
                stage_mutating=stage_mutating,
            )
            return env

    def _consume_lex_tokens(self, pipe: _SessionPipeline, tokens: list[Any]) -> list[ClearingDispatchEvent]:
        events: list[ClearingDispatchEvent] = []
        for tok in tokens:
            outcome = pipe.fsm.consume_token(tok)
            if outcome.fault is not None:
                rec, _directive = self._vault.quarantine_fault(
                    session_id=pipe.session_id,
                    fault=outcome.fault,
                    rule_version=pipe.bound_rule_version,
                    rule_generation=pipe.bound_rule_generation,
                )
                pipe.frames_quarantined += 1
                events.append(
                    ClearingDispatchEvent(
                        lane=DispatchLane.QUARANTINED,
                        session_id=pipe.session_id,
                        account_id=outcome.fault.account_id,
                        cl_ord_id=outcome.fault.cl_ord_id,
                        msg_type="FAULT",
                        rule_version=pipe.bound_rule_version,
                        accepted=False,
                        reason_code=outcome.fault.reason_code,
                        detail=outcome.fault.detail,
                        quarantine=rec,
                        rule_generation=pipe.bound_rule_generation,
                    )
                )
                continue
            if outcome.frame is None:
                continue
            frame = outcome.frame
            if pipe.stage_mutating and not frame.is_readonly:
                ev = self._policy.stage_mutating_frame(
                    session_id=pipe.session_id,
                    bound_rule_version=pipe.bound_rule_version,
                    frame=frame,
                    bound_rule_generation=pipe.bound_rule_generation,
                )
                if not ev.accepted:
                    pipe.frames_quarantined += 1
                events.append(ev)
                continue
            ev = self._policy.arbitrate_frame(
                session_id=pipe.session_id,
                bound_rule_version=pipe.bound_rule_version,
                frame=frame,
                bound_rule_generation=pipe.bound_rule_generation,
            )
            if ev.should_confirm_fsm:
                pipe.fsm.confirm_transition(frame.account_id, frame.cl_ord_id, frame.target_state)
            if ev.accepted and ev.lane == DispatchLane.BUFFERED_COMMIT:
                pipe.frames_committed += 1
            elif not ev.accepted:
                pipe.frames_quarantined += 1
            events.append(ev)
        return events

    def feed_bytes(self, session_id: str, chunk: bytes | bytearray | memoryview) -> list[ClearingDispatchEvent]:
        """Push a raw byte chunk through intake, UTF-8 decoding, lexing, FSM, and buffer arbitration."""
        with self._lock:
            pipe = self._pipelines.get(session_id)
            if pipe is None:
                raise KeyError(f"Unknown session {session_id}")
            raw = bytes(chunk)
            admitted = len(raw)
            if admitted == 0:
                return []
            if admitted == 1:
                # Per-byte hot path: book the byte against the bounded quota and
                # stale-generation policy without any buffer/envelope allocation.
                self._intake.account_direct_bytes(session_id, 1)
                b0 = raw[0]
                # Inline the decoder's ASCII fast path when no multibyte sequence
                # is pending: skip the DecodedChunkSlice/tuple allocation entirely
                # and hand the single span straight to the lexer.
                if b0 < 0x80 and not pipe.decoder.has_pending_multibyte():
                    span = pipe.decoder.emit_ascii_span(b0)
                    if span is not None:
                        try:
                            tokens = pipe.lexer.feed_single_span(span)
                            return self._consume_lex_tokens(pipe, tokens)
                        finally:
                            # Byte fully consumed through the pipeline: free quota.
                            self._intake.release_inflight_bytes(session_id, 1)
                    self._intake.release_inflight_bytes(session_id, 1)
                    return []
            else:
                # Larger chunks still go through the copy-free direct admission
                # envelope, preserving the public intake drain contract.
                drained = self._intake.admit_direct_chunk(session_id, raw)
                raw = drained.data
            try:
                decoded = pipe.decoder.feed(raw)
                if decoded.diagnostics:
                    pipe.diagnostics.extend(decoded.diagnostics)
                tokens = pipe.lexer.feed_slice(decoded)
                return self._consume_lex_tokens(pipe, tokens)
            finally:
                # All admitted bytes have entered the decoder; any incomplete
                # multibyte tail is tracked inside the decoder, not the quota.
                self._intake.release_inflight_bytes(session_id, admitted)

    def flush_staged(self, session_id: str) -> list[ClearingDispatchEvent]:
        """Validate and commit staged mutating frames for a session."""
        with self._lock:
            pipe = self._pipelines.get(session_id)
            if pipe is None:
                raise KeyError(f"Unknown session {session_id}")
            pending = self._policy.list_pending(session_id)
            events = self._policy.flush_pending(session_id)
            for entry, ev in zip(pending, events):
                if ev.should_confirm_fsm:
                    pipe.fsm.confirm_transition(
                        entry.frame.account_id,
                        entry.frame.cl_ord_id,
                        entry.frame.target_state,
                    )
                if ev.accepted and ev.lane == DispatchLane.BUFFERED_COMMIT:
                    pipe.frames_committed += 1
                elif not ev.accepted:
                    pipe.frames_quarantined += 1
            return events

    def close_session(self, session_id: str) -> tuple[list[ClearingDispatchEvent], SessionEnvelope]:
        """Finalize UTF-8/lexer EOF state, quarantine truncated tails, and checkpoint session."""
        with self._lock:
            pipe = self._pipelines.get(session_id)
            if pipe is None:
                raise KeyError(f"Unknown session {session_id}")
            events: list[ClearingDispatchEvent] = []
            tail_decoded = pipe.decoder.finish()
            if tail_decoded.diagnostics:
                pipe.diagnostics.extend(tail_decoded.diagnostics)
            if tail_decoded.spans:
                events.extend(self._consume_lex_tokens(pipe, pipe.lexer.feed_slice(tail_decoded)))
            eof_tokens = pipe.lexer.finish()
            if eof_tokens:
                events.extend(self._consume_lex_tokens(pipe, eof_tokens))
            env = self._intake.close_session(
                session_id,
                frames_committed=pipe.frames_committed,
                frames_quarantined=pipe.frames_quarantined,
                segment_count=pipe.fsm.segment_count,
            )
            return events, env

    def get_session_diagnostics(self, session_id: str) -> list[ByteRecoveryDiagnostic]:
        with self._lock:
            pipe = self._pipelines.get(session_id)
            return list(pipe.diagnostics) if pipe else []

    def get_session_segment_stats(self, session_id: str) -> dict[str, int]:
        with self._lock:
            pipe = self._pipelines.get(session_id)
            if pipe is None:
                return {"segment_count": 0, "duplicate_headers_skipped": 0}
            return {
                "segment_count": pipe.fsm.segment_count,
                "duplicate_headers_skipped": pipe.fsm.duplicate_headers_skipped,
            }

    def publish_rule_version(
        self,
        *,
        label: str,
        single_transfer_cap: Decimal,
        intraday_account_cap: Decimal,
        fee_bps: Decimal,
        small_ticket_direct_limit: Decimal = Decimal("50000.00"),
        allow_direct_transfer: bool = False,
        supported_currencies: tuple[str, ...] = ("CNY", "HKD", "USD"),
    ) -> dict[str, Any]:
        with self._lock:
            new_rule = self._wal.publish_rule_version(
                label=label,
                single_transfer_cap=single_transfer_cap,
                intraday_account_cap=intraday_account_cap,
                fee_bps=fee_bps,
                small_ticket_direct_limit=small_ticket_direct_limit,
                allow_direct_transfer=allow_direct_transfer,
                supported_currencies=supported_currencies,
            )
            stale_sessions = self._intake.propagate_rule_version_switch(new_rule.version)
            blocked = self._policy.invalidate_stale_buffers(new_rule.version)
            return {
                "active_rule": new_rule.to_dict(),
                "active_rule_generation": new_rule.generation,
                "stale_sessions": stale_sessions,
                "blocked_staged_frames": [ev.to_dict() for ev in blocked],
            }

    def rollback_rule_version(self, target_version: int) -> dict[str, Any]:
        with self._lock:
            active_rule = self._wal.rollback_rule_version(target_version)
            stale_sessions = self._intake.propagate_rule_version_switch(active_rule.version)
            blocked = self._policy.invalidate_stale_buffers(active_rule.version)
            return {
                "active_rule": active_rule.to_dict(),
                "active_rule_generation": active_rule.generation,
                "rolled_back_to_version": target_version,
                "stale_sessions": stale_sessions,
                "blocked_staged_frames": [ev.to_dict() for ev in blocked],
            }

    def inspect_account(self, account_id: str) -> AccountHeadroomSummary | None:
        active = self._wal.get_active_rule()
        return self._guard.inspect_headroom(
            account_id,
            active.version,
            session_rule_generation=active.generation,
        )

    def list_accounts(self) -> list[CustodyAccountSnapshot]:
        return self._wal.list_accounts()

    def list_vouchers(self, account_id: str | None = None, limit: int = 200) -> list[NetSettlementVoucher]:
        return self._wal.list_vouchers(account_id=account_id, limit=limit)

    def list_quarantine(self, session_id: str | None = None, limit: int = 200) -> list[QuarantineRecord]:
        return self._wal.list_quarantine(session_id=session_id, limit=limit)

    def list_rules(self) -> list[RuleVersionSnapshot]:
        return self._wal.list_rule_versions()

    def health_status(self) -> dict[str, Any]:
        return {
            "ok": True,
            "service": "custody_settle_fsm",
            "wal": self._wal.health_summary(),
            "open_sessions": sum(1 for s in self._intake.list_sessions() if s.status != "CLOSED"),
        }

    def ingest_payload(
        self,
        *,
        account_id: str,
        payload: bytes,
        chunk_size: int | None = None,
    ) -> dict[str, Any]:
        """Run a complete session lifecycle on a byte payload with optional fixed chunking."""
        env = self.open_session(account_id)
        events: list[ClearingDispatchEvent] = []
        if chunk_size is None or chunk_size <= 0 or chunk_size >= len(payload):
            events.extend(self.feed_bytes(env.session_id, payload))
        else:
            for pos in range(0, len(payload), chunk_size):
                events.extend(self.feed_bytes(env.session_id, payload[pos : pos + chunk_size]))
        tail_events, closed_env = self.close_session(env.session_id)
        events.extend(tail_events)
        acct = self._wal.get_account(account_id)
        return {
            "session": closed_env.to_dict(),
            "segments": self.get_session_segment_stats(env.session_id),
            "events": [e.to_dict() for e in events],
            "diagnostics": [d.to_dict() for d in self.get_session_diagnostics(env.session_id)],
            "account": acct.to_dict() if acct else None,
        }


def build_sample_clearing_stream(account_id: str = "CUST-SH-001") -> bytes:
    """Build a realistic multi-segment FIX-JSON custody clearing stream with BOM and CJK/Emoji."""
    frames = [
        f"<MSG type=BATCH_HEADER>8=CUST|35=0|49={account_id}|BATCH=AM-01</MSG>\n",
        f"<MSG type=BALANCE_QUERY>8=CUST|35=Q|49={account_id}|11=QRY-001|15=CNY|58=沪深托管专户🏦</MSG>\n",
        (
            f"<MSG type=PRECHECK>8=CUST|35=P|49={account_id}|56=CSD_SH|11=ORD-9001|55=600519.SH|15=CNY|"
            '58=中登上海清算户|BODY={"amount":"1,250,000.00","counterparty":"中登上海🏦","idem_key":"IDEM-P-9001"}</MSG>\n'
        ),
        (
            f"<MSG type=LOCK>8=CUST|35=L|49={account_id}|56=CSD_SH|11=ORD-9001|55=600519.SH|15=CNY|"
            '58=中登上海清算户|BODY={"amount":"1,250,000.00","counterparty":"中登上海🏦","idem_key":"IDEM-L-9001"}</MSG>\n'
        ),
        f"<MSG type=BATCH_HEADER>8=CUST|35=0|49={account_id}|BATCH=AM-02</MSG>\n",
        (
            f"<MSG type=TRANSFER>8=CUST|35=D|49={account_id}|56=CSD_SH|11=ORD-9001|55=600519.SH|15=CNY|"
            '58=中登上海清算户|BODY={"amount":"1,250,000.00","counterparty":"中登上海🏦","idem_key":"IDEM-D-9001"}</MSG>\n'
        ),
        (
            f"<MSG type=PRECHECK>8=CUST|35=P|49={account_id}|56=CSD_SH|11=ORD-OVER|55=000858.SZ|15=CNY|"
            'BODY={"amount":"9,500,000.00","counterparty":"超额测试对手","idem_key":"IDEM-OVER"}</MSG>\n'
        ),
        f"<MSG type=BALANCE_QUERY>8=CUST|35=Q|49={account_id}|11=QRY-002|15=CNY</MSG>\n",
    ]
    return b"\xef\xbb\xbf" + "".join(frames).encode("utf-8")


def _normalize_equivalence_result(result: dict[str, Any]) -> dict[str, Any]:
    norm_events = [
        (
            e["lane"],
            e["msg_type"],
            e["cl_ord_id"],
            e["accepted"],
            e["reason_code"],
            e["voucher"]["principal"] if e["voucher"] else None,
            e["voucher"]["fee"] if e["voucher"] else None,
            e["voucher"]["net_amount"] if e["voucher"] else None,
            e["quarantine"]["byte_start"] if e["quarantine"] else None,
            e["quarantine"]["byte_end"] if e["quarantine"] else None,
        )
        for e in result["events"]
    ]
    acct = result["account"]
    norm_acct = (
        acct["cash_balance"],
        acct["reserved_cash"],
        acct["available_cash"],
        acct["intraday_settled"],
        acct["revision"],
    )
    return {
        "events": norm_events,
        "account": norm_acct,
        "segments": result["segments"],
        "diagnostics": [(d["strategy"], d["raw_hex"], d["byte_start"], d["byte_end"]) for d in result["diagnostics"]],
    }


def verify_three_split_equivalence(payload: bytes, seed: int = 42, account_id: str = "CUST-EQ-01") -> dict[str, Any]:
    """Run identical payload as 1-byte, random 1..17-byte, and single-shot and compare outputs."""
    outcomes: dict[str, dict[str, Any]] = {}
    modes = {
        "byte_by_byte": [payload[i : i + 1] for i in range(len(payload))],
        "random_chunks": _split_bytes_random(payload, seed=seed, min_sz=1, max_sz=17),
        "single_shot": [payload],
    }
    for mode_name, chunks in modes.items():
        with tempfile.TemporaryDirectory(prefix=f"custody_eq_{mode_name}_") as td:
            coord = CustodyClearingCoordinator(td)
            try:
                coord.seed_account(
                    account_id=account_id,
                    account_name="沪深托管等价核验户🏦",
                    currency="CNY",
                    cash_balance=Decimal("8000000.00"),
                )
                env = coord.open_session(account_id)
                events: list[ClearingDispatchEvent] = []
                for chunk in chunks:
                    events.extend(coord.feed_bytes(env.session_id, chunk))
                tail_events, closed_env = coord.close_session(env.session_id)
                events.extend(tail_events)
                acct = coord.wal.get_account(account_id)
                assert acct is not None
                outcomes[mode_name] = _normalize_equivalence_result(
                    {
                        "session": closed_env.to_dict(),
                        "segments": coord.get_session_segment_stats(env.session_id),
                        "events": [e.to_dict() for e in events],
                        "diagnostics": [d.to_dict() for d in coord.get_session_diagnostics(env.session_id)],
                        "account": acct.to_dict(),
                    }
                )
            finally:
                coord.close()
    exact_match = (
        outcomes["byte_by_byte"] == outcomes["random_chunks"]
        and outcomes["random_chunks"] == outcomes["single_shot"]
    )
    return {
        "equivalent": exact_match,
        "event_count": len(outcomes["single_shot"]["events"]),
        "final_account": outcomes["single_shot"]["account"],
        "segments": outcomes["single_shot"]["segments"],
    }


def run_streaming_benchmark(data_dir: str | Path, items: int = 600) -> dict[str, Any]:
    """Benchmark streaming throughput, P95 frame latency, and peak tracemalloc memory."""
    orders = max(1, items // 4)
    account_id = "CUST-BENCH-01"
    tracemalloc.start()
    start_wall = time.perf_counter()
    latencies_ms: list[float] = []
    processed_frames = 0
    vouchers_committed = 0

    with tempfile.TemporaryDirectory(prefix="custody_bench_", dir=str(data_dir)) as td:
        coord = CustodyClearingCoordinator(td)
        try:
            coord.seed_account(
                account_id=account_id,
                account_name="日间高频清算托管户",
                currency="CNY",
                cash_balance=Decimal("900000000.00"),
            )
            coord.publish_rule_version(
                label="bench-high-cap",
                single_transfer_cap=Decimal("50000000.00"),
                intraday_account_cap=Decimal("800000000.00"),
                fee_bps=Decimal("1.50"),
            )
            env = coord.open_session(account_id)
            for idx in range(orders):
                ord_id = f"BENCH-{idx:05d}"
                amt = f"{1000 + (idx % 500)}.25"
                batch = (
                    f"<MSG type=BALANCE_QUERY>8=CUST|35=Q|49={account_id}|11=Q-{idx}</MSG>"
                    f"<MSG type=PRECHECK>8=CUST|35=P|49={account_id}|11={ord_id}|15=CNY|55=600519.SH|"
                    f'BODY={{"amount":"{amt}","idem_key":"BP-{idx}"}}</MSG>'
                    f"<MSG type=LOCK>8=CUST|35=L|49={account_id}|11={ord_id}|15=CNY|55=600519.SH|"
                    f'BODY={{"amount":"{amt}","idem_key":"BL-{idx}"}}</MSG>'
                    f"<MSG type=TRANSFER>8=CUST|35=D|49={account_id}|11={ord_id}|15=CNY|55=600519.SH|"
                    f'BODY={{"amount":"{amt}","idem_key":"BD-{idx}"}}</MSG>'
                ).encode("utf-8")
                t0 = time.perf_counter()
                evs = coord.feed_bytes(env.session_id, batch)
                dt_ms = (time.perf_counter() - t0) * 1000.0
                latencies_ms.append(dt_ms / max(1, len(evs)))
                processed_frames += len(evs)
                vouchers_committed += sum(1 for e in evs if e.voucher is not None)
            coord.close_session(env.session_id)
        finally:
            coord.close()

    total_sec = max(1e-6, time.perf_counter() - start_wall)
    current_bytes, peak_bytes = tracemalloc.get_traced_memory()
    tracemalloc.stop()
    latencies_ms.sort()
    p95_idx = min(len(latencies_ms) - 1, int(len(latencies_ms) * 0.95))
    return {
        "ok": True,
        "items_requested": items,
        "frames_processed": processed_frames,
        "vouchers_committed": vouchers_committed,
        "wall_seconds": round(total_sec, 4),
        "throughput_frames_per_sec": round(processed_frames / total_sec, 2),
        "p95_frame_latency_ms": round(latencies_ms[p95_idx], 4),
        "current_memory_kib": round(current_bytes / 1024.0, 2),
        "peak_memory_kib": round(peak_bytes / 1024.0, 2),
    }


def run_fuzz_verification(seed: int = 42, iterations: int = 40) -> dict[str, Any]:
    """Run seeded randomized arbitrary-split, malformed-byte, and truncated-frame verification."""
    rng = random.Random(seed)
    eq_passed = 0
    quarantine_total = 0
    bad_byte_recoveries = 0

    base_payload = build_sample_clearing_stream("CUST-FZ-01")
    for it in range(iterations):
        extra_corrupt = b""
        if it % 3 == 0:
            # Inject an unclosed frame followed by a valid balance query
            extra_corrupt += (
                b'<MSG type=TRANSFER>8=CUST|35=D|49=CUST-FZ-01|11=BROKEN-1|BODY={"amount":"100.00"'
                b"<MSG type=BALANCE_QUERY>8=CUST|35=Q|49=CUST-FZ-01|11=AFTER-RESYNC</MSG>"
            )
        if it % 4 == 0:
            # Inject illegal UTF-8 continuation bytes inside remark + valid recovery
            extra_corrupt += (
                b"<MSG type=BALANCE_QUERY>8=CUST|35=Q|49=CUST-FZ-01|11=BADUTF|58=\x80\xff"
                + "中登".encode("gb18030")
                + b"</MSG>"
            )
        if it % 5 == 0:
            # Inject excessive JSON nesting overflow followed by valid query
            deep = "{" * 16 + '"k":1' + "}" * 16
            extra_corrupt += (
                f"<MSG type=PRECHECK>8=CUST|35=P|49=CUST-FZ-01|11=DEEP-{it}|BODY={deep}</MSG>"
                "<MSG type=BALANCE_QUERY>8=CUST|35=Q|49=CUST-FZ-01|11=POST-DEEP</MSG>"
            ).encode("utf-8")
        if it % 7 == 0:
            # Trailing truncated EOF frame
            extra_corrupt += b'<MSG type=LOCK>8=CUST|35=L|49=CUST-FZ-01|11=TRUNC|BODY={"amount":"50'

        payload = base_payload + extra_corrupt
        sub_seed = rng.randint(1, 100000)
        res = verify_three_split_equivalence(payload, seed=sub_seed, account_id="CUST-FZ-01")
        if res["equivalent"]:
            eq_passed += 1

        with tempfile.TemporaryDirectory(prefix="custody_fz_") as td:
            coord = CustodyClearingCoordinator(td)
            try:
                coord.seed_account(
                    account_id="CUST-FZ-01",
                    account_name="模糊核验托管户",
                    currency="CNY",
                    cash_balance=Decimal("8000000.00"),
                )
                out = coord.ingest_payload(account_id="CUST-FZ-01", payload=payload, chunk_size=rng.randint(1, 13))
                quarantine_total += sum(1 for e in out["events"] if not e["accepted"])
                bad_byte_recoveries += len(out["diagnostics"])
            finally:
                coord.close()

    return {
        "ok": eq_passed == iterations,
        "seed": seed,
        "iterations": iterations,
        "equivalence_passed": eq_passed,
        "quarantined_events": quarantine_total,
        "bad_byte_recoveries": bad_byte_recoveries,
    }
