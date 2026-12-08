"""Quarantine vault persisting rejected/corrupt instructions and locating resync markers."""

from __future__ import annotations

import threading
from collections import Counter, deque
from typing import Any

from custody_settle_fsm.custody_sqlite_wal.contracts import QuarantineRecord
from custody_settle_fsm.custody_sqlite_wal.service import CustodyWalStore
from custody_settle_fsm.headroom_limit_guard.contracts import HeadroomVerdict
from custody_settle_fsm.settlement_flow_fsm.contracts import FsmFaultEvent, ParsedInstructionFrame

from .contracts import ResyncDirective, VaultConfig, VaultSummary

_RESYNC_REASON_CODES = {
    "LEX_MALFORMED_SYNTAX",
    "LEX_NESTING_OVERFLOW",
    "LEX_FRAME_TOO_LARGE",
    "UNCLOSED_FRAME_RESYNC",
    "TRUNCATED_EOF_FRAME",
}


class InvalidInstrVault:
    """Isolates malformed, over-limit, stale, or conflicting frames without halting the stream."""

    def __init__(self, wal_store: CustodyWalStore, config: VaultConfig | None = None) -> None:
        self._wal = wal_store
        self._config = config or VaultConfig()
        self._lock = threading.RLock()
        self._session_rings: dict[str, deque[QuarantineRecord]] = {}
        self._reason_counts: dict[str, Counter[str]] = {}
        self._totals: dict[str, int] = {}

    def _register_memory(self, record: QuarantineRecord) -> None:
        sid = record.session_id
        with self._lock:
            ring = self._session_rings.get(sid)
            if ring is None:
                ring = deque(maxlen=self._config.max_memory_records_per_session)
                self._session_rings[sid] = ring
            ring.append(record)
            self._reason_counts.setdefault(sid, Counter())[record.reason_code] += 1
            self._totals[sid] = self._totals.get(sid, 0) + 1

    def quarantine_fault(
        self,
        *,
        session_id: str,
        fault: FsmFaultEvent,
        rule_version: int,
        rule_generation: int | None = None,
    ) -> tuple[QuarantineRecord, ResyncDirective]:
        """Persist a lexer/FSM fault event and return a stream resync directive."""
        meta = dict(fault.metadata)
        meta["char_start"] = fault.char_start
        meta["char_end"] = fault.char_end
        record = self._wal.record_quarantine(
            session_id=session_id,
            account_id=fault.account_id,
            cl_ord_id=fault.cl_ord_id,
            reason_code=fault.reason_code,
            detail=fault.detail,
            raw_snippet=fault.raw_snippet,
            byte_start=fault.byte_start,
            byte_end=fault.byte_end,
            rule_version=rule_version,
            metadata=meta,
            rule_generation=rule_generation,
        )
        self._register_memory(record)
        directive = ResyncDirective(
            should_resync=fault.reason_code in _RESYNC_REASON_CODES,
            marker=self._config.frame_sync_marker.decode("ascii"),
            discarded_byte_start=fault.byte_start,
            discarded_byte_end=fault.byte_end,
            reason_code=fault.reason_code,
        )
        return record, directive

    def quarantine_rejected_frame(
        self,
        *,
        session_id: str,
        frame: ParsedInstructionFrame,
        verdict: HeadroomVerdict,
    ) -> QuarantineRecord:
        """Persist an instruction frame rejected by headroom, cap, or version guard."""
        snippet = f"{frame.msg_type.value}|{frame.account_id}|{frame.cl_ord_id}|amt={verdict.principal}"
        meta: dict[str, Any] = {
            "msg_type": frame.msg_type.value,
            "principal": str(verdict.principal),
            "fee": str(verdict.fee),
            "net_amount": str(verdict.net_amount),
            "available_before": str(verdict.available_before),
            "idem_key": verdict.idem_key,
            "char_start": frame.char_start,
            "char_end": frame.char_end,
        }
        record = self._wal.record_quarantine(
            session_id=session_id,
            account_id=frame.account_id,
            cl_ord_id=frame.cl_ord_id,
            reason_code=verdict.reason_code,
            detail=verdict.detail,
            raw_snippet=snippet,
            byte_start=frame.byte_start,
            byte_end=frame.byte_end,
            rule_version=verdict.rule_version,
            metadata=meta,
            rule_generation=verdict.rule_generation,
        )
        self._register_memory(record)
        return record

    def quarantine_stale_buffered_frame(
        self,
        *,
        session_id: str,
        frame: ParsedInstructionFrame,
        bound_version: int,
        active_version: int,
        bound_generation: int | None = None,
        active_generation: int | None = None,
    ) -> QuarantineRecord:
        """Quarantine an uncommitted buffered frame invalidated by a rule generation switch."""
        b_gen = bound_generation if bound_generation is not None else 1
        a_gen = active_generation if active_generation is not None else b_gen
        detail = (
            f"Buffered frame invalidated by rule switch: session v{bound_version} generation {b_gen} "
            f"!= active v{active_version} generation {a_gen}"
        )
        snippet = f"STALE|{frame.msg_type.value}|{frame.account_id}|{frame.cl_ord_id}"
        record = self._wal.record_quarantine(
            session_id=session_id,
            account_id=frame.account_id,
            cl_ord_id=frame.cl_ord_id,
            reason_code="STALE_RULE_VERSION",
            detail=detail,
            raw_snippet=snippet,
            byte_start=frame.byte_start,
            byte_end=frame.byte_end,
            rule_version=bound_version,
            metadata={
                "bound_version": bound_version,
                "active_version": active_version,
                "bound_generation": b_gen,
                "active_generation": a_gen,
            },
            rule_generation=b_gen,
        )
        self._register_memory(record)
        return record

    def quarantine_conflict_replay(
        self,
        *,
        session_id: str,
        frame: ParsedInstructionFrame,
        idem_key: str,
        rule_version: int,
        reason_code: str,
        detail: str,
        rule_generation: int | None = None,
    ) -> QuarantineRecord:
        """Quarantine a duplicate idempotency conflict or WAL commit rejection."""
        snippet = f"CONFLICT|{frame.msg_type.value}|{frame.cl_ord_id}|idem={idem_key}"
        record = self._wal.record_quarantine(
            session_id=session_id,
            account_id=frame.account_id,
            cl_ord_id=frame.cl_ord_id,
            reason_code=reason_code,
            detail=detail,
            raw_snippet=snippet,
            byte_start=frame.byte_start,
            byte_end=frame.byte_end,
            rule_version=rule_version,
            metadata={"idem_key": idem_key, "msg_type": frame.msg_type.value},
            rule_generation=rule_generation,
        )
        self._register_memory(record)
        return record

    def locate_next_frame_marker(self, payload: bytes, start_offset: int = 0) -> int:
        """Find the byte offset of the next valid <MSG frame marker for stream resync."""
        marker = self._config.frame_sync_marker
        idx = payload.find(marker, max(0, start_offset))
        while idx != -1:
            end_pos = idx + len(marker)
            if end_pos < len(payload) and payload[end_pos] in (32, 9, 10, 13, 62):
                return idx
            idx = payload.find(marker, idx + 1)
        return -1

    def resync_slice(self, payload: bytes, start_offset: int = 0) -> tuple[bytes, bytes]:
        """Split a corrupted byte tail into (discarded_prefix, resynced_tail)."""
        pos = self.locate_next_frame_marker(payload, start_offset=start_offset)
        if pos < 0:
            return payload[start_offset:], b""
        return payload[start_offset:pos], payload[pos:]

    def session_records(self, session_id: str) -> list[QuarantineRecord]:
        with self._lock:
            ring = self._session_rings.get(session_id)
            return list(ring) if ring else []

    def session_summary(self, session_id: str) -> VaultSummary:
        with self._lock:
            ring = self._session_rings.get(session_id)
            counts = dict(self._reason_counts.get(session_id, Counter()))
            total = self._totals.get(session_id, 0)
            latest = ring[-1].record_id if ring else ""
            return VaultSummary(
                session_id=session_id,
                total_quarantined=total,
                counts_by_reason=counts,
                latest_record_id=latest,
            )

    def persisted_records(self, session_id: str | None = None, limit: int = 200) -> list[QuarantineRecord]:
        return self._wal.list_quarantine(session_id=session_id, limit=limit)
