"""Bounded bytearray intake service with session isolation and rule-version binding."""

from __future__ import annotations

import threading
import uuid
from datetime import datetime, timezone

from custody_settle_fsm.custody_sqlite_wal.contracts import SessionCheckpoint
from custody_settle_fsm.custody_sqlite_wal.service import CustodyWalStore

from .contracts import (
    IntakeBackpressureError,
    IntakeConfig,
    IntakeDrainChunk,
    SessionEnvelope,
    SessionIsolationError,
)


def _utc_now() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%fZ")


class _BoundedSessionBuffer:
    """Pointer-indexed bytearray buffer avoiding quadratic front-slice copies."""

    def __init__(self, max_bytes: int, compact_threshold: int) -> None:
        self._buf = bytearray()
        self._read_pos = 0
        self._max_bytes = max_bytes
        self._compact_threshold = max(256, compact_threshold)

    @property
    def max_bytes(self) -> int:
        return self._max_bytes

    @property
    def pending_bytes(self) -> int:
        return len(self._buf) - self._read_pos

    def append(self, session_id: str, chunk: bytes) -> None:
        incoming = len(chunk)
        if self.pending_bytes + incoming > self._max_bytes:
            raise IntakeBackpressureError(session_id, self.pending_bytes, incoming, self._max_bytes)
        if self._read_pos > 0 and self._read_pos == len(self._buf):
            self._buf.clear()
            self._read_pos = 0
        elif self._read_pos >= self._compact_threshold and (len(self._buf) + incoming) > self._max_bytes:
            del self._buf[: self._read_pos]
            self._read_pos = 0
        self._buf.extend(chunk)

    def drain(self, max_bytes: int | None = None) -> bytes:
        avail = self.pending_bytes
        if avail <= 0:
            return b""
        take = avail if max_bytes is None else min(avail, max(0, max_bytes))
        if take == 0:
            return b""
        start = self._read_pos
        end = start + take
        out = bytes(self._buf[start:end])
        self._read_pos = end
        if self._read_pos == len(self._buf):
            self._buf.clear()
            self._read_pos = 0
        elif self._read_pos >= self._compact_threshold:
            del self._buf[: self._read_pos]
            self._read_pos = 0
        return out

    def clear(self) -> None:
        self._buf.clear()
        self._read_pos = 0


class _SessionSlot:
    """Mutable per-account clearing session isolated inside ClearingFeedIntake."""

    def __init__(
        self,
        session_id: str,
        account_id: str,
        bound_rule_version: int,
        bound_rule_generation: int,
        config: IntakeConfig,
    ) -> None:
        self.session_id = session_id
        self.account_id = account_id
        self.bound_rule_version = bound_rule_version
        self.bound_rule_generation = bound_rule_generation
        self.status = "OPEN"
        self.stale_version = False
        self.total_bytes_in = 0
        self.total_bytes_drained = 0
        # Logical bytes admitted through the copy-free fast path and still in
        # the decode/lex/FSM pipeline. Together with the physical bounded buffer
        # this enforces one hard per-session backpressure quota.
        self.inflight_bytes = 0
        self.buffer = _BoundedSessionBuffer(
            max_bytes=config.max_session_buffer_bytes,
            compact_threshold=config.compact_threshold_bytes,
        )


class ClearingFeedIntake:
    """Manages isolated streaming clearing sessions with version pinning and backpressure."""

    def __init__(self, wal_store: CustodyWalStore, config: IntakeConfig | None = None) -> None:
        self._wal = wal_store
        self._config = config or IntakeConfig()
        self._lock = threading.RLock()
        self._sessions: dict[str, _SessionSlot] = {}
        # Mirrors the WAL's cached active generation so the per-byte hot path
        # only compares integers. Invalidated whenever a switch is propagated.
        self._cached_active_generation: int | None = None

    def invalidate_active_generation_cache(self) -> None:
        """Force the next hot-path check to reload the active generation from the WAL."""
        with self._lock:
            self._cached_active_generation = None

    def _active_generation_locked(self) -> int:
        cached = self._cached_active_generation
        if cached is None:
            cached = self._wal.get_active_rule().generation
            self._cached_active_generation = cached
        return cached

    @property
    def config(self) -> IntakeConfig:
        return self._config

    def _to_envelope(self, slot: _SessionSlot) -> SessionEnvelope:
        pending = slot.buffer.pending_bytes + slot.inflight_bytes
        return SessionEnvelope(
            session_id=slot.session_id,
            account_id=slot.account_id,
            bound_rule_version=slot.bound_rule_version,
            status=slot.status,
            buffered_bytes=pending,
            total_bytes_in=slot.total_bytes_in,
            total_bytes_drained=slot.total_bytes_drained,
            backpressure_active=pending >= self._config.high_water_bytes(),
            stale_version=slot.stale_version,
            bound_rule_generation=slot.bound_rule_generation,
        )

    def open_session(self, account_id: str, session_id: str | None = None) -> SessionEnvelope:
        """Open a custody account feed session pinned to the currently active rule version."""
        if not account_id or not account_id.strip():
            raise SessionIsolationError("INVALID_ACCOUNT_ID", "Account ID must be non-empty")
        with self._lock:
            active_open = sum(1 for s in self._sessions.values() if s.status != "CLOSED")
            if active_open >= self._config.max_active_sessions:
                raise SessionIsolationError(
                    "SESSION_CAPACITY_EXCEEDED",
                    f"Maximum active sessions ({self._config.max_active_sessions}) reached",
                )
            sid = session_id or f"SES-{uuid.uuid4().hex[:12].upper()}"
            if sid in self._sessions:
                raise SessionIsolationError("DUPLICATE_SESSION_ID", f"Session {sid} already exists")
            active_rule = self._wal.get_active_rule()
            slot = _SessionSlot(
                session_id=sid,
                account_id=account_id.strip(),
                bound_rule_version=active_rule.version,
                bound_rule_generation=active_rule.generation,
                config=self._config,
            )
            self._sessions[sid] = slot
            self._wal.save_session_checkpoint(
                SessionCheckpoint(
                    session_id=sid,
                    account_id=slot.account_id,
                    bound_rule_version=slot.bound_rule_version,
                    bound_rule_generation=slot.bound_rule_generation,
                    status="OPEN",
                    bytes_consumed=0,
                    frames_committed=0,
                    frames_quarantined=0,
                    segment_count=1,
                    updated_at=_utc_now(),
                )
            )
            return self._to_envelope(slot)

    def push_chunk(self, session_id: str, chunk: bytes | bytearray | memoryview) -> SessionEnvelope:
        """Append incoming bytes into a session's bounded buffer while enforcing backpressure."""
        raw = bytes(chunk)
        with self._lock:
            slot = self._sessions.get(session_id)
            if slot is None:
                raise SessionIsolationError("SESSION_NOT_FOUND", f"Unknown session {session_id}")
            if slot.status == "CLOSED":
                raise SessionIsolationError("SESSION_CLOSED", f"Session {session_id} is already closed")
            active_generation = self._active_generation_locked()
            if slot.bound_rule_generation != active_generation:
                slot.stale_version = True
                slot.status = "STALE_VERSION"
            slot.buffer.append(session_id, raw)
            slot.total_bytes_in += len(raw)
            return self._to_envelope(slot)

    def admit_direct_chunk(self, session_id: str, chunk: bytes | bytearray | memoryview) -> IntakeDrainChunk:
        """Admit bytes that the coordinator drains immediately.

        This is the streaming fast path: instead of copying bytes into the
        bounded buffer only to copy them back out on the next call, we enforce
        the same backpressure quota and stale-generation check, book the bytes as
        both received and drained, and hand the original chunk straight to the
        decoder. Bounded-memory and isolation semantics are identical to
        push_chunk followed by drain_chunk when nothing stays buffered.
        """
        raw = bytes(chunk)
        with self._lock:
            slot = self._sessions.get(session_id)
            if slot is None:
                raise SessionIsolationError("SESSION_NOT_FOUND", f"Unknown session {session_id}")
            if slot.status == "CLOSED":
                raise SessionIsolationError("SESSION_CLOSED", f"Session {session_id} is already closed")
            active_generation = self._active_generation_locked()
            if slot.bound_rule_generation != active_generation:
                slot.stale_version = True
                if slot.status == "OPEN":
                    slot.status = "STALE_VERSION"
            # Same hard quota as _BoundedSessionBuffer.append: physical queued
            # bytes plus in-flight pipeline bytes plus this chunk must fit.
            queued = slot.buffer.pending_bytes + slot.inflight_bytes
            if queued + len(raw) > slot.buffer.max_bytes:
                raise IntakeBackpressureError(
                    session_id, queued, len(raw), slot.buffer.max_bytes
                )
            slot.inflight_bytes += len(raw)
            offset = slot.total_bytes_drained
            slot.total_bytes_in += len(raw)
            slot.total_bytes_drained += len(raw)
            return IntakeDrainChunk(
                session_id=slot.session_id,
                account_id=slot.account_id,
                bound_rule_version=slot.bound_rule_version,
                data=raw,
                stream_byte_offset=offset,
                stale_version=slot.stale_version,
                bound_rule_generation=slot.bound_rule_generation,
            )

    def account_direct_bytes(self, session_id: str, size: int) -> None:
        """Book immediately-consumed bytes against the session quota without any copy.

        Used by the per-byte streaming fast path: the caller holds the same
        coordinator lock and feeds the byte straight to the decoder, so neither
        a bounded-buffer copy nor a drain envelope is needed. Backpressure and
        stale-generation enforcement are unchanged.
        """
        slot = self._sessions.get(session_id)
        if slot is None:
            raise SessionIsolationError("SESSION_NOT_FOUND", f"Unknown session {session_id}")
        if slot.status == "CLOSED":
            raise SessionIsolationError("SESSION_CLOSED", f"Session {session_id} is already closed")
        active_generation = self._active_generation_locked()
        if slot.bound_rule_generation != active_generation:
            slot.stale_version = True
            if slot.status == "OPEN":
                slot.status = "STALE_VERSION"
        queued = slot.buffer.pending_bytes + slot.inflight_bytes
        if queued + size > slot.buffer.max_bytes:
            raise IntakeBackpressureError(session_id, queued, size, slot.buffer.max_bytes)
        slot.inflight_bytes += size
        slot.total_bytes_in += size
        slot.total_bytes_drained += size

    def release_inflight_bytes(self, session_id: str, size: int) -> None:
        """Return pipeline capacity once admitted bytes have been consumed into a frame.

        Called by the coordinator after a chunk's bytes have been fully decoded
        and lexed, so the bounded quota tracks bytes actually in flight rather
        than the cumulative stream length.
        """
        slot = self._sessions.get(session_id)
        if slot is None:
            return
        slot.inflight_bytes = max(0, slot.inflight_bytes - size)

    def drain_chunk(self, session_id: str, max_bytes: int | None = None) -> IntakeDrainChunk:
        """Drain buffered bytes from an isolated session for downstream decoding."""
        with self._lock:
            slot = self._sessions.get(session_id)
            if slot is None:
                raise SessionIsolationError("SESSION_NOT_FOUND", f"Unknown session {session_id}")
            active_generation = self._active_generation_locked()
            if slot.bound_rule_generation != active_generation:
                slot.stale_version = True
                if slot.status == "OPEN":
                    slot.status = "STALE_VERSION"
            offset = slot.total_bytes_drained
            data = slot.buffer.drain(max_bytes=max_bytes)
            slot.total_bytes_drained += len(data)
            return IntakeDrainChunk(
                session_id=slot.session_id,
                account_id=slot.account_id,
                bound_rule_version=slot.bound_rule_version,
                data=data,
                stream_byte_offset=offset,
                stale_version=slot.stale_version,
                bound_rule_generation=slot.bound_rule_generation,
            )

    def propagate_rule_version_switch(self, active_version: int) -> list[str]:
        """Mark every open session bound to a superseded rule generation as stale."""
        stale_ids: list[str] = []
        now = _utc_now()
        with self._lock:
            # A switch just happened in the WAL: drop any cached generation and
            # reload the authoritative new boundary before marking sessions.
            self._cached_active_generation = None
            active_generation = self._active_generation_locked()
            for slot in self._sessions.values():
                if slot.status == "CLOSED":
                    continue
                if slot.bound_rule_generation != active_generation:
                    slot.stale_version = True
                    slot.status = "STALE_VERSION"
                    stale_ids.append(slot.session_id)
                    existing = self._wal.get_session_checkpoint(slot.session_id)
                    self._wal.save_session_checkpoint(
                        SessionCheckpoint(
                            session_id=slot.session_id,
                            account_id=slot.account_id,
                            bound_rule_version=slot.bound_rule_version,
                            bound_rule_generation=slot.bound_rule_generation,
                            status="STALE_VERSION",
                            bytes_consumed=slot.total_bytes_drained,
                            frames_committed=existing.frames_committed if existing else 0,
                            frames_quarantined=existing.frames_quarantined if existing else 0,
                            segment_count=existing.segment_count if existing else 1,
                            updated_at=now,
                        )
                    )
        return stale_ids

    def close_session(
        self,
        session_id: str,
        *,
        frames_committed: int = 0,
        frames_quarantined: int = 0,
        segment_count: int = 1,
    ) -> SessionEnvelope:
        """Close a session, clear its read buffer, and persist its final WAL checkpoint."""
        with self._lock:
            slot = self._sessions.get(session_id)
            if slot is None:
                raise SessionIsolationError("SESSION_NOT_FOUND", f"Unknown session {session_id}")
            slot.buffer.clear()
            slot.inflight_bytes = 0
            slot.status = "CLOSED"
            self._wal.save_session_checkpoint(
                SessionCheckpoint(
                    session_id=slot.session_id,
                    account_id=slot.account_id,
                    bound_rule_version=slot.bound_rule_version,
                    bound_rule_generation=slot.bound_rule_generation,
                    status="CLOSED",
                    bytes_consumed=slot.total_bytes_drained,
                    frames_committed=frames_committed,
                    frames_quarantined=frames_quarantined,
                    segment_count=segment_count,
                    updated_at=_utc_now(),
                )
            )
            return self._to_envelope(slot)

    def get_session(self, session_id: str) -> SessionEnvelope | None:
        with self._lock:
            slot = self._sessions.get(session_id)
            return self._to_envelope(slot) if slot is not None else None

    def list_sessions(self) -> list[SessionEnvelope]:
        with self._lock:
            return [self._to_envelope(slot) for slot in self._sessions.values()]
