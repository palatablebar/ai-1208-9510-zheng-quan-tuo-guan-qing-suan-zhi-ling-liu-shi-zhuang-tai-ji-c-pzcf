"""Transfer buffer arbiter separating early-emit queries from atomic buffered transfers."""

from __future__ import annotations

import threading

from custody_settle_fsm.custody_sqlite_wal.contracts import (
    DuplicateIdempotencyConflictError,
    OptimisticLockConflictError,
    StaleRuleVersionError,
    WalStoreError,
)
from custody_settle_fsm.custody_sqlite_wal.service import CustodyWalStore
from custody_settle_fsm.headroom_limit_guard.service import HeadroomLimitGuard
from custody_settle_fsm.invalid_instr_vault.service import InvalidInstrVault
from custody_settle_fsm.settlement_flow_fsm.contracts import InstructionType, ParsedInstructionFrame

from .contracts import (
    BufferPolicyConfig,
    BufferedTransferEntry,
    ClearingDispatchEvent,
    DispatchLane,
)


class TransferBufferPolicy:
    """Arbitrates incremental early-emit queries vs buffered-validation monetary settlement."""

    def __init__(
        self,
        wal_store: CustodyWalStore,
        headroom_guard: HeadroomLimitGuard,
        vault: InvalidInstrVault,
        config: BufferPolicyConfig | None = None,
    ) -> None:
        self._wal = wal_store
        self._guard = headroom_guard
        self._vault = vault
        self._config = config or BufferPolicyConfig()
        self._lock = threading.RLock()
        self._pending: dict[str, list[BufferedTransferEntry]] = {}

    def pending_count(self, session_id: str) -> int:
        with self._lock:
            return len(self._pending.get(session_id, ()))

    def list_pending(self, session_id: str) -> list[BufferedTransferEntry]:
        with self._lock:
            return list(self._pending.get(session_id, ()))

    def stage_mutating_frame(
        self,
        *,
        session_id: str,
        bound_rule_version: int,
        frame: ParsedInstructionFrame,
    ) -> ClearingDispatchEvent:
        """Hold a closed mutating frame in the bounded validation buffer before commit."""
        if frame.is_readonly:
            return self.arbitrate_frame(
                session_id=session_id,
                bound_rule_version=bound_rule_version,
                frame=frame,
            )
        with self._lock:
            queue = self._pending.setdefault(session_id, [])
            if len(queue) >= self._config.max_pending_frames_per_session:
                record = self._vault.quarantine_conflict_replay(
                    session_id=session_id,
                    frame=frame,
                    idem_key=f"{frame.account_id}:{frame.cl_ord_id}:{frame.msg_type.value}",
                    rule_version=bound_rule_version,
                    reason_code="PENDING_BUFFER_FULL",
                    detail=f"Session pending buffer reached limit {self._config.max_pending_frames_per_session}",
                )
                return ClearingDispatchEvent(
                    lane=DispatchLane.QUARANTINED,
                    session_id=session_id,
                    account_id=frame.account_id,
                    cl_ord_id=frame.cl_ord_id,
                    msg_type=frame.msg_type.value,
                    rule_version=bound_rule_version,
                    accepted=False,
                    reason_code="PENDING_BUFFER_FULL",
                    detail=record.detail,
                    quarantine=record,
                )
            queue.append(
                BufferedTransferEntry(
                    session_id=session_id,
                    bound_rule_version=bound_rule_version,
                    frame=frame,
                )
            )
        return ClearingDispatchEvent(
            lane=DispatchLane.BUFFERED_STAGED,
            session_id=session_id,
            account_id=frame.account_id,
            cl_ord_id=frame.cl_ord_id,
            msg_type=frame.msg_type.value,
            rule_version=bound_rule_version,
            accepted=True,
            reason_code="STAGED_FOR_VALIDATION",
            detail="Mutating frame buffered awaiting atomic headroom validation",
            should_confirm_fsm=False,
        )

    def invalidate_stale_buffers(self, active_version: int) -> list[ClearingDispatchEvent]:
        """Evict and quarantine all uncommitted frames whose rule version is superseded."""
        blocked_events: list[ClearingDispatchEvent] = []
        with self._lock:
            for sid in list(self._pending):
                remaining: list[BufferedTransferEntry] = []
                for entry in self._pending[sid]:
                    if entry.bound_rule_version != active_version:
                        rec = self._vault.quarantine_stale_buffered_frame(
                            session_id=sid,
                            frame=entry.frame,
                            bound_version=entry.bound_rule_version,
                            active_version=active_version,
                        )
                        blocked_events.append(
                            ClearingDispatchEvent(
                                lane=DispatchLane.STALE_BLOCKED,
                                session_id=sid,
                                account_id=entry.frame.account_id,
                                cl_ord_id=entry.frame.cl_ord_id,
                                msg_type=entry.frame.msg_type.value,
                                rule_version=entry.bound_rule_version,
                                accepted=False,
                                reason_code="STALE_RULE_VERSION",
                                detail=rec.detail,
                                quarantine=rec,
                            )
                        )
                    else:
                        remaining.append(entry)
                if remaining:
                    self._pending[sid] = remaining
                else:
                    self._pending.pop(sid, None)
        return blocked_events

    def flush_pending(self, session_id: str) -> list[ClearingDispatchEvent]:
        """Validate and atomically commit all staged frames for a session in arrival order."""
        with self._lock:
            entries = self._pending.pop(session_id, [])
        events: list[ClearingDispatchEvent] = []
        for entry in entries:
            events.append(
                self.arbitrate_frame(
                    session_id=entry.session_id,
                    bound_rule_version=entry.bound_rule_version,
                    frame=entry.frame,
                )
            )
        return events

    def arbitrate_frame(
        self,
        *,
        session_id: str,
        bound_rule_version: int,
        frame: ParsedInstructionFrame,
    ) -> ClearingDispatchEvent:
        """Early-emit read-only queries; fully validate and atomically commit monetary frames."""
        if frame.is_readonly:
            snapshot = self._guard.inspect_headroom(frame.account_id, bound_rule_version)
            if snapshot is None:
                rec = self._vault.quarantine_conflict_replay(
                    session_id=session_id,
                    frame=frame,
                    idem_key=f"QRY:{frame.cl_ord_id}",
                    rule_version=bound_rule_version,
                    reason_code="ACCOUNT_NOT_FOUND",
                    detail=f"Balance query for unknown custody account {frame.account_id}",
                )
                return ClearingDispatchEvent(
                    lane=DispatchLane.QUARANTINED,
                    session_id=session_id,
                    account_id=frame.account_id,
                    cl_ord_id=frame.cl_ord_id,
                    msg_type=frame.msg_type.value,
                    rule_version=bound_rule_version,
                    accepted=False,
                    reason_code="ACCOUNT_NOT_FOUND",
                    detail=rec.detail,
                    quarantine=rec,
                )
            return ClearingDispatchEvent(
                lane=DispatchLane.EARLY_EMIT,
                session_id=session_id,
                account_id=frame.account_id,
                cl_ord_id=frame.cl_ord_id,
                msg_type=frame.msg_type.value,
                rule_version=snapshot.rule_version,
                accepted=True,
                reason_code="EARLY_EMIT_OK",
                detail="Read-only headroom query emitted immediately without write buffering",
                headroom_snapshot=snapshot,
            )

        verdict = self._guard.evaluate_instruction(frame, bound_rule_version)
        if not verdict.approved:
            rec = self._vault.quarantine_rejected_frame(
                session_id=session_id,
                frame=frame,
                verdict=verdict,
            )
            lane = (
                DispatchLane.STALE_BLOCKED
                if verdict.reason_code == "STALE_RULE_VERSION"
                else DispatchLane.QUARANTINED
            )
            return ClearingDispatchEvent(
                lane=lane,
                session_id=session_id,
                account_id=frame.account_id,
                cl_ord_id=frame.cl_ord_id,
                msg_type=frame.msg_type.value,
                rule_version=bound_rule_version,
                accepted=False,
                reason_code=verdict.reason_code,
                detail=verdict.detail,
                quarantine=rec,
            )

        if frame.msg_type == InstructionType.PRECHECK:
            snap = self._guard.inspect_headroom(frame.account_id, bound_rule_version)
            return ClearingDispatchEvent(
                lane=DispatchLane.BUFFERED_COMMIT,
                session_id=session_id,
                account_id=frame.account_id,
                cl_ord_id=frame.cl_ord_id,
                msg_type=frame.msg_type.value,
                rule_version=verdict.rule_version,
                accepted=True,
                reason_code="PRECHECK_APPROVED",
                detail=f"Precheck verified net debit {verdict.net_amount} within headroom",
                headroom_snapshot=snap,
                should_confirm_fsm=True,
            )

        try:
            voucher, _updated_acct = self._wal.apply_atomic_mutation(
                idem_key=verdict.idem_key,
                session_id=session_id,
                account_id=frame.account_id,
                cl_ord_id=frame.cl_ord_id,
                action=frame.msg_type.value,
                security_code=frame.security_code,
                currency=frame.currency,
                principal=verdict.principal,
                fee=verdict.fee,
                counterparty=verdict.counterparty,
                bound_rule_version=bound_rule_version,
                expected_revision=verdict.expected_account_revision,
                from_locked_reserve=verdict.from_locked_reserve,
            )
        except DuplicateIdempotencyConflictError as exc:
            rec = self._vault.quarantine_conflict_replay(
                session_id=session_id,
                frame=frame,
                idem_key=verdict.idem_key,
                rule_version=bound_rule_version,
                reason_code=exc.reason_code,
                detail=exc.message,
            )
            return ClearingDispatchEvent(
                lane=DispatchLane.QUARANTINED,
                session_id=session_id,
                account_id=frame.account_id,
                cl_ord_id=frame.cl_ord_id,
                msg_type=frame.msg_type.value,
                rule_version=bound_rule_version,
                accepted=False,
                reason_code=exc.reason_code,
                detail=exc.message,
                quarantine=rec,
            )
        except (StaleRuleVersionError, OptimisticLockConflictError, WalStoreError) as exc:
            rec = self._vault.quarantine_conflict_replay(
                session_id=session_id,
                frame=frame,
                idem_key=verdict.idem_key,
                rule_version=bound_rule_version,
                reason_code=exc.reason_code,
                detail=exc.message,
            )
            lane = (
                DispatchLane.STALE_BLOCKED
                if isinstance(exc, StaleRuleVersionError)
                else DispatchLane.QUARANTINED
            )
            return ClearingDispatchEvent(
                lane=lane,
                session_id=session_id,
                account_id=frame.account_id,
                cl_ord_id=frame.cl_ord_id,
                msg_type=frame.msg_type.value,
                rule_version=bound_rule_version,
                accepted=False,
                reason_code=exc.reason_code,
                detail=exc.message,
                quarantine=rec,
            )

        return ClearingDispatchEvent(
            lane=DispatchLane.BUFFERED_COMMIT,
            session_id=session_id,
            account_id=frame.account_id,
            cl_ord_id=frame.cl_ord_id,
            msg_type=frame.msg_type.value,
            rule_version=voucher.rule_version,
            accepted=True,
            reason_code="REPLAYED_IDEMPOTENT" if voucher.replayed else "COMMITTED_NET_VOUCHER",
            detail="Returned idempotent net voucher" if voucher.replayed else "Atomic net settlement voucher committed",
            voucher=voucher,
            replayed=voucher.replayed,
            should_confirm_fsm=not voucher.replayed,
        )
