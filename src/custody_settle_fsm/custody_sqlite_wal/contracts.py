"""Data contracts and typed exceptions for the SQLite WAL custody ledger."""

from __future__ import annotations

from dataclasses import dataclass, field
from decimal import Decimal
from typing import Any


class WalStoreError(RuntimeError):
    """Base error raised by the SQLite WAL persistence layer."""

    def __init__(self, reason_code: str, message: str) -> None:
        super().__init__(message)
        self.reason_code = reason_code
        self.message = message


class OptimisticLockConflictError(WalStoreError):
    """Raised when an account mutation presents a stale revision number."""

    def __init__(self, account_id: str, expected_rev: int, actual_rev: int) -> None:
        self.account_id = account_id
        self.expected_rev = expected_rev
        self.actual_rev = actual_rev
        super().__init__(
            "OPTIMISTIC_LOCK_CONFLICT",
            f"Account {account_id} revision mismatch: expected {expected_rev}, actual {actual_rev}",
        )


class DuplicateIdempotencyConflictError(WalStoreError):
    """Raised when an idempotency key is replayed with conflicting payload parameters."""

    def __init__(self, idem_key: str, existing_digest: str, incoming_digest: str) -> None:
        self.idem_key = idem_key
        self.existing_digest = existing_digest
        self.incoming_digest = incoming_digest
        super().__init__(
            "DUPLICATE_IDEM_CONFLICT",
            f"Idempotency key {idem_key} payload digest mismatch",
        )


class StaleRuleVersionError(WalStoreError):
    """Raised when an operation attempts to commit under a superseded rule generation."""

    def __init__(
        self,
        session_version: int,
        active_version: int,
        *,
        session_generation: int = 1,
        active_generation: int = 1,
    ) -> None:
        self.session_version = session_version
        self.active_version = active_version
        self.session_generation = session_generation
        self.active_generation = active_generation
        super().__init__(
            "STALE_RULE_VERSION",
            f"Session rule generation {session_generation} (v{session_version}) superseded by active "
            f"generation {active_generation} (v{active_version})",
        )


@dataclass(frozen=True)
class RuleVersionSnapshot:
    """Immutable snapshot of clearing limits and fee parameters for a version."""

    version: int
    label: str
    single_transfer_cap: Decimal
    intraday_account_cap: Decimal
    fee_bps: Decimal
    small_ticket_direct_limit: Decimal
    allow_direct_transfer: bool
    supported_currencies: tuple[str, ...]
    is_active: bool
    created_at: str
    # Monotonic, never-reused boundary token: every publish AND rollback opens a
    # new generation, so rolling back to an old version number cannot revive
    # sessions bound to an earlier generation.
    generation: int = 1

    def to_dict(self) -> dict[str, Any]:
        return {
            "version": self.version,
            "generation": self.generation,
            "label": self.label,
            "single_transfer_cap": str(self.single_transfer_cap),
            "intraday_account_cap": str(self.intraday_account_cap),
            "fee_bps": str(self.fee_bps),
            "small_ticket_direct_limit": str(self.small_ticket_direct_limit),
            "allow_direct_transfer": self.allow_direct_transfer,
            "supported_currencies": list(self.supported_currencies),
            "is_active": self.is_active,
            "created_at": self.created_at,
        }


@dataclass(frozen=True)
class CustodyAccountSnapshot:
    """Point-in-time custody account balance and optimistic lock revision."""

    account_id: str
    account_name: str
    currency: str
    cash_balance: Decimal
    reserved_cash: Decimal
    intraday_settled: Decimal
    revision: int
    updated_at: str

    @property
    def available_cash(self) -> Decimal:
        return self.cash_balance - self.reserved_cash

    def to_dict(self) -> dict[str, Any]:
        return {
            "account_id": self.account_id,
            "account_name": self.account_name,
            "currency": self.currency,
            "cash_balance": str(self.cash_balance),
            "reserved_cash": str(self.reserved_cash),
            "available_cash": str(self.available_cash),
            "intraday_settled": str(self.intraday_settled),
            "revision": self.revision,
            "updated_at": self.updated_at,
        }


@dataclass(frozen=True)
class SessionCheckpoint:
    """Persisted checkpoint metadata for a streaming custody clearing session."""

    session_id: str
    account_id: str
    bound_rule_version: int
    status: str
    bytes_consumed: int
    frames_committed: int
    frames_quarantined: int
    segment_count: int
    updated_at: str
    # Rule generation pinned when the session opened; authoritative freshness
    # boundary across both publishes and rollbacks.
    bound_rule_generation: int = 1

    def to_dict(self) -> dict[str, Any]:
        return {
            "session_id": self.session_id,
            "account_id": self.account_id,
            "bound_rule_version": self.bound_rule_version,
            "bound_rule_generation": self.bound_rule_generation,
            "status": self.status,
            "bytes_consumed": self.bytes_consumed,
            "frames_committed": self.frames_committed,
            "frames_quarantined": self.frames_quarantined,
            "segment_count": self.segment_count,
            "updated_at": self.updated_at,
        }


@dataclass(frozen=True)
class NetSettlementVoucher:
    """Committed atomic net settlement voucher stored in the WAL journal."""

    voucher_id: str
    idem_key: str
    payload_digest: str
    session_id: str
    account_id: str
    cl_ord_id: str
    action: str
    security_code: str
    currency: str
    principal: Decimal
    fee: Decimal
    net_amount: Decimal
    counterparty: str
    rule_version: int
    account_revision: int
    created_at: str
    replayed: bool = False
    rule_generation: int = 1

    def to_dict(self) -> dict[str, Any]:
        return {
            "voucher_id": self.voucher_id,
            "idem_key": self.idem_key,
            "session_id": self.session_id,
            "account_id": self.account_id,
            "cl_ord_id": self.cl_ord_id,
            "action": self.action,
            "security_code": self.security_code,
            "currency": self.currency,
            "principal": str(self.principal),
            "fee": str(self.fee),
            "net_amount": str(self.net_amount),
            "counterparty": self.counterparty,
            "rule_version": self.rule_version,
            "rule_generation": self.rule_generation,
            "account_revision": self.account_revision,
            "created_at": self.created_at,
            "replayed": self.replayed,
        }


@dataclass(frozen=True)
class IdempotencyLookupResult:
    """Result of checking an idempotency key against existing journal rows."""

    found: bool
    voucher: NetSettlementVoucher | None = None
    conflict: bool = False


@dataclass(frozen=True)
class QuarantineRecord:
    """Persisted record of a rejected, malformed, or stale instruction frame."""

    record_id: str
    session_id: str
    account_id: str
    cl_ord_id: str
    reason_code: str
    detail: str
    raw_snippet: str
    byte_start: int
    byte_end: int
    rule_version: int
    created_at: str
    metadata: dict[str, Any] = field(default_factory=dict)
    rule_generation: int = 1

    def to_dict(self) -> dict[str, Any]:
        return {
            "record_id": self.record_id,
            "session_id": self.session_id,
            "account_id": self.account_id,
            "cl_ord_id": self.cl_ord_id,
            "reason_code": self.reason_code,
            "detail": self.detail,
            "raw_snippet": self.raw_snippet,
            "byte_start": self.byte_start,
            "byte_end": self.byte_end,
            "rule_version": self.rule_version,
            "rule_generation": self.rule_generation,
            "created_at": self.created_at,
            "metadata": dict(self.metadata),
        }
