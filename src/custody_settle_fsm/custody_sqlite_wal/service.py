"""SQLite WAL storage engine for custody accounts, rules, vouchers, and quarantine."""

from __future__ import annotations

import hashlib
import json
import sqlite3
import threading
import uuid
from datetime import datetime, timezone
from decimal import Decimal
from pathlib import Path
from typing import Any

from .contracts import (
    CustodyAccountSnapshot,
    DuplicateIdempotencyConflictError,
    IdempotencyLookupResult,
    NetSettlementVoucher,
    OptimisticLockConflictError,
    QuarantineRecord,
    RuleVersionSnapshot,
    SessionCheckpoint,
    StaleRuleVersionError,
    WalStoreError,
)


def _utc_now() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%fZ")


def _quant2(value: Decimal) -> str:
    return f"{value.quantize(Decimal('0.01'))}"


class CustodyWalStore:
    """Thread-safe SQLite WAL persistence layer for custody clearing state."""

    def __init__(self, db_path: str | Path) -> None:
        self._db_path = Path(db_path)
        self._db_path.parent.mkdir(parents=True, exist_ok=True)
        self._lock = threading.RLock()
        self._conn = sqlite3.connect(str(self._db_path), check_same_thread=False)
        self._conn.row_factory = sqlite3.Row
        # In-process cache of the active rule. Rule writes (publish/rollback) are
        # the only mutation path and they invalidate the cache, so per-byte hot
        # paths never pay a SQLite round-trip for the same rule twice.
        self._active_rule_cache: RuleVersionSnapshot | None = None
        self._rule_cache: dict[int, RuleVersionSnapshot] = {}
        self._configure_wal()
        self._init_schema()
        self._ensure_baseline_rule()

    @property
    def db_path(self) -> Path:
        return self._db_path

    def close(self) -> None:
        with self._lock:
            self._conn.close()

    def _configure_wal(self) -> None:
        with self._lock:
            self._conn.execute("PRAGMA journal_mode=WAL;")
            self._conn.execute("PRAGMA synchronous=NORMAL;")
            self._conn.execute("PRAGMA foreign_keys=ON;")
            self._conn.execute("PRAGMA busy_timeout=5000;")

    def _column_exists(self, table: str, column: str) -> bool:
        rows = self._conn.execute(f"PRAGMA table_info({table})").fetchall()
        return any(str(r["name"]) == column for r in rows)

    def _init_schema(self) -> None:
        schema_sql = """
        CREATE TABLE IF NOT EXISTS rule_versions (
            version INTEGER PRIMARY KEY,
            generation INTEGER NOT NULL DEFAULT 1,
            label TEXT NOT NULL,
            single_transfer_cap TEXT NOT NULL,
            intraday_account_cap TEXT NOT NULL,
            fee_bps TEXT NOT NULL,
            small_ticket_direct_limit TEXT NOT NULL,
            allow_direct_transfer INTEGER NOT NULL,
            supported_currencies TEXT NOT NULL,
            is_active INTEGER NOT NULL,
            created_at TEXT NOT NULL
        );
        CREATE TABLE IF NOT EXISTS custody_accounts (
            account_id TEXT PRIMARY KEY,
            account_name TEXT NOT NULL,
            currency TEXT NOT NULL,
            cash_balance TEXT NOT NULL,
            reserved_cash TEXT NOT NULL,
            intraday_settled TEXT NOT NULL,
            revision INTEGER NOT NULL,
            updated_at TEXT NOT NULL
        );
        CREATE TABLE IF NOT EXISTS session_checkpoints (
            session_id TEXT PRIMARY KEY,
            account_id TEXT NOT NULL,
            bound_rule_version INTEGER NOT NULL,
            bound_rule_generation INTEGER NOT NULL DEFAULT 1,
            status TEXT NOT NULL,
            bytes_consumed INTEGER NOT NULL,
            frames_committed INTEGER NOT NULL,
            frames_quarantined INTEGER NOT NULL,
            segment_count INTEGER NOT NULL,
            updated_at TEXT NOT NULL
        );
        CREATE TABLE IF NOT EXISTS net_vouchers (
            voucher_id TEXT PRIMARY KEY,
            idem_key TEXT UNIQUE NOT NULL,
            payload_digest TEXT NOT NULL,
            session_id TEXT NOT NULL,
            account_id TEXT NOT NULL,
            cl_ord_id TEXT NOT NULL,
            action TEXT NOT NULL,
            security_code TEXT NOT NULL,
            currency TEXT NOT NULL,
            principal TEXT NOT NULL,
            fee TEXT NOT NULL,
            net_amount TEXT NOT NULL,
            counterparty TEXT NOT NULL,
            rule_version INTEGER NOT NULL,
            rule_generation INTEGER NOT NULL DEFAULT 1,
            account_revision INTEGER NOT NULL,
            created_at TEXT NOT NULL
        );
        CREATE TABLE IF NOT EXISTS quarantine_ledger (
            record_id TEXT PRIMARY KEY,
            session_id TEXT NOT NULL,
            account_id TEXT NOT NULL,
            cl_ord_id TEXT NOT NULL,
            reason_code TEXT NOT NULL,
            detail TEXT NOT NULL,
            raw_snippet TEXT NOT NULL,
            byte_start INTEGER NOT NULL,
            byte_end INTEGER NOT NULL,
            rule_version INTEGER NOT NULL,
            rule_generation INTEGER NOT NULL DEFAULT 1,
            metadata_json TEXT NOT NULL,
            created_at TEXT NOT NULL
        );
        CREATE INDEX IF NOT EXISTS idx_vouchers_account ON net_vouchers(account_id, created_at);
        CREATE INDEX IF NOT EXISTS idx_quarantine_session ON quarantine_ledger(session_id, created_at);
        """
        with self._lock:
            self._conn.executescript(schema_sql)
            # Migrate pre-generation databases: existing rows belong to generation 1.
            if not self._column_exists("rule_versions", "generation"):
                self._conn.execute("ALTER TABLE rule_versions ADD COLUMN generation INTEGER NOT NULL DEFAULT 1")
            if not self._column_exists("session_checkpoints", "bound_rule_generation"):
                self._conn.execute(
                    "ALTER TABLE session_checkpoints ADD COLUMN bound_rule_generation INTEGER NOT NULL DEFAULT 1"
                )
            if not self._column_exists("net_vouchers", "rule_generation"):
                self._conn.execute(
                    "ALTER TABLE net_vouchers ADD COLUMN rule_generation INTEGER NOT NULL DEFAULT 1"
                )
            if not self._column_exists("quarantine_ledger", "rule_generation"):
                self._conn.execute(
                    "ALTER TABLE quarantine_ledger ADD COLUMN rule_generation INTEGER NOT NULL DEFAULT 1"
                )
            self._conn.commit()

    def _ensure_baseline_rule(self) -> None:
        with self._lock:
            row = self._conn.execute("SELECT COUNT(*) AS cnt FROM rule_versions").fetchone()
            if row and int(row["cnt"]) == 0:
                self._conn.execute(
                    """
                    INSERT INTO rule_versions (
                        version, generation, label, single_transfer_cap, intraday_account_cap,
                        fee_bps, small_ticket_direct_limit, allow_direct_transfer,
                        supported_currencies, is_active, created_at
                    ) VALUES (1, 1, ?, ?, ?, ?, ?, ?, ?, 1, ?)
                    """,
                    (
                        "baseline-intraday-v1",
                        "5000000.00",
                        "20000000.00",
                        "2.50",
                        "50000.00",
                        0,
                        json.dumps(["CNY", "HKD", "USD"]),
                        _utc_now(),
                    ),
                )
                self._conn.commit()
            self._active_rule_cache = None
            self._rule_cache.clear()

    def _invalidate_rule_cache(self) -> None:
        self._active_rule_cache = None
        self._rule_cache.clear()

    def _row_to_rule(self, row: sqlite3.Row) -> RuleVersionSnapshot:
        try:
            generation = int(row["generation"])
        except (IndexError, KeyError):
            generation = 1
        return RuleVersionSnapshot(
            version=int(row["version"]),
            generation=generation,
            label=str(row["label"]),
            single_transfer_cap=Decimal(str(row["single_transfer_cap"])),
            intraday_account_cap=Decimal(str(row["intraday_account_cap"])),
            fee_bps=Decimal(str(row["fee_bps"])),
            small_ticket_direct_limit=Decimal(str(row["small_ticket_direct_limit"])),
            allow_direct_transfer=bool(row["allow_direct_transfer"]),
            supported_currencies=tuple(json.loads(str(row["supported_currencies"]))),
            is_active=bool(row["is_active"]),
            created_at=str(row["created_at"]),
        )

    def _row_to_account(self, row: sqlite3.Row) -> CustodyAccountSnapshot:
        return CustodyAccountSnapshot(
            account_id=str(row["account_id"]),
            account_name=str(row["account_name"]),
            currency=str(row["currency"]),
            cash_balance=Decimal(str(row["cash_balance"])),
            reserved_cash=Decimal(str(row["reserved_cash"])),
            intraday_settled=Decimal(str(row["intraday_settled"])),
            revision=int(row["revision"]),
            updated_at=str(row["updated_at"]),
        )

    def _row_to_voucher(self, row: sqlite3.Row, *, replayed: bool = False) -> NetSettlementVoucher:
        try:
            rule_generation = int(row["rule_generation"])
        except (IndexError, KeyError):
            rule_generation = 1
        return NetSettlementVoucher(
            voucher_id=str(row["voucher_id"]),
            idem_key=str(row["idem_key"]),
            payload_digest=str(row["payload_digest"]),
            session_id=str(row["session_id"]),
            account_id=str(row["account_id"]),
            cl_ord_id=str(row["cl_ord_id"]),
            action=str(row["action"]),
            security_code=str(row["security_code"]),
            currency=str(row["currency"]),
            principal=Decimal(str(row["principal"])),
            fee=Decimal(str(row["fee"])),
            net_amount=Decimal(str(row["net_amount"])),
            counterparty=str(row["counterparty"]),
            rule_version=int(row["rule_version"]),
            account_revision=int(row["account_revision"]),
            created_at=str(row["created_at"]),
            replayed=replayed,
            rule_generation=rule_generation,
        )

    def get_active_rule(self) -> RuleVersionSnapshot:
        with self._lock:
            cached = self._active_rule_cache
            if cached is not None:
                return cached
            row = self._conn.execute(
                "SELECT * FROM rule_versions WHERE is_active = 1 ORDER BY generation DESC, version DESC LIMIT 1"
            ).fetchone()
            if row is None:
                raise WalStoreError("NO_ACTIVE_RULE", "No active rule version exists in WAL store")
            snapshot = self._row_to_rule(row)
            self._active_rule_cache = snapshot
            self._rule_cache[snapshot.version] = snapshot
            return snapshot

    def get_rule_version(self, version: int) -> RuleVersionSnapshot | None:
        with self._lock:
            cached = self._rule_cache.get(version)
            if cached is not None:
                return cached
            row = self._conn.execute("SELECT * FROM rule_versions WHERE version = ?", (version,)).fetchone()
            if row is None:
                return None
            snapshot = self._row_to_rule(row)
            self._rule_cache[version] = snapshot
            return snapshot

    def list_rule_versions(self) -> list[RuleVersionSnapshot]:
        with self._lock:
            rows = self._conn.execute("SELECT * FROM rule_versions ORDER BY version ASC").fetchall()
            return [self._row_to_rule(r) for r in rows]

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
    ) -> RuleVersionSnapshot:
        if single_transfer_cap <= Decimal("0") or intraday_account_cap < single_transfer_cap:
            raise WalStoreError("INVALID_RULE_LIMITS", "Clearing caps must be positive and coherent")
        if fee_bps < Decimal("0"):
            raise WalStoreError("INVALID_FEE_BPS", "Fee basis points cannot be negative")
        now = _utc_now()
        with self._lock:
            cur = self._conn.execute(
                "SELECT COALESCE(MAX(version), 0) AS max_ver, COALESCE(MAX(generation), 0) AS max_gen FROM rule_versions"
            ).fetchone()
            next_ver = int(cur["max_ver"]) + 1
            next_gen = int(cur["max_gen"]) + 1
            self._conn.execute("UPDATE rule_versions SET is_active = 0 WHERE is_active = 1")
            self._conn.execute(
                """
                INSERT INTO rule_versions (
                    version, generation, label, single_transfer_cap, intraday_account_cap,
                    fee_bps, small_ticket_direct_limit, allow_direct_transfer,
                    supported_currencies, is_active, created_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, 1, ?)
                """,
                (
                    next_ver,
                    next_gen,
                    label,
                    _quant2(single_transfer_cap),
                    _quant2(intraday_account_cap),
                    _quant2(fee_bps),
                    _quant2(small_ticket_direct_limit),
                    1 if allow_direct_transfer else 0,
                    json.dumps(list(supported_currencies)),
                    now,
                ),
            )
            self._conn.execute(
                """
                UPDATE session_checkpoints
                SET status = 'STALE_VERSION', updated_at = ?
                WHERE status = 'OPEN' AND bound_rule_generation != ?
                """,
                (now, next_gen),
            )
            self._invalidate_rule_cache()
            self._conn.commit()
            return self.get_active_rule()

    def rollback_rule_version(self, target_version: int) -> RuleVersionSnapshot:
        """Reactivate a historical rule version under a brand-new, never-reused generation.

        The version number may return to an older value, but the generation
        boundary always advances, so sessions bound to earlier generations stay
        stale even when their bound version number matches the rolled-back rule.
        """
        now = _utc_now()
        with self._lock:
            target = self._conn.execute(
                "SELECT * FROM rule_versions WHERE version = ?", (target_version,)
            ).fetchone()
            if target is None:
                raise WalStoreError("RULE_VERSION_NOT_FOUND", f"Rule version {target_version} does not exist")
            gen_cur = self._conn.execute(
                "SELECT COALESCE(MAX(generation), 0) AS max_gen FROM rule_versions"
            ).fetchone()
            next_gen = int(gen_cur["max_gen"]) + 1
            self._conn.execute("UPDATE rule_versions SET is_active = 0 WHERE is_active = 1")
            self._conn.execute(
                "UPDATE rule_versions SET is_active = 1, generation = ? WHERE version = ?",
                (next_gen, target_version),
            )
            self._conn.execute(
                """
                UPDATE session_checkpoints
                SET status = 'STALE_VERSION', updated_at = ?
                WHERE status = 'OPEN' AND bound_rule_generation != ?
                """,
                (now, next_gen),
            )
            self._invalidate_rule_cache()
            self._conn.commit()
            return self.get_active_rule()

    def upsert_account(
        self,
        *,
        account_id: str,
        account_name: str,
        currency: str,
        cash_balance: Decimal,
        reserved_cash: Decimal = Decimal("0.00"),
    ) -> CustodyAccountSnapshot:
        if cash_balance < Decimal("0") or reserved_cash < Decimal("0") or reserved_cash > cash_balance:
            raise WalStoreError("INVALID_ACCOUNT_BALANCE", "Cash balance and reserved cash must be non-negative")
        now = _utc_now()
        with self._lock:
            existing = self._conn.execute(
                "SELECT revision FROM custody_accounts WHERE account_id = ?", (account_id,)
            ).fetchone()
            if existing is None:
                self._conn.execute(
                    """
                    INSERT INTO custody_accounts (
                        account_id, account_name, currency, cash_balance,
                        reserved_cash, intraday_settled, revision, updated_at
                    ) VALUES (?, ?, ?, ?, ?, '0.00', 1, ?)
                    """,
                    (account_id, account_name, currency.upper(), _quant2(cash_balance), _quant2(reserved_cash), now),
                )
            else:
                next_rev = int(existing["revision"]) + 1
                self._conn.execute(
                    """
                    UPDATE custody_accounts
                    SET account_name = ?, currency = ?, cash_balance = ?,
                        reserved_cash = ?, revision = ?, updated_at = ?
                    WHERE account_id = ?
                    """,
                    (
                        account_name,
                        currency.upper(),
                        _quant2(cash_balance),
                        _quant2(reserved_cash),
                        next_rev,
                        now,
                        account_id,
                    ),
                )
            self._conn.commit()
            account = self.get_account(account_id)
            assert account is not None
            return account

    def get_account(self, account_id: str) -> CustodyAccountSnapshot | None:
        with self._lock:
            row = self._conn.execute(
                "SELECT * FROM custody_accounts WHERE account_id = ?", (account_id,)
            ).fetchone()
            return self._row_to_account(row) if row is not None else None

    def list_accounts(self) -> list[CustodyAccountSnapshot]:
        with self._lock:
            rows = self._conn.execute("SELECT * FROM custody_accounts ORDER BY account_id ASC").fetchall()
            return [self._row_to_account(r) for r in rows]

    def save_session_checkpoint(self, checkpoint: SessionCheckpoint) -> SessionCheckpoint:
        with self._lock:
            self._conn.execute(
                """
                INSERT INTO session_checkpoints (
                    session_id, account_id, bound_rule_version, bound_rule_generation, status,
                    bytes_consumed, frames_committed, frames_quarantined, segment_count, updated_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(session_id) DO UPDATE SET
                    status = excluded.status,
                    bytes_consumed = excluded.bytes_consumed,
                    frames_committed = excluded.frames_committed,
                    frames_quarantined = excluded.frames_quarantined,
                    segment_count = excluded.segment_count,
                    updated_at = excluded.updated_at
                """,
                (
                    checkpoint.session_id,
                    checkpoint.account_id,
                    checkpoint.bound_rule_version,
                    checkpoint.bound_rule_generation,
                    checkpoint.status,
                    checkpoint.bytes_consumed,
                    checkpoint.frames_committed,
                    checkpoint.frames_quarantined,
                    checkpoint.segment_count,
                    checkpoint.updated_at,
                ),
            )
            self._conn.commit()
            return checkpoint

    def get_session_checkpoint(self, session_id: str) -> SessionCheckpoint | None:
        with self._lock:
            row = self._conn.execute(
                "SELECT * FROM session_checkpoints WHERE session_id = ?", (session_id,)
            ).fetchone()
            if row is None:
                return None
            try:
                bound_generation = int(row["bound_rule_generation"])
            except (IndexError, KeyError):
                bound_generation = 1
            return SessionCheckpoint(
                session_id=str(row["session_id"]),
                account_id=str(row["account_id"]),
                bound_rule_version=int(row["bound_rule_version"]),
                bound_rule_generation=bound_generation,
                status=str(row["status"]),
                bytes_consumed=int(row["bytes_consumed"]),
                frames_committed=int(row["frames_committed"]),
                frames_quarantined=int(row["frames_quarantined"]),
                segment_count=int(row["segment_count"]),
                updated_at=str(row["updated_at"]),
            )

    @staticmethod
    def compute_payload_digest(
        *,
        account_id: str,
        cl_ord_id: str,
        action: str,
        security_code: str,
        currency: str,
        principal: Decimal,
        fee: Decimal,
        counterparty: str,
    ) -> str:
        canonical = "|".join(
            [
                account_id,
                cl_ord_id,
                action,
                security_code,
                currency,
                _quant2(principal),
                _quant2(fee),
                counterparty,
            ]
        )
        return hashlib.sha256(canonical.encode("utf-8")).hexdigest()[:24]

    def lookup_idempotency(self, idem_key: str, payload_digest: str) -> IdempotencyLookupResult:
        with self._lock:
            row = self._conn.execute("SELECT * FROM net_vouchers WHERE idem_key = ?", (idem_key,)).fetchone()
            if row is None:
                return IdempotencyLookupResult(found=False)
            if str(row["payload_digest"]) != payload_digest:
                return IdempotencyLookupResult(found=True, voucher=self._row_to_voucher(row), conflict=True)
            return IdempotencyLookupResult(found=True, voucher=self._row_to_voucher(row, replayed=True), conflict=False)

    def apply_atomic_mutation(
        self,
        *,
        idem_key: str,
        session_id: str,
        account_id: str,
        cl_ord_id: str,
        action: str,
        security_code: str,
        currency: str,
        principal: Decimal,
        fee: Decimal,
        counterparty: str,
        bound_rule_version: int,
        expected_revision: int,
        from_locked_reserve: bool = False,
        bound_rule_generation: int | None = None,
    ) -> tuple[NetSettlementVoucher, CustodyAccountSnapshot]:
        """Atomically execute LOCK/RELEASE/TRANSFER/REVERSAL with optimistic lock and idempotency."""
        net_amount = (principal + fee).quantize(Decimal("0.01"))
        digest = self.compute_payload_digest(
            account_id=account_id,
            cl_ord_id=cl_ord_id,
            action=action,
            security_code=security_code,
            currency=currency,
            principal=principal,
            fee=fee,
            counterparty=counterparty,
        )
        now = _utc_now()
        with self._lock:
            self._conn.execute("BEGIN IMMEDIATE")
            try:
                existing = self._conn.execute(
                    "SELECT * FROM net_vouchers WHERE idem_key = ?", (idem_key,)
                ).fetchone()
                if existing is not None:
                    if str(existing["payload_digest"]) != digest:
                        self._conn.rollback()
                        raise DuplicateIdempotencyConflictError(idem_key, str(existing["payload_digest"]), digest)
                    acct_row = self._conn.execute(
                        "SELECT * FROM custody_accounts WHERE account_id = ?", (account_id,)
                    ).fetchone()
                    self._conn.rollback()
                    if acct_row is None:
                        raise WalStoreError("ACCOUNT_NOT_FOUND", f"Account {account_id} not found")
                    return self._row_to_voucher(existing, replayed=True), self._row_to_account(acct_row)

                active_rule = self.get_active_rule()
                # Authoritative freshness boundary: the rule generation advances on
                # every publish AND rollback, so equal version numbers after a
                # rollback can never resurrect a stale session.
                session_generation = (
                    bound_rule_generation if bound_rule_generation is not None else active_rule.generation
                )
                if bound_rule_version != active_rule.version or session_generation != active_rule.generation:
                    self._conn.rollback()
                    raise StaleRuleVersionError(
                        bound_rule_version,
                        active_rule.version,
                        session_generation=session_generation,
                        active_generation=active_rule.generation,
                    )

                acct_row = self._conn.execute(
                    "SELECT * FROM custody_accounts WHERE account_id = ?", (account_id,)
                ).fetchone()
                if acct_row is None:
                    self._conn.rollback()
                    raise WalStoreError("ACCOUNT_NOT_FOUND", f"Account {account_id} not found")
                acct = self._row_to_account(acct_row)
                if acct.revision != expected_revision:
                    self._conn.rollback()
                    raise OptimisticLockConflictError(account_id, expected_revision, acct.revision)

                new_cash = acct.cash_balance
                new_reserved = acct.reserved_cash
                new_intraday = acct.intraday_settled

                if action == "LOCK":
                    if net_amount > acct.available_cash:
                        self._conn.rollback()
                        raise WalStoreError("HEADROOM_EXCEEDED", "Insufficient available cash for lock reserve")
                    new_reserved = acct.reserved_cash + net_amount
                elif action == "RELEASE":
                    if net_amount > acct.reserved_cash:
                        self._conn.rollback()
                        raise WalStoreError("RESERVE_UNDERFLOW", "Release exceeds reserved cash")
                    new_reserved = acct.reserved_cash - net_amount
                elif action == "TRANSFER":
                    if from_locked_reserve:
                        if net_amount > acct.reserved_cash or net_amount > acct.cash_balance:
                            self._conn.rollback()
                            raise WalStoreError("RESERVE_UNDERFLOW", "Transfer exceeds locked reserve")
                        new_reserved = acct.reserved_cash - net_amount
                        new_cash = acct.cash_balance - net_amount
                    else:
                        if net_amount > acct.available_cash:
                            self._conn.rollback()
                            raise WalStoreError("HEADROOM_EXCEEDED", "Insufficient available cash for transfer")
                        new_cash = acct.cash_balance - net_amount
                    new_intraday = acct.intraday_settled + principal
                elif action == "REVERSAL":
                    new_cash = acct.cash_balance + net_amount
                    new_intraday = max(Decimal("0.00"), acct.intraday_settled - principal)
                else:
                    self._conn.rollback()
                    raise WalStoreError("UNSUPPORTED_ACTION", f"Unsupported ledger action {action}")

                next_rev = acct.revision + 1
                cur = self._conn.execute(
                    """
                    UPDATE custody_accounts
                    SET cash_balance = ?, reserved_cash = ?, intraday_settled = ?,
                        revision = ?, updated_at = ?
                    WHERE account_id = ? AND revision = ?
                    """,
                    (
                        _quant2(new_cash),
                        _quant2(new_reserved),
                        _quant2(new_intraday),
                        next_rev,
                        now,
                        account_id,
                        expected_revision,
                    ),
                )
                if cur.rowcount != 1:
                    self._conn.rollback()
                    raise OptimisticLockConflictError(account_id, expected_revision, acct.revision)

                voucher_id = f"VCH-{uuid.uuid4().hex[:12].upper()}"
                self._conn.execute(
                    """
                    INSERT INTO net_vouchers (
                        voucher_id, idem_key, payload_digest, session_id, account_id,
                        cl_ord_id, action, security_code, currency, principal, fee,
                        net_amount, counterparty, rule_version, rule_generation,
                        account_revision, created_at
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        voucher_id,
                        idem_key,
                        digest,
                        session_id,
                        account_id,
                        cl_ord_id,
                        action,
                        security_code,
                        currency,
                        _quant2(principal),
                        _quant2(fee),
                        _quant2(net_amount),
                        counterparty,
                        bound_rule_version,
                        active_rule.generation,
                        next_rev,
                        now,
                    ),
                )
                self._conn.commit()
                v_row = self._conn.execute("SELECT * FROM net_vouchers WHERE voucher_id = ?", (voucher_id,)).fetchone()
                a_row = self._conn.execute(
                    "SELECT * FROM custody_accounts WHERE account_id = ?", (account_id,)
                ).fetchone()
                assert v_row is not None and a_row is not None
                return self._row_to_voucher(v_row), self._row_to_account(a_row)
            except Exception:
                if self._conn.in_transaction:
                    self._conn.rollback()
                raise

    def record_quarantine(
        self,
        *,
        session_id: str,
        account_id: str,
        cl_ord_id: str,
        reason_code: str,
        detail: str,
        raw_snippet: str,
        byte_start: int,
        byte_end: int,
        rule_version: int,
        metadata: dict[str, Any] | None = None,
        rule_generation: int | None = None,
    ) -> QuarantineRecord:
        now = _utc_now()
        record_id = f"QRN-{uuid.uuid4().hex[:12].upper()}"
        meta = dict(metadata or {})
        if rule_generation is None:
            rule_generation = self.get_active_rule().generation
        with self._lock:
            self._conn.execute(
                """
                INSERT INTO quarantine_ledger (
                    record_id, session_id, account_id, cl_ord_id, reason_code,
                    detail, raw_snippet, byte_start, byte_end, rule_version,
                    rule_generation, metadata_json, created_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    record_id,
                    session_id,
                    account_id,
                    cl_ord_id,
                    reason_code,
                    detail,
                    raw_snippet[:512],
                    byte_start,
                    byte_end,
                    rule_version,
                    rule_generation,
                    json.dumps(meta, ensure_ascii=False),
                    now,
                ),
            )
            self._conn.commit()
        return QuarantineRecord(
            record_id=record_id,
            session_id=session_id,
            account_id=account_id,
            cl_ord_id=cl_ord_id,
            reason_code=reason_code,
            detail=detail,
            raw_snippet=raw_snippet[:512],
            byte_start=byte_start,
            byte_end=byte_end,
            rule_version=rule_version,
            created_at=now,
            metadata=meta,
            rule_generation=rule_generation,
        )

    def list_vouchers(self, account_id: str | None = None, limit: int = 200) -> list[NetSettlementVoucher]:
        with self._lock:
            if account_id:
                rows = self._conn.execute(
                    "SELECT * FROM net_vouchers WHERE account_id = ? ORDER BY rowid ASC LIMIT ?",
                    (account_id, limit),
                ).fetchall()
            else:
                rows = self._conn.execute(
                    "SELECT * FROM net_vouchers ORDER BY rowid ASC LIMIT ?", (limit,)
                ).fetchall()
            return [self._row_to_voucher(r) for r in rows]

    def list_quarantine(self, session_id: str | None = None, limit: int = 200) -> list[QuarantineRecord]:
        with self._lock:
            if session_id:
                rows = self._conn.execute(
                    "SELECT * FROM quarantine_ledger WHERE session_id = ? ORDER BY rowid ASC LIMIT ?",
                    (session_id, limit),
                ).fetchall()
            else:
                rows = self._conn.execute(
                    "SELECT * FROM quarantine_ledger ORDER BY rowid ASC LIMIT ?", (limit,)
                ).fetchall()
            return [
                QuarantineRecord(
                    record_id=str(r["record_id"]),
                    session_id=str(r["session_id"]),
                    account_id=str(r["account_id"]),
                    cl_ord_id=str(r["cl_ord_id"]),
                    reason_code=str(r["reason_code"]),
                    detail=str(r["detail"]),
                    raw_snippet=str(r["raw_snippet"]),
                    byte_start=int(r["byte_start"]),
                    byte_end=int(r["byte_end"]),
                    rule_version=int(r["rule_version"]),
                    created_at=str(r["created_at"]),
                    metadata=json.loads(str(r["metadata_json"])),
                    rule_generation=(
                        int(r["rule_generation"]) if "rule_generation" in r.keys() else 1
                    ),
                )
                for r in rows
            ]

    def health_summary(self) -> dict[str, Any]:
        with self._lock:
            mode = str(self._conn.execute("PRAGMA journal_mode;").fetchone()[0])
            acct_cnt = int(self._conn.execute("SELECT COUNT(*) FROM custody_accounts").fetchone()[0])
            vch_cnt = int(self._conn.execute("SELECT COUNT(*) FROM net_vouchers").fetchone()[0])
            qrn_cnt = int(self._conn.execute("SELECT COUNT(*) FROM quarantine_ledger").fetchone()[0])
            active = self.get_active_rule()
            return {
                "journal_mode": mode,
                "active_rule_version": active.version,
                "active_rule_generation": active.generation,
                "active_rule_label": active.label,
                "accounts": acct_cnt,
                "vouchers": vch_cnt,
                "quarantined": qrn_cnt,
            }
