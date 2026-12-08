"""Strict Decimal amount parsing, fee pricing, and headroom circuit-breaker service."""

from __future__ import annotations

import re
from decimal import Decimal, InvalidOperation, ROUND_HALF_UP
from typing import Any

from custody_settle_fsm.custody_sqlite_wal.service import CustodyWalStore
from custody_settle_fsm.settlement_flow_fsm.contracts import InstructionType, ParsedInstructionFrame

from .contracts import AccountHeadroomSummary, DecimalParseError, HeadroomVerdict

_PLAIN_DEC_RE = re.compile(r"^\d+(?:\.\d+)?$")
_GROUPED_DEC_RE = re.compile(r"^\d{1,3}(?:,\d{3})+(?:\.\d+)?$")
_BPS_DENOM = Decimal("10000")
_CENT = Decimal("0.01")
_ZERO = Decimal("0.00")


def parse_strict_decimal(raw_value: Any) -> Decimal:
    """Parse a positive monetary amount from canonical or thousand-grouped Decimal string."""
    if isinstance(raw_value, bool) or raw_value is None:
        raise DecimalParseError("INVALID_DECIMAL_AMOUNT", raw_value, "Monetary amount is missing")
    if isinstance(raw_value, float):
        raise DecimalParseError(
            "DECIMAL_FLOAT_REJECTED",
            raw_value,
            "Binary float amounts are prohibited; encode money as Decimal strings",
        )
    if isinstance(raw_value, Decimal):
        val = raw_value
    elif isinstance(raw_value, int):
        val = Decimal(raw_value)
    elif isinstance(raw_value, str):
        cleaned = raw_value.strip()
        if not cleaned:
            raise DecimalParseError("INVALID_DECIMAL_AMOUNT", raw_value, "Empty monetary string")
        if "," in cleaned:
            if not _GROUPED_DEC_RE.fullmatch(cleaned):
                raise DecimalParseError(
                    "INVALID_DECIMAL_AMOUNT",
                    raw_value,
                    f"Malformed thousand-grouped amount {raw_value!r}",
                )
            cleaned = cleaned.replace(",", "")
        elif not _PLAIN_DEC_RE.fullmatch(cleaned):
            raise DecimalParseError(
                "INVALID_DECIMAL_AMOUNT",
                raw_value,
                f"Invalid monetary Decimal string {raw_value!r}",
            )
        try:
            val = Decimal(cleaned)
        except InvalidOperation as exc:
            raise DecimalParseError("INVALID_DECIMAL_AMOUNT", raw_value, str(exc)) from exc
    else:
        raise DecimalParseError("INVALID_DECIMAL_AMOUNT", raw_value, f"Unsupported amount type {type(raw_value).__name__}")

    if not val.is_finite() or val <= Decimal("0"):
        raise DecimalParseError("INVALID_DECIMAL_AMOUNT", raw_value, "Amount must be finite and strictly positive")
    exp = val.as_tuple().exponent
    if isinstance(exp, int) and exp < -2:
        raise DecimalParseError(
            "DECIMAL_SCALE_EXCEEDED",
            raw_value,
            f"Amount {raw_value!r} exceeds 2 decimal places settlement precision",
        )
    return val.quantize(_CENT)


def compute_clearing_fee(principal: Decimal, fee_bps: Decimal) -> Decimal:
    """Compute exact clearing fee in cents using ROUND_HALF_UP."""
    return (principal * fee_bps / _BPS_DENOM).quantize(_CENT, rounding=ROUND_HALF_UP)


class HeadroomLimitGuard:
    """Validates exact Decimal headroom, cap limits, fee pricing, and rule freshness."""

    def __init__(self, wal_store: CustodyWalStore) -> None:
        self._wal = wal_store

    def inspect_headroom(
        self,
        account_id: str,
        session_rule_version: int | None = None,
        *,
        session_rule_generation: int | None = None,
    ) -> AccountHeadroomSummary | None:
        """Build a live read-only headroom snapshot for balance/position queries.

        Read-only queries always reflect the CURRENTLY EFFECTIVE rule, even when
        the calling session is bound to a stale generation: returning expired
        caps would misstate remaining intraday headroom. The bound generation is
        echoed back for audit but never used to resurrect historical limits.
        """
        account = self._wal.get_account(account_id)
        if account is None:
            return None
        rule = self._wal.get_active_rule()
        remaining_intraday = max(_ZERO, rule.intraday_account_cap - account.intraday_settled)
        return AccountHeadroomSummary(
            account_id=account.account_id,
            account_name=account.account_name,
            currency=account.currency,
            cash_balance=account.cash_balance,
            reserved_cash=account.reserved_cash,
            available_cash=account.available_cash,
            intraday_settled=account.intraday_settled,
            remaining_intraday_cap=remaining_intraday.quantize(_CENT),
            single_transfer_cap=rule.single_transfer_cap,
            fee_bps=rule.fee_bps,
            rule_version=rule.version,
            rule_generation=rule.generation,
            revision=account.revision,
        )

    def _reject(
        self,
        *,
        frame: ParsedInstructionFrame,
        reason_code: str,
        detail: str,
        rule_version: int,
        principal: Decimal = _ZERO,
        fee: Decimal = _ZERO,
        available: Decimal = _ZERO,
        revision: int = 0,
        counterparty: str = "",
        idem_key: str = "",
        rule_generation: int = 1,
    ) -> HeadroomVerdict:
        return HeadroomVerdict(
            approved=False,
            reason_code=reason_code,
            detail=detail,
            account_id=frame.account_id,
            cl_ord_id=frame.cl_ord_id,
            currency=frame.currency,
            principal=principal,
            fee=fee,
            net_amount=(principal + fee).quantize(_CENT),
            available_before=available,
            available_after_est=available,
            rule_version=rule_version,
            expected_account_revision=revision,
            counterparty=counterparty,
            idem_key=idem_key,
            from_locked_reserve=frame.from_locked_reserve,
            rule_generation=rule_generation,
        )

    def evaluate_instruction(
        self,
        frame: ParsedInstructionFrame,
        session_rule_version: int,
        *,
        expected_revision: int | None = None,
        session_rule_generation: int | None = None,
    ) -> HeadroomVerdict:
        """Evaluate rule generation freshness, Decimal precision, caps, and account headroom."""
        active_rule = self._wal.get_active_rule()
        idem_raw = frame.body.get("idem_key")
        idem_key = str(idem_raw).strip() if idem_raw else f"{frame.account_id}:{frame.cl_ord_id}:{frame.msg_type.value}"
        counterparty = str(frame.body.get("counterparty") or frame.clearing_house).strip()

        bound_generation = (
            session_rule_generation if session_rule_generation is not None else active_rule.generation
        )
        # Generation is the authoritative boundary: it advances on publish AND
        # rollback, so a rollback to the same version number cannot un-stale a
        # session opened under an earlier generation.
        if session_rule_version != active_rule.version or bound_generation != active_rule.generation:
            return self._reject(
                frame=frame,
                reason_code="STALE_RULE_VERSION",
                detail=(
                    f"Session bound to rule v{session_rule_version} generation {bound_generation}, "
                    f"active rule is v{active_rule.version} generation {active_rule.generation}"
                ),
                rule_version=session_rule_version,
                counterparty=counterparty,
                idem_key=idem_key,
                rule_generation=bound_generation,
            )

        account = self._wal.get_account(frame.account_id)
        if account is None:
            return self._reject(
                frame=frame,
                reason_code="ACCOUNT_NOT_FOUND",
                detail=f"Custody account {frame.account_id} does not exist",
                rule_version=active_rule.version,
                counterparty=counterparty,
                idem_key=idem_key,
            )

        wire_rev = frame.body.get("expected_revision")
        check_rev = expected_revision
        if wire_rev is not None:
            try:
                check_rev = int(wire_rev)
            except (TypeError, ValueError):
                return self._reject(
                    frame=frame,
                    reason_code="INVALID_REVISION_HINT",
                    detail=f"Invalid expected_revision {wire_rev!r}",
                    rule_version=active_rule.version,
                    available=account.available_cash,
                    revision=account.revision,
                    counterparty=counterparty,
                    idem_key=idem_key,
                )
        if check_rev is not None and check_rev != account.revision:
            return self._reject(
                frame=frame,
                reason_code="OPTIMISTIC_LOCK_CONFLICT",
                detail=f"Expected account revision {check_rev}, current revision is {account.revision}",
                rule_version=active_rule.version,
                available=account.available_cash,
                revision=account.revision,
                counterparty=counterparty,
                idem_key=idem_key,
            )

        if frame.currency not in active_rule.supported_currencies:
            return self._reject(
                frame=frame,
                reason_code="UNSUPPORTED_CURRENCY",
                detail=f"Currency {frame.currency} unsupported under rule v{active_rule.version}",
                rule_version=active_rule.version,
                available=account.available_cash,
                revision=account.revision,
                counterparty=counterparty,
                idem_key=idem_key,
            )
        if frame.currency != account.currency:
            return self._reject(
                frame=frame,
                reason_code="CURRENCY_MISMATCH",
                detail=f"Instruction currency {frame.currency} mismatches account currency {account.currency}",
                rule_version=active_rule.version,
                available=account.available_cash,
                revision=account.revision,
                counterparty=counterparty,
                idem_key=idem_key,
            )

        raw_amount = frame.body.get("amount", frame.headers.get("44"))
        try:
            principal = parse_strict_decimal(raw_amount)
        except DecimalParseError as exc:
            return self._reject(
                frame=frame,
                reason_code=exc.reason_code,
                detail=exc.message,
                rule_version=active_rule.version,
                available=account.available_cash,
                revision=account.revision,
                counterparty=counterparty,
                idem_key=idem_key,
            )

        fee = compute_clearing_fee(principal, active_rule.fee_bps)
        net_amount = (principal + fee).quantize(_CENT)

        if frame.msg_type in (InstructionType.PRECHECK, InstructionType.LOCK, InstructionType.TRANSFER):
            if principal > active_rule.single_transfer_cap:
                return self._reject(
                    frame=frame,
                    reason_code="SINGLE_CAP_EXCEEDED",
                    detail=f"Principal {principal} exceeds single cap {active_rule.single_transfer_cap}",
                    rule_version=active_rule.version,
                    principal=principal,
                    fee=fee,
                    available=account.available_cash,
                    revision=account.revision,
                    counterparty=counterparty,
                    idem_key=idem_key,
                )
            if frame.msg_type == InstructionType.TRANSFER and not frame.from_locked_reserve:
                if not active_rule.allow_direct_transfer or principal > active_rule.small_ticket_direct_limit:
                    return self._reject(
                        frame=frame,
                        reason_code="DIRECT_LIMIT_EXCEEDED",
                        detail=f"Direct transfer {principal} exceeds limit {active_rule.small_ticket_direct_limit}",
                        rule_version=active_rule.version,
                        principal=principal,
                        fee=fee,
                        available=account.available_cash,
                        revision=account.revision,
                        counterparty=counterparty,
                        idem_key=idem_key,
                    )
            if account.intraday_settled + principal > active_rule.intraday_account_cap:
                return self._reject(
                    frame=frame,
                    reason_code="INTRADAY_CAP_EXCEEDED",
                    detail=f"Intraday settled {account.intraday_settled + principal} exceeds cap {active_rule.intraday_account_cap}",
                    rule_version=active_rule.version,
                    principal=principal,
                    fee=fee,
                    available=account.available_cash,
                    revision=account.revision,
                    counterparty=counterparty,
                    idem_key=idem_key,
                )
            if frame.msg_type == InstructionType.TRANSFER and frame.from_locked_reserve:
                if net_amount > account.reserved_cash or net_amount > account.cash_balance:
                    return self._reject(
                        frame=frame,
                        reason_code="RESERVE_UNDERFLOW",
                        detail=f"Net transfer {net_amount} exceeds locked reserve {account.reserved_cash}",
                        rule_version=active_rule.version,
                        principal=principal,
                        fee=fee,
                        available=account.available_cash,
                        revision=account.revision,
                        counterparty=counterparty,
                        idem_key=idem_key,
                    )
                avail_after = account.available_cash
            else:
                if net_amount > account.available_cash:
                    return self._reject(
                        frame=frame,
                        reason_code="HEADROOM_EXCEEDED",
                        detail=f"Net debit {net_amount} exceeds available headroom {account.available_cash}",
                        rule_version=active_rule.version,
                        principal=principal,
                        fee=fee,
                        available=account.available_cash,
                        revision=account.revision,
                        counterparty=counterparty,
                        idem_key=idem_key,
                    )
                avail_after = (account.available_cash - net_amount).quantize(_CENT)
        elif frame.msg_type == InstructionType.RELEASE:
            if net_amount > account.reserved_cash:
                return self._reject(
                    frame=frame,
                    reason_code="RESERVE_UNDERFLOW",
                    detail=f"Release {net_amount} exceeds reserved cash {account.reserved_cash}",
                    rule_version=active_rule.version,
                    principal=principal,
                    fee=fee,
                    available=account.available_cash,
                    revision=account.revision,
                    counterparty=counterparty,
                    idem_key=idem_key,
                )
            avail_after = (account.available_cash + net_amount).quantize(_CENT)
        elif frame.msg_type == InstructionType.REVERSAL:
            avail_after = (account.available_cash + net_amount).quantize(_CENT)
        else:
            avail_after = account.available_cash

        return HeadroomVerdict(
            approved=True,
            reason_code="OK",
            detail="Headroom, limits, and rule generation verified",
            account_id=account.account_id,
            cl_ord_id=frame.cl_ord_id,
            currency=frame.currency,
            principal=principal,
            fee=fee,
            net_amount=net_amount,
            available_before=account.available_cash,
            available_after_est=avail_after,
            rule_version=active_rule.version,
            expected_account_revision=account.revision,
            counterparty=counterparty,
            idem_key=idem_key,
            from_locked_reserve=frame.from_locked_reserve,
            rule_generation=active_rule.generation,
        )
