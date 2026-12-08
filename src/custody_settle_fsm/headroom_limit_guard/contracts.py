"""Data contracts for Decimal headroom validation and fee computation."""

from __future__ import annotations

from dataclasses import dataclass
from decimal import Decimal
from typing import Any


class DecimalParseError(ValueError):
    """Raised when a monetary amount fails strict Decimal formatting rules."""

    def __init__(self, reason_code: str, raw_value: Any, message: str) -> None:
        super().__init__(message)
        self.reason_code = reason_code
        self.raw_value = raw_value
        self.message = message


@dataclass(frozen=True)
class AccountHeadroomSummary:
    """Read-only account headroom snapshot emitted for balance and position queries."""

    account_id: str
    account_name: str
    currency: str
    cash_balance: Decimal
    reserved_cash: Decimal
    available_cash: Decimal
    intraday_settled: Decimal
    remaining_intraday_cap: Decimal
    single_transfer_cap: Decimal
    fee_bps: Decimal
    rule_version: int
    revision: int
    rule_generation: int = 1

    def to_dict(self) -> dict[str, Any]:
        return {
            "account_id": self.account_id,
            "account_name": self.account_name,
            "currency": self.currency,
            "cash_balance": str(self.cash_balance),
            "reserved_cash": str(self.reserved_cash),
            "available_cash": str(self.available_cash),
            "intraday_settled": str(self.intraday_settled),
            "remaining_intraday_cap": str(self.remaining_intraday_cap),
            "single_transfer_cap": str(self.single_transfer_cap),
            "fee_bps": str(self.fee_bps),
            "rule_version": self.rule_version,
            "rule_generation": self.rule_generation,
            "revision": self.revision,
        }


@dataclass(frozen=True)
class HeadroomVerdict:
    """Validation outcome for a single mutating custody clearing instruction."""

    approved: bool
    reason_code: str
    detail: str
    account_id: str
    cl_ord_id: str
    currency: str
    principal: Decimal
    fee: Decimal
    net_amount: Decimal
    available_before: Decimal
    available_after_est: Decimal
    rule_version: int
    expected_account_revision: int
    counterparty: str
    idem_key: str
    from_locked_reserve: bool = False
    rule_generation: int = 1

    def to_dict(self) -> dict[str, Any]:
        return {
            "approved": self.approved,
            "reason_code": self.reason_code,
            "detail": self.detail,
            "account_id": self.account_id,
            "cl_ord_id": self.cl_ord_id,
            "currency": self.currency,
            "principal": str(self.principal),
            "fee": str(self.fee),
            "net_amount": str(self.net_amount),
            "available_before": str(self.available_before),
            "available_after_est": str(self.available_after_est),
            "rule_version": self.rule_version,
            "rule_generation": self.rule_generation,
            "expected_account_revision": self.expected_account_revision,
            "counterparty": self.counterparty,
            "idem_key": self.idem_key,
            "from_locked_reserve": self.from_locked_reserve,
        }
