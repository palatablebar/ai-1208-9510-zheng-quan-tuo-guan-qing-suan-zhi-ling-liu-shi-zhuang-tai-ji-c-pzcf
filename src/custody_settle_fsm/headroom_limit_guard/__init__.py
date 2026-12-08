"""Exact Decimal headroom checks, single/intraday transfer caps, and fee rule validation."""

from .contracts import AccountHeadroomSummary, DecimalParseError, HeadroomVerdict
from .service import HeadroomLimitGuard, compute_clearing_fee, parse_strict_decimal

__all__ = [
    "AccountHeadroomSummary",
    "DecimalParseError",
    "HeadroomLimitGuard",
    "HeadroomVerdict",
    "compute_clearing_fee",
    "parse_strict_decimal",
]
