"""Performance and equivalence guard for arbitrary byte-split streaming.

Guards the requirement that byte-by-byte and random-split feeding produce
identical results to single-shot feeding, while single-byte throughput stays
above half of whole-packet throughput.
"""

from __future__ import annotations

import random
import tempfile
import time
import unittest
from decimal import Decimal

from custody_settle_fsm.coordinator import (
    CustodyClearingCoordinator,
    build_sample_clearing_stream,
)

ACCOUNT = "CUST-PERF-01"


def _drive(coord: CustodyClearingCoordinator, payload: bytes, chunks: list[bytes]) -> None:
    env = coord.open_session(ACCOUNT)
    for chunk in chunks:
        coord.feed_bytes(env.session_id, chunk)
    coord.close_session(env.session_id)


def _account_tuple(coord: CustodyClearingCoordinator) -> tuple:
    acct = coord.wal.get_account(ACCOUNT)
    assert acct is not None
    return (
        acct.cash_balance,
        acct.reserved_cash,
        acct.available_cash,
        acct.intraday_settled,
        acct.revision,
    )


def _run(payload: bytes, chunks: list[bytes]) -> tuple[tuple, float]:
    with tempfile.TemporaryDirectory(prefix="perf_guard_") as td:
        coord = CustodyClearingCoordinator(td)
        try:
            coord.seed_account(
                account_id=ACCOUNT,
                account_name="性能守护户",
                currency="CNY",
                cash_balance=Decimal("900000000.00"),
            )
            start = time.perf_counter()
            _drive(coord, payload, chunks)
            elapsed = time.perf_counter() - start
            return _account_tuple(coord), elapsed
        finally:
            coord.close()


class TestByteSplitEquivalenceAndThroughput(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls.payload = build_sample_clearing_stream(ACCOUNT)
        cls.byte_chunks = [cls.payload[i : i + 1] for i in range(len(cls.payload))]
        rng = random.Random(20261208)
        cls.random_chunks: list[bytes] = []
        pos = 0
        while pos < len(cls.payload):
            step = rng.randint(1, 17)
            cls.random_chunks.append(cls.payload[pos : pos + step])
            pos += step

    def test_byte_and_random_splits_match_single_shot(self) -> None:
        single_result, _ = _run(self.payload, [self.payload])
        byte_result, _ = _run(self.payload, self.byte_chunks)
        random_result, _ = _run(self.payload, self.random_chunks)
        self.assertEqual(byte_result, single_result)
        self.assertEqual(random_result, single_result)

    def test_single_byte_throughput_exceeds_half_of_single_shot(self) -> None:
        # Warm up to remove first-connection / import noise.
        _run(self.payload, [self.payload])
        _run(self.payload, self.byte_chunks)

        single_times = []
        byte_times = []
        for _ in range(5):
            _, t_single = _run(self.payload, [self.payload])
            _, t_byte = _run(self.payload, self.byte_chunks)
            single_times.append(t_single)
            byte_times.append(t_byte)

        total_bytes = len(self.payload)
        single_rate = total_bytes / min(single_times)
        byte_rate = total_bytes / min(byte_times)
        ratio = byte_rate / single_rate
        # Requirement: single-byte throughput back above half of whole-packet.
        self.assertGreater(
            ratio,
            0.5,
            f"single-byte/single-shot throughput ratio {ratio:.3f} below 0.5 "
            f"(byte={byte_rate:,.0f} B/s, single={single_rate:,.0f} B/s)",
        )


if __name__ == "__main__":
    unittest.main()
