"""Unit tests for bounded clearing intake buffers, session isolation, and version pinning."""

from __future__ import annotations

import tempfile
import unittest
from decimal import Decimal
from pathlib import Path

from custody_settle_fsm.clearing_feed_intake.contracts import (
    IntakeBackpressureError,
    IntakeConfig,
    SessionIsolationError,
)
from custody_settle_fsm.clearing_feed_intake.service import ClearingFeedIntake
from custody_settle_fsm.custody_sqlite_wal.service import CustodyWalStore


class TestClearingFeedIntake(unittest.TestCase):
    """Verify per-session bounded byte buffers, backpressure, and version propagation."""

    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory(prefix="test_intake_")
        self.wal = CustodyWalStore(Path(self._tmp.name) / "intake.sqlite3")
        self.intake = ClearingFeedIntake(
            self.wal,
            IntakeConfig(
                max_session_buffer_bytes=128,
                high_water_ratio=0.75,
                max_active_sessions=3,
                compact_threshold_bytes=32,
            ),
        )

    def tearDown(self) -> None:
        self.wal.close()
        self._tmp.cleanup()

    def test_sessions_isolated_by_account_and_rule_version_pinned(self) -> None:
        s1 = self.intake.open_session("ACCT-A", session_id="S-A")
        s2 = self.intake.open_session("ACCT-B", session_id="S-B")
        self.assertEqual(s1.bound_rule_version, 1)
        self.assertEqual(s2.bound_rule_version, 1)

        self.intake.push_chunk("S-A", b"ALPHA-PAYLOAD")
        self.intake.push_chunk("S-B", b"BETA-PAYLOAD")

        d_a = self.intake.drain_chunk("S-A")
        d_b = self.intake.drain_chunk("S-B")
        self.assertEqual(d_a.data, b"ALPHA-PAYLOAD")
        self.assertEqual(d_b.data, b"BETA-PAYLOAD")
        self.assertEqual(d_a.account_id, "ACCT-A")
        self.assertEqual(d_b.account_id, "ACCT-B")

    def test_backpressure_enforces_hard_limit_without_corrupting_buffer(self) -> None:
        self.intake.open_session("ACCT-A", session_id="S-BP")
        env = self.intake.push_chunk("S-BP", b"X" * 100)
        self.assertTrue(env.backpressure_active)
        self.assertEqual(env.buffered_bytes, 100)

        with self.assertRaises(IntakeBackpressureError) as ctx:
            self.intake.push_chunk("S-BP", b"Y" * 40)
        self.assertEqual(ctx.exception.reason_code, "BUFFER_BACKPRESSURE")
        self.assertEqual(ctx.exception.queued_bytes, 100)

        drained = self.intake.drain_chunk("S-BP")
        self.assertEqual(drained.data, b"X" * 100)
        self.assertEqual(drained.stream_byte_offset, 0)

    def test_pointer_compaction_preserves_stream_offsets_across_many_cycles(self) -> None:
        self.intake.open_session("ACCT-C", session_id="S-COMPACT")
        collected = bytearray()
        for i in range(40):
            chunk = f"FRAME-{i:02d}|".encode("ascii")
            self.intake.push_chunk("S-COMPACT", chunk)
            part = self.intake.drain_chunk("S-COMPACT", max_bytes=5)
            collected.extend(part.data)
            rest = self.intake.drain_chunk("S-COMPACT")
            collected.extend(rest.data)

        expected = "".join(f"FRAME-{i:02d}|" for i in range(40)).encode("ascii")
        self.assertEqual(bytes(collected), expected)
        env = self.intake.get_session("S-COMPACT")
        assert env is not None
        self.assertEqual(env.buffered_bytes, 0)
        self.assertEqual(env.total_bytes_drained, len(expected))

    def test_rule_version_switch_propagates_stale_status_to_open_sessions(self) -> None:
        self.intake.open_session("ACCT-A", session_id="S-V1")
        new_rule = self.wal.publish_rule_version(
            label="v2-cap",
            single_transfer_cap=Decimal("1000000.00"),
            intraday_account_cap=Decimal("5000000.00"),
            fee_bps=Decimal("3.00"),
        )
        stale_ids = self.intake.propagate_rule_version_switch(new_rule.version)
        self.assertEqual(stale_ids, ["S-V1"])

        env = self.intake.get_session("S-V1")
        assert env is not None
        self.assertTrue(env.stale_version)
        self.assertEqual(env.status, "STALE_VERSION")

        cp = self.wal.get_session_checkpoint("S-V1")
        assert cp is not None
        self.assertEqual(cp.status, "STALE_VERSION")

    def test_fast_path_inflight_quota_trips_same_backpressure_and_releases(self) -> None:
        self.intake.open_session("ACCT-FP", session_id="S-FP")
        # Bytes admitted through the copy-free fast path consume the same hard
        # per-session quota as physical buffered bytes.
        for _ in range(128):
            self.intake.account_direct_bytes("S-FP", 1)
        with self.assertRaises(IntakeBackpressureError) as ctx:
            self.intake.account_direct_bytes("S-FP", 1)
        self.assertEqual(ctx.exception.reason_code, "BUFFER_BACKPRESSURE")
        self.assertEqual(ctx.exception.queued_bytes, 128)
        # Releasing pipeline capacity makes room again.
        self.intake.release_inflight_bytes("S-FP", 1)
        self.intake.account_direct_bytes("S-FP", 1)
        env = self.intake.get_session("S-FP")
        assert env is not None
        self.assertEqual(env.buffered_bytes, 128)
        # Synchronous release keeps a steady stream from spuriously backpressuring.
        self.intake.release_inflight_bytes("S-FP", 128)
        env2 = self.intake.get_session("S-FP")
        assert env2 is not None
        self.assertEqual(env2.buffered_bytes, 0)

    def test_session_capacity_limit_enforced_and_freed_on_close(self) -> None:
        self.intake.open_session("A1", session_id="S1")
        self.intake.open_session("A2", session_id="S2")
        self.intake.open_session("A3", session_id="S3")
        with self.assertRaises(SessionIsolationError) as ctx:
            self.intake.open_session("A4", session_id="S4")
        self.assertEqual(ctx.exception.reason_code, "SESSION_CAPACITY_EXCEEDED")

        closed = self.intake.close_session("S1", frames_committed=4, frames_quarantined=1, segment_count=2)
        self.assertEqual(closed.status, "CLOSED")
        s4 = self.intake.open_session("A4", session_id="S4")
        self.assertEqual(s4.session_id, "S4")

    def test_closed_session_rejects_additional_writes_and_persists_checkpoint(self) -> None:
        self.intake.open_session("ACCT-Z", session_id="S-Z")
        self.intake.push_chunk("S-Z", b"PAYLOAD")
        self.intake.drain_chunk("S-Z")
        self.intake.close_session("S-Z", frames_committed=2, frames_quarantined=1, segment_count=3)

        with self.assertRaises(SessionIsolationError) as ctx:
            self.intake.push_chunk("S-Z", b"MORE")
        self.assertEqual(ctx.exception.reason_code, "SESSION_CLOSED")

        cp = self.wal.get_session_checkpoint("S-Z")
        assert cp is not None
        self.assertEqual(cp.frames_committed, 2)
        self.assertEqual(cp.frames_quarantined, 1)
        self.assertEqual(cp.segment_count, 3)


if __name__ == "__main__":
    unittest.main()
