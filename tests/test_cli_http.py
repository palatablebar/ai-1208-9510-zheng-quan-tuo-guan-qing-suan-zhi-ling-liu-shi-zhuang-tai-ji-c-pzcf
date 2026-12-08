"""End-to-end integration tests for CLI commands, coordinator equivalence, and HTTP API."""

from __future__ import annotations

import io
import json
import tempfile
import threading
import unittest
import urllib.error
import urllib.request
from contextlib import redirect_stdout
from decimal import Decimal
from typing import Any

from custody_settle_fsm.cli import main as cli_main
from custody_settle_fsm.coordinator import (
    CustodyClearingCoordinator,
    build_sample_clearing_stream,
    verify_three_split_equivalence,
)
from custody_settle_fsm.http_api import create_http_server


def _http_json(url: str, *, method: str = "GET", payload: dict[str, Any] | None = None) -> tuple[int, dict[str, Any]]:
    data = json.dumps(payload, ensure_ascii=False).encode("utf-8") if payload is not None else None
    headers = {"Content-Type": "application/json"} if data is not None else {}
    req = urllib.request.Request(url, data=data, headers=headers, method=method)
    try:
        with urllib.request.urlopen(req, timeout=5) as resp:
            return resp.status, json.loads(resp.read().decode("utf-8"))
    except urllib.error.HTTPError as exc:
        return exc.code, json.loads(exc.read().decode("utf-8"))


class TestCliAndHttpApi(unittest.TestCase):
    """Verify CLI demo/bench/fuzz subcommands and live ThreadingHTTPServer endpoints."""

    def test_cli_demo_outputs_ok_json_and_verifies_rule_switch(self) -> None:
        with tempfile.TemporaryDirectory(prefix="cli_demo_") as td:
            buf = io.StringIO()
            with redirect_stdout(buf):
                rc = cli_main(["demo", "--data-dir", td])
            self.assertEqual(rc, 0)
            data = json.loads(buf.getvalue())
            self.assertTrue(data["ok"])
            self.assertTrue(data["three_split_equivalence"]["equivalent"])
            self.assertEqual(data["three_split_equivalence"]["final_account"][0], "6749687.50")
            self.assertEqual(data["rule_switch_propagation"]["new_active_version"], 2)
            self.assertGreaterEqual(data["rule_switch_propagation"]["blocked_staged_frames"], 1)

    def test_cli_bench_measures_throughput_p95_and_peak_memory(self) -> None:
        with tempfile.TemporaryDirectory(prefix="cli_bench_") as td:
            buf = io.StringIO()
            with redirect_stdout(buf):
                rc = cli_main(["bench", "--items", "200", "--data-dir", td])
            self.assertEqual(rc, 0)
            data = json.loads(buf.getvalue())
            self.assertTrue(data["ok"])
            self.assertEqual(data["frames_processed"], 200)
            self.assertGreater(data["throughput_frames_per_sec"], 0)
            self.assertGreater(data["peak_memory_kib"], 0)

    def test_cli_fuzz_passes_randomized_split_equivalence(self) -> None:
        with tempfile.TemporaryDirectory(prefix="cli_fuzz_") as td:
            buf = io.StringIO()
            with redirect_stdout(buf):
                rc = cli_main(["fuzz", "--seed", "77", "--iterations", "12", "--data-dir", td])
            self.assertEqual(rc, 0)
            data = json.loads(buf.getvalue())
            self.assertTrue(data["ok"])
            self.assertEqual(data["equivalence_passed"], 12)
            self.assertGreater(data["quarantined_events"], 0)
            self.assertGreater(data["bad_byte_recoveries"], 0)

    def test_coordinator_three_split_equivalence_with_corrupt_and_valid_frames(self) -> None:
        payload = (
            build_sample_clearing_stream("CUST-EQ-01")
            + b'<MSG type=TRANSFER>8=CUST|35=D|49=CUST-EQ-01|11=BROKEN|BODY={"amount":"50.00"'
            + b"<MSG type=BALANCE_QUERY>8=CUST|35=Q|49=CUST-EQ-01|11=POST-RESYNC</MSG>"
        )
        res = verify_three_split_equivalence(payload, seed=1337, account_id="CUST-EQ-01")
        self.assertTrue(res["equivalent"])
        self.assertEqual(res["segments"]["segment_count"], 2)
        self.assertEqual(res["segments"]["duplicate_headers_skipped"], 1)

    def test_live_http_healthz_routes_and_account_stream_endpoints(self) -> None:
        with tempfile.TemporaryDirectory(prefix="http_api_") as td:
            coord = CustodyClearingCoordinator(td)
            server = create_http_server(coord, host="127.0.0.1", port=0, quiet=True)
            port = server.server_address[1]
            base = f"http://127.0.0.1:{port}"
            thread = threading.Thread(target=server.serve_forever, daemon=True)
            thread.start()
            try:
                st_h, health = _http_json(f"{base}/healthz")
                self.assertEqual(st_h, 200)
                self.assertTrue(health["ok"])
                self.assertEqual(health["wal"]["journal_mode"].lower(), "wal")

                st_r, routes = _http_json(f"{base}/routes")
                self.assertEqual(st_r, 200)
                paths = {item["path"] for item in routes["routes"]}
                self.assertIn("/api/v1/streams/ingest", paths)
                self.assertIn("/api/v1/rules/switch", paths)

                st_c, created = _http_json(
                    f"{base}/api/v1/accounts",
                    method="POST",
                    payload={
                        "account_id": "CUST-HTTP-01",
                        "account_name": "跨境托管结算户🏦",
                        "currency": "CNY",
                        "cash_balance": "6000000.00",
                    },
                )
                self.assertEqual(st_c, 201)
                self.assertEqual(created["account"]["available_cash"], "6000000.00")

                stream_text = build_sample_clearing_stream("CUST-HTTP-01").decode("utf-8-sig")
                st_i, ingested = _http_json(
                    f"{base}/api/v1/streams/ingest",
                    method="POST",
                    payload={"account_id": "CUST-HTTP-01", "payload_utf8": stream_text, "chunk_size": 5},
                )
                self.assertEqual(st_i, 200)
                self.assertTrue(ingested["ok"])
                self.assertEqual(ingested["account"]["cash_balance"], "4749687.50")

                st_v, vouchers = _http_json(f"{base}/api/v1/vouchers?account_id=CUST-HTTP-01")
                self.assertEqual(st_v, 200)
                self.assertEqual(len(vouchers["vouchers"]), 2)

                st_q, quarantine = _http_json(f"{base}/api/v1/quarantine")
                self.assertEqual(st_q, 200)
                self.assertEqual(len(quarantine["quarantine"]), 1)
                self.assertEqual(quarantine["quarantine"][0]["reason_code"], "SINGLE_CAP_EXCEEDED")
            finally:
                server.shutdown()
                server.server_close()
                thread.join(timeout=3)
                coord.close()

    def test_live_http_rule_version_publish_and_rollback_endpoints(self) -> None:
        with tempfile.TemporaryDirectory(prefix="http_rules_") as td:
            coord = CustodyClearingCoordinator(td)
            server = create_http_server(coord, host="127.0.0.1", port=0, quiet=True)
            port = server.server_address[1]
            base = f"http://127.0.0.1:{port}"
            thread = threading.Thread(target=server.serve_forever, daemon=True)
            thread.start()
            try:
                st_p, pub = _http_json(
                    f"{base}/api/v1/rules/switch",
                    method="POST",
                    payload={
                        "action": "publish",
                        "label": "afternoon-strict-v2",
                        "single_transfer_cap": "2000000.00",
                        "intraday_account_cap": "10000000.00",
                        "fee_bps": "3.50",
                    },
                )
                self.assertEqual(st_p, 200)
                self.assertEqual(pub["active_rule"]["version"], 2)

                st_l, rules = _http_json(f"{base}/api/v1/rules")
                self.assertEqual(st_l, 200)
                self.assertEqual(rules["active_rule"]["version"], 2)
                self.assertEqual(len(rules["rules"]), 2)

                st_rb, rb = _http_json(
                    f"{base}/api/v1/rules/switch",
                    method="POST",
                    payload={"action": "rollback", "target_version": 1},
                )
                self.assertEqual(st_rb, 200)
                self.assertEqual(rb["active_rule"]["version"], 1)
            finally:
                server.shutdown()
                server.server_close()
                thread.join(timeout=3)
                coord.close()


if __name__ == "__main__":
    unittest.main()
