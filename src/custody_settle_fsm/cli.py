"""CLI entrypoint exposing demo, bench, fuzz, and serve subcommands."""

from __future__ import annotations

import argparse
import json
import os
import sys
import tempfile
from decimal import Decimal
from pathlib import Path
from typing import Sequence

from custody_settle_fsm.coordinator import (
    CustodyClearingCoordinator,
    build_sample_clearing_stream,
    run_fuzz_verification,
    run_streaming_benchmark,
    verify_three_split_equivalence,
)
from custody_settle_fsm.http_api import create_http_server


def default_data_dir() -> str:
    """Resolve writable data directory outside the source tree for read-only mount safety."""
    return os.environ.get("DATA_DIR") or os.path.join(tempfile.gettempdir(), "custody_settle_fsm")


def _cmd_demo(data_dir: str) -> int:
    Path(data_dir).mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(prefix="custody_demo_", dir=data_dir) as td:
        coord = CustodyClearingCoordinator(td)
        try:
            acct = coord.seed_account(
                account_id="CUST-SH-001",
                account_name="沪深托管证券清算专户🏦",
                currency="CNY",
                cash_balance=Decimal("8000000.00"),
            )
            payload = build_sample_clearing_stream(acct.account_id)
            ingest_out = coord.ingest_payload(account_id=acct.account_id, payload=payload, chunk_size=7)
            eq_out = verify_three_split_equivalence(payload, seed=42, account_id=acct.account_id)

            # Demonstrate rule version switch blocking a stale uncommitted session
            stale_env = coord.open_session(acct.account_id, stage_mutating=True)
            stale_frame = (
                f"<MSG type=PRECHECK>8=CUST|35=P|49={acct.account_id}|11=ORD-STALE|15=CNY|"
                'BODY={"amount":"100000.00","idem_key":"IDEM-STALE-1"}</MSG>'
            ).encode("utf-8")
            coord.feed_bytes(stale_env.session_id, stale_frame)
            switch_out = coord.publish_rule_version(
                label="intraday-tightened-v2",
                single_transfer_cap=Decimal("3000000.00"),
                intraday_account_cap=Decimal("15000000.00"),
                fee_bps=Decimal("3.00"),
            )
            coord.close_session(stale_env.session_id)

            summary = {
                "ok": True,
                "account_after": ingest_out["account"],
                "segments": ingest_out["segments"],
                "early_emit_count": sum(1 for e in ingest_out["events"] if e["lane"] == "EARLY_EMIT"),
                "vouchers_committed": sum(1 for e in ingest_out["events"] if e["voucher"] is not None),
                "quarantined_count": sum(1 for e in ingest_out["events"] if not e["accepted"]),
                "three_split_equivalence": eq_out,
                "rule_switch_propagation": {
                    "new_active_version": switch_out["active_rule"]["version"],
                    "stale_sessions_marked": len(switch_out["stale_sessions"]),
                    "blocked_staged_frames": len(switch_out["blocked_staged_frames"]),
                },
            }
            print(json.dumps(summary, ensure_ascii=False, indent=2))
            return 0
        finally:
            coord.close()


def _cmd_bench(data_dir: str, items: int) -> int:
    Path(data_dir).mkdir(parents=True, exist_ok=True)
    result = run_streaming_benchmark(data_dir=data_dir, items=items)
    print(json.dumps(result, ensure_ascii=False, indent=2))
    return 0 if result.get("ok") else 1


def _cmd_fuzz(seed: int, iterations: int) -> int:
    result = run_fuzz_verification(seed=seed, iterations=iterations)
    print(json.dumps(result, ensure_ascii=False, indent=2))
    return 0 if result.get("ok") else 1


def _cmd_serve(data_dir: str, host: str, port: int) -> int:
    Path(data_dir).mkdir(parents=True, exist_ok=True)
    coord = CustodyClearingCoordinator(data_dir)
    if not coord.list_accounts():
        coord.seed_account(
            account_id="CUST-SH-001",
            account_name="沪深托管证券清算专户🏦",
            currency="CNY",
            cash_balance=Decimal("10000000.00"),
        )
    server = create_http_server(coord, host=host, port=port, quiet=False)
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        server.server_close()
        coord.close()
    return 0


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="custody_settle_fsm",
        description="Streaming custody settlement instruction FSM and transfer buffer arbiter",
    )
    sub = parser.add_subparsers(dest="command", required=True)

    p_demo = sub.add_parser("demo", help="Run end-to-end custody clearing workflow demonstration")
    p_demo.add_argument("--data-dir", default=default_data_dir(), help="Writable runtime state directory")

    p_bench = sub.add_parser("bench", help="Benchmark streaming throughput, P95 latency, and peak memory")
    p_bench.add_argument("--items", type=int, default=600, help="Number of streaming instructions to benchmark")
    p_bench.add_argument("--data-dir", default=default_data_dir(), help="Writable runtime state directory")

    p_fuzz = sub.add_parser("fuzz", help="Run randomized arbitrary-split and malformed stream fuzz verification")
    p_fuzz.add_argument("--seed", type=int, default=42, help="Deterministic RNG seed")
    p_fuzz.add_argument("--iterations", type=int, default=40, help="Number of randomized stream trials")
    p_fuzz.add_argument("--data-dir", default=default_data_dir(), help="Writable runtime state directory")

    p_serve = sub.add_parser("serve", help="Start standard-library ThreadingHTTPServer API")
    p_serve.add_argument("--host", default="0.0.0.0", help="Bind host address")
    p_serve.add_argument("--port", type=int, default=8000, help="Bind port")
    p_serve.add_argument("--data-dir", default=default_data_dir(), help="Writable runtime state directory")

    return parser


def main(argv: Sequence[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    if args.command == "demo":
        return _cmd_demo(args.data_dir)
    if args.command == "bench":
        return _cmd_bench(args.data_dir, args.items)
    if args.command == "fuzz":
        return _cmd_fuzz(args.seed, args.iterations)
    if args.command == "serve":
        return _cmd_serve(args.data_dir, args.host, args.port)
    return 1


if __name__ == "__main__":
    sys.exit(main())
