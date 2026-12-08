"""Standard-library ThreadingHTTPServer API for custody clearing streaming and rule control."""

from __future__ import annotations

import base64
import json
from decimal import Decimal, InvalidOperation
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any
from urllib.parse import parse_qs, urlparse

from custody_settle_fsm.coordinator import CustodyClearingCoordinator
from custody_settle_fsm.custody_sqlite_wal.contracts import WalStoreError

ROUTES_SPEC: list[dict[str, str]] = [
    {"method": "GET", "path": "/healthz", "description": "Service and SQLite WAL health check"},
    {"method": "GET", "path": "/routes", "description": "List all registered HTTP endpoints"},
    {"method": "GET", "path": "/api/v1/accounts", "description": "List custody accounts and balances"},
    {"method": "GET", "path": "/api/v1/accounts/<account_id>", "description": "Inspect account headroom snapshot"},
    {"method": "POST", "path": "/api/v1/accounts", "description": "Create or top up a custody account"},
    {"method": "POST", "path": "/api/v1/streams/ingest", "description": "Ingest FIX-JSON clearing stream payload"},
    {"method": "GET", "path": "/api/v1/vouchers", "description": "List committed net settlement vouchers"},
    {"method": "GET", "path": "/api/v1/quarantine", "description": "List quarantined invalid instructions"},
    {"method": "GET", "path": "/api/v1/rules", "description": "List clearing limit and fee rule versions"},
    {"method": "POST", "path": "/api/v1/rules/switch", "description": "Publish or rollback active rule version"},
]


class CustodyHttpServer(ThreadingHTTPServer):
    """Multi-threaded HTTP server holding a shared CustodyClearingCoordinator."""

    allow_reuse_address = True
    daemon_threads = True

    def __init__(
        self,
        server_address: tuple[str, int],
        coordinator: CustodyClearingCoordinator,
        *,
        quiet: bool = False,
    ) -> None:
        self.coordinator = coordinator
        self.quiet = quiet
        super().__init__(server_address, CustodyRequestHandler)


class CustodyRequestHandler(BaseHTTPRequestHandler):
    """JSON REST request handler backed by CustodyClearingCoordinator."""

    server: CustodyHttpServer

    def log_message(self, format: str, *args: Any) -> None:
        if not self.server.quiet:
            super().log_message(format, *args)

    def _send_json(self, status: int, payload: dict[str, Any]) -> None:
        body = json.dumps(payload, ensure_ascii=False).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def _read_json_body(self) -> dict[str, Any] | None:
        length_hdr = self.headers.get("Content-Length", "0")
        try:
            length = int(length_hdr)
        except ValueError:
            self._send_json(HTTPStatus.BAD_REQUEST, {"ok": False, "error": "Invalid Content-Length"})
            return None
        if length < 0 or length > 4 * 1024 * 1024:
            self._send_json(HTTPStatus.REQUEST_ENTITY_TOO_LARGE, {"ok": False, "error": "Request body too large"})
            return None
        raw = self.rfile.read(length) if length > 0 else b"{}"
        try:
            data = json.loads(raw.decode("utf-8"))
        except (UnicodeDecodeError, json.JSONDecodeError) as exc:
            self._send_json(HTTPStatus.BAD_REQUEST, {"ok": False, "error": f"Invalid JSON body: {exc}"})
            return None
        if not isinstance(data, dict):
            self._send_json(HTTPStatus.BAD_REQUEST, {"ok": False, "error": "JSON body must be an object"})
            return None
        return data

    def do_GET(self) -> None:
        parsed = urlparse(self.path)
        path = parsed.path.rstrip("/") or "/"
        query = parse_qs(parsed.query)
        coord = self.server.coordinator

        if path == "/healthz":
            self._send_json(HTTPStatus.OK, coord.health_status())
            return
        if path == "/routes":
            self._send_json(HTTPStatus.OK, {"ok": True, "routes": ROUTES_SPEC})
            return
        if path == "/api/v1/accounts":
            accounts = [a.to_dict() for a in coord.list_accounts()]
            self._send_json(HTTPStatus.OK, {"ok": True, "accounts": accounts})
            return
        if path.startswith("/api/v1/accounts/"):
            account_id = path[len("/api/v1/accounts/") :]
            summary = coord.inspect_account(account_id)
            if summary is None:
                self._send_json(HTTPStatus.NOT_FOUND, {"ok": False, "error": f"Account {account_id} not found"})
                return
            self._send_json(HTTPStatus.OK, {"ok": True, "account": summary.to_dict()})
            return
        if path == "/api/v1/vouchers":
            acct_filter = query.get("account_id", [None])[0]
            vouchers = [v.to_dict() for v in coord.list_vouchers(account_id=acct_filter)]
            self._send_json(HTTPStatus.OK, {"ok": True, "vouchers": vouchers})
            return
        if path == "/api/v1/quarantine":
            sid_filter = query.get("session_id", [None])[0]
            records = [q.to_dict() for q in coord.list_quarantine(session_id=sid_filter)]
            self._send_json(HTTPStatus.OK, {"ok": True, "quarantine": records})
            return
        if path == "/api/v1/rules":
            rules = [r.to_dict() for r in coord.list_rules()]
            active = coord.wal.get_active_rule().to_dict()
            self._send_json(HTTPStatus.OK, {"ok": True, "active_rule": active, "rules": rules})
            return
        self._send_json(HTTPStatus.NOT_FOUND, {"ok": False, "error": f"Unknown route {path}"})

    def do_POST(self) -> None:
        parsed = urlparse(self.path)
        path = parsed.path.rstrip("/") or "/"
        body = self._read_json_body()
        if body is None:
            return
        coord = self.server.coordinator

        try:
            if path == "/api/v1/accounts":
                account_id = str(body.get("account_id", "")).strip()
                account_name = str(body.get("account_name", account_id)).strip()
                currency = str(body.get("currency", "CNY")).strip().upper()
                cash_str = str(body.get("cash_balance", ""))
                reserved_str = str(body.get("reserved_cash", "0.00"))
                if not account_id or not cash_str:
                    self._send_json(HTTPStatus.BAD_REQUEST, {"ok": False, "error": "account_id and cash_balance required"})
                    return
                acct = coord.seed_account(
                    account_id=account_id,
                    account_name=account_name,
                    currency=currency,
                    cash_balance=Decimal(cash_str),
                    reserved_cash=Decimal(reserved_str),
                )
                self._send_json(HTTPStatus.CREATED, {"ok": True, "account": acct.to_dict()})
                return

            if path == "/api/v1/streams/ingest":
                account_id = str(body.get("account_id", "")).strip()
                if not account_id:
                    self._send_json(HTTPStatus.BAD_REQUEST, {"ok": False, "error": "account_id required"})
                    return
                if "payload_b64" in body:
                    raw = base64.b64decode(str(body["payload_b64"]))
                elif "payload_utf8" in body:
                    raw = str(body["payload_utf8"]).encode("utf-8")
                else:
                    self._send_json(
                        HTTPStatus.BAD_REQUEST,
                        {"ok": False, "error": "payload_utf8 or payload_b64 is required"},
                    )
                    return
                chunk_size = body.get("chunk_size")
                chunk_int = int(chunk_size) if chunk_size is not None else None
                result = coord.ingest_payload(account_id=account_id, payload=raw, chunk_size=chunk_int)
                self._send_json(HTTPStatus.OK, {"ok": True, **result})
                return

            if path == "/api/v1/rules/switch":
                action = str(body.get("action", "publish")).strip().lower()
                if action == "rollback":
                    target_ver = int(body["target_version"])
                    out = coord.rollback_rule_version(target_ver)
                    self._send_json(HTTPStatus.OK, {"ok": True, **out})
                    return
                if action == "publish":
                    out = coord.publish_rule_version(
                        label=str(body.get("label", "api-rule-update")),
                        single_transfer_cap=Decimal(str(body["single_transfer_cap"])),
                        intraday_account_cap=Decimal(str(body["intraday_account_cap"])),
                        fee_bps=Decimal(str(body.get("fee_bps", "2.50"))),
                        small_ticket_direct_limit=Decimal(str(body.get("small_ticket_direct_limit", "50000.00"))),
                        allow_direct_transfer=bool(body.get("allow_direct_transfer", False)),
                    )
                    self._send_json(HTTPStatus.OK, {"ok": True, **out})
                    return
                self._send_json(HTTPStatus.BAD_REQUEST, {"ok": False, "error": f"Unsupported switch action {action!r}"})
                return
        except (WalStoreError, InvalidOperation, KeyError, ValueError) as exc:
            self._send_json(HTTPStatus.BAD_REQUEST, {"ok": False, "error": str(exc)})
            return

        self._send_json(HTTPStatus.NOT_FOUND, {"ok": False, "error": f"Unknown route {path}"})


def create_http_server(
    coordinator: CustodyClearingCoordinator,
    host: str = "0.0.0.0",
    port: int = 8000,
    *,
    quiet: bool = False,
) -> CustodyHttpServer:
    """Create a configured ThreadingHTTPServer bound to (host, port)."""
    return CustodyHttpServer((host, port), coordinator, quiet=quiet)
