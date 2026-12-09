"""Pure stdlib HTTP server and dispatch layer for tanker backhaul matching."""

from __future__ import annotations

from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
from typing import Any
from urllib.parse import parse_qs, urlparse

from tanker_backhaul.coordinator import TankerBackhaulCoordinator
from tanker_backhaul.match_grad_accum.contracts import VersionMismatchError
from tanker_backhaul.recovery.contracts import RecoveryError, RecoveryNotFoundError
from tanker_backhaul.tanker_ledger_wal.contracts import (
    BatchWithdrawnError,
    IdempotencyConflictError,
    StalePolicyError,
    VersionConflictError,
)


ROUTES_CATALOG: tuple[dict[str, str], ...] = (
    {"method": "GET", "path": "/healthz", "summary": "Liveness and active policy revision"},
    {"method": "GET", "path": "/routes", "summary": "Registered HTTP endpoint catalog"},
    {"method": "GET", "path": "/api/v1/tanker/state", "summary": "Active policy, weights, frozen count, and alerts"},
    {"method": "GET", "path": "/api/v1/tanker/audit", "summary": "Batch commit history and WAL audit trail"},
    {"method": "GET", "path": "/api/v1/tanker/alerts", "summary": "Withdrawal/recovery operational alerts"},
    {"method": "POST", "path": "/api/v1/tanker/batches", "summary": "Ingest, align, and commit a tanker bid batch"},
    {"method": "POST", "path": "/api/v1/tanker/batches/retract", "summary": "Withdraw a bad batch, cascade-freeze dependents, emit alerts"},
    {"method": "POST", "path": "/api/v1/tanker/recovery/run", "summary": "System-decided recovery of eligible frozen batches with rebuilt weights"},
    {"method": "GET", "path": "/api/v1/tanker/recovery/runs", "summary": "Recent recovery decision runs"},
    {"method": "POST", "path": "/api/v1/tanker/policies/rollback", "summary": "Rollback policy version and freeze stale batches"},
)


class TankerHTTPApp:
    """Testable HTTP JSON request dispatcher decoupled from socket lifecycle."""

    def __init__(self, coordinator: TankerBackhaulCoordinator) -> None:
        self._coordinator = coordinator

    def dispatch(
        self,
        method: str,
        raw_path: str,
        body: bytes = b"",
    ) -> tuple[int, dict[str, Any]]:
        parsed = urlparse(raw_path)
        path = parsed.path
        query = parse_qs(parsed.query)
        upper_method = method.upper()

        if upper_method == "GET" and path == "/healthz":
            state = self._coordinator.get_state()
            return HTTPStatus.OK, {
                "status": "ok",
                "service": "tanker_backhaul",
                "policy_version": state["policy"]["policy_version"],
                "revision": state["revision"],
            }

        if upper_method == "GET" and path == "/routes":
            return HTTPStatus.OK, {"routes": list(ROUTES_CATALOG)}

        if upper_method == "GET" and path == "/api/v1/tanker/state":
            return HTTPStatus.OK, self._coordinator.get_state()

        if upper_method == "GET" and path == "/api/v1/tanker/audit":
            limit = 50
            if "limit" in query and query["limit"]:
                try:
                    limit = max(1, min(500, int(query["limit"][0])))
                except ValueError:
                    return HTTPStatus.BAD_REQUEST, {"error": "invalid_limit"}
            return HTTPStatus.OK, self._coordinator.get_audit(limit=limit)

        if upper_method == "GET" and path == "/api/v1/tanker/alerts":
            limit = 100
            if "limit" in query and query["limit"]:
                try:
                    limit = max(1, min(500, int(query["limit"][0])))
                except ValueError:
                    return HTTPStatus.BAD_REQUEST, {"error": "invalid_limit"}
            severity = query["severity"][0] if "severity" in query and query["severity"] else None
            return HTTPStatus.OK, self._coordinator.get_alerts(limit=limit, severity=severity)

        if upper_method == "GET" and path in {"/api/v1/tanker/recovery/runs", "/api/v1/tanker/recovery"}:
            limit = 20
            if "limit" in query and query["limit"]:
                try:
                    limit = max(1, min(100, int(query["limit"][0])))
                except ValueError:
                    return HTTPStatus.BAD_REQUEST, {"error": "invalid_limit"}
            return HTTPStatus.OK, self._coordinator.get_recovery_runs(limit=limit)

        if upper_method == "POST" and path == "/api/v1/tanker/batches":
            try:
                payload = self._parse_json_object(body)
                result = self._coordinator.process_batch(payload)
                return HTTPStatus.OK, result
            except BatchWithdrawnError as exc:
                return HTTPStatus.CONFLICT, {"error": "batch_withdrawn", "message": str(exc)}
            except (VersionConflictError, StalePolicyError, IdempotencyConflictError, VersionMismatchError) as exc:
                return HTTPStatus.CONFLICT, {"error": "ledger_conflict", "message": str(exc)}
            except (ValueError, KeyError, TypeError) as exc:
                return HTTPStatus.BAD_REQUEST, {"error": "bad_request", "message": str(exc)}

        if upper_method == "POST" and path in {
            "/api/v1/tanker/batches/retract",
            "/api/v1/tanker/withdrawals/retract",
        }:
            try:
                payload = self._parse_json_object(body)
                batch_id = str(payload.get("batch_id") or payload.get("withdrawal_batch_id") or "").strip()
                if not batch_id:
                    return HTTPStatus.BAD_REQUEST, {"error": "missing_batch_id"}
                reason = str(payload.get("reason", "http_retraction"))
                auto_recover = bool(payload.get("auto_recover", False))
                recovery_batches = payload.get("batches") or payload.get("recovery_batches")
                result = self._coordinator.retract_batch(
                    batch_id, reason=reason, auto_recover=auto_recover, recovery_batches=recovery_batches,
                )
                return HTTPStatus.OK, result
            except BatchWithdrawnError as exc:
                return HTTPStatus.CONFLICT, {"error": "batch_withdrawn", "message": str(exc)}
            except StalePolicyError as exc:
                return HTTPStatus.CONFLICT, {"error": "batch_not_found", "message": str(exc)}
            except (ValueError, TypeError) as exc:
                return HTTPStatus.BAD_REQUEST, {"error": "bad_request", "message": str(exc)}

        if upper_method == "POST" and path in {
            "/api/v1/tanker/recovery/run",
            "/api/v1/tanker/recovery",
            "/api/v1/tanker/recover",
            "/api/v1/tanker/batches/recover",
            "/api/v1/tanker/withdrawals/recover",
        }:
            try:
                payload = self._parse_json_object(body)
                trigger = str(payload.get("trigger_batch_id") or payload.get("batch_id") or "").strip()
                if not trigger:
                    return HTTPStatus.BAD_REQUEST, {"error": "missing_trigger_batch_id"}
                batches = payload.get("batches") or payload.get("recovery_batches") or payload.get("manifest")
                reason = str(payload.get("reason", "http_recovery"))
                commit = bool(payload.get("commit", True))
                result = self._coordinator.recover_after_withdrawal(trigger, batches=batches, reason=reason, commit=commit)
                return HTTPStatus.OK, result
            except RecoveryNotFoundError as exc:
                return HTTPStatus.NOT_FOUND, {"error": "recovery_trigger_not_found", "message": str(exc)}
            except BatchWithdrawnError as exc:
                return HTTPStatus.CONFLICT, {"error": "batch_withdrawn", "message": str(exc)}
            except (RecoveryError, StalePolicyError) as exc:
                return HTTPStatus.CONFLICT, {"error": "recovery_conflict", "message": str(exc)}
            except (ValueError, KeyError, TypeError) as exc:
                return HTTPStatus.BAD_REQUEST, {"error": "bad_request", "message": str(exc)}

        if upper_method == "POST" and path == "/api/v1/tanker/policies/rollback":
            try:
                payload = self._parse_json_object(body)
                if "target_version" not in payload:
                    return HTTPStatus.BAD_REQUEST, {"error": "missing_target_version"}
                target_version = int(payload["target_version"])
                reason = str(payload.get("reason", "http_rollback"))
                result = self._coordinator.rollback_policy(target_version, reason=reason)
                return HTTPStatus.OK, result
            except StalePolicyError as exc:
                return HTTPStatus.CONFLICT, {"error": "invalid_policy_version", "message": str(exc)}
            except (ValueError, TypeError) as exc:
                return HTTPStatus.BAD_REQUEST, {"error": "bad_request", "message": str(exc)}

        return HTTPStatus.NOT_FOUND, {"error": "not_found", "method": upper_method, "path": path}

    @staticmethod
    def _parse_json_object(body: bytes) -> dict[str, Any]:
        if not body:
            return {}
        try:
            decoded = json.loads(body.decode("utf-8"))
        except (UnicodeDecodeError, json.JSONDecodeError) as exc:
            raise ValueError(f"Invalid JSON payload: {exc}") from exc
        if not isinstance(decoded, dict):
            raise ValueError("JSON body must be an object")
        return decoded


def create_server(
    host: str,
    port: int,
    coordinator: TankerBackhaulCoordinator,
) -> ThreadingHTTPServer:
    """Create a ThreadingHTTPServer bound to the given host and port."""
    app = TankerHTTPApp(coordinator)

    class _Handler(BaseHTTPRequestHandler):
        def do_GET(self) -> None:
            self._handle("GET")

        def do_POST(self) -> None:
            self._handle("POST")

        def _handle(self, method: str) -> None:
            length = int(self.headers.get("Content-Length", "0") or 0)
            body = self.rfile.read(length) if length > 0 else b""
            status, payload = app.dispatch(method, self.path, body)
            raw = json.dumps(payload, ensure_ascii=False).encode("utf-8")
            self.send_response(status)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Length", str(len(raw)))
            self.end_headers()
            self.wfile.write(raw)

        def log_message(self, format: str, *args: object) -> None:
            return

    return ThreadingHTTPServer((host, port), _Handler)
