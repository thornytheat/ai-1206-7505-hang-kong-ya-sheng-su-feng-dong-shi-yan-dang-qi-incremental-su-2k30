from __future__ import annotations

import argparse
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
from pathlib import Path
import threading
from typing import Any

from wind_tunnel_index.pipeline import WindTunnelIndexPipeline
from wind_tunnel_index.tunnel_epoch_switch import EpochSwitchRequest


ROUTE_INVENTORY: list[dict[str, str]] = [
    {"method": "GET", "path": "/healthz", "summary": "Service liveness and SQLite WAL epoch head"},
    {"method": "GET", "path": "/routes", "summary": "JSON route inventory"},
    {"method": "GET", "path": "/api/epoch", "summary": "Current active epoch and cache statistics"},
    {"method": "GET", "path": "/api/journal", "summary": "SHA-256 hash-chained publish/rollback journal"},
    {"method": "POST", "path": "/api/deltas/ingest", "summary": "Ingest incremental blowdown slot deltas and publish epoch"},
    {"method": "POST", "path": "/api/balance/abort", "summary": "Apply strain-gauge balance fault abort tombstones"},
    {"method": "POST", "path": "/api/balance/late-fault", "summary": "Adjudicate a late-arriving balance fault: restore safe windows, keep continuing isolations"},
    {"method": "POST", "path": "/api/balance/adjudicate", "summary": "Balance-aware adjudication of recoverable slots vs. continuing isolation"},
    {"method": "POST", "path": "/api/slots/search", "summary": "Multi-signal RRF blowdown slot search with OOD gate"},
    {"method": "POST", "path": "/api/epoch/switch", "summary": "Optimistic version-locked epoch switch"},
    {"method": "POST", "path": "/api/epoch/rollback", "summary": "Atomic rollback to a recorded epoch snapshot"},
    {"method": "POST", "path": "/api/metrics/evaluate", "summary": "Offline MRR, NDCG@k, Recall@k evaluation"},
]


class WindTunnelRequestHandler(BaseHTTPRequestHandler):
    pipeline: WindTunnelIndexPipeline
    state_lock: threading.Lock

    def log_message(self, format: str, *args: Any) -> None:
        return

    def _send_json(self, status_code: int, payload: dict[str, Any]) -> None:
        raw = json.dumps(payload, ensure_ascii=False, indent=2).encode("utf-8")
        self.send_response(status_code)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(raw)))
        self.end_headers()
        self.wfile.write(raw)

    def _read_json_body(self) -> dict[str, Any]:
        length_hdr = self.headers.get("Content-Length", "0")
        try:
            length = int(length_hdr)
        except ValueError as exc:
            raise ValueError("invalid Content-Length header") from exc
        if length <= 0:
            raise ValueError("request body must be non-empty JSON object")
        raw = self.rfile.read(length)
        try:
            parsed = json.loads(raw.decode("utf-8"))
        except (UnicodeDecodeError, json.JSONDecodeError) as exc:
            raise ValueError(f"malformed JSON body: {exc}") from exc
        if not isinstance(parsed, dict):
            raise ValueError("JSON body must be an object")
        return parsed

    def do_GET(self) -> None:
        path = self.path.split("?", 1)[0]
        if path == "/healthz":
            with self.state_lock:
                head = self.pipeline.epochs.current_state()
                self._send_json(
                    HTTPStatus.OK,
                    {
                        "status": "ok",
                        "service": "wind_tunnel_index",
                        "epoch_id": head.epoch_id,
                        "epoch_version": head.epoch_version,
                        "config_hash": head.config_hash,
                    },
                )
            return

        if path == "/routes":
            self._send_json(HTTPStatus.OK, {"routes": ROUTE_INVENTORY})
            return

        if path == "/api/epoch":
            with self.state_lock:
                head = self.pipeline.epochs.current_state()
                self._send_json(
                    HTTPStatus.OK,
                    {
                        "state": head.to_dict(),
                        "index_cache": self.pipeline.index.cache_stats,
                        "match_cache_size": self.pipeline.matcher.cache_size,
                        "journal_cache_size": self.pipeline.journal.cache_size,
                    },
                )
            return

        if path == "/api/journal":
            with self.state_lock:
                summary, cache_hit = self.pipeline.journal.get_summary_view()
                summary["cache_hit"] = cache_hit
                self._send_json(HTTPStatus.OK, summary)
            return

        self._send_json(
            HTTPStatus.NOT_FOUND,
            {"error": "NOT_FOUND", "detail": f"unknown GET route {path}"},
        )

    def do_POST(self) -> None:
        path = self.path.split("?", 1)[0]
        try:
            body = self._read_json_body()
        except ValueError as exc:
            self._send_json(
                HTTPStatus.BAD_REQUEST,
                {"error": "BAD_REQUEST", "detail": str(exc)},
            )
            return

        with self.state_lock:
            try:
                if path == "/api/deltas/ingest":
                    events = body.get("events")
                    if not isinstance(events, list):
                        raise ValueError("'events' must be a list of delta records")
                    target_epoch = str(body.get("target_epoch_id", "")).strip()
                    if not target_epoch:
                        raise ValueError("'target_epoch_id' is required")
                    exp_ver = body.get("expected_version")
                    res = self.pipeline.ingest_deltas_and_publish(
                        raw_events=events,
                        target_epoch_id=target_epoch,
                        expected_version=int(exp_ver) if exp_ver is not None else None,
                        reason=str(body.get("reason", "api-delta-ingest")),
                    )
                    status = (
                        HTTPStatus.OK
                        if res["epoch_outcome"]["accepted"]
                        else HTTPStatus.CONFLICT
                    )
                    self._send_json(status, res)
                    return

                if path == "/api/balance/abort":
                    if "abort_id" not in body or "balance_id" not in body:
                        raise ValueError("'abort_id' and 'balance_id' are required")
                    exp_ver = body.get("expected_version")
                    res = self.pipeline.handle_balance_fault_record(
                        fault_payload=body,
                        expected_version=int(exp_ver) if exp_ver is not None else None,
                    )
                    status = (
                        HTTPStatus.OK
                        if res["epoch_outcome"]["accepted"]
                        else HTTPStatus.CONFLICT
                    )
                    self._send_json(status, res)
                    return

                if path in {"/api/balance/late-fault", "/api/balance/adjudicate"}:
                    if "abort_id" not in body or "balance_id" not in body:
                        raise ValueError("'abort_id' and 'balance_id' are required")
                    exp_ver = body.get("expected_version")
                    res = self.pipeline.adjudicate_late_balance_fault(
                        fault_payload=body,
                        expected_version=int(exp_ver) if exp_ver is not None else None,
                    )
                    status = (
                        HTTPStatus.OK
                        if res["epoch_outcome"]["accepted"]
                        else HTTPStatus.CONFLICT
                    )
                    self._send_json(status, res)
                    return

                if path == "/api/slots/search":
                    if "mach_target" not in body:
                        raise ValueError("'mach_target' is required")
                    resp = self.pipeline.search_slots(body)
                    self._send_json(HTTPStatus.OK, resp.to_dict())
                    return

                if path == "/api/epoch/switch":
                    target_epoch = str(body.get("target_epoch_id", "")).strip()
                    if not target_epoch or "expected_version" not in body:
                        raise ValueError("'target_epoch_id' and 'expected_version' are required")
                    seg = self.pipeline.index.active_segment
                    outcome = self.pipeline.epochs.switch_epoch(
                        EpochSwitchRequest(
                            target_epoch_id=target_epoch,
                            expected_version=int(body["expected_version"]),
                            segment_id=seg.segment_id,
                            segment_digest=seg.segment_digest,
                            tombstone_digest=self.pipeline.tombstones.tombstone_digest(),
                            slot_count=len(seg.postings_by_slot),
                            tombstone_count=len(self.pipeline.tombstones.active_tombstones()),
                            policy_params=dict(body.get("policy_params", {})),
                            reason=str(body.get("reason", "api-epoch-switch")),
                        )
                    )
                    status = HTTPStatus.OK if outcome.accepted else HTTPStatus.CONFLICT
                    self._send_json(status, outcome.to_dict())
                    return

                if path == "/api/epoch/rollback":
                    target_epoch = str(body.get("rollback_to_epoch_id", "")).strip()
                    if not target_epoch or "expected_version" not in body:
                        raise ValueError("'rollback_to_epoch_id' and 'expected_version' are required")
                    outcome = self.pipeline.rollback_to_epoch(
                        rollback_to_epoch_id=target_epoch,
                        expected_version=int(body["expected_version"]),
                        abort_id=str(body.get("abort_id", "API-ROLLBACK")),
                        reason=str(body.get("reason", "api-rollback")),
                    )
                    if outcome.accepted:
                        self._send_json(HTTPStatus.OK, outcome.to_dict())
                    elif outcome.error_code == "UNKNOWN_ROLLBACK_EPOCH":
                        self._send_json(HTTPStatus.BAD_REQUEST, outcome.to_dict())
                    else:
                        self._send_json(HTTPStatus.CONFLICT, outcome.to_dict())
                    return

                if path == "/api/metrics/evaluate":
                    cases = body.get("cases")
                    if not isinstance(cases, list):
                        raise ValueError("'cases' must be a list of evaluation cases")
                    k = int(body.get("k", 5))
                    summary = self.pipeline.evaluate_offline(cases, k=k)
                    self._send_json(HTTPStatus.OK, summary.to_dict())
                    return

                self._send_json(
                    HTTPStatus.NOT_FOUND,
                    {"error": "NOT_FOUND", "detail": f"unknown POST route {path}"},
                )
            except (ValueError, TypeError, KeyError) as exc:
                self._send_json(
                    HTTPStatus.BAD_REQUEST,
                    {"error": "BAD_REQUEST", "detail": str(exc)},
                )


def create_server(
    host: str = "127.0.0.1",
    port: int = 8000,
    config_dir: str | Path | None = None,
    db_path: str | Path = ":memory:",
    bootstrap_seed: bool = True,
) -> tuple[ThreadingHTTPServer, WindTunnelIndexPipeline]:
    pipeline = WindTunnelIndexPipeline.from_config_dir(
        config_dir=config_dir,
        db_path=db_path,
    )
    if bootstrap_seed:
        pipeline.bootstrap_from_seed()
    lock = threading.Lock()

    class BoundHandler(WindTunnelRequestHandler):
        pass

    BoundHandler.pipeline = pipeline
    BoundHandler.state_lock = lock
    server = ThreadingHTTPServer((host, port), BoundHandler)
    return server, pipeline


def main() -> None:
    parser = argparse.ArgumentParser(description="Wind Tunnel Index HTTP Server")
    parser.add_argument("--host", default=os.environ.get("WTI_HOST", "0.0.0.0"))
    parser.add_argument("--port", type=int, default=int(os.environ.get("WTI_PORT", "8000")))
    parser.add_argument("--config-dir", default=os.environ.get("WTI_CONFIG_DIR", ""))
    parser.add_argument("--db-path", default=os.environ.get("WTI_DB_PATH", ":memory:"))
    args = parser.parse_args()

    server, pipeline = create_server(
        host=args.host,
        port=args.port,
        config_dir=args.config_dir or None,
        db_path=args.db_path,
    )
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        server.server_close()
        pipeline.close()


if __name__ == "__main__":
    main()
