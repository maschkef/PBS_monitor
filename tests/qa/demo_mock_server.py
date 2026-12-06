"""Standalone HTTP mock for the remote-backups.com Cloud API, the local PBS
API, the status feed, ntfy and heartbeat endpoints.

The server has **no** external Python dependencies — it uses the standard
library's ``http.server.ThreadingHTTPServer`` so it can run inside the
production Docker images (which only ship ``requirements.txt`` deps) by
being bind-mounted from the repo.

Routes
------
Cloud (remote-backups.com Monitoring API):
    GET /health
    GET /monitoring/v1/datastores
    GET /monitoring/v1/datastores/<id>
    GET /monitoring/v1/datastores/<id>/backups[?ns=…]
    GET /monitoring/v1/datastores/<id>/backups/rsync
    GET /monitoring/v1/datastores/<id>/backups/sftp
    GET /monitoring/v1/datastores/<id>/backups/zfs-recv
    GET /monitoring/v1/datastores/<id>/rescale-log[?range=30d]
    GET /public/total-storage
    GET /public/backups-30-days
    GET /public/traffic-30-days

Local PBS (every response wrapped in ``{"data": …}``):
    GET /api2/json/version
    GET /api2/json/admin/datastore
    GET /api2/json/admin/datastore/<store>/status
    GET /api2/json/admin/datastore/<store>/namespace
    GET /api2/json/admin/datastore/<store>/groups[?ns=…]
    GET /api2/json/admin/datastore/<store>/snapshots[?ns=…]
    GET /api2/json/admin/datastore/<store>/rrd?timeframe=…&cf=AVERAGE
    GET /api2/json/nodes/<node>/tasks?typefilter=…&store=…[&running=false]
    GET /api2/json/config/datastore/<store>
    GET /api2/json/config/prune
    GET /api2/json/config/verify

Status feed:
    GET /status/index.json

Notification sinks (recorded, not forwarded):
    POST /ntfy/<topic>              — stores topic + headers + body
    GET  /heartbeat/<anything>      — stores the full path + query
    POST /heartbeat/<anything>

Inspection:
    GET  /__mock/requests           — returns the recorded ntfy + heartbeat log
    DELETE /__mock/requests         — resets the recorded log

Environment:
    DEMO_RUN_NOW   Integer epoch; pins the world so repeated runs yield the
                   same timestamps.  Falls back to the current minute.
    MOCK_API_HOST  Interface to bind (default: 0.0.0.0).
    MOCK_API_PORT  TCP port (default: 18080).
"""

from __future__ import annotations

import json
import os
import re
import sys
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import parse_qs, urlparse

# Allow running directly (``python tests/qa/demo_mock_server.py``) or as a
# module (``python -m tests.qa.demo_mock_server``) — both paths need to
# import the sibling ``demo_data`` module.
_HERE = Path(__file__).resolve().parent
if str(_HERE) not in sys.path:
    sys.path.insert(0, str(_HERE))

from demo_data import (
    build_world,
    resolve_run_now,
)

_LOG_LOCK = threading.Lock()
_REQUEST_LOG: list[dict] = []
_WORLD: dict = {}

_BACKUP_SUB_PROTOCOLS = {"rsync", "sftp", "zfs-recv"}


# ─── Helpers ────────────────────────────────────────────────────────────

def _record(kind: str, info: dict) -> None:
    with _LOG_LOCK:
        _REQUEST_LOG.append({"kind": kind, **info})


def _project_snapshots(payload: dict, ns_filter: str | None) -> dict:
    """Slice the full backups payload down to a single namespace."""
    ns_filter = ns_filter if ns_filter is not None else ""
    return {
        "namespaces": payload["namespaces"],
        "groups": [g for g in payload["groups"] if g.get("namespace", "") == ns_filter],
        "snapshots": [s for s in payload["snapshots"] if s.get("namespace", "") == ns_filter],
    }


def _overview(payload: dict) -> dict:
    """Return the overview document (namespace listing with empty groups/snapshots)."""
    return {"namespaces": payload["namespaces"], "groups": [], "snapshots": []}


def _pbs_groups_for_ns(backups: dict, ns: str) -> list[dict]:
    return [
        {k: v for k, v in g.items() if k != "namespace"}
        for g in backups["groups"] if g.get("namespace", "") == ns
    ]


def _pbs_snapshots_for_ns(backups: dict, ns: str) -> list[dict]:
    return [
        {k: v for k, v in s.items() if k != "namespace"}
        for s in backups["snapshots"] if s.get("namespace", "") == ns
    ]


# ─── Handler ────────────────────────────────────────────────────────────

class MockHandler(BaseHTTPRequestHandler):
    """HTTP handler covering Cloud + PBS + status feed + sinks."""

    server_version = "PBSMonitorMock/1.0"

    # --- common helpers -------------------------------------------------

    def _send_json(self, status: int, body) -> None:
        payload = json.dumps(body).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(payload)))
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        self.wfile.write(payload)

    def _send_empty(self, status: int) -> None:
        self.send_response(status)
        self.send_header("Content-Length", "0")
        self.end_headers()

    def log_message(self, fmt, *args):
        # Keep stdout quiet during Playwright runs; honour ``MOCK_API_VERBOSE``
        # for manual debugging.
        if os.environ.get("MOCK_API_VERBOSE", "").lower() in ("1", "true", "yes"):
            super().log_message(fmt, *args)

    # --- dispatch -------------------------------------------------------

    def do_GET(self):
        parsed = urlparse(self.path)
        path = parsed.path
        query = parse_qs(parsed.query, keep_blank_values=True)

        handler = self._match_get(path)
        if handler is None:
            self._send_json(404, {"error": "not found", "path": path})
            return
        try:
            handler(path, query)
        except Exception as exc:  # noqa: BLE001  (surface any handler failure as HTTP 500 for test visibility)
            self._send_json(500, {"error": str(exc), "path": path})

    def do_POST(self):
        parsed = urlparse(self.path)
        path = parsed.path
        length = int(self.headers.get("Content-Length", "0") or 0)
        raw_body = self.rfile.read(length) if length > 0 else b""

        if path.startswith("/ntfy/"):
            self._handle_ntfy(path, raw_body)
            return
        if path.startswith("/heartbeat/"):
            self._handle_heartbeat("POST", path, parse_qs(parsed.query))
            return
        self._send_json(404, {"error": "not found", "path": path})

    def do_DELETE(self):
        if urlparse(self.path).path == "/__mock/requests":
            with _LOG_LOCK:
                _REQUEST_LOG.clear()
            self._send_empty(204)
            return
        self._send_json(404, {"error": "not found", "path": self.path})

    # --- route matching -------------------------------------------------

    def _match_get(self, path: str):
        if path == "/health":
            return self._handle_cloud_health
        if path == "/status/index.json":
            return self._handle_status_feed
        if path == "/__mock/requests":
            return self._handle_mock_log
        if path.startswith("/public/"):
            return self._handle_public
        if path.startswith("/monitoring/v1/datastores"):
            return self._handle_cloud_monitoring
        if path.startswith("/api2/json/"):
            return self._handle_pbs
        if path.startswith("/heartbeat/"):
            return self._handle_get_heartbeat
        return None

    # --- Cloud ----------------------------------------------------------

    def _handle_cloud_health(self, path, query):
        self._send_json(200, {"status": "ok"})

    def _handle_public(self, path, query):
        pub = _WORLD["cloud"]["public"]
        if path == "/public/total-storage":
            self._send_json(200, pub["total_storage"])
            return
        if path == "/public/backups-30-days":
            self._send_json(200, pub["backups_30d"])
            return
        if path == "/public/traffic-30-days":
            self._send_json(200, pub["traffic_30d"])
            return
        self._send_json(404, {"error": "unknown public endpoint", "path": path})

    def _handle_cloud_monitoring(self, path, query):
        # List: /monitoring/v1/datastores
        if path == "/monitoring/v1/datastores":
            self._send_json(200, _WORLD["cloud"]["list"])
            return

        # Nested: /monitoring/v1/datastores/<id>...
        m = re.match(r"^/monitoring/v1/datastores/([^/]+)(/.*)?$", path)
        if not m:
            self._send_json(404, {"error": "unknown cloud endpoint", "path": path})
            return
        ds_id, rest = m.group(1), m.group(2) or ""
        if ds_id not in _WORLD["cloud"]["detail"]:
            self._send_json(404, {"error": "unknown datastore", "id": ds_id})
            return

        if rest == "" or rest == "/":
            self._send_json(200, _WORLD["cloud"]["detail"][ds_id])
            return

        if rest == "/rescale-log":
            self._send_json(200, _WORLD["cloud"]["rescale"].get(ds_id, []))
            return

        if rest == "/backups":
            backups = _WORLD["cloud"]["backups"][ds_id]
            if "ns" in query:
                self._send_json(200, _project_snapshots(backups, query["ns"][0]))
            else:
                self._send_json(200, _overview(backups))
            return

        m2 = re.match(r"^/backups/(rsync|sftp|zfs-recv)$", rest)
        if m2:
            # The real API returns empty arrays for these protocols in our
            # fixture — keep that behaviour so the WebUI renders "none".
            self._send_json(200, [])
            return

        self._send_json(404, {"error": "unknown cloud sub-path", "path": path})

    # --- PBS ------------------------------------------------------------

    def _handle_pbs(self, path, query):
        pbs = _WORLD["pbs"]
        store = pbs["store"]
        node = pbs["node"]
        envelope = lambda data: {"data": data}

        if path == "/api2/json/version":
            self._send_json(200, envelope(pbs["version"]))
            return

        if path == "/api2/json/admin/datastore":
            self._send_json(200, envelope([{"store": store}]))
            return

        prefix = f"/api2/json/admin/datastore/{store}"
        if path.startswith(prefix):
            sub = path[len(prefix):]
            if sub == "/status":
                self._send_json(200, envelope(pbs["status"]))
                return
            if sub == "/namespace":
                nss = [
                    {"ns": ns["ns"], "comment": ns.get("comment")}
                    for ns in pbs["backups"]["namespaces"]
                ]
                self._send_json(200, envelope(nss))
                return
            if sub == "/groups":
                ns = query.get("ns", [""])[0]
                self._send_json(200, envelope(_pbs_groups_for_ns(pbs["backups"], ns)))
                return
            if sub == "/snapshots":
                ns = query.get("ns", [""])[0]
                self._send_json(200, envelope(_pbs_snapshots_for_ns(pbs["backups"], ns)))
                return
            if sub == "/rrd":
                tf = query.get("timeframe", ["day"])[0]
                rows = pbs["rrd"].get(tf, [])
                self._send_json(200, envelope(rows))
                return

        if path == f"/api2/json/config/datastore/{store}":
            self._send_json(200, envelope(pbs["config_datastore"]))
            return
        if path == "/api2/json/config/prune":
            self._send_json(200, envelope(pbs["config_prune"]))
            return
        if path == "/api2/json/config/verify":
            self._send_json(200, envelope(pbs["config_verify"]))
            return

        if path == f"/api2/json/nodes/{node}/tasks":
            typefilter = query.get("typefilter", [""])[0]
            tasks = pbs["tasks"].get(typefilter, [])
            # PBS orders newest-first; honour an optional limit if supplied.
            try:
                limit = int(query.get("limit", ["50"])[0])
            except ValueError:
                limit = 50
            self._send_json(200, envelope(tasks[:limit]))
            return

        self._send_json(404, {"error": "unknown pbs endpoint", "path": path})

    # --- Status feed ----------------------------------------------------

    def _handle_status_feed(self, path, query):
        self._send_json(200, _WORLD["status_feed"])

    # --- ntfy / heartbeat sinks ----------------------------------------

    def _handle_ntfy(self, path, body: bytes):
        topic = path.removeprefix("/ntfy/") or ""
        text = body.decode("utf-8", errors="replace")
        _record("ntfy", {
            "topic": topic,
            "headers": {
                k.lower(): v for k, v in self.headers.items()
                if k.lower() in {"title", "priority", "tags", "x-title"}
            },
            "body": text,
        })
        self._send_json(200, {"id": "mock", "topic": topic})

    def _handle_heartbeat(self, method: str, path: str, query: dict):
        _record("heartbeat", {"method": method, "path": path, "query": query})
        self._send_empty(200)

    def _handle_get_heartbeat(self, path, query):
        self._handle_heartbeat("GET", path, query)

    # --- Inspection -----------------------------------------------------

    def _handle_mock_log(self, path, query):
        with _LOG_LOCK:
            self._send_json(200, list(_REQUEST_LOG))


# ─── Entry point ────────────────────────────────────────────────────────

def run(host: str = "0.0.0.0", port: int = 18080) -> None:
    global _WORLD
    run_now = resolve_run_now()
    _WORLD = build_world(run_now)
    server = ThreadingHTTPServer((host, port), MockHandler)
    print(
        f"demo_mock_server: listening on http://{host}:{port}  "
        f"(DEMO_RUN_NOW={run_now})",
        flush=True,
    )
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        server.server_close()


if __name__ == "__main__":
    host = os.environ.get("MOCK_API_HOST", "0.0.0.0")
    try:
        port = int(os.environ.get("MOCK_API_PORT", "18080"))
    except ValueError:
        port = 18080
    run(host=host, port=port)
