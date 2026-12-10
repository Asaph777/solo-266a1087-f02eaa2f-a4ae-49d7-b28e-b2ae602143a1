"""HTTP front end for the shard relocation service (stdlib only).

One process owns exactly one :class:`RelocationService`, so enabling or
disabling the hotfix never changes the PID.  A threaded HTTP server keeps the
diagnostics endpoint responsive while requests sit in the queue.
"""
from __future__ import annotations

import json
import os
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Callable, Dict, Optional, Tuple
from urllib.parse import unquote, urlparse

from .model import build_pool
from .samples import SAMPLES, SLOT_COUNT
from .service import RelocationService

APP_DIR = os.path.dirname(os.path.abspath(__file__))
STATIC_DIR = os.path.join(APP_DIR, "static")
MAX_BODY = 1 << 20

service = RelocationService(build_pool(), slot_count=SLOT_COUNT)
service_lock = threading.Lock()


def _pool_payload() -> dict:
    return service.pool_view()


def _parse_json(raw: bytes) -> Optional[dict]:
    try:
        data = json.loads(raw.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError):
        return None
    return data if isinstance(data, dict) else None


def _int_field(data: dict, name: str) -> Optional[int]:
    value = data.get(name)
    if isinstance(value, bool) or not isinstance(value, int):
        return None
    return value


def _json(handler: "Handler", status: int, payload: dict) -> None:
    body = json.dumps(payload, ensure_ascii=False).encode("utf-8")
    handler.send_response(status)
    handler.send_header("Content-Type", "application/json; charset=utf-8")
    handler.send_header("Content-Length", str(len(body)))
    handler.send_header("Cache-Control", "no-store")
    handler.end_headers()
    handler.wfile.write(body)


def _error(handler: "Handler", code: str, status: int = 400) -> None:
    _json(handler, status, {"ok": False, "error": code})


def handle_health(handler, body, _params) -> Tuple[int, dict]:
    return 200, {"ok": True, "pid": service.pid,
                 "hotfix_enabled": service.hotfix_enabled}


def handle_pool(handler, body, _params) -> Tuple[int, dict]:
    return 200, {"ok": True, **_pool_payload()}


def handle_status(handler, body, _params) -> Tuple[int, dict]:
    return 200, {"ok": True, **service.status()}


def handle_samples(handler, body, _params) -> Tuple[int, dict]:
    return 200, {"ok": True, "samples": list(SAMPLES.values()),
                 "slot_count": SLOT_COUNT}


def handle_request(handler, body, _params) -> Tuple[int, dict]:
    data = body or {}
    src = _int_field(data, "src")
    dst = _int_field(data, "dst")
    shard = data.get("shard")
    if src is None or dst is None or not isinstance(shard, str) or not shard:
        return 400, {"ok": False, "error": "BAD_REQUEST"}
    result = service.submit(src, dst, shard)
    status = service.status()
    pool_data = _pool_payload()
    if not result["accepted"]:
        return 400, {
            "ok": False, "accepted": False, "error": result["error_code"],
            "volumes_unchanged": True, "status": status, "pool": pool_data,
        }
    rid = result["accepted"][0]
    pending = next((p for p in status["pending"] if p["request_id"] == rid), None)
    # A request may finish (moved or execution-rejected) inside submit().
    finished = next((h for h in service.history
                     if h["request_id"] == rid), None)
    state = result["states"].get(rid, "done")
    if finished is not None and finished["status"] == "rejected":
        # Rejected at execution time (e.g. the source no longer has the
        # shard).  Nothing was moved; report it as a rejection.
        return 400, {
            "ok": False, "accepted": False, "request_id": rid,
            "state": "rejected", "error": finished["error"],
            "volumes_unchanged": True,
            "status": status, "pool": pool_data,
        }
    return 200, {
        "ok": True, "accepted": True, "request_id": rid,
        "state": state,
        "pending": pending,
        "moved": bool(finished and finished["moved"]) or state == "done",
        "error": None,
        "status": status, "pool": pool_data,
    }


def handle_sample(handler, body, params) -> Tuple[int, dict]:
    sample_id = params.get("sample_id", "")
    sample = SAMPLES.get(sample_id)
    if sample is None:
        return 404, {"ok": False, "error": "UNKNOWN_SAMPLE"}
    items = [(r["src"], r["dst"], r["shard"]) for r in sample["requests"]]
    result = service.submit_batch(items)
    status = service.status()
    return 200, {"ok": True, "sample": sample_id, **result,
                 "status": status, "pool": _pool_payload()}


def handle_hotfix_enable(handler, body, _params) -> Tuple[int, dict]:
    result = service.enable_hotfix()
    return 200, {"ok": True, **result, "status": service.status(),
                 "pool": _pool_payload()}


def handle_hotfix_disable(handler, body, _params) -> Tuple[int, dict]:
    result = service.disable_hotfix()
    status = 409 if result.get("error") == "HOTFIX_BUSY" else 200
    return status, {"ok": result.get("error") is None, **result,
                    "status": service.status()}


def handle_reset(handler, body, _params) -> Tuple[int, dict]:
    result = service.reset()
    status = 409 if result.get("error") == "BUSY" else 200
    return status, {"ok": result.get("reset", False), **result,
                    "pool": _pool_payload(), "status": service.status()}


def handle_dispatch(handler, body, _params) -> Tuple[int, dict]:
    with service.lock:
        service._run_dispatch_locked()
    return 200, {"ok": True, **service.status(), "pool": _pool_payload()}


ROUTES: Dict[str, Callable] = {
    ("GET", "/api/health"): handle_health,
    ("GET", "/api/pool"): handle_pool,
    ("GET", "/api/status"): handle_status,
    ("GET", "/api/samples"): handle_samples,
    ("POST", "/api/request"): handle_request,
    ("POST", "/api/hotfix/enable"): handle_hotfix_enable,
    ("POST", "/api/hotfix/disable"): handle_hotfix_disable,
    ("POST", "/api/reset"): handle_reset,
    ("POST", "/api/dispatch"): handle_dispatch,
}

STATIC_FILES = {
    "/": "index.html",
    "/index.html": "index.html",
    "/static/app.js": "app.js",
    "/static/style.css": "style.css",
}


class Handler(BaseHTTPRequestHandler):
    server_version = "ShardReloc/1.0"
    protocol_version = "HTTP/1.1"

    def log_message(self, fmt, *args):  # keep stdout quiet
        pass

    def _route(self, method: str) -> None:
        path = urlparse(self.path).path
        if method == "GET" and path.startswith("/static/"):
            name = STATIC_FILES.get(path)
            if name is None or ".." in path:
                _error(self, "NOT_FOUND", 404)
                return
            self._serve_static(name)
            return
        if method == "GET" and path in ("/", "/index.html"):
            self._serve_static("index.html")
            return
        if method == "POST" and path.startswith("/api/sample/"):
            params = {"sample_id": unquote(path[len("/api/sample/"):])}
            body = self._read_body()
            self._safe_call(handle_sample, body, params, method, path)
            return
        handler_fn = ROUTES.get((method, path))
        if handler_fn is None:
            _error(self, "NOT_FOUND", 404)
            return
        body = self._read_body()
        self._safe_call(handler_fn, body, {}, method, path)

    def _safe_call(self, fn, body, params, method, path) -> None:
        try:
            status, payload = fn(self, body, params)
        except Exception as exc:  # pragma: no cover - defensive
            status, payload = 500, {"ok": False, "error": "INTERNAL",
                                    "detail": str(exc)}
        _json(self, status, payload)

    def _read_body(self) -> Optional[dict]:
        length = self.headers.get("Content-Length")
        if not length:
            return {}
        try:
            size = int(length)
        except ValueError:
            return None
        if size < 0 or size > MAX_BODY:
            return None
        raw = self.rfile.read(size)
        return _parse_json(raw)

    def _serve_static(self, name: str) -> None:
        path = os.path.join(STATIC_DIR, name)
        if not os.path.isfile(path):
            _error(self, "NOT_FOUND", 404)
            return
        with open(path, "rb") as fh:
            body = fh.read()
        ctype = "text/html; charset=utf-8"
        if name.endswith(".js"):
            ctype = "application/javascript; charset=utf-8"
        elif name.endswith(".css"):
            ctype = "text/css; charset=utf-8"
        self.send_response(200)
        self.send_header("Content-Type", ctype)
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", "no-cache")
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self):
        self._route("GET")

    def do_POST(self):
        self._route("POST")


def make_server(host: str = "0.0.0.0", port: int = 8000) -> ThreadingHTTPServer:
    server = ThreadingHTTPServer((host, port), Handler)
    server.daemon_threads = True
    return server


def main() -> None:
    port = int(os.environ.get("PORT", "8000"))
    host = os.environ.get("HOST", "0.0.0.0")
    server = make_server(host, port)
    print("shard relocation service on http://%s:%d (pid %d)"
          % (host, port, service.pid), flush=True)
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        server.server_close()


if __name__ == "__main__":
    main()
