"""HTTP front end for the shard relocation web service (stdlib only).

One process owns exactly one :class:`RelocationService`, so toggling the
hotfix or cutting over between the legacy and the new volume store never
changes the PID.  A threaded HTTP server keeps diagnostics responsive while
requests sit in the queue or a cutover holds the service lock.

Backend stores are configured through environment variables:

* ``LEGACY_STORE_URL`` / ``NEW_STORE_URL``  HTTP base URLs of the two
  independent store containers.  If the legacy store cannot be reached at
  startup the process falls back to an in-process store so the original
  single-process deployment and the unit tests keep working.
"""
from __future__ import annotations

import json
import os
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Callable, Dict, Optional, Tuple
from urllib.parse import unquote, urlparse

from .errors import IdempotencyConflict, StoreError, StoreSwitching
from .model import build_pool
from .samples import SAMPLES, SLOT_COUNT
from .service import RelocationService
from .store.client import HttpStoreClient, LocalStoreClient
from .store.service import StoreService

APP_DIR = os.path.dirname(os.path.abspath(__file__))
STATIC_DIR = os.path.join(APP_DIR, "static")
MAX_BODY = 1 << 20


def build_service() -> RelocationService:
    legacy_url = os.environ.get("LEGACY_STORE_URL")
    new_url = os.environ.get("NEW_STORE_URL")
    if not legacy_url:
        # Local / test deployment: one in-process store, no remote containers.
        return RelocationService(
            LocalStoreClient(StoreService(name="local")),
            slot_count=SLOT_COUNT)
    legacy = HttpStoreClient(legacy_url, name=os.environ.get(
        "LEGACY_STORE_NAME", "store-legacy"))
    new = HttpStoreClient(new_url, name=os.environ.get(
        "NEW_STORE_NAME", "store-new")) if new_url else None
    try:
        legacy.health()
    except StoreError:
        # The store container is not wired up (e.g. running locally without
        # compose): keep the process fully functional with an in-process pool.
        legacy = LocalStoreClient(StoreService(name="local-fallback"))
        new = None
    return RelocationService(legacy, slot_count=SLOT_COUNT, standby_client=new)


service = build_service()
service_lock = threading.Lock()
loadtest_proxy_url = os.environ.get("LOADTEST_URL")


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


def _error(handler: "Handler", code: str, status: int = 400,
           detail: Optional[str] = None) -> None:
    payload = {"ok": False, "error": code}
    if detail:
        payload["detail"] = detail
    _json(handler, status, payload)


# ------------------------------------------------------------------ handlers
def handle_health(handler, body, _params) -> Tuple[int, dict]:
    return 200, {
        "ok": True, "pid": service.pid,
        "hotfix_enabled": service.hotfix_enabled,
        "active_store": service.store_name,
        "standby_store": service.standby.name if service.standby else None,
        "switching": service.switching,
        "switch_count": service.switch_count,
    }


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
    idem_key = data.get("idem_key")
    if idem_key is not None and (not isinstance(idem_key, str) or not idem_key):
        return 400, {"ok": False, "error": "IDEMPOTENCY_KEY_INVALID"}
    try:
        result = service.submit(src, dst, shard, idem_key=idem_key)
    except IdempotencyConflict as exc:
        return exc.http_status, {"ok": False, "error": exc.code,
                                 "detail": str(exc)}
    status = service.status()
    pool_data = _pool_payload()
    if not result["accepted"]:
        return 400, {
            "ok": False, "accepted": False, "error": result["error_code"],
            "volumes_unchanged": True, "status": status, "pool": pool_data,
        }
    rid = result["accepted"][0]
    pending = next((p for p in status["pending"] if p["request_id"] == rid), None)
    finished = next((h for h in service.history
                     if h["request_id"] == rid), None)
    state = result["states"].get(rid, "done")
    if finished is not None and finished["status"] == "rejected":
        return 400, {
            "ok": False, "accepted": False, "request_id": rid,
            "state": "rejected", "error": finished["error"],
            "volumes_unchanged": True,
            "status": status, "pool": pool_data,
        }
    payload = {
        "ok": True, "accepted": True, "request_id": rid,
        "state": state,
        "pending": pending,
        "moved": bool(finished and finished["moved"]) or state == "done",
        "error": None,
        "status": status, "pool": pool_data,
        "active_store": service.store_name,
    }
    if idem_key is not None:
        payload["idem_key"] = idem_key
        payload["idem_replayed"] = bool(result.get("idem_replayed"))
    return 200, payload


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


def handle_switch(handler, body, _params) -> Tuple[int, dict]:
    """Online cutover to the new store; PID unchanged, valid work never fails."""
    try:
        report = service.switch_store()
    except StoreError as exc:
        # New store unreachable or sync failed: old store stays in use.
        return exc.http_status, {
            "ok": False, "error": exc.code, "detail": str(exc),
            "active_store": service.store_name,
            "last_switch": service.last_switch,
            "status": service.status(),
        }
    return 200, {"ok": True, **report, "status": service.status(),
                 "pool": _pool_payload()}


def handle_reconcile(handler, body, _params) -> Tuple[int, dict]:
    receipt = _loadtest_receipt()
    return 200, {"ok": True, **service.reconcile(loadtest_receipt=receipt)}


def _loadtest_receipt():
    if not loadtest_proxy_url:
        return None
    try:
        import urllib.request
        with urllib.request.urlopen(
                loadtest_proxy_url.rstrip("/") + "/loadtest/receipt",
                timeout=3) as resp:
            return json.loads(resp.read().decode("utf-8")).get("receipt")
    except Exception:
        return None


def handle_loadtest_run(handler, body, _params) -> Tuple[int, dict]:
    """Proxy a load-test run request to the independent load-test container."""
    if not loadtest_proxy_url:
        return 400, {"ok": False, "error": "LOADTEST_NOT_CONFIGURED"}
    import urllib.error
    import urllib.request
    payload = body if isinstance(body, dict) else {}
    req = urllib.request.Request(
        loadtest_proxy_url.rstrip("/") + "/loadtest/run",
        data=json.dumps(payload).encode("utf-8"),
        headers={"Content-Type": "application/json"}, method="POST")
    try:
        with urllib.request.urlopen(req, timeout=5) as resp:
            return resp.status, json.loads(resp.read().decode("utf-8"))
    except urllib.error.HTTPError as exc:
        return exc.code, json.loads(exc.read().decode("utf-8"))
    except (urllib.error.URLError, OSError) as exc:
        return 502, {"ok": False, "error": "LOADTEST_UNAVAILABLE",
                     "detail": str(exc)}


def handle_loadtest_receipt(handler, body, _params) -> Tuple[int, dict]:
    if not loadtest_proxy_url:
        return 200, {"ok": True, "receipt": None, "running": False}
    import urllib.error
    import urllib.request
    try:
        with urllib.request.urlopen(
                loadtest_proxy_url.rstrip("/") + "/loadtest/receipt",
                timeout=3) as resp:
            return 200, json.loads(resp.read().decode("utf-8"))
    except (urllib.error.URLError, OSError) as exc:
        return 502, {"ok": False, "error": "LOADTEST_UNAVAILABLE",
                     "detail": str(exc)}


def handle_shard_bytes(handler, body, params) -> Tuple[int, dict]:
    shard_id = params.get("shard_id", "")
    try:
        data, digest = service.shard_bytes(shard_id)
    except StoreError as exc:
        return exc.http_status, {"ok": False, "error": exc.code}
    handler.send_response(200)
    handler.send_header("Content-Type", "application/octet-stream")
    handler.send_header("Content-Length", str(len(data)))
    handler.send_header("X-Shard-Id", shard_id)
    handler.send_header("X-SHA-256", digest)
    handler.send_header("Cache-Control", "no-store")
    handler.end_headers()
    handler.wfile.write(data)
    return None  # response already written


ROUTES: Dict[tuple, Callable] = {
    ("GET", "/api/health"): handle_health,
    ("GET", "/api/pool"): handle_pool,
    ("GET", "/api/status"): handle_status,
    ("GET", "/api/samples"): handle_samples,
    ("GET", "/api/reconcile"): handle_reconcile,
    ("POST", "/api/request"): handle_request,
    ("POST", "/api/hotfix/enable"): handle_hotfix_enable,
    ("POST", "/api/hotfix/disable"): handle_hotfix_disable,
    ("POST", "/api/reset"): handle_reset,
    ("POST", "/api/dispatch"): handle_dispatch,
    ("POST", "/api/store/switch"): handle_switch,
    ("POST", "/api/loadtest/run"): handle_loadtest_run,
    ("GET", "/api/loadtest/receipt"): handle_loadtest_receipt,
}

STATIC_FILES = {
    "/": "index.html",
    "/index.html": "index.html",
    "/static/app.js": "app.js",
    "/static/style.css": "style.css",
}


class Handler(BaseHTTPRequestHandler):
    server_version = "ShardReloc/2.0"
    protocol_version = "HTTP/1.1"

    def log_message(self, fmt, *args):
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
            self._safe_call(handle_sample, self._read_body(), params)
            return
        if method == "GET" and path.startswith("/api/shard/"):
            params = {"shard_id": unquote(path[len("/api/shard/"):])}
            self._safe_call(handle_shard_bytes, {}, params, raw_response=True)
            return
        handler_fn = ROUTES.get((method, path))
        if handler_fn is None:
            _error(self, "NOT_FOUND", 404)
            return
        self._safe_call(handler_fn, self._read_body(), {})

    def _safe_call(self, fn, body, params, raw_response: bool = False) -> None:
        try:
            result = fn(self, body, params)
            if raw_response and result is None:
                return
            status, payload = result
        except StoreSwitching as exc:
            _json(self, exc.http_status, {"ok": False, "error": exc.code,
                                          "detail": "store cutover in progress"})
            return
        except StoreError as exc:
            _json(self, exc.http_status,
                  {"ok": False, "error": exc.code, "detail": str(exc)})
            return
        except Exception as exc:  # pragma: no cover - defensive
            _json(self, 500, {"ok": False, "error": "INTERNAL",
                              "detail": str(exc)})
            return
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
        return _parse_json(self.rfile.read(size))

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
    print("shard relocation web service on http://%s:%d (pid %d, store %s)"
          % (host, port, service.pid, service.store_name), flush=True)
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        server.server_close()


if __name__ == "__main__":
    main()
