"""HTTP front end for an independent volume store (stdlib only).

The store exposes a small JSON API used by the web process and, for shard
byte fetches, the load tester:

* ``GET  /store/health``                liveness, pid, move counters
* ``GET  /store/snapshot``              volume layout and per-shard hashes
* ``GET  /store/invariants``            placement / conservation checks
* ``GET  /store/state``                 full portable state (payload bytes)
* ``POST /store/move``                  atomic shard move
* ``POST /store/state/replace``         cutover: validate then swap pool
* ``POST /store/verify``                per-shard comparison with a snapshot
* ``GET  /store/shard/<id>``            raw binary bytes of one shard
"""
from __future__ import annotations

import json
import os
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Callable, Dict, Optional, Tuple
from urllib.parse import unquote, urlparse

from ..errors import StoreError
from .service import StoreService

MAX_BODY = 16 << 20  # snapshots carry every shard's bytes


def make_store(name: Optional[str] = None) -> StoreService:
    return StoreService(name=name or os.environ.get("STORE_NAME", "store"))


store = make_store()


def _json(handler: "StoreHandler", status: int, payload: dict) -> None:
    body = json.dumps(payload, ensure_ascii=False).encode("utf-8")
    handler.send_response(status)
    handler.send_header("Content-Type", "application/json; charset=utf-8")
    handler.send_header("Content-Length", str(len(body)))
    handler.send_header("Cache-Control", "no-store")
    handler.end_headers()
    handler.wfile.write(body)


def _read_object(handler: "StoreHandler") -> Optional[dict]:
    length = handler.headers.get("Content-Length")
    if not length:
        return {}
    try:
        size = int(length)
    except ValueError:
        return None
    if size < 0 or size > MAX_BODY:
        return None
    raw = handler.rfile.read(size)
    try:
        data = json.loads(raw.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError):
        return None
    return data if isinstance(data, dict) else None


def handle_health(handler, body, _params) -> Tuple[int, dict]:
    return 200, store.health()


def handle_snapshot(handler, body, _params) -> Tuple[int, dict]:
    return 200, {"ok": True, **store.snapshot()}


def handle_invariants(handler, body, _params) -> Tuple[int, dict]:
    return 200, {"ok": True, **store.invariants()}


def handle_state_get(handler, body, _params) -> Tuple[int, dict]:
    return 200, {"ok": True, **store.export_state()}


def handle_state_replace(handler, body, _params) -> Tuple[int, dict]:
    if not body:
        return 400, {"ok": False, "error": "BAD_REQUEST"}
    return 200, store.replace_state(body)


def handle_move(handler, body, _params) -> Tuple[int, dict]:
    body = body or {}
    src, dst, shard = body.get("src"), body.get("dst"), body.get("shard")
    if isinstance(src, bool) or isinstance(dst, bool) \
            or not isinstance(src, int) or not isinstance(dst, int) \
            or not isinstance(shard, str) or not shard:
        return 400, {"ok": False, "error": "BAD_REQUEST"}
    return 200, store.move(src, dst, shard)


def handle_verify(handler, body, _params) -> Tuple[int, dict]:
    if not body:
        return 400, {"ok": False, "error": "BAD_REQUEST"}
    return 200, {"ok": True, **store.verify_against(body)}


class StoreHandler(BaseHTTPRequestHandler):
    server_version = "ShardStore/1.0"
    protocol_version = "HTTP/1.1"

    def log_message(self, fmt, *args):
        pass

    def do_GET(self):
        path = urlparse(self.path).path
        if path == "/store/health":
            self._safe(handle_health, {})
            return
        if path == "/store/snapshot":
            self._safe(handle_snapshot, {})
            return
        if path == "/store/invariants":
            self._safe(handle_invariants, {})
            return
        if path == "/store/state":
            self._safe(handle_state_get, {})
            return
        if path.startswith("/store/shard/"):
            shard_id = unquote(path[len("/store/shard/"):])
            self._serve_shard(shard_id)
            return
        _json(self, 404, {"ok": False, "error": "NOT_FOUND"})

    def do_POST(self):
        path = urlparse(self.path).path
        body = _read_object(self)
        if body is None:
            _json(self, 400, {"ok": False, "error": "BAD_REQUEST"})
            return
        routes: Dict[str, Callable] = {
            "/store/move": handle_move,
            "/store/state/replace": handle_state_replace,
            "/store/verify": handle_verify,
        }
        handler_fn = routes.get(path)
        if handler_fn is None:
            _json(self, 404, {"ok": False, "error": "NOT_FOUND"})
            return
        self._safe(handler_fn, body)

    def _serve_shard(self, shard_id: str) -> None:
        try:
            data = store.shard_bytes(shard_id)
        except StoreError as exc:
            _json(self, exc.http_status, {"ok": False, "error": exc.code})
            return
        self.send_response(200)
        self.send_header("Content-Type", "application/octet-stream")
        self.send_header("Content-Length", str(len(data)))
        self.send_header("X-Shard-Id", shard_id)
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        self.wfile.write(data)

    def _safe(self, fn, body) -> None:
        try:
            status, payload = fn(self, body, {})
        except StoreError as exc:
            _json(self, exc.http_status,
                  {"ok": False, "error": exc.code, "detail": str(exc)})
            return
        except Exception as exc:  # pragma: no cover - defensive
            _json(self, 500, {"ok": False, "error": "INTERNAL",
                              "detail": str(exc)})
            return
        _json(self, status, payload)


def make_server(host: str = "0.0.0.0", port: int = 8001,
                service: Optional[StoreService] = None) -> ThreadingHTTPServer:
    global store
    if service is not None:
        store = service
    server = ThreadingHTTPServer((host, port), StoreHandler)
    server.daemon_threads = True
    return server


def main() -> None:
    port = int(os.environ.get("PORT", "8001"))
    host = os.environ.get("HOST", "0.0.0.0")
    name = os.environ.get("STORE_NAME", "store")
    server = make_server(host, port, StoreService(name=name))
    print("volume store %r on http://%s:%d (pid %d)"
          % (name, host, port, store.pid), flush=True)
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        server.server_close()


if __name__ == "__main__":
    main()
