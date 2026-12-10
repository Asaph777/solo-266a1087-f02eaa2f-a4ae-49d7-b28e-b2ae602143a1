"""HTTP front end and CLI for the standalone load-test container."""
from __future__ import annotations

import json
import os
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Optional
from urllib.parse import urlparse

from .runner import LoadTestRunner

MAX_BODY = 1 << 16


class LoadTestState:
    def __init__(self) -> None:
        self.lock = threading.Lock()
        self.running = False
        self.last_receipt: Optional[dict] = None
        self.last_started_at: Optional[float] = None


state = LoadTestState()


def _json(handler, status: int, payload: dict) -> None:
    body = json.dumps(payload, ensure_ascii=False).encode("utf-8")
    handler.send_response(status)
    handler.send_header("Content-Type", "application/json; charset=utf-8")
    handler.send_header("Content-Length", str(len(body)))
    handler.send_header("Cache-Control", "no-store")
    handler.end_headers()
    handler.wfile.write(body)


def _run_async(web_url: str, workers: int, moves_per_worker: int) -> None:
    runner = LoadTestRunner(web_url, workers=workers,
                            moves_per_worker=moves_per_worker)
    receipt = runner.run()
    with state.lock:
        state.last_receipt = receipt
        state.running = False


class LoadTestHandler(BaseHTTPRequestHandler):
    server_version = "ShardLoad/1.0"
    protocol_version = "HTTP/1.1"

    def log_message(self, fmt, *args):
        pass

    def do_GET(self):
        path = urlparse(self.path).path
        if path == "/loadtest/health":
            with state.lock:
                _json(self, 200, {"ok": True, "running": state.running,
                                  "has_receipt": state.last_receipt is not None})
            return
        if path == "/loadtest/receipt":
            with state.lock:
                _json(self, 200, {"ok": True,
                                  "receipt": state.last_receipt,
                                  "running": state.running})
            return
        _json(self, 404, {"ok": False, "error": "NOT_FOUND"})

    def do_POST(self):
        path = urlparse(self.path).path
        if path != "/loadtest/run":
            _json(self, 404, {"ok": False, "error": "NOT_FOUND"})
            return
        length = self.headers.get("Content-Length")
        payload = {}
        if length:
            try:
                size = int(length)
                if 0 <= size <= MAX_BODY:
                    payload = json.loads(self.rfile.read(size).decode("utf-8"))
            except (ValueError, UnicodeDecodeError, json.JSONDecodeError):
                _json(self, 400, {"ok": False, "error": "BAD_REQUEST"})
                return
        with state.lock:
            if state.running:
                _json(self, 409, {"ok": False, "error": "LOADTEST_RUNNING"})
                return
            state.running = True
        web_url = payload.get("web_url") or \
            os.environ.get("WEB_URL", "http://shard-web:8000")
        workers = int(payload.get("workers", 4))
        moves = int(payload.get("moves_per_worker", 6))
        thread = threading.Thread(
            target=_run_async, args=(web_url, workers, moves), daemon=True)
        thread.start()
        _json(self, 202, {"ok": True, "started": True, "web_url": web_url,
                          "workers": workers, "moves_per_worker": moves})


def make_server(host: str = "0.0.0.0", port: int = 8002) -> ThreadingHTTPServer:
    server = ThreadingHTTPServer((host, port), LoadTestHandler)
    server.daemon_threads = True
    return server


def main() -> None:
    port = int(os.environ.get("PORT", "8002"))
    host = os.environ.get("HOST", "0.0.0.0")
    # Optional one-shot CLI mode: python -m app.loadtest --once [web_url]
    import sys
    if "--once" in sys.argv:
        web_url = sys.argv[-1] if not sys.argv[-1].startswith("--") \
            else os.environ.get("WEB_URL", "http://127.0.0.1:8000")
        workers = int(os.environ.get("WORKERS", "4"))
        moves = int(os.environ.get("MOVES_PER_WORKER", "6"))
        receipt = LoadTestRunner(web_url, workers=workers,
                                 moves_per_worker=moves).run()
        print(json.dumps(receipt, indent=2, ensure_ascii=False))
        return
    server = make_server(host, port)
    print("load tester on http://%s:%d" % (host, port), flush=True)
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        server.server_close()


if __name__ == "__main__":
    main()
