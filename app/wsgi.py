"""Optional WSGI adapter over the stdlib HTTP handler.

The service normally runs with ``python -m app`` (a threaded
``http.server``).  This module exposes the same application behind a minimal
WSGI callable for environments that expect ``application``; no third-party
framework is required.
"""
from __future__ import annotations

import io
import os
from typing import Iterable

from .server import Handler


class _WSGIResponse:
    def __init__(self) -> None:
        self.status = "200 OK"
        self.headers = []
        self.body = io.BytesIO()

    def send_response(self, code: int, message: str | None = None) -> None:
        self.status = "%d %s" % (code, message or "OK")

    def send_header(self, name: str, value: str) -> None:
        self.headers.append((name, value))

    def end_headers(self) -> None:
        pass

    def write(self, data: bytes) -> None:
        self.body.write(data)


def application(environ, start_response) -> Iterable[bytes]:
    response = _WSGIResponse()
    handler = Handler.__new__(Handler)
    handler.headers = environ
    handler.rfile = environ.get("wsgi.input", io.BytesIO(b""))
    handler.wfile = response
    handler.request_version = environ.get("SERVER_PROTOCOL", "HTTP/1.1")
    method = environ.get("REQUEST_METHOD", "GET")
    handler.path = environ.get("PATH_INFO", "/")
    qs = environ.get("QUERY_STRING")
    if qs:
        handler.path += "?" + qs
    handler.client_address = (environ.get("REMOTE_ADDR", ""),
                              int(environ.get("REMOTE_PORT", 0) or 0))
    if method == "GET":
        handler.do_GET()
    elif method == "POST":
        handler.do_POST()
    start_response(response.status, response.headers)
    return [response.body.getvalue()]


app = application


if __name__ == "__main__":
    from wsgiref.simple_server import make_server

    port = int(os.environ.get("PORT", "8000"))
    httpd = make_server(os.environ.get("HOST", "0.0.0.0"), port, application)
    httpd.serve_forever()
