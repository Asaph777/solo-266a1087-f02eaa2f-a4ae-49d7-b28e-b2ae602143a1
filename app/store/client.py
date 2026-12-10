"""Store clients used by the web process.

Two implementations of the same small interface:

* :class:`LocalStoreClient` wraps an in-process :class:`StoreService` — used by
  the unit tests and when the web runs without remote stores.
* :class:`HttpStoreClient` talks to a store container over HTTP and translates
  remote error codes back into the shared exception types.

The web service only depends on this interface, so an online cutover is just
swapping one client for another inside its lock: the process and its PID never
change.
"""
from __future__ import annotations

import json
import urllib.error
import urllib.request
from typing import Dict, Optional

from ..errors import StoreError, StoreUnavailable, from_code
from .service import StoreService

DEFAULT_TIMEOUT = 5.0
SNAPSHOT_TIMEOUT = 15.0


class StoreClient:
    """Abstract backend client.  Every method raises :class:`StoreError`."""

    name = "abstract"

    def health(self) -> dict:
        raise NotImplementedError

    def snapshot(self) -> dict:
        raise NotImplementedError

    def placement(self) -> Dict[str, int]:
        raise NotImplementedError

    def invariants(self) -> dict:
        raise NotImplementedError

    def move(self, src: int, dst: int, shard_id: str) -> dict:
        raise NotImplementedError

    def export_state(self) -> dict:
        raise NotImplementedError

    def replace_state(self, state: dict) -> dict:
        raise NotImplementedError

    def verify_against(self, state: dict) -> dict:
        raise NotImplementedError

    def shard_bytes(self, shard_id: str) -> bytes:
        raise NotImplementedError


class LocalStoreClient(StoreClient):
    """In-process client, keeping the original single-process behaviour."""

    def __init__(self, service: Optional[StoreService] = None,
                 name: str = "local") -> None:
        self._service = service or StoreService(name=name)
        self.name = self._service.name

    @property
    def service(self) -> StoreService:
        return self._service

    def health(self) -> dict:
        return self._service.health()

    def snapshot(self) -> dict:
        return self._service.snapshot()

    def placement(self) -> Dict[str, int]:
        return self._service.placement()

    def invariants(self) -> dict:
        return self._service.invariants()

    def move(self, src: int, dst: int, shard_id: str) -> dict:
        return self._service.move(src, dst, shard_id)

    def export_state(self) -> dict:
        return self._service.export_state()

    def replace_state(self, state: dict) -> dict:
        return self._service.replace_state(state)

    def verify_against(self, state: dict) -> dict:
        return self._service.verify_against(state)

    def shard_bytes(self, shard_id: str) -> bytes:
        return self._service.shard_bytes(shard_id)


class HttpStoreClient(StoreClient):
    """HTTP client for a store container."""

    def __init__(self, base_url: str, name: str,
                 timeout: float = DEFAULT_TIMEOUT) -> None:
        self.base_url = base_url.rstrip("/")
        self.name = name
        self.timeout = timeout
        # Test hook: when True the next mutating call fails as if unreachable.
        self.force_unavailable = False

    def _url(self, path: str) -> str:
        return self.base_url + path

    def _request_json(self, path: str, payload: Optional[dict] = None,
                      timeout: Optional[float] = None) -> dict:
        data = None
        headers = {"Accept": "application/json"}
        if payload is not None:
            data = json.dumps(payload).encode("utf-8")
            headers["Content-Type"] = "application/json"
        req = urllib.request.Request(
            self._url(path), data=data, headers=headers,
            method="POST" if payload is not None else "GET")
        try:
            with urllib.request.urlopen(
                    req, timeout=timeout or self.timeout) as resp:
                return json.loads(resp.read().decode("utf-8"))
        except urllib.error.HTTPError as exc:
            try:
                body = json.loads(exc.read().decode("utf-8"))
            except (ValueError, UnicodeDecodeError):
                body = {}
            raise from_code(body.get("error", "STORE_ERROR"),
                            body.get("detail"))
        except (urllib.error.URLError, TimeoutError, OSError) as exc:
            raise StoreUnavailable(detail="%s: %s" % (self.name, exc)) from exc

    def health(self) -> dict:
        return self._request_json("/store/health")

    def snapshot(self) -> dict:
        return self._request_json("/store/snapshot")

    def placement(self) -> Dict[str, int]:
        snap = self.snapshot()
        placed: Dict[str, int] = {}
        for vol in snap.get("volumes", []):
            for shard in vol["shards"]:
                placed[shard["id"]] = vol["volume"]
        return placed

    def invariants(self) -> dict:
        return self._request_json("/store/invariants")

    def move(self, src: int, dst: int, shard_id: str) -> dict:
        if self.force_unavailable:
            raise StoreUnavailable(detail="%s forced offline" % self.name)
        return self._request_json("/store/move",
                                  {"src": src, "dst": dst, "shard": shard_id})

    def export_state(self) -> dict:
        return self._request_json("/store/state", timeout=SNAPSHOT_TIMEOUT)

    def replace_state(self, state: dict) -> dict:
        if self.force_unavailable:
            raise StoreUnavailable(detail="%s forced offline" % self.name)
        return self._request_json("/store/state/replace", state,
                                  timeout=SNAPSHOT_TIMEOUT)

    def verify_against(self, state: dict) -> dict:
        return self._request_json("/store/verify", state,
                                  timeout=SNAPSHOT_TIMEOUT)

    def shard_bytes(self, shard_id: str) -> bytes:
        if self.force_unavailable:
            raise StoreUnavailable(detail="%s forced offline" % self.name)
        req = urllib.request.Request(
            self._url("/store/shard/" + urllib.request.quote(shard_id, "")))
        try:
            with urllib.request.urlopen(req, timeout=self.timeout) as resp:
                return resp.read()
        except urllib.error.HTTPError as exc:
            try:
                body = json.loads(exc.read().decode("utf-8"))
            except (ValueError, UnicodeDecodeError):
                body = {}
            raise from_code(body.get("error", "STORE_ERROR"))
        except (urllib.error.URLError, TimeoutError, OSError) as exc:
            raise StoreUnavailable(detail="%s: %s" % (self.name, exc)) from exc
