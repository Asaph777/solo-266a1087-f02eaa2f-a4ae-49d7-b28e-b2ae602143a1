"""Standalone concurrent load tester (runs as its own container).

The tester drives the *web* service exactly like an external client while an
online store cutover is in progress:

* several worker threads concurrently submit relocation requests on
  non-conflicting volumes, retrying ``STORE_SWITCHING`` (HTTP 503) responses;
* every moved shard is then fetched back by shard id and its raw bytes are
  checked against SHA-256;
* every successful request is re-sent with the same idempotency key, which
  must return the original order id and result without moving anything twice;
  a different parameter set under the same key must report a conflict.

The returned receipt is consumed by the web reconciliation endpoint and shown
on the page next to the new store's eight-volume distribution.
"""
from __future__ import annotations

import hashlib
import json
import random
import threading
import time
import urllib.error
import urllib.request
from dataclasses import dataclass, field
from typing import Dict, List, Optional

from ..errors import StoreSwitching

# Load-test traffic stays on volumes 4..7 so it never touches the deadlock
# rings that occupy volumes 0..2 (and the ring-outside job on volume 3).
LOAD_VOLUMES = [4, 5, 6, 7]
SWITCH_RETRY_AFTER = 0.05
SWITCH_RETRY_DEADLINE = 30.0

class WebClient:
    """Tiny JSON client for the web service used by the load tester."""

    def __init__(self, base_url: str, timeout: float = 8.0) -> None:
        self.base_url = base_url.rstrip("/")
        self.timeout = timeout

    def _open(self, method: str, path: str, payload: Optional[dict] = None,
              raw: bool = False):
        data = None
        headers = {"Accept": "application/json"}
        if payload is not None:
            data = json.dumps(payload).encode("utf-8")
            headers["Content-Type"] = "application/json"
        req = urllib.request.Request(
            self.base_url + path, data=data, headers=headers, method=method)
        with urllib.request.urlopen(req, timeout=self.timeout) as resp:
            body = resp.read()
            if raw:
                return resp.status, body, dict(resp.headers)
            return resp.status, json.loads(body.decode("utf-8")), dict(resp.headers)

    def call(self, method: str, path: str,
             payload: Optional[dict] = None):
        try:
            status, body, _ = self._open(method, path, payload)
            return status, body
        except urllib.error.HTTPError as exc:
            try:
                body = json.loads(exc.read().decode("utf-8"))
            except (ValueError, UnicodeDecodeError):
                body = {"error": "BAD_RESPONSE"}
            return exc.code, body

    def shard_bytes(self, shard_id: str):
        return self._open("GET", "/api/shard/" +
                          urllib.request.quote(shard_id, ""), raw=True)


@dataclass
class Receipt:
    base_url: str
    started_at_epoch: float = field(default_factory=time.time)
    finished_at_epoch: float = 0.0
    elapsed_seconds: float = 0.0
    workers: int = 0
    move_attempts: int = 0
    moves_done: int = 0
    move_rejected: int = 0
    switch_retries: int = 0
    failures: List[dict] = field(default_factory=list)
    shard_checks: List[dict] = field(default_factory=list)
    shard_checks_ok: int = 0
    idem_replays: int = 0
    idem_replay_ok: int = 0
    idem_conflicts_ok: int = 0
    moves: List[dict] = field(default_factory=list)
    active_store_at_end: Optional[str] = None
    ok: bool = False

    def as_dict(self) -> dict:
        return {
            "ok": self.ok,
            "base_url": self.base_url,
            "started_at_epoch": self.started_at_epoch,
            "finished_at_epoch": self.finished_at_epoch,
            "elapsed_seconds": round(self.elapsed_seconds, 6),
            "workers": self.workers,
            "move_attempts": self.move_attempts,
            "moves_done": self.moves_done,
            "move_rejected": self.move_rejected,
            "switch_retries": self.switch_retries,
            "failures": self.failures,
            "shard_checks": self.shard_checks,
            "shard_checks_ok": self.shard_checks_ok,
            "idem_replays": self.idem_replays,
            "idem_replay_ok": self.idem_replay_ok,
            "idem_conflicts_ok": self.idem_conflicts_ok,
            "moves": self.moves,
            "active_store_at_end": self.active_store_at_end,
        }


class LoadTestRunner:
    def __init__(self, base_url: str, workers: int = 4,
                 moves_per_worker: int = 6, seed: int = 20261210) -> None:
        self.client = WebClient(base_url)
        self.workers = workers
        self.moves_per_worker = moves_per_worker
        self.rng = random.Random(seed)
        self._lock = threading.Lock()

    # ------------------------------------------------------------- primitives
    def _post_retrying(self, payload: dict, deadline: float):
        """POST to /api/request, retrying while a cutover window returns 503."""
        while True:
            status, body = self.client.call("POST", "/api/request", payload)
            if status == 503 and body.get("error") == StoreSwitching.code:
                if time.monotonic() > deadline:
                    return status, body
                time.sleep(SWITCH_RETRY_AFTER)
                continue
            return status, body

    def _submit_with_retry(self, receipt: Receipt, payload: dict,
                           deadline: float):
        """POST a relocation, retrying 503 STORE_SWITCHING until cutover ends."""
        with self._lock:
            receipt.move_attempts += 1
        return self._post_retrying(payload, deadline)

    def _current_placement(self) -> Dict[str, int]:
        status, body = self.client.call("GET", "/api/pool")
        if status != 200:
            return {}
        placement: Dict[str, int] = {}
        for vol in body.get("volumes", []):
            if vol["volume"] in LOAD_VOLUMES:
                for shard in vol["shards"]:
                    placement[shard["id"]] = vol["volume"]
        return placement

    def _pick_move(self) -> Optional[dict]:
        placement = self._current_placement()
        candidates = [sid for sid, vol in placement.items()
                      if vol in LOAD_VOLUMES]
        if not candidates:
            return None
        shard = self.rng.choice(sorted(candidates))
        src = placement[shard]
        dst = self.rng.choice([v for v in LOAD_VOLUMES if v != src])
        return {"src": src, "dst": dst, "shard": shard}

    # ------------------------------------------------------------- one worker
    def _worker(self, worker_id: int, receipt: Receipt,
                barrier: threading.Barrier) -> None:
        barrier.wait()
        deadline = time.monotonic() + SWITCH_RETRY_DEADLINE
        for _ in range(self.moves_per_worker):
            move = self._pick_move()
            if move is None:
                continue
            idem_key = "LT-%d-%d-%d" % (
                worker_id, int(time.time() * 1000),
                self.rng.randrange(1 << 20))
            payload = dict(move, idem_key=idem_key)
            status, body = self._submit_with_retry(receipt, payload, deadline)
            if status == 200 and body.get("accepted"):
                rid = body["request_id"]
                with self._lock:
                    receipt.moves_done += 1
                    receipt.moves.append({
                        "request_id": rid,
                        "idem_key": idem_key,
                        "shard": move["shard"],
                        "src_volume": move["src"],
                        "dst_volume": move["dst"],
                        "state": body.get("state"),
                        "moved": body.get("moved"),
                    })
                self._verify_shard(receipt, move["shard"])
                self._verify_idempotency(receipt, payload, rid)
            elif status == 400:
                # Placement rejections (shard moved by another worker) are
                # valid outcomes, not failures.
                with self._lock:
                    receipt.move_rejected += 1
            else:
                with self._lock:
                    receipt.failures.append({
                        "type": "unexpected_status",
                        "status": status, "body_error": body.get("error"),
                        "payload": payload})

    def _verify_shard(self, receipt: Receipt, shard_id: str) -> None:
        deadline = time.monotonic() + SWITCH_RETRY_DEADLINE
        try:
            # Retry the byte fetch across a cutover window as well.
            while True:
                try:
                    status, raw, headers = self.client.shard_bytes(shard_id)
                    break
                except urllib.error.HTTPError as exc:
                    if exc.code == 503 and time.monotonic() <= deadline:
                        with self._lock:
                            receipt.switch_retries += 1
                        time.sleep(SWITCH_RETRY_AFTER)
                        continue
                    raise
            if status != 200:
                raise AssertionError("status %d" % status)
            digest = hashlib.sha256(raw).hexdigest()
            # Cross-check against the hash advertised by the pool API.
            _, pool = self.client.call("GET", "/api/pool")
            advertised = None
            for vol in pool.get("volumes", []):
                for shard in vol["shards"]:
                    if shard["id"] == shard_id:
                        advertised = shard["sha256"]
            ok = digest == advertised
            row = {"shard": shard_id, "bytes": len(raw),
                   "sha256": digest, "advertised_sha256": advertised,
                   "ok": ok}
            with self._lock:
                receipt.shard_checks.append(row)
                if ok:
                    receipt.shard_checks_ok += 1
                else:
                    receipt.failures.append({"type": "sha_mismatch", **row})
        except Exception as exc:  # network/parsing problems count as failures
            with self._lock:
                receipt.failures.append({
                    "type": "shard_fetch", "shard": shard_id,
                    "detail": str(exc)})

    def _verify_idempotency(self, receipt: Receipt, payload: dict,
                            original_rid: str) -> None:
        deadline = time.monotonic() + SWITCH_RETRY_DEADLINE
        # Same key + same params: original order id and result, no second move.
        status, body = self._post_retrying(payload, deadline)
        if status == 503:
            with self._lock:
                receipt.switch_retries += 1
        replay_ok = (
            status == 200
            and body.get("request_id") == original_rid
            and body.get("idem_replayed") is True
        )
        with self._lock:
            receipt.idem_replays += 1
            if replay_ok:
                receipt.idem_replay_ok += 1
            else:
                receipt.failures.append({
                    "type": "idempotency_replay",
                    "status": status, "body": body,
                    "idem_key": payload["idem_key"]})
        # Same key + different params: explicit conflict.
        conflict_payload = dict(payload)
        conflict_payload["dst"] = next(
            v for v in LOAD_VOLUMES
            if v != payload["dst"] and v != payload["src"])
        status, body = self._post_retrying(conflict_payload, deadline)
        if status == 503:
            with self._lock:
                receipt.switch_retries += 1
        conflict_ok = status == 409 and \
            body.get("error") == "IDEMPOTENCY_CONFLICT"
        with self._lock:
            if conflict_ok:
                receipt.idem_conflicts_ok += 1
            else:
                receipt.failures.append({
                    "type": "idempotency_conflict_missing",
                    "status": status, "body": body,
                    "idem_key": payload["idem_key"]})

    # ------------------------------------------------------------------- run
    def run(self) -> dict:
        receipt = Receipt(base_url=self.client.base_url, workers=self.workers)
        barrier = threading.Barrier(self.workers)
        threads = [
            threading.Thread(target=self._worker,
                             args=(i, receipt, barrier), daemon=True)
            for i in range(self.workers)
        ]
        start = time.monotonic()
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join(timeout=60)
        receipt.elapsed_seconds = round(time.monotonic() - start, 6)
        receipt.finished_at_epoch = time.time()
        status, health = self.client.call("GET", "/api/health")
        receipt.active_store_at_end = health.get("active_store")
        receipt.ok = (
            not receipt.failures
            and receipt.shard_checks_ok == len(receipt.shard_checks)
            and receipt.idem_replay_ok == receipt.idem_replays
            and receipt.idem_conflicts_ok == receipt.idem_replays
            and receipt.moves_done > 0
        )
        return receipt.as_dict()
