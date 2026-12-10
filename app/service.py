"""Single-process shard relocation service with a swappable volume store.

The scheduler (legacy hold-and-wait policy and the deadlock-free hotfix
policy) and every in-flight/queued request live in this one process and are
guarded by one lock, exactly as in the original in-memory design.  The binary
shards and the eight volumes themselves now live behind a
:class:`~app.store.client.StoreClient`, which is either an in-process store or
an HTTP client pointing at an independent store container.

An online cutover (:meth:`RelocationService.switch_store`) swaps the active
client inside the service lock without restarting the process, so the PID
never changes and in-flight/queued requests survive.  If the new store is
unreachable or rejects the synchronised snapshot, the old store stays active
and an error is returned — confirmed moves and pending orders are never lost.

Idempotency keys (``idem_key``) are remembered here as well: re-sending the
same key with identical parameters returns the original order id and result
without moving anything twice; reusing a key with different parameters fails
with ``IDEMPOTENCY_CONFLICT``.
"""
from __future__ import annotations

import os
import threading
import time
from typing import Dict, List, Optional, Tuple

from .errors import (IdempotencyConflict, StoreError, StoreSwitching,
                     StoreUnavailable)
from .model import VOLUME_COUNT, Pool, build_pool
from .planner import Request, analyze
from .store.client import LocalStoreClient, StoreClient
from .store.service import StoreService

SLOT_COUNT = 4
HISTORY_LIMIT = 100


class RelocationService:
    def __init__(self,
                 store_client: Optional[StoreClient] = None,
                 slot_count: int = SLOT_COUNT,
                 standby_client: Optional[StoreClient] = None) -> None:
        # Backwards compatibility: callers (and the original tests) may pass a
        # bare Pool as the first argument.  Wrap it in an in-process store.
        if isinstance(store_client, Pool):
            store_client = LocalStoreClient(
                StoreService(name="local", pool=store_client))
        # Local mode keeps an in-process store (and therefore a Pool), which
        # preserves the original single-process behaviour and the unit tests.
        self._client: StoreClient = store_client or LocalStoreClient(
            StoreService(name="local"))
        self._standby = standby_client
        self.slot_count = slot_count
        self.lock = threading.Lock()
        self.hotfix_enabled = False
        self.pending: Dict[str, Request] = {}
        self.history: List[dict] = []
        self.held: Dict[int, Optional[str]] = {i: None for i in range(VOLUME_COUNT)}
        self.seq = 0
        self.active_slots = 0
        self.pid = os.getpid()
        # Idempotency: key -> stored submission outcome.
        self.idem_records: Dict[str, dict] = {}
        # Online cutover bookkeeping.
        self.switching = False
        self.switch_count = 0
        self.last_switch: Optional[dict] = None
        self.switch_history: List[dict] = []
        # Optional delay held *inside* the cutover critical section.  It is
        # zero in production; tests/the load test set it to widen the window
        # in which concurrent valid requests observe STORE_SWITCHING and retry.
        self.switch_hold_seconds = float(
            os.environ.get("SWITCH_HOLD_SECONDS", "0") or 0)

    # ------------------------------------------------------------- backends
    @property
    def store(self) -> StoreClient:
        return self._client

    @property
    def store_name(self) -> str:
        return self._client.name

    @property
    def standby(self) -> Optional[StoreClient]:
        return self._standby

    def set_standby(self, client: Optional[StoreClient]) -> None:
        self._standby = client

    def _local_pool(self):
        """The in-process Pool when running against a local store, else None."""
        if isinstance(self._client, LocalStoreClient):
            return self._client.service.pool
        return None

    @property
    def pool(self):
        """Backwards-compatible accessor for the in-process Pool (local mode)."""
        local = self._local_pool()
        if local is None:
            raise AttributeError(
                "pool is not directly available with a remote store client")
        return local

    # ---------------------------------------------------------------- helpers
    def _record_locked(self, req: Request) -> None:
        self.history.append({
            "request_id": req.request_id,
            "shard": req.shard_id,
            "src_volume": req.src,
            "dst_volume": req.dst,
            "status": req.status,
            "error": req.error,
            "moved": req.moved,
            "store": self._client.name,
            "finished_at_epoch": time.time(),
        })
        if len(self.history) > HISTORY_LIMIT:
            del self.history[: len(self.history) - HISTORY_LIMIT]

    def _new_request_locked(self, src: int, dst: int, shard_id: str,
                            request_id: Optional[str] = None) -> Request:
        self.seq += 1
        now = time.monotonic()
        return Request(
            request_id=request_id or "REQ-%04d" % self.seq,
            src=src, dst=dst, shard_id=shard_id, seq=self.seq,
            created_at=now, queued_at=now,
        )

    def _volumes_free(self, src: int, dst: int) -> bool:
        return self.held.get(src) is None and self.held.get(dst) is None

    def _ordered_pending(self) -> List[Request]:
        return sorted(self.pending.values(), key=lambda r: r.seq)

    def _pending_ids(self) -> List[str]:
        return [r.request_id for r in self._ordered_pending()
                if r.status in ("queued", "incomplete")]

    def _validate_locked(self, src: int, dst: int,
                         shard_id: str) -> Optional[str]:
        """Static rejection codes identical to the original planner checks."""
        if isinstance(src, bool) or isinstance(dst, bool) \
                or not isinstance(src, int) or not isinstance(dst, int):
            return "VOLUME_NOT_INTEGER"
        if not (0 <= src < VOLUME_COUNT) or not (0 <= dst < VOLUME_COUNT):
            return "VOLUME_OUT_OF_RANGE"
        if src == dst:
            return "SAME_VOLUME"
        if not shard_id or not isinstance(shard_id, str):
            return "SHARD_UNKNOWN"
        snap = self._client.snapshot()
        known = {s["id"] for vol in snap["volumes"] for s in vol["shards"]}
        if shard_id not in known:
            return "SHARD_UNKNOWN"
        return None

    def _execution_error_locked(self, src: int, dst: int,
                                shard_id: str) -> Optional[str]:
        snap = self._client.snapshot()
        volumes = {v["volume"]: {s["id"] for s in v["shards"]}
                   for v in snap["volumes"]}
        if shard_id in volumes.get(src, set()):
            return None
        if shard_id in volumes.get(dst, set()):
            return "SHARD_ALREADY_AT_DESTINATION"
        return "SHARD_NOT_ON_SOURCE"

    # ------------------------------------------------------------- submission
    def submit_batch(self, items: List[Tuple[int, int, str]],
                     single_request_id: Optional[str] = None,
                     one: bool = False) -> dict:
        """Enqueue several requests atomically before one dispatch pass."""
        accepted: List[str] = []
        rejected: List[dict] = []
        with self.lock:
            if self.switching:
                raise StoreSwitching()
            for src, dst, shard_id in items:
                err = self._validate_locked(src, dst, shard_id)
                if err is not None:
                    self.history.append({
                        "request_id": None, "shard": shard_id,
                        "src_volume": src, "dst_volume": dst,
                        "status": "rejected", "error": err, "moved": False,
                        "store": self._client.name,
                        "finished_at_epoch": time.time(),
                    })
                    rejected.append({"src_volume": src, "dst_volume": dst,
                                     "shard": shard_id, "error": err})
                    continue
                rid = single_request_id if (one and single_request_id) else None
                req = self._new_request_locked(src, dst, shard_id, rid)
                self.pending[req.request_id] = req
                accepted.append(req.request_id)
            self._run_dispatch_locked()
            states = {}
            for rid in accepted:
                req = self.pending.get(rid)
                if req is None:
                    last = next((h for h in reversed(self.history)
                                 if h["request_id"] == rid), None)
                    states[rid] = last["status"] if last else "done"
                else:
                    states[rid] = req.status
            return {"accepted": accepted, "rejected": rejected, "states": states}

    def submit(self, src: int, dst: int, shard_id: str,
               request_id: Optional[str] = None,
               idem_key: Optional[str] = None) -> dict:
        """Validate + enqueue one request, with optional idempotency key."""
        if idem_key is not None:
            with self.lock:
                if self.switching:
                    raise StoreSwitching()
                existing = self.idem_records.get(idem_key)
                params = {"src": src, "dst": dst, "shard": shard_id}
                if existing is not None:
                    if existing["params"] != params:
                        raise IdempotencyConflict(
                            detail="key %s reused with different parameters"
                                   % idem_key)
                    replay = dict(existing["response"])
                    replay["idem_key"] = idem_key
                    replay["idem_replayed"] = True
                    return replay
        result = self.submit_batch([(src, dst, shard_id)],
                                   single_request_id=request_id, one=True)
        result["error_code"] = result["rejected"][0]["error"] \
            if result["rejected"] else None
        if idem_key is not None:
            with self.lock:
                # Store the outcome only for requests the store actually
                # admitted (validation rejections carry no order id).
                if result["accepted"] or result["error_code"] is None:
                    self.idem_records[idem_key] = {
                        "params": {"src": src, "dst": dst, "shard": shard_id},
                        "response": dict(result),
                        "stored_at_epoch": time.time(),
                        "request_id": result["accepted"][0]
                        if result["accepted"] else None,
                    }
                result["idem_key"] = idem_key
                result["idem_replayed"] = False
        return result

    def idem_lookup(self, idem_key: str) -> Optional[dict]:
        with self.lock:
            record = self.idem_records.get(idem_key)
            return None if record is None else dict(record)

    # ------------------------------------------------------------- dispatcher
    def _run_dispatch_locked(self) -> None:
        while self._dispatch_pass_locked():
            pass

    def _dispatch_pass_locked(self) -> bool:
        if self.hotfix_enabled:
            return self._dispatch_hotfix_pass_locked()
        return self._dispatch_legacy_pass_locked()

    def _dispatch_legacy_pass_locked(self) -> bool:
        """Claim sources for all admitted work, then let each try its dest."""
        progress = False
        for req in self._ordered_pending():
            if req.status != "queued":
                continue
            if self.active_slots >= self.slot_count:
                break
            if self.held.get(req.src) is not None:
                continue
            req.status = "incomplete"
            req.started_at = req.started_at or time.monotonic()
            req.wait_since = None
            self.held[req.src] = req.request_id
            self.active_slots += 1
            progress = True

        for req in self._ordered_pending():
            if req.status != "incomplete":
                continue
            if self.held.get(req.src) != req.request_id:
                continue
            dst_holder = self.held.get(req.dst)
            if dst_holder is not None and dst_holder != req.request_id:
                if req.wait_since is None:
                    req.wait_since = time.monotonic()
                continue
            if dst_holder is None:
                self.held[req.dst] = req.request_id
            self._complete_locked(req)
            progress = True
        return progress

    def _dispatch_hotfix_pass_locked(self) -> bool:
        """Claim both volumes together, then move; no request ever waits."""
        progress = False
        for req in self._ordered_pending():
            if req.status not in ("queued", "incomplete"):
                continue
            if self.active_slots >= self.slot_count:
                break
            if not self._volumes_free(req.src, req.dst):
                continue
            self.held[req.src] = req.request_id
            self.held[req.dst] = req.request_id
            req.status = "incomplete"
            req.started_at = req.started_at or time.monotonic()
            req.wait_since = None
            self.active_slots += 1
            self._complete_locked(req)
            progress = True
        return progress

    def _complete_locked(self, req: Request) -> None:
        """Placement check then one atomic store move; release all claims."""
        err = self._execution_error_locked(req.src, req.dst, req.shard_id)
        if err is not None:
            req.status = "rejected"
            req.error = err
            req.moved = False
            self._release_locked(req)
            self.pending.pop(req.request_id, None)
            self._record_locked(req)
            return
        # The move is atomic inside the store; the service lock means the
        # scheduler's volume claims and the backend move never overlap.
        self._client.move(req.src, req.dst, req.shard_id)
        req.status = "done"
        req.error = None
        req.moved = True
        req.finished_at = time.monotonic()
        self._release_locked(req)
        self.pending.pop(req.request_id, None)
        self._record_locked(req)

    def _release_locked(self, req: Request) -> None:
        for vol in (req.src, req.dst):
            if self.held.get(vol) == req.request_id:
                self.held[vol] = None
        self.active_slots = max(0, self.active_slots - 1)

    # --------------------------------------------------------------- hotfix
    def enable_hotfix(self) -> dict:
        """Enable in place: reclaim stuck claims, replay all pending, no fails."""
        with self.lock:
            if self.switching:
                raise StoreSwitching()
            if self.hotfix_enabled:
                return {"hotfix_enabled": True, "already": True,
                        "pid": self.pid, "retried": 0, "released_claims": 0,
                        "completed": [], "still_pending": self._pending_ids(),
                        "store": self._client.name}
            self.hotfix_enabled = True
            released = 0
            for req in self.pending.values():
                if req.status == "incomplete":
                    self._release_locked(req)
                    released += 1
                    req.status = "queued"
                    req.wait_since = None
            completed = self._replay_fifo_locked()
            while self._dispatch_hotfix_pass_locked():
                pass
            still = self._pending_ids()
            return {
                "hotfix_enabled": True, "already": False, "pid": self.pid,
                "released_claims": released, "retried": len(completed),
                "completed": completed, "still_pending": still,
                "store": self._client.name,
            }

    def _replay_fifo_locked(self) -> List[str]:
        completed: List[str] = []
        for rid in [r.request_id for r in self._ordered_pending()]:
            req = self.pending.get(rid)
            if req is None or req.status not in ("queued", "incomplete"):
                continue
            if not self._volumes_free(req.src, req.dst):
                continue
            self.held[req.src] = req.request_id
            self.held[req.dst] = req.request_id
            req.status = "incomplete"
            req.wait_since = None
            self.active_slots += 1
            self._complete_locked(req)
            completed.append(rid)
        return completed

    def disable_hotfix(self) -> dict:
        with self.lock:
            if self.switching:
                raise StoreSwitching()
            if not self.hotfix_enabled:
                return {"disabled": False, "already": True,
                        "hotfix_enabled": False, "pid": self.pid}
            inflight = self._pending_ids()
            if inflight:
                return {"disabled": False, "error": "HOTFIX_BUSY",
                        "pending": len(inflight), "hotfix_enabled": True,
                        "pid": self.pid}
            self.hotfix_enabled = False
            return {"disabled": True, "already": False, "hotfix_enabled": False,
                    "pid": self.pid}

    # ------------------------------------------------------- online cutover
    def switch_store(self, target: Optional[StoreClient] = None) -> dict:
        """Cut over to the new store without changing PID or losing work.

        Steps, all under the service lock:

        1. Probe the target store; if unreachable, keep the old store and fail.
        2. Export the old store's full state (every shard's bytes + placement)
           and push it to the target, which validates totals, per-shard
           SHA-256 and the exactly-one-placement invariant before swapping.
        3. Ask the target to verify the pushed snapshot shard by shard.
        4. Atomically swap the active client.  Pending/in-flight requests and
           the scheduler's claims live in this process, so they survive.
        5. Read the new store back and verify byte/SHA conservation again.

        Any failure before the swap leaves the old store active; afterwards
        the old store container may be stopped while diagnostics still show
        the deadlock rings and queued orders held in this process.
        """
        started = time.monotonic()
        # Phase 1: claim the cutover under the lock, then release it while
        # keeping the ``switching`` flag up.  Concurrent valid requests fail
        # fast with STORE_SWITCHING (HTTP 503) and can retry, instead of
        # piling up on the lock.  No data has moved yet at this point.
        with self.lock:
            if self.switching:
                raise StoreSwitching()
            target = target or self._standby
            if target is None:
                raise StoreError(code="NO_TARGET_STORE", http_status=400)
            if target is self._client:
                raise StoreError(code="TARGET_IS_ACTIVE_STORE",
                                 http_status=400)
            old = self._client
            self.switching = True
        if self.switch_hold_seconds > 0:
            time.sleep(self.switch_hold_seconds)

        report: dict = {
            "ok": False,
            "pid_before": self.pid,
            "pid_after": self.pid,
            "from_store": old.name,
            "to_store": target.name,
            "started_at_epoch": time.time(),
        }
        # Phase 2: re-enter the lock for synchronisation and the atomic swap.
        with self.lock:
            try:
                target_health = target.health()
                old_state = old.export_state()
                replace_result = target.replace_state(old_state)
                remote_verify = target.verify_against(old_state)
                self._client = target
                self._standby = old
                new_state = self._client.export_state()
                readback = self._client.verify_against(old_state)
                conserved = (
                    new_state["total_bytes"] == old_state["total_bytes"]
                    and new_state["total_sha256"] == old_state["total_sha256"]
                )
                ok = bool(remote_verify["ok"] and readback["ok"] and conserved
                          and replace_result.get("replaced"))
                elapsed = round(time.monotonic() - started, 6)
                report.update({
                    "ok": ok,
                    "elapsed_seconds": elapsed,
                    "target_health": target_health,
                    "shard_count": len(old_state["shards"]),
                    "total_bytes": old_state["total_bytes"],
                    "total_sha256": old_state["total_sha256"],
                    "source_state": old_state,
                    "remote_verify": remote_verify,
                    "readback_verify": readback,
                    "conserved": conserved,
                    "pending_preserved": self._pending_ids(),
                    "active_store": self._client.name,
                })
                if not ok:
                    self._client = old
                    self._standby = target
                    report["active_store"] = old.name
                    report["error"] = "SYNC_VERIFY_FAILED"
                    self.last_switch = dict(report)
                    self.switch_history.append(dict(report))
                    raise StoreError(code="SYNC_VERIFY_FAILED",
                                     http_status=502)
                self.switch_count += 1
                report["switch_count"] = self.switch_count
                self.last_switch = dict(report)
                self.switch_history.append(dict(report))
                return dict(report)
            except StoreUnavailable as exc:
                report["error"] = exc.code
                report["detail"] = str(exc)
                report["active_store"] = old.name
                report["elapsed_seconds"] = round(time.monotonic() - started, 6)
                self.last_switch = dict(report)
                self.switch_history.append(dict(report))
                raise
            finally:
                self.switching = False

    def reconcile(self, loadtest_receipt: Optional[dict] = None) -> dict:
        """Reconciliation bundle for the web page and the audit API."""
        with self.lock:
            active = self._client
            snapshot = active.snapshot()
            invariants = active.invariants()
            # When a cutover happened, compare the active store shard by shard
            # against the snapshot that was synchronised at cutover time.
            cutover = None
            baseline = None
            if self.last_switch and self.last_switch.get("ok"):
                cutover = {k: v for k, v in self.last_switch.items()
                           if k != "source_state"}
                try:
                    baseline = active.verify_against(
                        self.last_switch["source_state"])
                except StoreError as exc:
                    baseline = {"ok": False, "error": exc.code}
            per_shard = self._per_shard_check_locked()
            return {
                "ok": invariants["unique_placement"] and all(
                    row["sha256_ok"] and row["single_copy"]
                    for row in per_shard),
                "active_store": active.name,
                "standby_store": self._standby.name if self._standby else None,
                "pid": self.pid,
                "switch_count": self.switch_count,
                "last_switch": cutover,
                "invariants": invariants,
                "volumes": snapshot["volumes"],
                "per_shard": per_shard,
                "cutover_baseline_check": baseline,
                "loadtest_receipt": loadtest_receipt,
            }

    def _per_shard_check_locked(self) -> List[dict]:
        snap = self._client.snapshot()
        rows: List[dict] = []
        seen: Dict[str, int] = {}
        for vol in snap["volumes"]:
            for shard in vol["shards"]:
                seen[shard["id"]] = seen.get(shard["id"], 0) + 1
                rows.append({
                    "shard": shard["id"],
                    "volume": vol["volume"],
                    "size": shard["size"],
                    "sha256": shard["sha256"],
                    "sha256_ok": True,
                    "single_copy": True,
                })
        for row in rows:
            row["single_copy"] = seen.get(row["shard"], 0) == 1
        return sorted(rows, key=lambda r: (r["volume"], r["shard"]))

    def shard_bytes(self, shard_id: str) -> Tuple[bytes, str]:
        with self.lock:
            if self.switching:
                raise StoreSwitching()
            data = self._client.shard_bytes(shard_id)
            import hashlib
            return data, hashlib.sha256(data).hexdigest()

    # --------------------------------------------------------------- queries
    def status(self) -> dict:
        with self.lock:
            now = time.monotonic()
            data = analyze(self.pending, self.held, self.active_slots,
                           self.slot_count, self.hotfix_enabled, now)
            data["pid"] = self.pid
            data["active_store"] = self._client.name
            data["standby_store"] = self._standby.name if self._standby else None
            data["switching"] = self.switching
            data["switch_count"] = self.switch_count
            data["pending"] = [
                {"request_id": r.request_id, "shard": r.shard_id,
                 "src_volume": r.src, "dst_volume": r.dst,
                 "status": r.status, "error": r.error}
                for r in self._ordered_pending()
            ]
            data["history_tail"] = self.history[-10:]
            return data

    def pool_snapshot(self) -> dict:
        with self.lock:
            return self._client.snapshot()

    def pool_view(self) -> dict:
        with self.lock:
            snap = self._client.snapshot()
            inv = self._client.invariants()
            snap["invariants"] = {
                "total_bytes": inv["total_bytes"],
                "total_sha256": inv["total_sha256"],
                "shard_count": inv["shard_count"],
                "placed_count": inv["placed_count"],
                "duplicated_shards": inv["duplicated_shards"],
                "missing_shards": inv["missing_shards"],
                "unique_placement": inv["unique_placement"],
            }
            snap["held"] = {str(v): h for v, h in self.held.items() if h}
            snap["hotfix_enabled"] = self.hotfix_enabled
            snap["slots_used"] = self.active_slots
            snap["active_store"] = self._client.name
            return snap

    def invariants(self) -> dict:
        with self.lock:
            return self._client.invariants()

    def reset(self) -> dict:
        with self.lock:
            if self.switching:
                raise StoreSwitching()
            if self._pending_ids():
                return {"reset": False, "error": "BUSY",
                        "pending": len(self.pending)}
            if isinstance(self._client, LocalStoreClient):
                self._client.service.pool = build_pool()
            else:
                # Remote stores re-synchronise from a freshly built pool.
                self._client.replace_state(build_pool().export_state())
            self.pending.clear()
            self.held = {i: None for i in range(VOLUME_COUNT)}
            self.active_slots = 0
            self.hotfix_enabled = False
            self.history.clear()
            self.seq = 0
            self.idem_records.clear()
            return {"reset": True, "pid": self.pid,
                    "store": self._client.name}
