"""Single-process shard relocation service.

Two scheduling policies share one process and one PID:

``legacy`` (hotfix off)
    Every admitted request claims its *source* volume first and only then
    tries to claim the *destination* volume.  Admission is capped by a fixed
    number of work slots.  Requests admitted in the same pass all claim their
    sources, so reverse transfers (A: 0->1, B: 1->0) and volume rings can form
    hold-and-wait cycles.  Once all slots are held by such cycles, even a
    transfer between two idle volumes sits in the queue forever with no
    acknowledgement and the process stays alive.

``hotfix`` (hotfix on)
    A request is started only when *both* its source and destination volumes
    are free at the same instant, and the move is performed atomically while
    the volume lock is held.  There is never a moment where one request holds
    a volume and waits for another, so the hold-and-wait condition is removed
    and deadlock is impossible.  Dispatch always walks pending work in FIFO
    order, so a new transfer between idle volumes cannot be starved by churn
    on a hot volume.

Toggling the hotfix never restarts the process.  Enabling it releases only
the *claims* of stuck requests (their shards never moved), then replays every
stuck and queued request in FIFO order in the same process.  Disabling is
refused while any request is in flight or queued; once the system is idle the
PID is unchanged, already moved shards stay put, and concurrent reverse
transfers reproduce the deadlock again.
"""
from __future__ import annotations

import os
import threading
import time
from typing import Dict, List, Optional, Tuple

from .model import Pool, build_pool
from .planner import (Request, analyze, execution_error,
                      validate_submission)

VOLUME_COUNT = 8
SLOT_COUNT = 4
HISTORY_LIMIT = 100


class RelocationService:
    def __init__(self, pool: Optional[Pool] = None, slot_count: int = SLOT_COUNT) -> None:
        self.pool = pool if pool is not None else build_pool()
        self.slot_count = slot_count
        self.lock = threading.Lock()
        self.hotfix_enabled = False
        self.pending: Dict[str, Request] = {}
        self.history: List[dict] = []
        self.held: Dict[int, Optional[str]] = {i: None for i in range(VOLUME_COUNT)}
        self.seq = 0
        self.active_slots = 0
        self.pid = os.getpid()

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

    # ------------------------------------------------------------- submission
    def submit_batch(self, items: List[Tuple[int, int, str]],
                     single_request_id: Optional[str] = None,
                     one: bool = False) -> dict:
        """Enqueue several requests atomically before a single dispatch pass.

        Batching is what makes genuinely concurrent transfers reproducible:
        all sources are claimed in the same admission pass.  Rejected items
        never touch the pool.
        """
        accepted: List[str] = []
        rejected: List[dict] = []
        with self.lock:
            for src, dst, shard_id in items:
                err = validate_submission(self.pool, src, dst, shard_id)
                if err is not None:
                    self.history.append({
                        "request_id": None, "shard": shard_id,
                        "src_volume": src, "dst_volume": dst,
                        "status": "rejected", "error": err, "moved": False,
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
               request_id: Optional[str] = None) -> dict:
        """Validate + enqueue one request; rejected requests change nothing."""
        result = self.submit_batch([(src, dst, shard_id)],
                                   single_request_id=request_id, one=True)
        result["error_code"] = result["rejected"][0]["error"] if result["rejected"] else None
        return result

    # ------------------------------------------------------------- dispatcher
    def _run_dispatch_locked(self) -> None:
        """Run dispatch passes until nothing changes.  Caller holds the lock."""
        while self._dispatch_pass_locked():
            pass

    def _dispatch_pass_locked(self) -> bool:
        if self.hotfix_enabled:
            return self._dispatch_hotfix_pass_locked()
        return self._dispatch_legacy_pass_locked()

    def _dispatch_legacy_pass_locked(self) -> bool:
        """Claim sources for all admitted work, then let each try its dest."""
        progress = False
        # Phase A: admit queued requests and claim their source volumes.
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

        # Phase B: incomplete requests try to claim destination and finish.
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
            req.status = "incomplete"   # atomically both-held, never waiting
            req.started_at = req.started_at or time.monotonic()
            req.wait_since = None
            self.active_slots += 1
            self._complete_locked(req)
            progress = True
        return progress

    def _complete_locked(self, req: Request) -> None:
        """Check placement and perform the move atomically; release claims."""
        err = execution_error(self.pool, req.src, req.dst, req.shard_id)
        if err is not None:
            req.status = "rejected"
            req.error = err
            req.moved = False
            self._release_locked(req)
            self.pending.pop(req.request_id, None)
            self._record_locked(req)
            return
        # Source removal and destination insertion happen under one lock, so a
        # volume is never read/written concurrently, and the shard exists on
        # exactly one volume throughout the operation.
        self.pool.remove_from(req.src, req.shard_id)
        self.pool.add_to(req.dst, req.shard_id)
        req.status = "done"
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
        """Enable in place: reclaim stuck claims, replay all pending, no failures."""
        with self.lock:
            if self.hotfix_enabled:
                return {"hotfix_enabled": True, "already": True,
                        "pid": self.pid, "retried": 0, "released_claims": 0,
                        "completed": [], "still_pending": self._pending_ids()}
            self.hotfix_enabled = True
            released = 0
            # Drop only the in-flight *claims*.  A shard is moved in one atomic
            # step, so every stuck request's shard is still on its source
            # volume: dropping the claim changes no shard or volume content.
            for req in self.pending.values():
                if req.status == "incomplete":
                    self._release_locked(req)
                    released += 1
                    req.status = "queued"
                    req.wait_since = None
            completed = self._replay_fifo_locked()
            # Drain in FIFO rounds so an idle-volume request never loses to a
            # hot volume that happened to be busy during the first pass.
            while self._dispatch_hotfix_pass_locked():
                pass
            still = self._pending_ids()
            return {
                "hotfix_enabled": True, "already": False, "pid": self.pid,
                "released_claims": released, "retried": len(completed),
                "completed": completed, "still_pending": still,
            }

    def _replay_fifo_locked(self) -> List[str]:
        """Complete every currently-pending request in FIFO order, one by one."""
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

    def _pending_ids(self) -> List[str]:
        return [r.request_id for r in self._ordered_pending()
                if r.status in ("queued", "incomplete")]

    def disable_hotfix(self) -> dict:
        with self.lock:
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

    # --------------------------------------------------------------- queries
    def status(self) -> dict:
        """Read-only view of process, slots, cycles, blocked and queued work."""
        with self.lock:
            now = time.monotonic()
            data = analyze(self.pending, self.held, self.active_slots,
                           self.slot_count, self.hotfix_enabled, now)
            data["pid"] = self.pid
            data["pending"] = [
                {"request_id": r.request_id, "shard": r.shard_id,
                 "src_volume": r.src, "dst_volume": r.dst,
                 "status": r.status, "error": r.error}
                for r in self._ordered_pending()
            ]
            data["history_tail"] = self.history[-10:]
            return data

    def pool_snapshot(self) -> dict:
        """Snapshot of the shard layout only (no lock-held diagnostics)."""
        with self.lock:
            return self.pool.snapshot()

    def pool_view(self) -> dict:
        """Consistent bundle of pool layout, invariants, claims and slots."""
        with self.lock:
            snap = self.pool.snapshot()
            seen: Dict[str, int] = {}
            for vol in self.pool.volumes:
                for sid in vol:
                    seen[sid] = seen.get(sid, 0) + 1
            duplicated = sum(1 for count in seen.values() if count > 1)
            missing = sum(1 for sid in self.pool.shard_ids()
                          if seen.get(sid, 0) == 0)
            snap["invariants"] = {
                "total_bytes": self.pool.total_bytes(),
                "total_sha256": self.pool.total_sha(),
                "shard_count": len(self.pool.shard_ids()),
                "placed_count": sum(seen.values()),
                "duplicated_shards": duplicated,
                "missing_shards": missing,
                "unique_placement": duplicated == 0 and missing == 0,
            }
            snap["held"] = {str(v): h for v, h in self.held.items() if h}
            snap["hotfix_enabled"] = self.hotfix_enabled
            snap["slots_used"] = self.active_slots
            return snap

    def invariants(self) -> dict:
        return self.pool_view()["invariants"]

    def invariants(self) -> dict:
        """Placement/total checks computed from the live pool under the lock."""
        with self.lock:
            seen: Dict[str, int] = {}
            for vol in self.pool.volumes:
                for sid in vol:
                    seen[sid] = seen.get(sid, 0) + 1
            duplicated = sum(1 for count in seen.values() if count > 1)
            missing = sum(1 for sid in self.pool.shard_ids()
                          if seen.get(sid, 0) == 0)
            return {
                "total_bytes": self.pool.total_bytes(),
                "total_sha256": self.pool.total_sha(),
                "shard_count": len(self.pool.shard_ids()),
                "placed_count": sum(seen.values()),
                "duplicated_shards": duplicated,
                "missing_shards": missing,
                "unique_placement": duplicated == 0 and missing == 0,
            }

    def reset(self) -> dict:
        with self.lock:
            if self._pending_ids():
                return {"reset": False, "error": "BUSY", "pending": len(self.pending)}
            self.pool = build_pool()
            self.pending.clear()
            self.held = {i: None for i in range(VOLUME_COUNT)}
            self.active_slots = 0
            self.hotfix_enabled = False
            self.history.clear()
            self.seq = 0
            return {"reset": True, "pid": self.pid}
