"""Pure read-only analysis of in-flight relocation state.

Every function here only reads the data structures it is handed.  The caller
must hold the service lock while calling them, so the view is a consistent
snapshot, but the analysis itself never changes a request, volume or shard.
"""
from __future__ import annotations

from dataclasses import dataclass
from typing import Dict, List, Optional, Set

VOLUME_COUNT = 8


@dataclass
class Request:
    request_id: str
    src: int
    dst: int
    shard_id: str
    seq: int
    created_at: float
    status: str = "queued"          # queued | incomplete | done | rejected
    queued_at: float = 0.0
    wait_since: Optional[float] = None
    started_at: Optional[float] = None
    finished_at: Optional[float] = None
    error: Optional[str] = None
    moved: bool = False


def validate_submission(pool, src: int, dst: int, shard_id: str) -> Optional[str]:
    """Static rejection performed before anything is enqueued."""
    if not isinstance(src, int) or not isinstance(dst, int):
        return "VOLUME_NOT_INTEGER"
    if not (0 <= src < VOLUME_COUNT) or not (0 <= dst < VOLUME_COUNT):
        return "VOLUME_OUT_OF_RANGE"
    if src == dst:
        return "SAME_VOLUME"
    if not shard_id or pool.get_shard(shard_id) is None:
        return "SHARD_UNKNOWN"
    return None


def execution_error(pool, src: int, dst: int, shard_id: str) -> Optional[str]:
    """Placement check performed when the transfer actually runs."""
    if shard_id in pool.volumes[src]:
        return None
    if shard_id in pool.volumes[dst]:
        return "SHARD_ALREADY_AT_DESTINATION"
    return "SHARD_NOT_ON_SOURCE"


def _wait_volume(req: Request, held: Dict[int, Optional[str]]) -> Optional[int]:
    """Destination volume a stuck request is waiting for, if it is blocked."""
    if req.status != "incomplete":
        return None
    holder = held.get(req.dst)
    if holder is not None and holder != req.request_id:
        return req.dst
    return None


def _cycles(incomplete: List[Request], held: Dict[int, Optional[str]]) -> List[List[str]]:
    """Waiting cycles among incomplete requests.

    Each request waits for at most one destination volume and each volume has
    at most one holder, so the wait-for edges form a functional graph
    (out-degree <= 1).  Walking it from every unvisited node exposes exactly
    the cycles and the tails that lead into them.
    """
    by_id = {r.request_id: r for r in incomplete}
    graph: Dict[str, str] = {}
    for req in incomplete:
        holder = held.get(req.dst)
        if holder is not None and holder in by_id and holder != req.request_id:
            graph[req.request_id] = holder

    cycles: List[List[str]] = []
    done: Set[str] = set()
    for start in sorted(graph, key=lambda rid: by_id[rid].seq):
        if start in done:
            continue
        path: List[str] = []
        seen_here: Dict[str, int] = {}
        node = start
        while node in graph and node not in done:
            if node in seen_here:
                cycles.append(path[seen_here[node]:])
                break
            seen_here[node] = len(path)
            path.append(node)
            node = graph[node]
        done.update(path)
    return cycles


def analyze(pending: Dict[str, Request], held: Dict[int, Optional[str]],
            used_slots: int, slot_count: int, hotfix_enabled: bool,
            now: float) -> dict:
    incomplete = [r for r in pending.values() if r.status == "incomplete"]
    queued = [r for r in pending.values() if r.status == "queued"]
    by_id = {r.request_id: r for r in pending.values()}

    cycles = _cycles(incomplete, held)
    cycle_ids = {rid for cyc in cycles for rid in cyc}

    def wait_seconds(req: Request) -> float:
        if req.wait_since is not None:
            return round(now - req.wait_since, 3)
        if req.status == "queued":
            return round(now - req.queued_at, 3)
        return 0.0

    def member(req: Request) -> dict:
        wait = _wait_volume(req, held)
        return {
            "request_id": req.request_id,
            "shard": req.shard_id,
            "src_volume": req.src,
            "dst_volume": req.dst,
            "holds_volume": req.src,
            "waits_volume": wait,
            "wait_seconds": wait_seconds(req),
        }

    deadlocks = []
    for cyc in cycles:
        deadlocks.append({
            "request_ids": list(cyc),
            "size": len(cyc),
            "shard_ids": [by_id[rid].shard_id for rid in cyc],
            "holds": {rid: by_id[rid].src for rid in cyc},
            "waits": {rid: by_id[rid].dst for rid in cyc},
            "members": [member(by_id[rid]) for rid in cyc],
        })

    # Requests stalled outside any cycle: holding a source while some other
    # request owns the destination they need.
    outside = []
    for req in incomplete:
        if req.request_id in cycle_ids:
            continue
        wait = _wait_volume(req, held)
        blocker = held.get(wait) if wait is not None else None
        outside.append({
            "request_id": req.request_id,
            "shard": req.shard_id,
            "src_volume": req.src,
            "dst_volume": req.dst,
            "holds_volume": req.src,
            "waits_volume": wait,
            "blocked_by": blocker if blocker != req.request_id else None,
            "kind": "blocked" if wait is not None else "holding",
            "wait_seconds": wait_seconds(req),
        })

    queued_entries = []
    for req in sorted(queued, key=lambda r: r.seq):
        if hotfix_enabled:
            # In hotfix mode the dispatcher only starts a request when both
            # volumes are free, so a queued job can wait on a busy volume even
            # while a worker slot is available.
            reason = "volume" if (held.get(req.src) or held.get(req.dst)) else "slot"
        else:
            # Legacy admission is capped only by the fixed slot count.
            reason = "slot" if used_slots >= slot_count else "volume"
        queued_entries.append({
            "request_id": req.request_id,
            "shard": req.shard_id,
            "src_volume": req.src,
            "dst_volume": req.dst,
            "reason": reason,
            "wait_seconds": wait_seconds(req),
        })

    return {
        "now": now,
        "hotfix_enabled": hotfix_enabled,
        "slots": {"total": slot_count, "used": used_slots,
                  "free": max(0, slot_count - used_slots)},
        "deadlocks": deadlocks,
        "deadlock_count": len(deadlocks),
        "outside": outside,
        "waiting_slot": queued_entries,
        "queued_count": len(queued_entries),
        "incomplete_count": len(incomplete),
        "pending_count": len(pending),
        "held": {str(v): h for v, h in held.items() if h},
    }
