"""Independent volume-store service.

A store process owns the durable (in this implementation: process-local)
storage of eight volumes and their binary shards.  Two such processes run as
two containers — ``store-legacy`` and ``store-new`` — and never share data.
The web process talks to whichever store is currently active through the
:mod:`app.store.client` interface.

Every mutating operation takes the store lock, so within one store a volume
is never read and written concurrently, and each move is atomic: the shard
disappears from the source volume and appears on the destination volume in
the same critical section, existing on exactly one of the eight volumes at
every instant.
"""
from __future__ import annotations

import os
import threading
import time
from typing import Dict, List, Optional

from ..errors import (SameVolume, ShardAlreadyAtDestination, ShardNotOnSource,
                      ShardUnknown, SnapshotInvalid, StoreError,
                      VolumeOutOfRange)
from ..model import VOLUME_COUNT, Pool, build_pool
from ..planner import execution_error, validate_submission

STORE_NAME_DEFAULT = "store"


class StoreService:
    """Backend storage for eight volumes, behind one process-wide lock."""

    def __init__(self, name: str = STORE_NAME_DEFAULT,
                 pool: Optional[Pool] = None) -> None:
        self.name = name
        self.pool = pool if pool is not None else build_pool()
        self.lock = threading.Lock()
        self.pid = os.getpid()
        self.started_at = time.time()
        self.moves_done = 0
        self.last_move_at: Optional[float] = None

    # ------------------------------------------------------------------ basic
    def health(self) -> dict:
        with self.lock:
            return {
                "ok": True,
                "store": self.name,
                "pid": self.pid,
                "volume_count": VOLUME_COUNT,
                "shard_count": len(self.pool.shard_ids()),
                "moves_done": self.moves_done,
                "uptime_seconds": round(time.time() - self.started_at, 3),
            }

    def snapshot(self) -> dict:
        with self.lock:
            data = self.pool.snapshot()
            data["store"] = self.name
            data["pid"] = self.pid
            return data

    def placement(self) -> Dict[str, int]:
        with self.lock:
            return self.pool.placement_map()

    def shard_bytes(self, shard_id: str) -> bytes:
        with self.lock:
            data = self.pool.shard_bytes(shard_id)
        if data is None:
            raise ShardUnknown()
        return data

    # ------------------------------------------------------------------ moves
    def move(self, src: int, dst: int, shard_id: str) -> dict:
        """Validate and atomically move one shard; nothing changes on error."""
        with self.lock:
            err = validate_submission(self.pool, src, dst, shard_id)
            if err is not None:
                raise _translate(err)
            err = execution_error(self.pool, src, dst, shard_id)
            if err is not None:
                raise _translate(err)
            before_sha = self.pool.total_sha()
            before_bytes = self.pool.total_bytes()
            self.pool.remove_from(src, shard_id)
            self.pool.add_to(dst, shard_id)
            # Conservation is an in-process assertion: the move only relinks an
            # existing immutable Shard object, so totals cannot change.
            assert self.pool.total_sha() == before_sha
            assert self.pool.total_bytes() == before_bytes
            self.moves_done += 1
            self.last_move_at = time.time()
            return {
                "ok": True,
                "store": self.name,
                "moved": True,
                "shard": shard_id,
                "src_volume": src,
                "dst_volume": dst,
                "placement": self.pool.placement_map(),
            }

    # --------------------------------------------------------------- cutover
    def export_state(self) -> dict:
        with self.lock:
            state = self.pool.export_state()
            state["store"] = self.name
            state["pid"] = self.pid
            return state

    def replace_state(self, state: dict) -> dict:
        """Atomically replace the whole pool with a validated snapshot.

        The incoming snapshot is fully built and verified *before* the live
        pool is swapped, so a rejected snapshot leaves this store untouched.
        """
        try:
            candidate = Pool.from_state(state)
        except ValueError as exc:
            raise SnapshotInvalid(detail=str(exc)) from exc
        with self.lock:
            old_pool = self.pool
            self.pool = candidate
            check = self._invariants_locked()
            if not check["unique_placement"]:
                self.pool = old_pool
                raise SnapshotInvalid(detail="placement invariants failed")
            return {
                "ok": True,
                "store": self.name,
                "replaced": True,
                "shard_count": check["shard_count"],
                "total_bytes": check["total_bytes"],
                "total_sha256": check["total_sha256"],
                "invariants": check,
            }

    def invariants(self) -> dict:
        with self.lock:
            return self._invariants_locked()

    def _invariants_locked(self) -> dict:
        seen: Dict[str, int] = {}
        for vol in self.pool.volumes:
            for sid in vol:
                seen[sid] = seen.get(sid, 0) + 1
        duplicated = sum(1 for count in seen.values() if count > 1)
        missing = sum(1 for sid in self.pool.shard_ids()
                      if seen.get(sid, 0) == 0)
        return {
            "store": self.name,
            "total_bytes": self.pool.total_bytes(),
            "total_sha256": self.pool.total_sha(),
            "shard_count": len(self.pool.shard_ids()),
            "placed_count": sum(seen.values()),
            "duplicated_shards": duplicated,
            "missing_shards": missing,
            "unique_placement": duplicated == 0 and missing == 0,
        }

    def verify_against(self, expected: dict) -> dict:
        """Per-shard comparison against an exported snapshot from another store.

        ``sha256_ok`` / ``size_ok`` cover byte and SHA conservation;
        ``placement_ok`` reports whether each shard is still on the same
        volume (it legitimately changes after later relocations).
        """
        with self.lock:
            actual_state = self.pool.export_state()
            actual_shards = {s["id"]: s for s in actual_state["shards"]}
            expected_shards = {s["id"]: s for s in expected.get("shards", [])}
            rows: List[dict] = []
            all_match = set(actual_shards) == set(expected_shards)
            for sid in sorted(set(actual_shards) | set(expected_shards)):
                a = actual_shards.get(sid)
                e = expected_shards.get(sid)
                sha_match = bool(a and e and a["sha256"] == e["sha256"])
                size_match = bool(a and e and a["size"] == e["size"])
                actual_vol = actual_state["placement"].get(sid)
                expected_vol = expected.get("placement", {}).get(sid)
                rows.append({
                    "shard": sid,
                    "present": a is not None,
                    "size_ok": size_match,
                    "sha256_ok": sha_match,
                    "expected_sha256": e["sha256"] if e else None,
                    "actual_sha256": a["sha256"] if a else None,
                    "expected_volume": expected_vol,
                    "actual_volume": actual_vol,
                    "placement_ok": actual_vol == expected_vol,
                })
                # Overall conservation is about content, not current placement.
                all_match = all_match and sha_match and size_match
            totals_ok = (
                actual_state["total_sha256"] == expected.get("total_sha256")
                and actual_state["total_bytes"] == expected.get("total_bytes")
            )
            placement_ok = all(row["placement_ok"] for row in rows)
            return {
                "ok": all_match and totals_ok,
                "placement_ok": placement_ok,
                "store": self.name,
                "compared": len(rows),
                "totals_ok": totals_ok,
                "expected_total_bytes": expected.get("total_bytes"),
                "actual_total_bytes": actual_state["total_bytes"],
                "expected_total_sha256": expected.get("total_sha256"),
                "actual_total_sha256": actual_state["total_sha256"],
                "shards": rows,
            }


def _translate(code: str) -> StoreError:
    mapping = {
        "SAME_VOLUME": SameVolume,
        "VOLUME_OUT_OF_RANGE": VolumeOutOfRange,
        "SHARD_UNKNOWN": ShardUnknown,
        "SHARD_NOT_ON_SOURCE": ShardNotOnSource,
        "SHARD_ALREADY_AT_DESTINATION": ShardAlreadyAtDestination,
    }
    return mapping.get(code, StoreError)()
