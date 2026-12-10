"""Shared types for the shard relocation service."""
from __future__ import annotations

import base64
import hashlib
import uuid
from dataclasses import dataclass
from typing import Dict, List, Optional

VOLUME_COUNT = 8
SLOT_COUNT = 4


def sha256(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def new_request_id() -> str:
    return "REQ-" + uuid.uuid4().hex[:8]


@dataclass(frozen=True)
class Shard:
    """A binary shard pinned to its immutable content."""
    id: str
    data: bytes

    @property
    def size(self) -> int:
        return len(self.data)

    @property
    def sha(self) -> str:
        return sha256(self.data)


class Pool:
    """In-memory shard pool with per-volume shard dictionaries.

    Fragments are copied into the pool at build time, so external callers
    cannot mutate the payloads afterwards.  All access is guarded by the
    service lock (the pool itself is not thread safe).
    """

    def __init__(self) -> None:
        self._shards: Dict[str, Shard] = {}
        self.volumes: List[Dict[str, Shard]] = [dict() for _ in range(VOLUME_COUNT)]

    def add(self, shard: Shard) -> None:
        if shard.id in self._shards:
            raise ValueError("duplicate shard id: %s" % shard.id)
        self._shards[shard.id] = Shard(shard.id, bytes(shard.data))

    def __getitem__(self, shard_id: str) -> Shard:
        return self._shards[shard_id]

    def get_shard(self, shard_id: str) -> Optional[Shard]:
        return self._shards.get(shard_id)

    def shard_ids(self) -> List[str]:
        return list(self._shards)

    def remove_from(self, volume: int, shard_id: str) -> None:
        del self.volumes[volume][shard_id]

    def add_to(self, volume: int, shard_id: str) -> None:
        self.volumes[volume][shard_id] = self._shards[shard_id]

    def volume_sha(self, volume: int) -> str:
        h = hashlib.sha256()
        for sid in sorted(self.volumes[volume]):
            h.update(self._shards[sid].data)
        return h.hexdigest()

    def total_bytes(self) -> int:
        return sum(s.size for s in self._shards.values())

    def total_sha(self) -> str:
        h = hashlib.sha256()
        for sid in sorted(self._shards):
            h.update(sid.encode())
            h.update(b"\0")
            h.update(self._shards[sid].data)
        return h.hexdigest()

    def snapshot(self) -> dict:
        vols = []
        for i, vol in enumerate(self.volumes):
            vols.append({
                "volume": i,
                "shards": [
                    {"id": sid, "size": self._shards[sid].size, "sha256": self._shards[sid].sha}
                    for sid in sorted(vol)
                ],
                "bytes": sum(s.size for s in vol.values()),
            })
        return {
            "volumes": vols,
            "total_bytes": self.total_bytes(),
            "total_sha256": self.total_sha(),
            "shard_count": len(self._shards),
        }

    # ----------------------------------------------------- cutover transport
    def placement_map(self) -> Dict[str, int]:
        """Shard id -> volume index, derived from the current placement."""
        placed: Dict[str, int] = {}
        for index, vol in enumerate(self.volumes):
            for sid in vol:
                placed[sid] = index
        return placed

    def export_state(self) -> dict:
        """Full transportable state: shard payloads plus their placement.

        Shard bytes are base64-encoded so the whole document travels as JSON.
        A store receiving it can rebuild an identical, independent pool.
        """
        shards = []
        for sid in sorted(self._shards):
            shard = self._shards[sid]
            shards.append({
                "id": sid,
                "data_b64": base64.b64encode(shard.data).decode("ascii"),
                "size": shard.size,
                "sha256": shard.sha,
            })
        placement = {sid: vol for sid, vol in sorted(self.placement_map().items())}
        return {
            "volume_count": VOLUME_COUNT,
            "shards": shards,
            "placement": placement,
            "total_bytes": self.total_bytes(),
            "total_sha256": self.total_sha(),
        }

    @classmethod
    def from_state(cls, state: dict) -> "Pool":
        """Rebuild a pool from :meth:`export_state` after validating it.

        Raises ``ValueError`` if a payload hash mismatches, a shard is placed
        on an out-of-range volume, any shard is missing or duplicated, or the
        pool-wide byte count / SHA-256 does not match the advertised totals.
        """
        if not isinstance(state, dict):
            raise ValueError("snapshot must be an object")
        if state.get("volume_count") != VOLUME_COUNT:
            raise ValueError("volume_count mismatch")
        pool = cls()
        raw_shards = state.get("shards")
        if not isinstance(raw_shards, list) or not raw_shards:
            raise ValueError("snapshot contains no shards")
        seen_ids: set = set()
        for item in raw_shards:
            sid = item.get("id")
            if not isinstance(sid, str) or not sid or sid in seen_ids:
                raise ValueError("duplicate or invalid shard id")
            seen_ids.add(sid)
            try:
                data = base64.b64decode(item["data_b64"], validate=True)
            except (KeyError, ValueError) as exc:
                raise ValueError("invalid shard payload for %s" % sid) from exc
            shard = Shard(sid, data)
            if item.get("sha256") and item["sha256"] != shard.sha:
                raise ValueError("sha256 mismatch for shard %s" % sid)
            if item.get("size") is not None and item["size"] != shard.size:
                raise ValueError("size mismatch for shard %s" % sid)
            pool.add(shard)

        placement = state.get("placement")
        if not isinstance(placement, dict):
            raise ValueError("placement must be an object")
        if set(placement) != seen_ids:
            raise ValueError("placement must cover every shard exactly once")
        for sid, vol in placement.items():
            if not isinstance(vol, int) or isinstance(vol, bool) \
                    or not (0 <= vol < VOLUME_COUNT):
                raise ValueError("volume out of range for shard %s" % sid)
            pool.add_to(vol, sid)

        if pool.placement_map() and len(pool.placement_map()) != len(seen_ids):
            raise ValueError("each shard must exist on exactly one volume")
        if state.get("total_bytes") is not None \
                and state["total_bytes"] != pool.total_bytes():
            raise ValueError("total_bytes mismatch")
        if state.get("total_sha256") is not None \
                and state["total_sha256"] != pool.total_sha():
            raise ValueError("total_sha256 mismatch")
        return pool

    def shard_bytes(self, shard_id: str) -> Optional[bytes]:
        shard = self._shards.get(shard_id)
        return None if shard is None else shard.data


_MAGIC_WORDS = [
    "alpha", "bravo", "charlie", "delta", "echo", "foxtrot", "golf", "hotel",
    "india", "juliet", "kilo", "lima", "mike", "november", "oscar", "papa",
    "quebec", "romeo", "sierra", "tango", "uniform", "victor", "whiskey", "xray",
    "yankee", "zulu", " amber", "birch", "cedar", "dune", "ember", "fern",
]


def make_shard(shard_id: str, index: int) -> Shard:
    """Deterministically build a small binary fragment for the sample layout."""
    body = bytearray()
    body.extend(b"GSB-SHRD\x01")
    body.extend(shard_id.encode("ascii"))
    for i in range(48):
        body.append((index * 131 + i * 37 + len(shard_id)) % 256)
        body.append((index * 17 + i * 11) % 256)
    body.extend(_MAGIC_WORDS[index % len(_MAGIC_WORDS)].encode("ascii"))
    return Shard(shard_id, bytes(body))


def build_pool() -> Pool:
    """Initial layout 0-7 plus the shards used by the built-in sample orders."""
    pool = Pool()
    # Initial fragments hosted by the volumes.
    home = {
        0: ["S-00", "S-01"],
        1: ["S-10", "S-11"],
        2: ["S-20", "S-21"],
        3: ["S-30", "S-31"],
        4: ["S-40", "S-41"],
        5: ["S-50", "S-51"],
        6: ["S-60", "S-61"],
        7: ["S-70", "S-71"],
    }
    # Sample fragments live on their source volumes:
    #   A0/B0      two-volume interlock        (0 -> 1, 1 -> 0)
    #   C0/C1/C2   three-volume ring           (0 -> 1, 1 -> 2, 2 -> 0)
    #   E0         outside-ring blocked job    (3 -> 0)
    #   D0         idle-volume transfer        (4 -> 5)
    scenario = {
        0: ["A0", "C0"],
        1: ["B0", "C1"],
        2: ["C2"],
        3: ["E0"],
        4: ["D0"],
    }
    order: List[tuple] = []
    for vol in range(VOLUME_COUNT):
        for sid in home[vol] + scenario.get(vol, []):
            order.append((vol, sid))
    for index, (vol, sid) in enumerate(order):
        pool.add(make_shard(sid, index))
        pool.add_to(vol, sid)
    return pool
