"""Shared types for the shard relocation service."""
from __future__ import annotations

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
