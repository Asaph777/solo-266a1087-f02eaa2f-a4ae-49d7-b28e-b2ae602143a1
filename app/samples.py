"""Sample orders used by the built-in scenario buttons.

Each order has a stable id, a human label, the requests it enqueues, and the
expected observation after dispatching them with the hotfix *off*.
"""
from __future__ import annotations

from typing import Dict, List

SAMPLES: Dict[str, dict] = {
    "reverse-pair": {
        "id": "reverse-pair",
        "label": "双卷互锁 · 反向调拨",
        "description": "A0: 卷0→卷1 与 B0: 卷1→卷0 同时入队，双方各占源卷后互等目标卷。",
        "requests": [
            {"src": 0, "dst": 1, "shard": "A0"},
            {"src": 1, "dst": 0, "shard": "B0"},
        ],
        "expected": "deadlock",
        "expected_deadlock_size": 2,
    },
    "ring-three": {
        "id": "ring-three",
        "label": "三卷成环 · 环形调拨",
        "description": "C0: 0→1、C1: 1→2、C2: 2→0 同时入队，形成三卷等待环。",
        "requests": [
            {"src": 0, "dst": 1, "shard": "C0"},
            {"src": 1, "dst": 2, "shard": "C1"},
            {"src": 2, "dst": 0, "shard": "C2"},
        ],
        "expected": "deadlock",
        "expected_deadlock_size": 3,
    },
    "idle-volume": {
        "id": "idle-volume",
        "label": "空闲卷调拨 · 空槽时正常完成",
        "description": "D0: 卷4→卷5，两卷均空闲，无并发时应立即完成。",
        "requests": [
            {"src": 4, "dst": 5, "shard": "D0"},
        ],
        "expected": "done",
        "expected_deadlock_size": 0,
    },
    "ring-plus-idle": {
        "id": "ring-plus-idle",
        "label": "成环 + 空闲卷 · 槽位占满后排队",
        "description": "先让三卷成环占满工作槽，再提交 D0: 4→5；空闲卷单也收不到回执。",
        "requests": [
            {"src": 0, "dst": 1, "shard": "C0"},
            {"src": 1, "dst": 2, "shard": "C1"},
            {"src": 2, "dst": 0, "shard": "C2"},
            {"src": 3, "dst": 0, "shard": "E0"},
            {"src": 4, "dst": 5, "shard": "D0"},
        ],
        "expected": "deadlock",
        "expected_deadlock_size": 3,
        "blocked_outside": ["E0"],
        "queued_idle": ["D0"],
    },
}

SLOT_COUNT = 4


def sample_ids() -> List[str]:
    return list(SAMPLES)
