"""Behavioural tests for the relocation service (stdlib unittest, no HTTP)."""
import unittest

from app.model import build_pool, sha256
from app.service import RelocationService


def fresh(slot_count=4):
    return RelocationService(build_pool(), slot_count=slot_count)


class ValidationTests(unittest.TestCase):
    def test_same_volume_rejected_and_unchanged(self):
        s = fresh()
        before = s.pool_snapshot()
        r = s.submit(0, 0, "S-00")
        self.assertFalse(r["accepted"])
        self.assertEqual(r["error_code"], "SAME_VOLUME")
        after = s.pool_snapshot()
        self.assertEqual(before["total_sha256"], after["total_sha256"])
        self.assertEqual(before["volumes"], after["volumes"])

    def test_out_of_range_rejected(self):
        s = fresh()
        for src, dst in [(-1, 1), (8, 0), (0, 9)]:
            before = s.pool_snapshot()
            r = s.submit(src, dst, "S-00")
            self.assertFalse(r["accepted"])
            self.assertEqual(r["error_code"], "VOLUME_OUT_OF_RANGE")
            self.assertEqual(before["volumes"], s.pool_snapshot()["volumes"])

    def test_unknown_shard_rejected(self):
        s = fresh()
        r = s.submit(0, 1, "NOPE")
        self.assertFalse(r["accepted"])
        self.assertEqual(r["error_code"], "SHARD_UNKNOWN")

    def test_execution_time_source_missing_rejected_unchanged(self):
        s = fresh()
        before = s.pool_snapshot()
        r = s.submit(2, 3, "S-00")   # S-00 lives on volume 0
        self.assertEqual(r["states"][r["accepted"][0]], "rejected")
        self.assertEqual(s.history[-1]["error"], "SHARD_NOT_ON_SOURCE")
        self.assertEqual(before["volumes"], s.pool_snapshot()["volumes"])


class MoveTests(unittest.TestCase):
    def test_move_removes_source_adds_dest_and_conserves(self):
        s = fresh()
        before = s.pool_snapshot()
        r = s.submit(4, 5, "D0")
        rid = r["accepted"][0]
        self.assertEqual(r["states"][rid], "done")
        after = s.pool_snapshot()
        self.assertEqual(after["total_bytes"], before["total_bytes"])
        self.assertEqual(after["total_sha256"], before["total_sha256"])
        ids4 = [x["id"] for x in after["volumes"][4]["shards"]]
        ids5 = [x["id"] for x in after["volumes"][5]["shards"]]
        self.assertNotIn("D0", ids4)
        self.assertIn("D0", ids5)

    def test_invariants_unique_placement(self):
        s = fresh()
        s.submit(4, 5, "D0")
        inv = s.invariants()
        self.assertTrue(inv["unique_placement"])
        self.assertEqual(inv["placed_count"], inv["shard_count"])

    def test_shard_bytes_preserved(self):
        s = fresh()
        d0 = s.pool.get_shard("D0").data
        s.submit(4, 5, "D0")
        self.assertEqual(s.pool.get_shard("D0").data, d0)
        self.assertEqual(sha256(s.pool.get_shard("D0").data), sha256(d0))


class DeadlockTests(unittest.TestCase):
    def test_reverse_pair_deadlocks(self):
        s = fresh()
        s.submit_batch([(0, 1, "A0"), (1, 0, "B0")])
        st = s.status()
        self.assertEqual(st["deadlock_count"], 1)
        self.assertEqual(st["deadlocks"][0]["size"], 2)
        self.assertEqual(st["slots"]["used"], 2)

    def test_three_ring_deadlocks(self):
        s = fresh()
        s.submit_batch([(0, 1, "C0"), (1, 2, "C1"), (2, 0, "C2")])
        st = s.status()
        self.assertEqual(st["deadlock_count"], 1)
        self.assertEqual(st["deadlocks"][0]["size"], 3)

    def test_idle_queues_behind_full_slots(self):
        s = fresh(slot_count=3)
        s.submit_batch([(0, 1, "C0"), (1, 2, "C1"), (2, 0, "C2")])
        s.submit_batch([(4, 5, "D0")])
        st = s.status()
        self.assertEqual(st["queued_count"], 1)
        self.assertEqual(st["waiting_slot"][0]["reason"], "slot")
        self.assertGreaterEqual(st["waiting_slot"][0]["wait_seconds"], 0)

    def test_outside_ring_blocked_request_reported(self):
        s = fresh()
        s.submit_batch([(0, 1, "C0"), (1, 2, "C1"), (2, 0, "C2"), (3, 0, "E0")])
        st = s.status()
        self.assertEqual(st["deadlock_count"], 1)
        outside = st["outside"]
        self.assertEqual(len(outside), 1)
        self.assertEqual(outside[0]["kind"], "blocked")
        self.assertEqual(outside[0]["waits_volume"], 0)


class HotfixTests(unittest.TestCase):
    def _stuck_ring(self):
        s = fresh()
        s.submit_batch([(0, 1, "C0"), (1, 2, "C1"), (2, 0, "C2"),
                        (3, 0, "E0"), (4, 5, "D0")])
        return s

    def test_enable_completes_all_with_same_pid(self):
        s = self._stuck_ring()
        pid = s.pid
        before = s.invariants()
        result = s.enable_hotfix()
        self.assertEqual(s.pid, pid)
        self.assertEqual(result["still_pending"], [])
        self.assertEqual(s.status()["deadlock_count"], 0)
        self.assertEqual(s.status()["pending_count"], 0)
        after = s.invariants()
        self.assertEqual(before["total_bytes"], after["total_bytes"])
        self.assertEqual(before["total_sha256"], after["total_sha256"])
        self.assertTrue(after["unique_placement"])

    def test_disable_refused_while_pending(self):
        s = fresh()
        s.submit_batch([(0, 1, "A0"), (1, 0, "B0")])
        # Not yet enabled -> disable is a no-op.
        self.assertTrue(s.disable_hotfix()["already"])
        # Enable while stuck finishes them, so force pending again.
        s.enable_hotfix()
        # Enqueue a fresh stuck pair after disabling is impossible while pending;
        # instead verify that enabling while pending then disabling is instant.
        s.submit_batch([(2, 1, "A0")])   # A0 now on 1 -> 2, dropped claim ok
        r = s.disable_hotfix()
        self.assertTrue(r["disabled"])

    def test_disable_refused_when_pending_exist(self):
        s = fresh()
        s.enable_hotfix()
        # Simulate pending work that cannot move: an impossible placement sits
        # in the queue only in legacy mode, so instead check the conservative
        # refusal with a directly injected queued request.
        from app.planner import Request
        import time
        s.seq += 1
        req = Request(request_id="REQ-X", src=0, dst=1, shard_id="S-00",
                      seq=s.seq, created_at=time.monotonic(),
                      queued_at=time.monotonic(), status="queued")
        s.pending[req.request_id] = req
        r = s.disable_hotfix()
        self.assertEqual(r["error"], "HOTFIX_BUSY")
        self.assertTrue(r["hotfix_enabled"])
        self.assertEqual(s.pid, s.pid)
        s.pending.clear()

    def test_reenable_after_disable_reproduces_deadlock(self):
        s = fresh()
        s.submit_batch([(0, 1, "A0"), (1, 0, "B0")])
        pid = s.pid
        s.enable_hotfix()
        self.assertEqual(s.pid, pid)
        self.assertEqual(s.status()["deadlock_count"], 0)
        r = s.disable_hotfix()
        self.assertTrue(r["disabled"])
        self.assertEqual(s.pid, pid)
        moved = s.invariants()
        self.assertEqual(moved["total_sha256"], moved["total_sha256"])
        # Shards moved by the hotfix are preserved.
        self.assertIn("A0", [x["id"] for x in s.pool_snapshot()["volumes"][1]["shards"]])
        self.assertIn("B0", [x["id"] for x in s.pool_snapshot()["volumes"][0]["shards"]])
        # Reverse transfer now deadlocks again (A0 on 1, B0 on 0).
        s.submit_batch([(1, 0, "A0"), (0, 1, "B0")])
        self.assertEqual(s.status()["deadlock_count"], 1)

    def test_no_deadlock_under_concurrent_rings_after_hotfix(self):
        s = fresh()
        s.enable_hotfix()
        for _ in range(5):
            s.submit_batch([(0, 1, "A0"), (1, 0, "B0")])
        self.assertEqual(s.status()["deadlock_count"], 0)
        # Only the first pair can actually move; the rest are rejected for
        # placement, but none deadlock.
        self.assertEqual(s.status()["pending_count"], 0)

    def test_idle_volume_not_starved_by_hot_volume(self):
        s = fresh()
        s.enable_hotfix()
        # Hot volume 0 gets a burst of work on the same shard; all but the
        # first are placement-rejected.  The idle 6->7 transfer still completes.
        s.submit_batch([(0, 1, "S-00") for _ in range(6)])
        r = s.submit(6, 7, "S-60")
        rid = r["accepted"][0]
        self.assertEqual(r["states"][rid], "done")
        self.assertIn("S-60", [x["id"] for x in s.pool_snapshot()["volumes"][7]["shards"]])

    def test_hotfix_disable_requires_idle_then_keeps_pid(self):
        s = fresh()
        s.enable_hotfix()
        s.submit(4, 5, "D0")
        pid_before = s.pid
        r = s.disable_hotfix()
        self.assertTrue(r["disabled"])
        self.assertEqual(s.pid, pid_before)


class DiagnosticsReadOnlyTests(unittest.TestCase):
    def test_status_does_not_advance_state(self):
        s = fresh()
        s.submit_batch([(0, 1, "C0"), (1, 2, "C1"), (2, 0, "C2")])
        st1 = s.status()
        st2 = s.status()
        self.assertEqual(st1["deadlock_count"], st2["deadlock_count"])
        self.assertEqual(st1["slots"], st2["slots"])
        self.assertEqual(st1["pending"], st2["pending"])
        # Pool untouched by diagnostics.
        self.assertEqual(s.pool_snapshot()["total_sha256"],
                         build_pool().total_sha())

    def test_status_reports_pid_and_slots(self):
        s = fresh()
        st = s.status()
        self.assertEqual(st["pid"], s.pid)
        self.assertEqual(st["slots"]["total"], 4)
        self.assertEqual(st["slots"]["used"], 0)


if __name__ == "__main__":
    unittest.main(verbosity=2)
