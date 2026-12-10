"""Online store cutover tests against two real HTTP store processes.

The stores run as separate servers (stand-ins for the two containers) and the
web service talks to them through HttpStoreClient, exactly as in compose.
"""
import json
import threading
import unittest
import urllib.error
import urllib.request

from app.errors import StoreUnavailable
from app.model import build_pool
from app.service import RelocationService
from app.store.client import HttpStoreClient
from app.store.http_server import make_server
from app.store.service import StoreService


def http_call(method, url, payload=None):
    data = None if payload is None else json.dumps(payload).encode()
    req = urllib.request.Request(
        url, data=data, method=method,
        headers={"Content-Type": "application/json"})
    try:
        with urllib.request.urlopen(req, timeout=5) as resp:
            return resp.status, json.loads(resp.read())
    except urllib.error.HTTPError as exc:
        return exc.code, json.loads(exc.read())


class CutoverTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.legacy_server = make_server("127.0.0.1", 8421,
                                        StoreService(name="store-legacy"))
        cls.new_server = make_server("127.0.0.1", 8422,
                                     StoreService(name="store-new"))
        cls.threads = [
            threading.Thread(target=cls.legacy_server.serve_forever, daemon=True),
            threading.Thread(target=cls.new_server.serve_forever, daemon=True),
        ]
        for thread in cls.threads:
            thread.start()

    @classmethod
    def tearDownClass(cls):
        cls.legacy_server.shutdown()
        cls.new_server.shutdown()
        cls.legacy_server.server_close()
        cls.new_server.server_close()

    def _service(self):
        legacy = HttpStoreClient("http://127.0.0.1:8421", "store-legacy")
        new = HttpStoreClient("http://127.0.0.1:8422", "store-new")
        return RelocationService(legacy, standby_client=new), legacy, new

    def test_cutover_keeps_pid_and_conserves_bytes(self):
        svc, legacy, new = self._service()
        pid = svc.pid
        # Some confirmed moves before the cutover.
        svc.submit(4, 5, "D0")
        svc.submit(6, 7, "S-60")
        before = legacy.invariants()
        report = svc.switch_store()
        self.assertTrue(report["ok"])
        self.assertEqual(svc.pid, pid)                      # PID unchanged
        self.assertEqual(svc.store_name, "store-new")
        self.assertEqual(report["elapsed_seconds"] >= 0, True)
        after = new.invariants()
        self.assertEqual(before["total_bytes"], after["total_bytes"])
        self.assertEqual(before["total_sha256"], after["total_sha256"])
        self.assertTrue(after["unique_placement"])
        # The new store holds exactly the layout the old one had.
        self.assertEqual(new.placement()["D0"], 5)
        self.assertEqual(new.placement()["S-60"], 7)
        self.assertTrue(report["remote_verify"]["ok"])
        self.assertTrue(report["readback_verify"]["ok"])

    def test_pending_and_deadlock_state_survives_cutover(self):
        svc, legacy, new = self._service()
        # Reproduce a deadlock ring plus a queued idle job, then cut over.
        svc.submit_batch([(0, 1, "C0"), (1, 2, "C1"), (2, 0, "C2"),
                          (3, 0, "E0"), (4, 5, "D0")])
        stuck = svc.status()
        self.assertEqual(stuck["deadlock_count"], 1)
        self.assertGreaterEqual(stuck["queued_count"], 1)
        pending_before = sorted(r["request_id"] for r in stuck["pending"])
        report = svc.switch_store()
        self.assertTrue(report["ok"])
        status = svc.status()
        pending_after = sorted(r["request_id"] for r in status["pending"])
        self.assertEqual(pending_before, pending_after)     # nothing lost
        self.assertEqual(status["deadlock_count"], 1)       # ring still visible
        # Hotfix in the new store drains everything with zero failures.
        result = svc.enable_hotfix()
        self.assertEqual(result["still_pending"], [])
        self.assertEqual(svc.status()["deadlock_count"], 0)
        self.assertTrue(svc.invariants()["unique_placement"])

    def test_unreachable_new_store_keeps_old_store(self):
        legacy = HttpStoreClient("http://127.0.0.1:8421", "store-legacy")
        bogus = HttpStoreClient("http://127.0.0.1:1", "store-new-broken",
                                timeout=1.0)
        svc = RelocationService(legacy, standby_client=bogus)
        before = legacy.invariants()
        with self.assertRaises(StoreUnavailable):
            svc.switch_store()
        self.assertEqual(svc.store_name, "store-legacy")
        self.assertFalse(svc.last_switch["ok"])
        # Confirmed moves and data remain on the old store.
        self.assertEqual(legacy.invariants(), before)

    def test_sync_failure_keeps_old_store(self):
        svc, legacy, new = self._service()
        new.force_unavailable = True
        with self.assertRaises(StoreUnavailable):
            svc.switch_store()
        self.assertEqual(svc.store_name, "store-legacy")
        new.force_unavailable = False
        # The store is healthy again afterwards and a retry succeeds.
        report = svc.switch_store()
        self.assertTrue(report["ok"])
        self.assertEqual(svc.store_name, "store-new")

    def test_request_numbering_is_monotonic_across_stores(self):
        svc, legacy, new = self._service()
        first = svc.submit(4, 5, "D0")["accepted"][0]
        svc.switch_store()
        second = svc.submit(5, 4, "D0")["accepted"][0]
        self.assertLess(int(first.split("-")[1]), int(second.split("-")[1]))

    def test_reconcile_lists_distribution_and_per_shard_checks(self):
        svc, legacy, new = self._service()
        svc.submit(4, 5, "D0")
        svc.switch_store()
        report = svc.reconcile()
        self.assertTrue(report["ok"])
        self.assertEqual(report["active_store"], "store-new")
        self.assertEqual(len(report["per_shard"]),
                         report["invariants"]["shard_count"])
        self.assertTrue(all(row["sha256_ok"] and row["single_copy"]
                            for row in report["per_shard"]))
        self.assertEqual(report["last_switch"]["to_store"], "store-new")
        # Eight volumes and exactly one copy of every shard.
        self.assertEqual(len(report["volumes"]), 8)


if __name__ == "__main__":
    unittest.main(verbosity=2)
