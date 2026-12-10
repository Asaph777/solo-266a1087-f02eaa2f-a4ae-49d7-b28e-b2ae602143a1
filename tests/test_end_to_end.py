"""End-to-end test: two store containers + web service + load tester.

Stands up the same process topology as docker-compose (legacy store, new
store, web) on localhost and drives a cutover while the load tester hammers
concurrent moves, shard-byte fetches and idempotent retries.
"""
import json
import threading
import time
import unittest
import urllib.error
import urllib.request

import app.server as server_module
from app.loadtest.runner import LoadTestRunner
from app.store.http_server import make_server as make_store_server
from app.store.service import StoreService


def call(method, url, payload=None):
    data = None if payload is None else json.dumps(payload).encode()
    req = urllib.request.Request(
        url, data=data, method=method,
        headers={"Content-Type": "application/json"})
    try:
        with urllib.request.urlopen(req, timeout=10) as resp:
            return resp.status, json.loads(resp.read())
    except urllib.error.HTTPError as exc:
        return exc.code, json.loads(exc.read())


class EndToEndTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.legacy = make_store_server("127.0.0.1", 8431,
                                       StoreService(name="store-legacy"))
        cls.new = make_store_server("127.0.0.1", 8432,
                                    StoreService(name="store-new"))
        cls.threads = [
            threading.Thread(target=cls.legacy.serve_forever, daemon=True),
            threading.Thread(target=cls.new.serve_forever, daemon=True),
        ]
        for t in cls.threads:
            t.start()
        # Build the web service exactly as the container would via env vars.
        from app.store.client import HttpStoreClient
        legacy_client = HttpStoreClient("http://127.0.0.1:8431", "store-legacy")
        new_client = HttpStoreClient("http://127.0.0.1:8432", "store-new")
        from app.samples import SLOT_COUNT
        from app.service import RelocationService
        server_module.service = RelocationService(
            legacy_client, slot_count=SLOT_COUNT, standby_client=new_client)
        cls.web = server_module.make_server("127.0.0.1", 8430)
        cls.web_thread = threading.Thread(target=cls.web.serve_forever,
                                          daemon=True)
        cls.web_thread.start()
        cls.base = "http://127.0.0.1:8430"

    @classmethod
    def tearDownClass(cls):
        cls.web.shutdown()
        cls.web.server_close()
        cls.legacy.shutdown()
        cls.new.shutdown()
        cls.legacy.server_close()
        cls.new.server_close()

    def test_full_scenario_cutover_under_load_then_hotfix_and_reconcile(self):
        # 1. Deadlock ring + queued order occupy work slots on volumes 0..4.
        _, sample = call("POST", self.base + "/api/sample/ring-plus-idle")
        self.assertIn("ok", sample)
        _, status = call("GET", self.base + "/api/status")
        self.assertEqual(status["deadlock_count"], 1)
        self.assertGreaterEqual(status["queued_count"], 1)
        pid_before = status["pid"]
        self.assertEqual(status["active_store"], "store-legacy")

        # 2. Load tester concurrently moves shards on volumes 4..7, fetches
        #    bytes and replays idempotency keys.
        runner = LoadTestRunner(self.base, workers=4, moves_per_worker=5)
        receipt_box = {}

        def run_load():
            receipt_box["receipt"] = runner.run()

        load_thread = threading.Thread(target=run_load, daemon=True)
        load_thread.start()
        # Give the workers a moment to enter their first requests.
        time.sleep(0.15)

        # 3. Online cutover while load traffic and the deadlock ring coexist.
        status_code, switch = call("POST", self.base + "/api/store/switch")
        self.assertEqual(status_code, 200)
        self.assertTrue(switch["ok"], switch)
        self.assertEqual(switch["pid_before"], pid_before)
        self.assertEqual(switch["pid_after"], pid_before)
        self.assertGreaterEqual(switch["elapsed_seconds"], 0.0)
        load_thread.join(timeout=60)
        receipt = receipt_box["receipt"]

        # 4. The load tester saw zero hard failures; 503s were retried.
        self.assertGreater(receipt["moves_done"], 0)
        self.assertEqual(receipt["failures"], [])
        self.assertTrue(receipt["ok"])
        self.assertEqual(receipt["active_store_at_end"], "store-new")
        self.assertEqual(receipt["shard_checks_ok"],
                         len(receipt["shard_checks"]))
        self.assertEqual(receipt["idem_replay_ok"], receipt["idem_replays"])
        self.assertEqual(receipt["idem_conflicts_ok"],
                         receipt["idem_replays"])

        # 5. The ring and queue are still diagnosable after the cutover.
        _, status = call("GET", self.base + "/api/status")
        self.assertEqual(status["active_store"], "store-new")
        self.assertEqual(status["pid"], pid_before)
        self.assertEqual(status["deadlock_count"], 1)

        # 6. Hotfix now drains every stuck/queued order with zero failures.
        _, hotfix = call("POST", self.base + "/api/hotfix/enable")
        self.assertEqual(hotfix["pid"], pid_before)
        self.assertEqual(hotfix["still_pending"], [])
        _, status = call("GET", self.base + "/api/status")
        self.assertEqual(status["deadlock_count"], 0)
        self.assertEqual(status["pending_count"], 0)

        # 7. Reconciliation: eight volumes, one copy each, hashes line up.
        _, recon = call("POST", self.base + "/api/reconcile") \
            if False else call("GET", self.base + "/api/reconcile")
        self.assertTrue(recon["ok"])
        self.assertEqual(len(recon["volumes"]), 8)
        self.assertTrue(recon["invariants"]["unique_placement"])
        self.assertTrue(all(row["sha256_ok"] and row["single_copy"]
                            for row in recon["per_shard"]))
        self.assertEqual(recon["last_switch"]["to_store"], "store-new")

        # 8. Shard bytes remain fetchable and hash-stable after everything.
        import hashlib
        with urllib.request.urlopen(self.base + "/api/shard/A0",
                                    timeout=5) as resp:
            raw = resp.read()
            self.assertEqual(resp.headers["X-SHA-256"],
                             hashlib.sha256(raw).hexdigest())

        # 9. Numbering stays unique/increasing across the cutover boundary.
        ids = [h["request_id"] for h in status["history_tail"]
               if h["request_id"]]
        seqs = [int(rid.split("-")[1]) for rid in ids]
        self.assertEqual(seqs, sorted(seqs))
        self.assertEqual(len(seqs), len(set(seqs)))

    def test_idempotency_over_http(self):
        # Locate the shard first: earlier load-test traffic may have moved it.
        _, pool = call("GET", self.base + "/api/pool")
        placement = {s["id"]: v["volume"]
                     for v in pool["volumes"] for s in v["shards"]}
        src = placement["S-61"]
        dst = next(v for v in (4, 5, 6, 7) if v != src)
        payload = {"src": src, "dst": dst, "shard": "S-61",
                   "idem_key": "WEB-1"}
        s1, b1 = call("POST", self.base + "/api/request", payload)
        self.assertEqual(s1, 200, b1)
        s2, b2 = call("POST", self.base + "/api/request", payload)
        self.assertEqual(s2, 200)
        self.assertTrue(b2["idem_replayed"])
        self.assertEqual(b1["request_id"], b2["request_id"])
        conflict = dict(payload, dst=next(
            v for v in (4, 5, 6, 7) if v not in (src, dst)))
        s3, b3 = call("POST", self.base + "/api/request", conflict)
        self.assertEqual(s3, 409)
        self.assertEqual(b3["error"], "IDEMPOTENCY_CONFLICT")

    def test_switch_failure_reports_and_keeps_active_store(self):
        from app.store.client import HttpStoreClient
        bogus = HttpStoreClient("http://127.0.0.1:1", "broken", timeout=0.5)
        server_module.service.set_standby(bogus)
        try:
            status, body = call("POST", self.base + "/api/store/switch")
            self.assertEqual(status, 502)
            self.assertEqual(body["error"], "STORE_UNAVAILABLE")
            _, health = call("GET", self.base + "/api/health")
            self.assertEqual(health["active_store"], "store-new")
        finally:
            # Restore the real standby for other tests.
            server_module.service.set_standby(
                HttpStoreClient("http://127.0.0.1:8432", "store-new"))


if __name__ == "__main__":
    unittest.main(verbosity=2)
