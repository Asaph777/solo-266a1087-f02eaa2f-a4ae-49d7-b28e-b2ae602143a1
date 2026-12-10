"""Tests for the independent volume-store service and its HTTP API."""
import json
import threading
import unittest
import urllib.error
import urllib.request

from app.errors import SameVolume, ShardNotOnSource, SnapshotInvalid
from app.model import build_pool
from app.store.http_server import make_server
from app.store.service import StoreService


def call(method, url, payload=None, raw=False):
    data = None if payload is None else json.dumps(payload).encode()
    req = urllib.request.Request(
        url, data=data, method=method,
        headers={"Content-Type": "application/json"})
    try:
        with urllib.request.urlopen(req, timeout=5) as resp:
            body = resp.read()
            if raw:
                return resp.status, body
            return resp.status, json.loads(body)
    except urllib.error.HTTPError as exc:
        return exc.code, json.loads(exc.read())


class StoreServiceTests(unittest.TestCase):
    def setUp(self):
        self.store = StoreService(name="t")

    def test_move_is_atomic_and_conserves(self):
        before = self.store.invariants()
        result = self.store.move(4, 5, "D0")
        self.assertTrue(result["moved"])
        self.assertEqual(result["placement"]["D0"], 5)
        after = self.store.invariants()
        self.assertEqual(before["total_bytes"], after["total_bytes"])
        self.assertEqual(before["total_sha256"], after["total_sha256"])
        self.assertTrue(after["unique_placement"])

    def test_rejection_leaves_store_unchanged(self):
        before = self.store.snapshot()
        with self.assertRaises(SameVolume):
            self.store.move(0, 0, "S-00")
        with self.assertRaises(ShardNotOnSource):
            self.store.move(2, 3, "S-00")
        self.assertEqual(before, self.store.snapshot())

    def test_replace_state_validates_then_swaps(self):
        state = build_pool().export_state()
        result = self.store.replace_state(state)
        self.assertTrue(result["replaced"])
        tampered = json.loads(json.dumps(state))
        tampered["shards"][0]["data_b64"] = "aGk="  # payload != advertised sha
        with self.assertRaises(SnapshotInvalid):
            self.store.replace_state(tampered)

    def test_verify_against_detects_every_shard(self):
        state = build_pool().export_state()
        report = self.store.verify_against(state)
        self.assertTrue(report["ok"])
        self.assertEqual(report["compared"], len(state["shards"]))


class StoreHttpTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.srv = make_server("127.0.0.1", 8411, StoreService(name="http-store"))
        cls.thread = threading.Thread(target=cls.srv.serve_forever, daemon=True)
        cls.thread.start()
        cls.base = "http://127.0.0.1:8411"

    @classmethod
    def tearDownClass(cls):
        cls.srv.shutdown()
        cls.srv.server_close()

    def test_health_snapshot_and_invariants(self):
        status, body = call("GET", self.base + "/store/health")
        self.assertEqual(status, 200)
        self.assertEqual(body["store"], "http-store")
        status, body = call("GET", self.base + "/store/invariants")
        self.assertTrue(body["unique_placement"])

    def test_move_endpoint_and_error_codes(self):
        status, body = call("POST", self.base + "/store/move",
                            {"src": 4, "dst": 5, "shard": "D0"})
        self.assertEqual(status, 200)
        self.assertTrue(body["moved"])
        status, body = call("POST", self.base + "/store/move",
                            {"src": 0, "dst": 0, "shard": "S-00"})
        self.assertEqual(status, 400)
        self.assertEqual(body["error"], "SAME_VOLUME")

    def test_shard_bytes_roundtrip(self):
        status, raw = call("GET", self.base + "/store/shard/A0", raw=True)
        self.assertEqual(status, 200)
        import hashlib
        _, snap = call("GET", self.base + "/store/snapshot")
        advertised = next(
            s["sha256"] for v in snap["volumes"] for s in v["shards"]
            if s["id"] == "A0")
        self.assertEqual(hashlib.sha256(raw).hexdigest(), advertised)

    def test_state_replace_and_verify_over_http(self):
        state = build_pool().export_state()
        status, body = call("POST", self.base + "/store/state/replace", state)
        self.assertEqual(status, 200)
        self.assertTrue(body["replaced"])
        status, body = call("POST", self.base + "/store/verify", state)
        self.assertEqual(status, 200)
        self.assertTrue(body["ok"])


if __name__ == "__main__":
    unittest.main(verbosity=2)
