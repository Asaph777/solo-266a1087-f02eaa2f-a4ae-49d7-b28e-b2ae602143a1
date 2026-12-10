"""HTTP-level tests: rejection semantics, hotfix PID stability, disable guard."""
import json
import threading
import unittest
import urllib.error
import urllib.request

import app.server as server_module


class HttpTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.srv = server_module.make_server("127.0.0.1", 8321)
        cls.thread = threading.Thread(target=cls.srv.serve_forever, daemon=True)
        cls.thread.start()
        cls.base = "http://127.0.0.1:8321"

    @classmethod
    def tearDownClass(cls):
        cls.srv.shutdown()
        cls.srv.server_close()

    def setUp(self):
        # Fresh pool and hotfix state for every test; same server thread.
        server_module.service = server_module.RelocationService(
            server_module.build_pool(), slot_count=server_module.SLOT_COUNT)

    def call(self, method, path, payload=None):
        data = None if payload is None else json.dumps(payload).encode()
        req = urllib.request.Request(
            self.base + path, data=data, method=method,
            headers={"Content-Type": "application/json"})
        try:
            with urllib.request.urlopen(req, timeout=5) as resp:
                return resp.status, json.loads(resp.read())
        except urllib.error.HTTPError as exc:
            return exc.code, json.loads(exc.read())

    def test_static_index_served(self):
        with urllib.request.urlopen(self.base + "/", timeout=5) as resp:
            self.assertEqual(resp.status, 200)
            self.assertIn(b"<html", resp.read())

    def test_rejections_change_no_volumes(self):
        _, before = self.call("GET", "/api/pool")
        cases = [
            ({"src": 2, "dst": 2, "shard": "S-20"}, "SAME_VOLUME"),
            ({"src": 8, "dst": 1, "shard": "S-00"}, "VOLUME_OUT_OF_RANGE"),
            ({"src": 0, "dst": 1, "shard": "NOPE"}, "SHARD_UNKNOWN"),
        ]
        for payload, code in cases:
            status, body = self.call("POST", "/api/request", payload)
            self.assertEqual(status, 400)
            self.assertEqual(body["error"], code)
            self.assertTrue(body["volumes_unchanged"])
        _, after = self.call("GET", "/api/pool")
        self.assertEqual(before["volumes"], after["volumes"])
        self.assertEqual(before["total_sha256"], after["total_sha256"])

    def test_execution_rejection_reported_as_400(self):
        status, body = self.call("POST", "/api/request",
                                 {"src": 2, "dst": 3, "shard": "A0"})
        self.assertEqual(status, 400)
        self.assertEqual(body["error"], "SHARD_NOT_ON_SOURCE")
        self.assertTrue(body["volumes_unchanged"])

    def test_bad_request(self):
        status, body = self.call("POST", "/api/request",
                                 {"src": "0", "dst": 1, "shard": "S-00"})
        self.assertEqual(status, 400)
        self.assertEqual(body["error"], "BAD_REQUEST")

    def test_hotfix_enable_keeps_pid_and_finishes_stuck(self):
        _, health = self.call("GET", "/api/health")
        pid = health["pid"]
        _, sample = self.call("POST", "/api/sample/ring-plus-idle")
        _, status = self.call("GET", "/api/status")
        self.assertEqual(status["deadlock_count"], 1)
        self.assertEqual(status["deadlocks"][0]["size"], 3)
        self.assertEqual(status["queued_count"], 1)
        _, enabled = self.call("POST", "/api/hotfix/enable")
        self.assertEqual(enabled["pid"], pid)
        self.assertEqual(enabled["still_pending"], [])
        _, after = self.call("GET", "/api/status")
        self.assertEqual(after["deadlock_count"], 0)
        self.assertEqual(after["pending_count"], 0)
        _, pool = self.call("GET", "/api/pool")
        self.assertTrue(pool["invariants"]["unique_placement"])
        self.assertEqual(pool["invariants"]["total_sha256"],
                         server_module.build_pool().total_sha())

    def test_disable_is_noop_when_not_enabled(self):
        status, body = self.call("POST", "/api/hotfix/disable")
        self.assertEqual(status, 200)
        self.assertTrue(body["already"])
        self.assertFalse(body["hotfix_enabled"])

    def test_disable_returns_409_when_enabled_with_pending(self):
        # Hotfix on, but a pending request injected directly into the queue
        # (execution impossible without a second step), refusal must hold.
        server_module.service.enable_hotfix()
        import time
        from app.planner import Request
        svc = server_module.service
        svc.seq += 1
        svc.pending["REQ-X"] = Request(
            request_id="REQ-X", src=0, dst=1, shard_id="S-00", seq=svc.seq,
            created_at=time.monotonic(), queued_at=time.monotonic(),
            status="queued")
        status, body = self.call("POST", "/api/hotfix/disable")
        self.assertEqual(status, 409)
        self.assertEqual(body["error"], "HOTFIX_BUSY")
        self.assertTrue(body["hotfix_enabled"])

    def test_reset_refused_with_pending(self):
        self.call("POST", "/api/sample/reverse-pair")
        status, body = self.call("POST", "/api/reset")
        self.assertEqual(status, 409)
        self.assertEqual(body["error"], "BUSY")

    def test_health_reports_hotfix_state(self):
        _, body = self.call("GET", "/api/health")
        self.assertIn("hotfix_enabled", body)


if __name__ == "__main__":
    unittest.main(verbosity=2)
