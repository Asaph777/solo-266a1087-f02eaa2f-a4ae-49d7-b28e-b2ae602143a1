"""Concurrency behaviour while an online cutover holds the service lock."""
import threading
import time
import unittest

from app.errors import StoreSwitching
from app.model import build_pool
from app.service import RelocationService
from app.store.client import LocalStoreClient
from app.store.service import StoreService


class SwitchingWindowTests(unittest.TestCase):
    def _pair(self):
        legacy = LocalStoreClient(StoreService(name="store-legacy",
                                               pool=build_pool()))
        new = LocalStoreClient(StoreService(name="store-new"))
        svc = RelocationService(legacy, standby_client=new)
        svc.switch_hold_seconds = 0.4
        return svc

    def test_requests_during_window_raise_switching_and_retry_succeeds(self):
        svc = self._pair()
        seen_switching = []
        results = []
        gate = threading.Event()

        def worker():
            gate.wait(2)
            # Retry loop identical to the load tester's behaviour.
            import time
            end = time.monotonic() + 10
            while True:
                try:
                    results.append(svc.submit(6, 7, "S-60"))
                    return
                except StoreSwitching:
                    seen_switching.append(1)
                    if time.monotonic() > end:
                        raise
                    time.sleep(0.02)

        t = threading.Thread(target=worker)
        t.start()

        # Run the cutover in a thread; open the gate only once its lock is
        # held and switching == True, so the worker hits the window.
        report_box = {}

        def do_switch():
            # The service hold keeps the window open after the gate releases.
            report_box["report"] = svc.switch_store()

        switch_thread = threading.Thread(target=do_switch)
        switch_thread.start()
        # Wait until the cutover has entered its critical section.
        for _ in range(100):
            if svc.switching:
                break
            time.sleep(0.01)
        self.assertTrue(svc.switching)
        gate.set()
        switch_thread.join()
        t.join()
        report = report_box["report"]
        self.assertTrue(report["ok"])
        self.assertTrue(seen_switching)          # the window was observed
        self.assertEqual(len(results), 1)        # exactly one effective move
        self.assertTrue(results[0]["accepted"])
        # The move landed on the new store, shard exists exactly once.
        self.assertEqual(svc.store.placement()["S-60"], 7)
        self.assertTrue(svc.invariants()["unique_placement"])

    def test_no_data_loss_and_pid_stable_under_concurrent_cutover(self):
        svc = self._pair()
        pid = svc.pid
        errors = []

        def lots_of_requests():
            for i in range(10):
                try:
                    svc.submit(4, 5, "S-40")
                except StoreSwitching:
                    pass
                except Exception as exc:  # anything else is a real failure
                    errors.append(exc)

        t = threading.Thread(target=lots_of_requests)
        t.start()
        report = svc.switch_store()
        t.join()
        self.assertEqual(errors, [])
        self.assertEqual(svc.pid, pid)
        self.assertTrue(report["conserved"])
        self.assertTrue(svc.invariants()["unique_placement"])


if __name__ == "__main__":
    unittest.main(verbosity=2)
