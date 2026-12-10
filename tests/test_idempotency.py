"""Idempotency-key behaviour for relocation requests."""
import unittest

from app.model import build_pool
from app.service import RelocationService


class IdempotencyTests(unittest.TestCase):
    def setUp(self):
        self.svc = RelocationService(build_pool())

    def test_same_key_same_params_returns_original_order_and_no_double_move(self):
        r1 = self.svc.submit(4, 5, "D0", idem_key="K-1")
        rid = r1["accepted"][0]
        pool_after_first = self.svc.pool_snapshot()
        r2 = self.svc.submit(4, 5, "D0", idem_key="K-1")
        self.assertTrue(r2["idem_replayed"])
        self.assertEqual(r2["accepted"], [rid])
        # No second move: the pool is byte-identical and history gained nothing.
        self.assertEqual(self.svc.pool_snapshot(), pool_after_first)
        moves = [h for h in self.svc.history if h["moved"]]
        self.assertEqual(len([m for m in moves if m["shard"] == "D0"]), 1)

    def test_same_key_different_params_conflicts(self):
        self.svc.submit(4, 5, "D0", idem_key="K-2")
        from app.errors import IdempotencyConflict
        with self.assertRaises(IdempotencyConflict):
            self.svc.submit(4, 6, "D0", idem_key="K-2")
        with self.assertRaises(IdempotencyConflict):
            self.svc.submit(4, 5, "S-40", idem_key="K-2")

    def test_distinct_keys_move_independently(self):
        r1 = self.svc.submit(4, 5, "D0", idem_key="A")
        r2 = self.svc.submit(5, 4, "D0", idem_key="B")
        self.assertNotEqual(r1["accepted"][0], r2["accepted"][0])
        self.assertEqual(self.svc.pool.placement_map()["D0"], 4)

    def test_replay_survives_cutover(self):
        legacy_pool = build_pool()
        svc = RelocationService(legacy_pool)
        r1 = svc.submit(4, 5, "D0", idem_key="KEEP")
        rid = r1["accepted"][0]
        # Simulate a cutover between two in-process stores.
        from app.store.client import LocalStoreClient
        from app.store.service import StoreService
        new_store = StoreService(name="new")
        new_store.replace_state(legacy_pool.export_state())
        svc._standby = LocalStoreClient(new_store, name="new")
        svc.switch_store()
        replay = svc.submit(4, 5, "D0", idem_key="KEEP")
        self.assertTrue(replay["idem_replayed"])
        self.assertEqual(replay["accepted"], [rid])


if __name__ == "__main__":
    unittest.main(verbosity=2)
