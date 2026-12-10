import os
import sys
import threading
import time
import unittest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from predicate_lock_validator.errors import (
    BudgetExceeded,
    DeadlockVictim,
    LockWaitTimeout,
)
from predicate_lock_validator.lock_manager import LockMode, SpanLockManager
from predicate_lock_validator.ranges import Range


class TestSpanConflictRules(unittest.TestCase):
    def setUp(self):
        self.lm = SpanLockManager()

    def test_s_shared_compatible(self):
        r1 = self.lm.try_acquire("t1", Range.half_open(0, 100), LockMode.SHARED, 0)
        r2 = self.lm.try_acquire("t2", Range.closed(10, 20), LockMode.SHARED, 1)
        self.assertIsNotNone(r1)
        self.assertIsNotNone(r2)

    def test_x_conflicts_with_overlapping_s(self):
        self.lm.try_acquire("t1", Range.half_open(0, 100), LockMode.SHARED, 0)
        queued = self.lm.try_acquire("t2", Range.point(50), LockMode.EXCLUSIVE, 1)
        self.assertIsNone(queued)
        self.assertEqual(self.lm.stats().waiters, 1)

    def test_disjoint_ranges_do_not_conflict_across_generations(self):
        self.lm.try_acquire("t1", Range.closed(0, 10), LockMode.EXCLUSIVE, 0)
        # Different catalog generation AND disjoint canonical span -> grant.
        rec = self.lm.try_acquire("t2", Range.closed(100, 110),
                                  LockMode.EXCLUSIVE, 7)
        self.assertIsNotNone(rec)
        self.assertEqual(rec.generation, 7)

    def test_phantom_insert_inside_predicate_conflicts(self):
        # Range read predicate [0, 10) under gen 0 ...
        self.lm.try_acquire("reader", Range.half_open(0, 10),
                            LockMode.SHARED, 0)
        # ... an insert of a key that did not exist at read time takes an X
        # point lock inside the range and must queue (phantom protection).
        self.assertIsNone(
            self.lm.try_acquire("inserter", Range.point(7),
                                LockMode.EXCLUSIVE, 2)
        )

    def test_boundary_keys_respected(self):
        self.lm.try_acquire("t1", Range.half_open(0, 10),
                            LockMode.SHARED, 0)
        # key 10 is outside [0,10): no conflict.
        self.assertIsNotNone(
            self.lm.try_acquire("t2", Range.point(10),
                                LockMode.EXCLUSIVE, 1)
        )

    def test_release_wakes_waiter(self):
        holder = self.lm.try_acquire("t1", Range.point(42),
                                     LockMode.EXCLUSIVE, 0)
        self.assertIsNotNone(holder)
        result = {}

        def wait():
            try:
                rec = self.lm.acquire("t2", Range.point(42),
                                      LockMode.EXCLUSIVE, 1, timeout=2.0)
                result["rec"] = rec
            except Exception as exc:  # noqa: BLE001
                result["err"] = exc

        thread = threading.Thread(target=wait)
        thread.start()
        time.sleep(0.05)
        self.lm.release_all("t1")
        thread.join(2.0)
        self.assertFalse(thread.is_alive())
        self.assertNotIn("err", result)
        self.assertIsNotNone(result.get("rec"))

    def test_blocking_timeout(self):
        self.lm.try_acquire("t1", Range.point(1), LockMode.EXCLUSIVE, 0)
        with self.assertRaises(LockWaitTimeout):
            self.lm.acquire("t2", Range.point(1), LockMode.EXCLUSIVE, 1,
                            timeout=0.05)
        # Timed-out request is removed from the queue.
        self.assertEqual(self.lm.stats().waiters, 0)

    def test_cancel_wait(self):
        self.lm.try_acquire("t1", Range.point(1), LockMode.EXCLUSIVE, 0)
        self.assertIsNone(
            self.lm.try_acquire("t2", Range.point(1), LockMode.EXCLUSIVE, 1)
        )
        self.assertEqual(self.lm.cancel_wait("t2"), 1)
        self.assertEqual(self.lm.stats().waiters, 0)

    def test_reentrant_same_span(self):
        rec1 = self.lm.try_acquire("t1", Range.point(1), LockMode.EXCLUSIVE, 0)
        rec2 = self.lm.try_acquire("t1", Range.point(1), LockMode.EXCLUSIVE, 0)
        self.assertIs(rec1, rec2)
        self.assertEqual(self.lm.stats().granted, 1)


class TestDeadlockDetection(unittest.TestCase):
    def test_cycle_victim_resolves_and_other_grants(self):
        lm = SpanLockManager()
        lm.try_acquire("t1", Range.point("A"), LockMode.EXCLUSIVE, 0)
        lm.try_acquire("t2", Range.point("B"), LockMode.EXCLUSIVE, 0)
        # t1 waits for B held by t2.
        self.assertIsNone(lm.try_acquire("t1", Range.point("B"),
                                         LockMode.EXCLUSIVE, 0))
        # t2 waits for A held by t1 -> cycle; youngest registrant is t2.
        with self.assertRaises(DeadlockVictim) as ctx:
            lm.try_acquire("t2", Range.point("A"), LockMode.EXCLUSIVE, 0)
        self.assertEqual(ctx.exception.txn, "t2")
        self.assertEqual(lm.deadlock_cycles, 1)
        # Victim rollback releases B and its queued request; t1's wait grants.
        lm.release_all("t2")
        deadline = time.monotonic() + 2.0
        rec = None
        while time.monotonic() < deadline:
            rec = lm.try_acquire("t1", Range.point("B"),
                                 LockMode.EXCLUSIVE, 0)
            if rec is not None:
                break
            time.sleep(0.005)
        self.assertIsNotNone(rec)
        lm.release_all("t1")
        self.assertTrue(lm.is_quiescent())

    def test_blocking_threads_deadlock_and_resolve(self):
        lm = SpanLockManager()
        outcomes = []
        barrier = threading.Barrier(2)

        def worker(role):
            try:
                if role == 0:
                    lm.acquire("w0", Range.point("A"), LockMode.EXCLUSIVE, 0, 5)
                    barrier.wait(timeout=5)
                    lm.acquire("w0", Range.point("B"), LockMode.EXCLUSIVE, 0, 5)
                else:
                    lm.acquire("w1", Range.point("B"), LockMode.EXCLUSIVE, 0, 5)
                    barrier.wait(timeout=5)
                    lm.acquire("w1", Range.point("A"), LockMode.EXCLUSIVE, 0, 5)
                outcomes.append(("ok", role))
            except DeadlockVictim as exc:
                outcomes.append(("victim", role, exc.txn))
                lm.release_all(f"w{role}")
            except Exception as exc:  # noqa: BLE001
                outcomes.append(("err", role, repr(exc)))

        threads = [threading.Thread(target=worker, args=(r,)) for r in (0, 1)]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join(10)
        self.assertFalse(any(t.is_alive() for t in threads))
        kinds = [o[0] for o in outcomes]
        self.assertIn("victim", kinds)
        lm.release_all("w0")
        lm.release_all("w1")
        self.assertTrue(lm.is_quiescent())


class TestBudgetsAndStats(unittest.TestCase):
    def test_predicate_lock_cap(self):
        lm = SpanLockManager(max_lock_records=2)
        lm.try_acquire("t1", Range.point(1), LockMode.EXCLUSIVE, 0)
        lm.try_acquire("t1", Range.point(2), LockMode.EXCLUSIVE, 0)
        with self.assertRaises(BudgetExceeded):
            lm.try_acquire("t1", Range.point(3), LockMode.EXCLUSIVE, 0)

    def test_waiter_cap(self):
        lm = SpanLockManager(max_waiters=1)
        lm.try_acquire("h", Range.point(1), LockMode.EXCLUSIVE, 0)
        self.assertIsNone(lm.try_acquire("w1", Range.point(1),
                                        LockMode.EXCLUSIVE, 0))
        with self.assertRaises(BudgetExceeded):
            lm.try_acquire("w2", Range.point(1), LockMode.EXCLUSIVE, 0)

    def test_graph_edge_cap(self):
        lm = SpanLockManager(max_graph_edges=2)
        for i in range(3):
            rec = lm.try_acquire(f"h{i}", Range.point(1),
                                 LockMode.SHARED, 0)
            self.assertIsNotNone(rec)
        with self.assertRaises(BudgetExceeded):
            lm.try_acquire("w", Range.point(1), LockMode.EXCLUSIVE, 0)

    def test_peak_stats(self):
        lm = SpanLockManager()
        lm.try_acquire("t1", Range.point(1), LockMode.EXCLUSIVE, 0)
        self.assertIsNone(lm.try_acquire("t2", Range.point(1),
                                         LockMode.EXCLUSIVE, 0))
        stats = lm.stats()
        self.assertGreaterEqual(stats.granted_peak, 1)
        self.assertGreaterEqual(stats.waiters_peak, 1)
        self.assertGreaterEqual(stats.graph_edges_peak, 1)

    def test_generation_switch_notifies(self):
        lm = SpanLockManager()
        before = lm.stats().generation_events
        lm.on_generation(1)
        lm.on_generation(2)
        self.assertEqual(lm.stats().generation_events, before + 2)


if __name__ == "__main__":
    unittest.main()
