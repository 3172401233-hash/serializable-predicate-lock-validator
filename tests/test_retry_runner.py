import os
import sys
import unittest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from predicate_lock_validator import PredicateLockEngine, Range
from predicate_lock_validator.errors import (
    DeadlockVictim,
    LogicalTxnFailed,
    LockWaitTimeout,
)


class TestRetryRunner(unittest.TestCase):
    def test_successful_run_commits(self):
        engine = PredicateLockEngine(retry_backoff=0.0)
        engine.seed({1: "a"})
        seen = []

        def business(txn):
            value = txn.read_key(1)
            txn.put(2, "b")
            seen.append((txn.attempt_id, txn.generation, value))
            return "ok"

        self.assertEqual(engine.run(business), "ok")
        self.assertEqual(seen[0][2], "a")
        metrics = engine.metrics.snapshot()
        self.assertEqual(metrics["logical_submitted"], 1)
        self.assertEqual(metrics["logical_committed"], 1)
        self.assertEqual(metrics["logical_failed"], 0)
        engine.health_check()
        self.assertEqual(engine.catalog.memory_stats()["total_pins"], 0)

    def test_retry_uses_fresh_generation_and_empty_locks(self):
        engine = PredicateLockEngine(retry_backoff=0.01)
        attempts = []
        old_attempt_id = []

        def sleeping(delay):
            # Advance the catalog while the runner backs off between tries.
            engine.rebuild_index()

        engine.sleeper = sleeping

        def business(txn):
            attempts.append((txn.attempt_no, txn.generation,
                             len(txn.all_lock_records())))
            txn.put(1, "x")  # acquire a lock on this attempt
            if txn.attempt_no == 0:
                old_attempt_id.append(txn.attempt_id)
                raise DeadlockVictim(txn.attempt_id, ["x"])
            return "done"

        result = engine.run(business, max_retries=3)
        self.assertEqual(result, "done")
        self.assertEqual([a[0] for a in attempts], [0, 1])
        self.assertEqual([a[1] for a in attempts], [0, 1])
        # Each new attempt starts with an empty lock set before its ops.
        self.assertEqual(attempts[0][2], 0)
        self.assertEqual(attempts[1][2], 0)
        # The failed attempt's locks were fully released.
        self.assertEqual(engine.manager.held_spans(old_attempt_id[0]), ())
        self.assertEqual(engine.metrics.snapshot()["attempt_aborts"], 1)
        self.assertEqual(len(engine.registry.retry_records), 1)
        engine.health_check()

    def test_retry_exhaustion_raises_logical_failure(self):
        engine = PredicateLockEngine(retry_backoff=0.0, max_retries=2)
        calls = []

        def business(txn):
            calls.append(txn.attempt_no)
            raise LockWaitTimeout("always busy")

        with self.assertRaises(LogicalTxnFailed) as ctx:
            engine.run(business)
        self.assertEqual(calls, [0, 1, 2])
        metrics = engine.metrics.snapshot()
        self.assertEqual(metrics["logical_failed"], 1)
        self.assertEqual(metrics["false_abort_rate"], 1.0)
        engine.health_check()

    def test_business_exception_propagates_without_retry(self):
        engine = PredicateLockEngine(retry_backoff=0.0)
        calls = []

        def business(txn):
            calls.append(1)
            txn.read_range(Range.unbounded())
            raise ValueError("business rule violation")

        with self.assertRaises(ValueError):
            engine.run(business)
        self.assertEqual(len(calls), 1)
        engine.health_check()
        # The aborted attempt released its predicate lock.
        self.assertEqual(engine.manager.stats().granted, 0)

    def test_manual_attempt_pins_one_generation(self):
        engine = PredicateLockEngine()
        txn = engine.begin()
        gen = txn.generation
        engine.rebuild_index()
        engine.rebuild_index()
        # The open attempt still reports/pins its original generation and
        # all its locks are tagged with it.
        txn.read_range(Range.point(1))
        self.assertEqual(txn.generation, gen)
        self.assertTrue(all(rec.generation == gen
                            for rec in txn.all_lock_records()))
        self.assertEqual(engine.catalog.pin_count(gen), 1)
        txn.abort()
        self.assertEqual(engine.catalog.pin_count(gen), 0)
        engine.health_check()


if __name__ == "__main__":
    unittest.main()
