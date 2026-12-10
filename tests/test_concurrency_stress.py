import os
import random
import sys
import threading
import time
import unittest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from predicate_lock_validator import PredicateLockEngine, Range
from predicate_lock_validator.acceptance import run_chaos_suite
from predicate_lock_validator.validator import (
    validate_committed_history,
    validate_memory_bounds,
)


class TestDeadlockRetryStress(unittest.TestCase):
    """Barrier-rendezvoused opposite-order locks guarantee a cycle each run."""

    def test_repeated_cycles_all_transactions_commit(self):
        total_cycles = 0
        for iteration in range(8):
            engine = PredicateLockEngine(retry_backoff=0.001,
                                         acquire_timeout=5.0)
            engine.seed({"A": 1, "B": 2})
            barrier = threading.Barrier(2)
            errors = []

            def worker(role):
                try:
                    def business(txn):
                        if role == 0:
                            txn.put("A", iteration)
                            if txn.attempt_no == 0:
                                barrier.wait(timeout=5)
                            txn.put("B", iteration)
                        else:
                            txn.put("B", iteration)
                            if txn.attempt_no == 0:
                                barrier.wait(timeout=5)
                            txn.put("A", iteration)
                        return role

                    engine.run(business, max_retries=8)
                except Exception as exc:  # noqa: BLE001
                    errors.append(repr(exc))

            threads = [threading.Thread(target=worker, args=(r,))
                       for r in (0, 1)]
            for thread in threads:
                thread.start()
            for thread in threads:
                thread.join(15)
            self.assertFalse(any(t.is_alive() for t in threads),
                             f"iteration {iteration} thread stuck")
            self.assertEqual(errors, [], f"iteration {iteration}: {errors}")
            total_cycles += engine.manager.deadlock_cycles
            report = validate_committed_history(engine.recorder)
            self.assertTrue(report.serializable, report.cycles)
            engine.health_check()
            validate_memory_bounds(engine)

        self.assertGreaterEqual(total_cycles, 8,
                                "barrier rendezvous must produce cycles")


class TestHighContentionStress(unittest.TestCase):
    def test_many_threads_small_keyspace_with_maintenance(self):
        engine = PredicateLockEngine(retry_backoff=0.001,
                                     acquire_timeout=10.0,
                                     max_retries=10)
        partitions = 4
        width = 8
        key_count = partitions * width
        engine.seed({key: key for key in range(key_count)})
        rng = random.Random(20261210)
        errors = []
        stop = threading.Event()

        def business(worker_id):
            worker_rng = random.Random(9000 + worker_id)
            try:
                for _ in range(120):
                    part = worker_rng.randrange(partitions)
                    lo = part * width
                    hi = lo + width

                    def fn(txn, lo=lo, hi=hi, worker_rng=worker_rng):
                        txn.read_range(Range.half_open(lo, hi))
                        key = lo + worker_rng.randrange(width)
                        txn.put(key, worker_rng.randrange(1 << 20))

                    engine.run(fn, max_retries=10)
            except Exception as exc:  # noqa: BLE001
                errors.append(f"worker-{worker_id}: {exc!r}")

        def maintenance():
            step = 0
            try:
                while not stop.is_set():
                    if step % 3 == 0:
                        engine.rebuild_index()
                    elif step % 3 == 1:
                        _, left, right = engine.split_partition("p0", key_count // 2)
                        engine.merge_partitions(left, right, new_pid="p0")
                    else:
                        engine.snapshot_query(Range.half_open(0, key_count))
                    step += 1
                    time.sleep(0.002)
            except Exception as exc:  # noqa: BLE001
                errors.append(f"maintenance: {exc!r}")

        workers = [threading.Thread(target=business, args=(wid,),
                                    name=f"stress-{wid}")
                   for wid in range(12)]
        maint = threading.Thread(target=maintenance, daemon=True)
        for thread in workers:
            thread.start()
        maint.start()
        for thread in workers:
            thread.join(60)
        stop.set()
        maint.join(5)

        self.assertFalse(any(t.is_alive() for t in workers), "worker stuck")
        self.assertEqual(errors, [], errors[:5])
        report = validate_committed_history(engine.recorder)
        self.assertTrue(report.serializable, report.cycles[:2])
        metrics = engine.metrics.snapshot()
        self.assertEqual(metrics["logical_failed"], 0)
        self.assertLess(metrics["false_abort_rate"], 0.005)
        engine.health_check()
        validate_memory_bounds(engine)
        # Note: CPU-bound micro-transactions may serialize under the GIL;
        # forced contention/queueing is covered by the barrier tests below.

    def test_hot_key_fanout_queueing(self):
        engine = PredicateLockEngine(retry_backoff=0.0,
                                     acquire_timeout=10.0)
        engine.seed({0: 0})
        n_threads = 8
        # A leader holds the hot-key X lock; every waiter must queue on it.
        leader = engine.begin()
        leader.put(0, "leader")
        errors = []
        committed = []
        committed_lock = threading.Lock()

        def worker(worker_id):
            try:
                def business(txn):
                    txn.put(0, worker_id)
                    return worker_id

                result = engine.run(business, max_retries=4)
                with committed_lock:
                    committed.append(result)
            except Exception as exc:  # noqa: BLE001
                errors.append(repr(exc))

        threads = [threading.Thread(target=worker, args=(wid,))
                   for wid in range(n_threads)]
        for thread in threads:
            thread.start()
        deadline = time.monotonic() + 10.0
        while time.monotonic() < deadline:
            if engine.manager.stats().waiters == n_threads:
                break
            time.sleep(0.005)
        self.assertEqual(engine.manager.stats().waiters, n_threads)
        self.assertGreaterEqual(engine.manager.conflict_events, n_threads)
        # Release the leader; the FIFO queue must drain one grant per commit.
        leader.commit()
        for thread in threads:
            thread.join(30)
        self.assertFalse(any(t.is_alive() for t in threads), "waiter stuck")
        self.assertEqual(errors, [])
        self.assertEqual(sorted(committed), list(range(n_threads)))
        # All writes serialized on the same hot key; a waiter wins last.
        self.assertIn(engine.store.get(0), range(n_threads))
        report = validate_committed_history(engine.recorder)
        self.assertTrue(report.serializable, report.cycles)
        engine.health_check()
        validate_memory_bounds(engine)

    def test_chaos_suite_small(self):
        suite = run_chaos_suite(case_count=3)
        self.assertTrue(suite["ok"], suite["failed_cases"][:1])
        self.assertEqual(suite["total_oracle_cycles"], 0)
        self.assertEqual(suite["total_logical_failed"], 0)
        peaks = suite["max_memory_peak"]
        self.assertLessEqual(peaks["predicate_locks"], 20_000)
        self.assertLessEqual(peaks["waiters"], 4_000)
        self.assertLessEqual(peaks["wait_graph_edges"], 200_000)
        self.assertLessEqual(peaks["range_records"], 4_096)


if __name__ == "__main__":
    unittest.main()
