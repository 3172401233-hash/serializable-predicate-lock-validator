import os
import sys
import unittest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from predicate_lock_validator.acceptance import (
    scenario_new_range_coverage,
    scenario_stale_generation,
    scenario_write_skew_retry,
)
from predicate_lock_validator import LockMode, PredicateLockEngine, Range
from predicate_lock_validator.validator import validate_committed_history


class TestIncidentScenarios(unittest.TestCase):
    def test_new_range_coverage_scenario(self):
        result = scenario_new_range_coverage()
        self.assertTrue(result["passed"], result["detail"])
        metrics = result["metrics"]
        self.assertEqual(metrics["lock_generation"], 0)
        self.assertEqual(metrics["current_generation"], 2)
        self.assertTrue(metrics["cross_generation_conflict"])
        self.assertTrue(metrics["waiter_woke"])
        self.assertEqual(metrics["oracle_cycles"], 0)

    def test_stale_generation_scenario(self):
        result = scenario_stale_generation()
        self.assertTrue(result["passed"], result["detail"])
        metrics = result["metrics"]
        self.assertTrue(metrics["disjoint_granted_immediately"])
        self.assertTrue(metrics["waiter_acquired"])
        self.assertIsNone(metrics["waiter_error"])
        self.assertGreaterEqual(metrics["generation_events"], 4)

    def test_write_skew_retry_scenario(self):
        result = scenario_write_skew_retry(bookers_per_room=4, rooms=6,
                                           capacity=2, seed=11)
        self.assertTrue(result["passed"], result["detail"])
        metrics = result["metrics"]
        self.assertEqual(metrics["oracle_cycles"], 0)
        self.assertEqual(metrics["logical_failed"], 0)
        # Every room ends at exactly its capacity (1 seed + 1 booking).
        self.assertTrue(all(count == 2
                            for count in metrics["room_counts"].values()))
        self.assertEqual(metrics["booked"] + metrics["rejected"], 24)

    def test_old_lock_covers_keys_added_after_rebuild_directly(self):
        """Direct regression for the 'missed new key range' bug class."""
        engine = PredicateLockEngine(retry_backoff=0.0)
        engine.seed({k: k for k in range(0, 5)})
        reader = engine.begin()
        reader.read_range(Range.closed(0, 9))  # lock [0,9] under gen 0
        engine.rebuild_index()
        engine.rebuild_index()
        writer = engine.begin()
        # Key 9 did not exist? seed has 0..4; key 9 is new and inside range.
        queued = engine.manager.try_acquire(
            writer.attempt_id, Range.point(9),
            LockMode.EXCLUSIVE,
            writer.generation,
        )
        self.assertIsNone(queued, "old range lock must cover a newly added key")
        reader.abort()
        engine.manager.release_all(writer.attempt_id)
        writer.abort()
        engine.health_check()

    def test_cross_generation_overlap_still_conflicts(self):
        """Generations tag locks but never weaken spatial conflict checks."""
        engine = PredicateLockEngine(retry_backoff=0.0)
        old = engine.begin()
        old.read_range(Range.closed(0, 100))
        engine.rebuild_index()
        new = engine.begin()
        self.assertIsNone(engine.manager.try_acquire(
            new.attempt_id, Range.point(50), LockMode.EXCLUSIVE,
            new.generation))
        # Disjoint cross-gen request is fine.
        other = engine.begin()
        self.assertIsNotNone(engine.manager.try_acquire(
            other.attempt_id, Range.closed(500, 600), LockMode.EXCLUSIVE,
            other.generation))
        old.commit()
        new.abort()
        other.abort()
        engine.health_check()


if __name__ == "__main__":
    unittest.main()
