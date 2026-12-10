import os
import sys
import unittest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from predicate_lock_validator.catalog import Catalog
from predicate_lock_validator.errors import BudgetExceeded, CatalogError
from predicate_lock_validator.ranges import Range
from predicate_lock_validator.store import VersionedKVStore


class TestCatalogGenerations(unittest.TestCase):
    def test_rebuild_bumps_generation_and_keeps_coordinates(self):
        catalog = Catalog()
        self.assertEqual(catalog.current_generation(), 0)
        view0 = catalog.current()
        view1 = catalog.rebuild_index("primary", key_count=12)
        self.assertEqual(view1.generation, 1)
        self.assertEqual(view1.index("primary").key_count, 12)
        # Old immutable view still readable through its pin.
        pinned = catalog.pin(0)
        self.assertEqual(pinned.generation, 0)
        self.assertIs(view0.partitions[0].rng, view0.partitions[0].rng)
        catalog.unpin(0)
        self.assertIsNotNone(catalog.view(0))

    def test_split_and_merge_preserve_union(self):
        catalog = Catalog()
        view, left_pid, right_pid = catalog.split_partition("p0", 50)
        self.assertEqual((left_pid, right_pid), ("p0.L", "p0.R"))
        left = next(p for p in view.partitions if p.pid == left_pid)
        right = next(p for p in view.partitions if p.pid == right_pid)
        self.assertTrue(left.rng.contains(0))
        self.assertTrue(left.rng.contains(49))
        self.assertFalse(left.rng.contains(50))
        self.assertTrue(right.rng.contains(50))
        self.assertTrue(right.rng.contains(10_000))
        # A predicate over the original domain overlaps both children.
        predicate = Range.half_open(0, 100)
        self.assertEqual(len(view.covering_ranges(predicate)), 2)

        merged = catalog.merge_partitions(left_pid, right_pid, new_pid="p0")
        root = merged.partition_for(123_456)
        self.assertEqual(root.pid, "p0")
        self.assertTrue(root.rng.contains(123_456))

    def test_split_outside_partition_rejected(self):
        catalog = Catalog()
        with self.assertRaises(CatalogError):
            catalog.split_partition("missing", 1)

    def test_range_history_hard_cap(self):
        catalog = Catalog(max_range_records=5)
        for _ in range(10):
            catalog.rebuild_index()
        self.assertEqual(len(catalog.changes()), 5)
        self.assertEqual(catalog.memory_stats()["range_records"], 5)

    def test_old_generation_eviction_respects_pins(self):
        catalog = Catalog(max_generations=3, max_range_records=100)
        pinned0 = catalog.pin(0)
        for _ in range(10):
            catalog.rebuild_index()
        # Gen 0 is pinned so it must survive despite the generation cap.
        self.assertIsNotNone(catalog.view(0))
        self.assertEqual(catalog.pin_count(0), 1)
        catalog.unpin(pinned0.generation)
        # Unpinning triggers pruning down to the newest 3 generations.
        self.assertIsNone(catalog.view(0))
        self.assertEqual(catalog.current_generation(), 10)
        self.assertEqual(len(catalog.retained_generations()), 3)

    def test_listener_notified_on_switch(self):
        events = []
        catalog = Catalog()
        catalog.add_listener(events.append)
        catalog.rebuild_index()
        catalog.split_partition("p0", 1)
        self.assertEqual(events, [1, 2])


class TestVersionedStore(unittest.TestCase):
    def test_latest_writes_and_tombstones(self):
        store = VersionedKVStore()
        seq = store.begin_commit()
        store.publish(seq, {"a": 1}, set())
        seq = store.begin_commit()
        store.publish(seq, {"a": 2, "b": 3}, set())
        self.assertEqual(store.get("a"), 2)
        self.assertEqual(store.get("b"), 3)
        seq = store.begin_commit()
        store.publish(seq, {}, {"a"})
        self.assertIsNone(store.get("a"))
        self.assertEqual(store.get("b"), 3)

    def test_old_snapshot_sees_consistent_past(self):
        store = VersionedKVStore()
        store.seed({i: i for i in range(20)})
        old_snap = store.take_snapshot()
        # Advance data after the snapshot.
        seq = store.begin_commit()
        store.publish(seq, {i: i * 10 for i in range(20)}, set())
        # Old snapshot still sees original values.
        self.assertEqual(store.get(5, old_snap), 5)
        rows = store.scan_range(Range.half_open(0, 10), old_snap)
        self.assertEqual([v for _, v in rows], list(range(10)))
        # Latest sees new values.
        self.assertEqual(store.get(5), 50)
        store.release_snapshot(old_snap)

    def test_snapshot_cap(self):
        store = VersionedKVStore(max_snapshots=2)
        store.take_snapshot()
        store.take_snapshot()
        with self.assertRaises(BudgetExceeded):
            store.take_snapshot()

    def test_gc_bounds_versions_with_pinned_snapshot(self):
        store = VersionedKVStore(max_versions=10_000)
        old = store.take_snapshot()
        for round_no in range(50):
            seq = store.begin_commit()
            store.publish(seq, {"k": round_no}, set())
        # The pinned snapshot horizon keeps one visible version plus newer ones.
        self.assertLessEqual(store.version_count(), 51)
        store.release_snapshot(old)
        seq = store.begin_commit()
        store.publish(seq, {"k": 999}, set())
        # After release GC collapses to the latest version per key.
        self.assertEqual(store.version_count(), 1)

    def test_scan_range_sorted_and_filtered(self):
        store = VersionedKVStore()
        store.seed({3: "c", 1: "a", 2: "b", 10: "j"})
        rows = store.scan_range(Range.closed(1, 3))
        self.assertEqual([key for key, _ in rows], [1, 2, 3])


if __name__ == "__main__":
    unittest.main()
