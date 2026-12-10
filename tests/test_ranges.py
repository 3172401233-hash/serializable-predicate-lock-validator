import os
import sys
import unittest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from predicate_lock_validator.ranges import Bound, Range


class TestRangeOverlap(unittest.TestCase):
    def test_closed_ranges_overlap(self):
        self.assertTrue(Range.closed(1, 10).overlaps(Range.closed(5, 20)))
        self.assertTrue(Range.closed(1, 5).overlaps(Range.closed(5, 10)))
        self.assertFalse(Range.closed(1, 4).overlaps(Range.closed(5, 10)))

    def test_half_open_boundary(self):
        # [0, 10) and point 10 do not share a key.
        self.assertFalse(Range.half_open(0, 10).overlaps(Range.point(10)))
        # [0, 10) and point 9 do.
        self.assertTrue(Range.half_open(0, 10).overlaps(Range.point(9)))
        # [0, 10) and [10, 20) are adjacent disjoint ranges.
        self.assertFalse(Range.half_open(0, 10).overlaps(Range.half_open(10, 20)))
        # [0, 10] and (10, 20) touch at 10 but the second excludes it.
        self.assertFalse(Range.closed(0, 10).overlaps(Range.greater_than(10)))
        # [0, 10] and [10, 20] share boundary key 10.
        self.assertTrue(Range.closed(0, 10).overlaps(Range.closed(10, 20)))

    def test_open_lower_boundary(self):
        self.assertFalse(Range.greater_than(5).overlaps(Range.point(5)))
        self.assertTrue(Range.greater_than(5).overlaps(Range.point(6)))
        self.assertTrue(Range.at_least(5).overlaps(Range.point(5)))
        self.assertFalse(Range.less_than(5).overlaps(Range.point(5)))
        self.assertTrue(Range.at_most(5).overlaps(Range.point(5)))

    def test_unbounded(self):
        whole = Range.unbounded()
        self.assertTrue(whole.overlaps(Range.point(12345)))
        self.assertTrue(Range.closed(-100, 100).overlaps(whole))
        # (9, +inf) and (-inf, 1) are disjoint with a gap.
        self.assertFalse(Range.greater_than(9).overlaps(Range.less_than(1)))
        # (1, +inf) and (-inf, 9) overlap on (1, 9).
        self.assertTrue(Range.greater_than(1).overlaps(Range.less_than(9)))

    def test_contains(self):
        rng = Range.half_open(0, 10)
        self.assertTrue(all(rng.contains(k) for k in range(10)))
        self.assertFalse(rng.contains(10))
        self.assertFalse(rng.contains(-1))
        closed = Range.closed("a", "m")
        self.assertTrue(closed.contains("c"))
        self.assertTrue(closed.contains("a"))
        self.assertTrue(closed.contains("m"))
        self.assertFalse(closed.contains("n"))

    def test_point_is_singleton(self):
        self.assertTrue(Range.point(7).is_point())
        self.assertFalse(Range.half_open(0, 10).is_point())
        self.assertTrue(Range.closed(7, 7).is_point())

    def test_repr_roundtripish(self):
        self.assertIn("Range", repr(Range.point(1)))
        self.assertIn("-inf", repr(Range.unbounded()))


if __name__ == "__main__":
    unittest.main()
