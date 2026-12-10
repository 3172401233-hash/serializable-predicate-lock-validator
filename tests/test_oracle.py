import os
import sys
import unittest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from predicate_lock_validator.lock_manager import LockMode
from predicate_lock_validator.ranges import Range
from predicate_lock_validator.txn import CommittedAttempt, LockStamp, HistoryRecorder
from predicate_lock_validator.validator import (
    build_conflict_graph,
    find_cycles,
    validate_committed_history,
)


def stamp(span, mode, seq):
    return LockStamp(span=span, mode=mode, grant_seq=seq, generation=0)


def attempt(aid, stamps):
    return CommittedAttempt(aid, aid, 0, 1, tuple(stamps))


class TestOracle(unittest.TestCase):
    def test_acyclic_serializable_history(self):
        # T1 reads [0,100) S at seq 1; T2 writes key 50 X at seq 2 (after).
        committed = [
            attempt("T1", [stamp(Range.half_open(0, 100), LockMode.SHARED, 1)]),
            attempt("T2", [stamp(Range.point(50), LockMode.EXCLUSIVE, 2)]),
        ]
        recorder = HistoryRecorder()
        recorder.committed.extend(committed)
        report = validate_committed_history(recorder)
        self.assertTrue(report.serializable, report.cycles)
        self.assertEqual(report.conflict_pairs, 1)
        adjacency, _, _ = build_conflict_graph(committed)
        self.assertEqual(adjacency["T1"], {"T2"})
        self.assertEqual(adjacency["T2"], set())

    def test_cycle_detected(self):
        # Two txns with overlapping X locks ordered opposite ways produce a
        # precedence cycle (the shape the deadlock detector prevents in a
        # real run, but the oracle must still flag it).
        committed = [
            attempt("T1", [
                stamp(Range.point("A"), LockMode.EXCLUSIVE, 1),
                stamp(Range.point("B"), LockMode.EXCLUSIVE, 4),
            ]),
            attempt("T2", [
                stamp(Range.point("B"), LockMode.EXCLUSIVE, 2),
                stamp(Range.point("A"), LockMode.EXCLUSIVE, 3),
            ]),
        ]
        recorder = HistoryRecorder()
        recorder.committed.extend(committed)
        report = validate_committed_history(recorder)
        self.assertFalse(report.serializable)
        self.assertTrue(report.cycles)

    def test_s_s_overlap_is_not_conflict(self):
        committed = [
            attempt("T1", [stamp(Range.closed(0, 10), LockMode.SHARED, 1)]),
            attempt("T2", [stamp(Range.closed(5, 15), LockMode.SHARED, 2)]),
        ]
        adjacency, edges, pairs = build_conflict_graph(committed)
        self.assertEqual(pairs, 0)
        self.assertEqual(edges, 0)
        self.assertEqual(find_cycles(adjacency), [])

    def test_disjoint_spans_no_edge(self):
        committed = [
            attempt("T1", [stamp(Range.closed(0, 10), LockMode.EXCLUSIVE, 1)]),
            attempt("T2", [stamp(Range.closed(100, 110), LockMode.EXCLUSIVE, 2)]),
        ]
        _, _, pairs = build_conflict_graph(committed)
        self.assertEqual(pairs, 0)

    def test_find_cycles_helper(self):
        graph = {"a": {"b"}, "b": {"c"}, "c": {"a"}, "d": set()}
        cycles = find_cycles(graph)
        self.assertEqual(len(cycles), 1)
        self.assertEqual(set(cycles[0][:-1]), {"a", "b", "c"})


if __name__ == "__main__":
    unittest.main()
