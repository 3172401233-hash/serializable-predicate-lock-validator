"""Serializability oracle and invariant/memory-bound validation.

The oracle reconstructs the conflict-precedence graph of *committed*
attempts from their recorded predicate/key stamps.  Two stamps conflict
when their canonical spans overlap and at least one is X; the edge
direction follows the global grant sequence (the order in which the
conflicting lock was effectively acquired).  A directed cycle means the
committed history is not conflict-serializable -- the validator treats any
cycle as a hard failure.

Memory validation checks the four mandated structures against their real
configured caps: granted predicate locks, wait-queue entries / wait-for
graph edges, active retry transactions / retry records and catalog
generations / historical range records.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional, Set, Tuple

from .lock_manager import LockMode
from .txn import CommittedAttempt, HistoryRecorder


class InvariantViolation(AssertionError):
    """Raised when a engine invariant or memory cap is violated."""


@dataclass
class OracleReport:
    nodes: int = 0
    edges: int = 0
    cycles: List[List[str]] = field(default_factory=list)
    conflict_pairs: int = 0

    @property
    def serializable(self) -> bool:
        return not self.cycles

    def to_dict(self) -> Dict[str, Any]:
        return {
            "nodes": self.nodes,
            "edges": self.edges,
            "conflict_pairs": self.conflict_pairs,
            "cycles": self.cycles,
            "serializable": self.serializable,
        }


def find_cycles(adjacency: Dict[str, Set[str]], limit: int = 5) -> List[List[str]]:
    """Return up to ``limit`` directed cycles (each as ordered node list)."""
    color: Dict[str, int] = {}
    stack: List[str] = []
    cycles: List[List[str]] = []

    def visit(node: str) -> None:
        color[node] = 1
        stack.append(node)
        for nxt in sorted(adjacency.get(node, ())):
            if len(cycles) >= limit:
                return
            state = color.get(nxt, 0)
            if state == 1:
                start = stack.index(nxt)
                cycles.append(stack[start:] + [nxt])
            elif state == 0:
                visit(nxt)
                if len(cycles) >= limit:
                    return
        stack.pop()
        color[node] = 2

    for node in sorted(adjacency):
        if color.get(node, 0) == 0:
            visit(node)
            if len(cycles) >= limit:
                break
    return cycles


def build_conflict_graph(
    committed: List[CommittedAttempt],
) -> Tuple[Dict[str, Set[str]], int, int]:
    """Build the precedence graph from lock stamps.

    Returns ``(adjacency, edge_count, conflict_pair_count)``.
    """
    adjacency: Dict[str, Set[str]] = {attempt.attempt_id: set() for attempt in committed}
    stamps: List[Tuple[str, Any]] = [
        (attempt.attempt_id, stamp)
        for attempt in committed
        for stamp in attempt.stamps
    ]
    conflict_pairs = 0
    for i in range(len(stamps)):
        id_a, stamp_a = stamps[i]
        for j in range(i + 1, len(stamps)):
            id_b, stamp_b = stamps[j]
            if id_a == id_b:
                continue
            if not stamp_a.span.overlaps(stamp_b.span):
                continue
            if stamp_a.mode is LockMode.SHARED and stamp_b.mode is LockMode.SHARED:
                continue
            conflict_pairs += 1
            if stamp_a.grant_seq <= stamp_b.grant_seq:
                adjacency[id_a].add(id_b)
            else:
                adjacency[id_b].add(id_a)
    edge_count = sum(len(neighbors) for neighbors in adjacency.values())
    return adjacency, edge_count, conflict_pairs


def validate_committed_history(recorder: HistoryRecorder) -> OracleReport:
    """Run the serializability oracle over all committed attempts."""
    committed = list(recorder.committed)
    adjacency, edge_count, pairs = build_conflict_graph(committed)
    cycles = find_cycles(adjacency)
    return OracleReport(
        nodes=len(committed),
        edges=edge_count,
        cycles=cycles,
        conflict_pairs=pairs,
    )


def validate_memory_bounds(engine: Any) -> Dict[str, Any]:
    """Assert every capped structure is within its configured ceiling.

    Returns the measured usage dict; raises ``InvariantViolation`` on any
    breach.  The caps are hard-enforced at insertion time as well; this
    check is the validator-side cross-check used by tests and the gate.
    """
    snap = engine.memory_snapshot()
    caps = snap["caps"]
    checks: List[Tuple[str, int, int]] = [
        ("predicate_locks_peak", snap.get("predicate_locks_peak", snap["predicate_locks_granted"]), caps["predicate_locks"]),
        ("waiters_peak", snap.get("waiters_peak", snap["waiters"]), caps["waiters"]),
        ("wait_graph_edges_peak", snap["wait_graph_edges_peak"], caps["wait_graph_edges"]),
        ("active_txns_peak", snap["registry"].get("active_peak", snap["registry"]["active_txns"]), caps["active_txns"]),
        ("retry_records", snap["registry"]["retry_records"], caps["retry_records"]),
        ("generations", snap["catalog"]["generations"], caps["generations"] + caps["active_txns"] + caps["snapshots"]),
        ("range_records", snap["catalog"]["range_records"], caps["range_records"]),
        ("versions", snap["store_versions"], caps["versions"]),
        ("snapshots", snap["pinned_snapshots"], caps["snapshots"]),
    ]
    breaches = [
        f"{name}: used {used} > cap {cap}"
        for name, used, cap in checks
        if used > cap
    ]
    if breaches:
        raise InvariantViolation("memory cap breach: " + "; ".join(breaches))
    return snap


def assert_serializable(recorder: HistoryRecorder) -> OracleReport:
    report = validate_committed_history(recorder)
    if not report.serializable:
        raise InvariantViolation(
            f"non-serializable committed history: {len(report.cycles)} cycle(s) "
            f"e.g. {report.cycles[0] if report.cycles else None}"
        )
    return report
