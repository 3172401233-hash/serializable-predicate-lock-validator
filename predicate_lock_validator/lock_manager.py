"""Generation-agnostic span predicate lock manager.

Locks are acquired on canonical ``Range`` spans (a point is a closed
singleton range) with mode S or X.  Two locks conflict exactly when their
spans overlap and at least one is X -- this single rule covers key locks,
range predicate locks and the phantom-protection interaction between a
range read and an insert/write of a key inside the range.

Conflict resolution is deliberately independent of catalog/index
generation: every lock record stores the generation its transaction
attempt pinned for diagnostics, but overlap is always computed in the
stable logical key coordinate.  There is no per-index-generation lock
table that could be abandoned at a rebuild switch and turn an old index
version into a permanent blocker.  A catalog generation change broadcasts
on the condition so blocked requests re-evaluate immediately.

Concurrency model mirrors the proven row-lock manager: one condition
guards all state, a global FIFO wait queue with a fairness rule (a new
request cannot barge past an earlier conflicting waiter), wait-for graph
cycle detection with a stable youngest-victim rule, and release-all for
transaction rollback.
"""

from __future__ import annotations

import threading
import time
from collections import defaultdict, deque
from dataclasses import dataclass, field
from enum import Enum
from typing import Callable, Dict, List, Optional, Set, Tuple

from .errors import BudgetExceeded, DeadlockVictim, LockWaitTimeout
from .ranges import Range


class LockMode(Enum):
    SHARED = "S"
    EXCLUSIVE = "X"

    def conflicts_with(self, other: "LockMode") -> bool:
        """S and S are compatible; every other pair conflicts."""
        return not (self is LockMode.SHARED and other is LockMode.SHARED)


@dataclass
class LockRecord:
    """A granted lock."""

    txn: str
    span: Range
    mode: LockMode
    generation: int
    grant_seq: int


@dataclass
class Waiter:
    """A queued lock request."""

    txn: str
    span: Range
    mode: LockMode
    generation: int
    record: Optional[LockRecord] = None


@dataclass
class ManagerStats:
    granted: int = 0
    granted_peak: int = 0
    waiters: int = 0
    waiters_peak: int = 0
    txns: int = 0
    graph_edges_peak: int = 0
    graph_edges_current: int = 0
    deadlock_cycles: int = 0
    generation_events: int = 0
    conflict_events: int = 0


class SpanLockManager:
    def __init__(
        self,
        clock: Callable[[], float] = time.monotonic,
        max_lock_records: int = 20_000,
        max_waiters: int = 4_000,
        max_graph_edges: int = 200_000,
    ) -> None:
        if max_lock_records < 1 or max_waiters < 1 or max_graph_edges < 1:
            raise ValueError("lock manager caps must be positive")
        self._clock = clock
        self._cond = threading.Condition(threading.RLock())
        self._granted: List[LockRecord] = []
        self._queue: deque[Waiter] = deque()
        self._txn_order: Dict[str, int] = {}
        self._order_seq = 0
        self._grant_seq = 0
        self._txn_error: Dict[str, BaseException] = {}
        self._max_lock_records = max_lock_records
        self._max_waiters = max_waiters
        self._max_graph_edges = max_graph_edges
        self._peak_graph_edges = 0
        self._peak_granted = 0
        self._peak_waiters = 0
        self.deadlock_cycles = 0
        self.generation_events = 0
        self.conflict_events = 0
        self._conflict_edges: Set[Tuple[str, str]] = set()

    # ------------------------------------------------------------------
    # public API
    # ------------------------------------------------------------------
    def try_acquire(
        self,
        txn: str,
        span: Range,
        mode: LockMode = LockMode.EXCLUSIVE,
        generation: int = 0,
    ) -> Optional[LockRecord]:
        """Non-blocking acquisition.

        Returns the granted ``LockRecord`` or ``None`` when the request was
        queued.  Raises ``DeadlockVictim`` if this transaction is selected
        as a cycle victim during deadlock detection.
        """
        with self._cond:
            self._register(txn)
            return self._request(txn, span, mode, generation)

    def acquire(
        self,
        txn: str,
        span: Range,
        mode: LockMode = LockMode.EXCLUSIVE,
        generation: int = 0,
        timeout: Optional[float] = None,
    ) -> LockRecord:
        """Acquire a lock, blocking until granted.

        Raises ``DeadlockVictim`` when chosen as a deadlock victim and
        ``LockWaitTimeout`` when ``timeout`` seconds elapse first.
        """
        with self._cond:
            self._register(txn)
            record = self._request(txn, span, mode, generation)
            if record is not None:
                return record
            waiter = self._queue[-1]
            deadline = None if timeout is None else self._clock() + timeout
            while True:
                error = self._txn_error.pop(txn, None)
                if error is not None:
                    raise error
                if waiter.record is not None:
                    return waiter.record
                if deadline is not None:
                    remaining = deadline - self._clock()
                    if remaining <= 0:
                        self._remove_waiter(waiter)
                        raise LockWaitTimeout(
                            f"txn {txn!r} timed out waiting for {mode.value} "
                            f"lock on {span}"
                        )
                    self._cond.wait(remaining)
                else:
                    self._cond.wait()

    def release(self, txn: str, span: Range) -> None:
        with self._cond:
            before = len(self._granted)
            self._granted = [
                rec for rec in self._granted if not (rec.txn == txn and rec.span == span)
            ]
            if len(self._granted) == before:
                raise ValueError(f"txn {txn!r} holds no lock on {span!r}")
            self._grant_pending()

    def release_all(self, txn: str) -> None:
        """Rollback support: drop every granted lock and queued request."""
        with self._cond:
            self._granted = [rec for rec in self._granted if rec.txn != txn]
            self._queue = deque(
                w for w in self._queue if w.txn != txn
            )
            self._txn_error.pop(txn, None)
            self._grant_pending()
            self._cond.notify_all()

    def cancel_wait(self, txn: str) -> int:
        with self._cond:
            before = len(self._queue)
            self._queue = deque(
                w for w in self._queue if w.txn != txn
            )
            removed = before - len(self._queue)
            self._txn_error.pop(txn, None)
            if removed:
                self._grant_pending()
            return removed

    def on_generation(self, generation: int) -> None:
        """Catalog switch hook: wake every blocked request to re-check."""
        with self._cond:
            self.generation_events += 1
            self._cond.notify_all()

    # ------------------------------------------------------------------
    # inspection / validation
    # ------------------------------------------------------------------
    def stats(self) -> ManagerStats:
        with self._cond:
            edges = self._wait_for_graph_locked()[1]
            self._peak_graph_edges = max(self._peak_graph_edges, edges)
            self._peak_granted = max(self._peak_granted, len(self._granted))
            self._peak_waiters = max(self._peak_waiters, len(self._queue))
            return ManagerStats(
                granted=len(self._granted),
                granted_peak=self._peak_granted,
                waiters=len(self._queue),
                waiters_peak=self._peak_waiters,
                txns=len(self._txn_order),
                graph_edges_peak=self._peak_graph_edges,
                graph_edges_current=edges,
                deadlock_cycles=self.deadlock_cycles,
                generation_events=self.generation_events,
                conflict_events=self.conflict_events,
            )

    def wait_graph(self) -> Dict[str, Set[str]]:
        with self._cond:
            graph, _ = self._wait_for_graph_locked()
            return {node: set(neighbors) for node, neighbors in graph.items()}

    def conflict_edges(self) -> Set[Tuple[str, str]]:
        """Runtime-conflict ordering edges observed by the manager."""
        with self._cond:
            return set(self._conflict_edges)

    def is_quiescent(self) -> bool:
        with self._cond:
            return not self._queue and not self._txn_error

    def held_spans(self, txn: str) -> Tuple[LockRecord, ...]:
        with self._cond:
            return tuple(rec for rec in self._granted if rec.txn == txn)

    # ------------------------------------------------------------------
    # internals (all called with self._cond held)
    # ------------------------------------------------------------------
    def _register(self, txn: str) -> None:
        if txn not in self._txn_order:
            self._txn_order[txn] = self._order_seq
            self._order_seq += 1

    def _request(
        self, txn: str, span: Range, mode: LockMode, generation: int
    ) -> Optional[LockRecord]:
        # Re-entrant / duplicate request by the same attempt.
        for rec in self._granted:
            if rec.txn == txn and rec.span == span:
                return rec

        blockers = self._conflicting_holders(txn, span, mode)
        earlier_conflict = self._earlier_conflicting_waiters(txn, span, mode)
        if blockers or earlier_conflict:
            self.conflict_events += 1
            for holder in blockers:
                self._conflict_edges.add((holder.txn, txn))
            for waiter in earlier_conflict:
                self._conflict_edges.add((waiter.txn, txn))
            if len(self._queue) >= self._max_waiters:
                raise BudgetExceeded("wait queue (pending lock requests)",
                                     len(self._queue), self._max_waiters)
            self._queue.append(Waiter(txn, span, mode, generation))
            self._peak_waiters = max(self._peak_waiters, len(self._queue))
            self._detect_deadlocks_locked()
            error = self._txn_error.pop(txn, None)
            if error is not None:
                raise error
            return None

        return self._grant(txn, span, mode, generation)

    def _grant(
        self, txn: str, span: Range, mode: LockMode, generation: int
    ) -> LockRecord:
        if len(self._granted) >= self._max_lock_records:
            raise BudgetExceeded(
                "granted predicate/key locks", len(self._granted),
                self._max_lock_records,
            )
        self._grant_seq += 1
        record = LockRecord(txn, span, mode, generation, self._grant_seq)
        self._granted.append(record)
        self._peak_granted = max(self._peak_granted, len(self._granted))
        return record

    def _conflicting_holders(
        self, txn: str, span: Range, mode: LockMode
    ) -> List[LockRecord]:
        return [
            rec
            for rec in self._granted
            if rec.txn != txn
            and span.overlaps(rec.span)
            and mode.conflicts_with(rec.mode)
        ]

    def _earlier_conflicting_waiters(
        self, txn: str, span: Range, mode: LockMode
    ) -> List[Waiter]:
        return [
            w
            for w in self._queue
            if w.txn != txn
            and span.overlaps(w.span)
            and mode.conflicts_with(w.mode)
        ]

    def _grant_pending(self) -> None:
        """Grant the maximal compatible FIFO prefix of the wait queue.

        Queue order is the fairness contract: once the head waiter cannot
        be granted, every later waiter stays queued even if its own span is
        unrelated, so a request can never overtake an earlier one.  Granted
        waiters become holders immediately and are visible to subsequent
        waiters in the same wake-up.
        """
        if not self._queue:
            return
        remaining: deque[Waiter] = deque()
        granted_any = False
        blocked = False
        for waiter in self._queue:
            if blocked:
                remaining.append(waiter)
                continue
            holders = [
                rec for rec in self._granted
                if rec.txn != waiter.txn
                and waiter.span.overlaps(rec.span)
                and waiter.mode.conflicts_with(rec.mode)
            ]
            if holders or len(self._granted) >= self._max_lock_records:
                blocked = True
                remaining.append(waiter)
                continue
            record = self._grant(
                waiter.txn, waiter.span, waiter.mode, waiter.generation
            )
            waiter.record = record
            granted_any = True
        self._queue = remaining
        if granted_any:
            self._cond.notify_all()

    def _remove_waiter(self, waiter: Waiter) -> None:
        self._queue = deque(
            w for w in self._queue if w is not waiter
        )
        self._grant_pending()

    # ------------------------------------------------------------------
    # wait-for graph and deadlock resolution
    # ------------------------------------------------------------------
    def _wait_for_graph_locked(self) -> Tuple[Dict[str, Set[str]], int]:
        graph: Dict[str, Set[str]] = defaultdict(set)
        for waiter in self._queue:
            for holder in self._granted:
                if (
                    holder.txn != waiter.txn
                    and waiter.span.overlaps(holder.span)
                    and waiter.mode.conflicts_with(holder.mode)
                ):
                    graph[waiter.txn].add(holder.txn)
            for earlier in self._queue:
                if earlier is waiter:
                    break
                if (
                    earlier.txn != waiter.txn
                    and waiter.span.overlaps(earlier.span)
                    and waiter.mode.conflicts_with(earlier.mode)
                ):
                    graph[waiter.txn].add(earlier.txn)
        edge_count = sum(len(neighbors) for neighbors in graph.values())
        if edge_count > self._max_graph_edges:
            raise BudgetExceeded(
                "wait-for graph edges", edge_count, self._max_graph_edges
            )
        self._peak_graph_edges = max(self._peak_graph_edges, edge_count)
        return graph, edge_count

    def _find_cycle_locked(self) -> Optional[Set[str]]:
        graph, _ = self._wait_for_graph_locked()
        color: Dict[str, int] = defaultdict(int)
        stack: List[str] = []
        cycle: List[str] = []

        def visit(node: str) -> bool:
            color[node] = 1
            stack.append(node)
            for nxt in sorted(graph.get(node, ()),
                              key=lambda t: self._txn_order.get(t, 0)):
                if color[nxt] == 1:
                    cycle.extend(stack[stack.index(nxt):])
                    return True
                if color[nxt] == 0 and visit(nxt):
                    return True
            stack.pop()
            color[node] = 2
            return False

        for node in sorted(graph, key=lambda t: self._txn_order.get(t, 0)):
            if color[node] == 0 and visit(node):
                return set(cycle)
        return None

    def _detect_deadlocks_locked(self) -> None:
        while True:
            cycle = self._find_cycle_locked()
            if not cycle:
                return
            self.deadlock_cycles += 1
            # Stable victim: the youngest transaction in the cycle
            # (largest registration sequence), independent of scheduling.
            victim = max(cycle, key=lambda t: self._txn_order.get(t, 0))
            self._queue = deque(
                w for w in self._queue if w.txn != victim
            )
            self._txn_error[victim] = DeadlockVictim(
                victim,
                sorted(cycle, key=lambda t: self._txn_order.get(t, 0)),
            )
            self._cond.notify_all()
            # Re-check: removing the victim may expose another cycle.
            if not self._queue:
                return
