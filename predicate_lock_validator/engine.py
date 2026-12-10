"""Facade tying catalog generations, span locks, store and retry runner."""

from __future__ import annotations

import threading
import time
from typing import Any, Callable, Dict, Optional, TypeVar

from .catalog import Catalog, CatalogView
from .errors import LogicalTxnFailed, SerializationFailure
from .lock_manager import SpanLockManager
from .store import VersionedKVStore
from .txn import HistoryRecorder, Metrics, TxnAttempt, TxnRegistry

T = TypeVar("T")
BusinessFn = Callable[[TxnAttempt], T]


class SnapshotQueryResult:
    __slots__ = ("generation", "commit_seq", "rows")

    def __init__(self, generation: int, commit_seq: int,
                 rows: list[tuple[Any, Any]]) -> None:
        self.generation = generation
        self.commit_seq = commit_seq
        self.rows = rows

    def __repr__(self) -> str:
        return (f"SnapshotQueryResult(gen={self.generation}, "
                f"seq={self.commit_seq}, rows={len(self.rows)})")


class PredicateLockEngine:
    """The serializable predicate-lock engine.

    Every logical business transaction is executed by :meth:`run`, which
    creates one :class:`TxnAttempt` per try.  Each attempt pins a single
    catalog generation and owns a fresh, empty predicate set; on a
    serialization failure the attempt is fully rolled back (all locks and
    the catalog pin released) and the next attempt starts from the current
    generation.  This is the structural guarantee that old and new
    predicates can never be combined inside one transaction.
    """

    def __init__(
        self,
        *,
        max_predicate_locks: int = 20_000,
        max_waiters: int = 4_000,
        max_wait_graph_edges: int = 200_000,
        max_active_txns: int = 512,
        max_retry_records: int = 10_000,
        max_generations: int = 64,
        max_range_records: int = 4_096,
        max_versions: int = 50_000,
        max_snapshots: int = 64,
        acquire_timeout: float = 5.0,
        max_retries: int = 8,
        retry_backoff: float = 0.002,
        clock: Callable[[], float] = time.monotonic,
        sleeper: Callable[[float], None] = time.sleep,
    ) -> None:
        self.clock = clock
        self.sleeper = sleeper
        self.acquire_timeout = acquire_timeout
        self.max_retries = max_retries
        self.retry_backoff = retry_backoff

        self.catalog = Catalog(
            clock=clock,
            max_generations=max_generations,
            max_range_records=max_range_records,
        )
        self.manager = SpanLockManager(
            clock=clock,
            max_lock_records=max_predicate_locks,
            max_waiters=max_waiters,
            max_graph_edges=max_wait_graph_edges,
        )
        self.store = VersionedKVStore(
            max_versions=max_versions,
            max_snapshots=max_snapshots,
        )
        self.registry = TxnRegistry(
            max_active_txns=max_active_txns,
            max_retry_records=max_retry_records,
        )
        self.recorder = HistoryRecorder()
        self.metrics = Metrics()

        # A catalog switch wakes blocked lock requests so generation changes
        # can never leave a waiter sleeping on a stale generation resource.
        self.catalog.add_listener(self.manager.on_generation)

        self._id_lock = threading.Lock()
        self._logical_seq = 0
        self._attempt_seq = 0

        # Expose the configured caps for validators/reporting.
        self.caps: Dict[str, int] = {
            "predicate_locks": max_predicate_locks,
            "waiters": max_waiters,
            "wait_graph_edges": max_wait_graph_edges,
            "active_txns": max_active_txns,
            "retry_records": max_retry_records,
            "generations": max_generations,
            "range_records": max_range_records,
            "versions": max_versions,
            "snapshots": max_snapshots,
        }

    # -- identifiers / attempts ---------------------------------------
    def _next_logical_id(self) -> str:
        with self._id_lock:
            self._logical_seq += 1
            return f"L{self._logical_seq:06d}"

    def _next_attempt_id(self, logical_id: str, attempt_no: int) -> str:
        return f"{logical_id}#a{attempt_no}"

    def begin(
        self,
        logical_id: Optional[str] = None,
        attempt_no: int = 0,
        generation: Optional[int] = None,
    ) -> TxnAttempt:
        """Start a manual attempt (tests and scripted scenarios).

        The attempt pins one catalog view for its whole lifetime.  When
        ``generation`` is given it must name a still-retained generation
        (used to simulate a transaction that pinned an old catalog).
        """
        logical_id = logical_id or self._next_logical_id()
        attempt_id = self._next_attempt_id(logical_id, attempt_no)
        self.registry.register(attempt_id, logical_id, attempt_no)
        view = self.catalog.pin(generation)
        return TxnAttempt(self, attempt_id, logical_id, attempt_no, view)

    def run(self, fn: BusinessFn[T], *, max_retries: Optional[int] = None) -> T:
        """Run ``fn(txn)`` as one logical serializable business transaction.

        ``fn`` must perform all of its reads/writes through ``txn``.  Any
        :class:`SerializationFailure` aborts the current attempt and the
        whole function is re-executed with a fresh generation pin and a
        fresh predicate set.  Business exceptions other than
        serialization failures propagate without retry.
        """
        retries = self.max_retries if max_retries is None else max_retries
        logical_id = self._next_logical_id()
        self.metrics.record_submitted()
        last_error: Optional[BaseException] = None

        for attempt_no in range(retries + 1):
            txn = self.begin(logical_id=logical_id, attempt_no=attempt_no)
            try:
                result = fn(txn)
                txn.commit()
                self.metrics.record_logical_commit()
                return result
            except SerializationFailure as exc:
                last_error = exc
                if not txn.finished:
                    txn.abort(reason=type(exc).__name__)
                self.registry.record_retry(
                    logical_id, attempt_no, type(exc).__name__
                )
                if attempt_no >= retries:
                    break
                if self.retry_backoff > 0:
                    delay = min(self.retry_backoff * (2 ** attempt_no), 0.02)
                    self.sleeper(delay)
            except BaseException:
                if not txn.finished:
                    txn.abort(reason="exception")
                raise

        self.metrics.record_logical_failure()
        raise LogicalTxnFailed(logical_id, retries + 1, last_error)

    # -- data bootstrap --------------------------------------------------
    def seed(self, items: Dict[Any, Any]) -> int:
        return self.store.seed(dict(items))

    # -- maintenance actors ---------------------------------------------
    def rebuild_index(self, name: str = "primary") -> CatalogView:
        self.metrics.maintenance_steps += 1
        return self.catalog.rebuild_index(
            name=name, key_count=self.store.key_count()
        )

    def split_partition(self, pid: str, boundary: Any):
        self.metrics.maintenance_steps += 1
        return self.catalog.split_partition(pid, boundary)

    def merge_partitions(self, left_pid: str, right_pid: str,
                         new_pid: Optional[str] = None) -> CatalogView:
        self.metrics.maintenance_steps += 1
        return self.catalog.merge_partitions(left_pid, right_pid, new_pid)

    def snapshot_query(
        self,
        rng: Optional[Any] = None,
        generation: Optional[int] = None,
    ) -> SnapshotQueryResult:
        """Run a read-only old-snapshot query.

        Pins a data snapshot and (optionally) an older catalog generation so
        the query reads the consistent state of that generation.  Both pins
        are released before returning.
        """
        from .ranges import Range

        self.metrics.snapshot_queries += 1
        data_snap = self.store.take_snapshot()
        view = self.catalog.pin(generation)
        try:
            scan_range = rng if isinstance(rng, Range) else (
                Range.unbounded() if rng is None else rng
            )
            rows = self.store.scan_range(scan_range, data_snap)
            return SnapshotQueryResult(view.generation, data_snap.seq, rows)
        finally:
            self.catalog.unpin(view.generation)
            self.store.release_snapshot(data_snap)

    # -- observability ---------------------------------------------------
    def memory_snapshot(self) -> Dict[str, Any]:
        stats = self.manager.stats()
        return {
            "predicate_locks_granted": stats.granted,
            "predicate_locks_peak": stats.granted_peak,
            "waiters": stats.waiters,
            "waiters_peak": stats.waiters_peak,
            "wait_graph_edges_peak": stats.graph_edges_peak,
            "wait_graph_edges_current": stats.graph_edges_current,
            "txns_registered": stats.txns,
            "deadlock_cycles": stats.deadlock_cycles,
            "generation_events": stats.generation_events,
            "conflict_events": stats.conflict_events,
            "registry": self.registry.stats(),
            "catalog": self.catalog.memory_stats(),
            "store_versions": self.store.version_count(),
            "pinned_snapshots": self.store.pinned_snapshot_count(),
            "caps": dict(self.caps),
        }

    def health_check(self) -> None:
        """Cheap post-run checks: no leftover queues/active attempts."""
        stats = self.manager.stats()
        if stats.waiters != 0:
            raise RuntimeError(f"{stats.waiters} waiters left after quiescence")
        active = self.registry.stats()["active_txns"]
        if active != 0:
            raise RuntimeError(f"{active} active attempts left after quiescence")
        if not self.manager.is_quiescent():
            raise RuntimeError("manager still holds a pending victim error")
