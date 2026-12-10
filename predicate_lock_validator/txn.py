"""Transaction attempts, bounded registries and history recording."""

from __future__ import annotations

import threading
from collections import Counter, deque
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Any, Deque, Dict, List, Optional, Tuple

from .errors import TxnLimitExceeded
from .lock_manager import LockMode, LockRecord
from .ranges import Range

if TYPE_CHECKING:
    from .catalog import CatalogView
    from .engine import PredicateLockEngine


@dataclass(frozen=True)
class LockStamp:
    """One lock held by a committed attempt, for the oracle."""

    span: Range
    mode: LockMode
    grant_seq: int
    generation: int

    @staticmethod
    def from_record(record: LockRecord) -> "LockStamp":
        return LockStamp(record.span, record.mode, record.grant_seq,
                         record.generation)


@dataclass(frozen=True)
class CommittedAttempt:
    attempt_id: str
    logical_id: str
    generation: int
    commit_seq: int
    stamps: Tuple[LockStamp, ...]


@dataclass(frozen=True)
class AbortedAttempt:
    attempt_id: str
    logical_id: str
    attempt_no: int
    generation: int
    reason: str


@dataclass(frozen=True)
class RetryRecord:
    logical_id: str
    attempt_no: int
    reason: str


class HistoryRecorder:
    """Append-only record of committed/aborted attempts for validation."""

    def __init__(self) -> None:
        self.committed: List[CommittedAttempt] = []
        self.aborted: List[AbortedAttempt] = []
        self._lock = threading.Lock()

    def record_commit(self, attempt: "TxnAttempt", commit_seq: int) -> None:
        stamps = tuple(
            LockStamp.from_record(rec)
            for rec in attempt.all_lock_records()
        )
        entry = CommittedAttempt(
            attempt_id=attempt.attempt_id,
            logical_id=attempt.logical_id,
            generation=attempt.generation,
            commit_seq=commit_seq,
            stamps=stamps,
        )
        with self._lock:
            self.committed.append(entry)

    def record_abort(self, attempt: "TxnAttempt", reason: str) -> None:
        entry = AbortedAttempt(
            attempt_id=attempt.attempt_id,
            logical_id=attempt.logical_id,
            attempt_no=attempt.attempt_no,
            generation=attempt.generation,
            reason=reason,
        )
        with self._lock:
            self.aborted.append(entry)


class TxnRegistry:
    """Hard-capped registry of active attempts and bounded retry log."""

    def __init__(
        self,
        max_active_txns: int = 512,
        max_retry_records: int = 10_000,
    ) -> None:
        if max_active_txns < 1 or max_retry_records < 1:
            raise ValueError("transaction caps must be positive")
        self.max_active_txns = max_active_txns
        self.max_retry_records = max_retry_records
        self.active: Dict[str, Tuple[str, int]] = {}
        self.retry_records: Deque[RetryRecord] = deque(maxlen=max_retry_records)
        self._lock = threading.Lock()
        self._peak_active = 0

    def register(self, attempt_id: str, logical_id: str, attempt_no: int) -> None:
        with self._lock:
            if len(self.active) >= self.max_active_txns:
                raise TxnLimitExceeded(
                    "active transaction attempts",
                    len(self.active), self.max_active_txns,
                )
            self.active[attempt_id] = (logical_id, attempt_no)
            self._peak_active = max(self._peak_active, len(self.active))

    def deactivate(self, attempt_id: str) -> None:
        with self._lock:
            self.active.pop(attempt_id, None)

    def record_retry(self, logical_id: str, attempt_no: int, reason: str) -> None:
        with self._lock:
            self.retry_records.append(RetryRecord(logical_id, attempt_no, reason))

    def stats(self) -> Dict[str, int]:
        with self._lock:
            return {
                "active_txns": len(self.active),
                "active_peak": self._peak_active,
                "max_active_txns": self.max_active_txns,
                "retry_records": len(self.retry_records),
                "max_retry_records": self.max_retry_records,
            }


class Metrics:
    """Counters aggregated by the engine and benchmark/acceptance."""

    def __init__(self) -> None:
        self.logical_submitted = 0
        self.logical_committed = 0
        self.logical_failed = 0
        self.attempts_committed = 0
        self.attempt_aborts = 0
        self.abort_reasons: Counter[str] = Counter()
        self.maintenance_steps = 0
        self.snapshot_queries = 0
        self.business_rejections = 0
        self._lock = threading.Lock()

    def record_submitted(self) -> None:
        with self._lock:
            self.logical_submitted += 1

    def record_logical_commit(self) -> None:
        with self._lock:
            self.logical_committed += 1

    def record_logical_failure(self) -> None:
        with self._lock:
            self.logical_failed += 1

    def record_attempt_commit(self) -> None:
        with self._lock:
            self.attempts_committed += 1

    def record_attempt_abort(self, reason: str) -> None:
        with self._lock:
            self.attempt_aborts += 1
            self.abort_reasons[reason] += 1

    def record_business_rejection(self) -> None:
        with self._lock:
            self.business_rejections += 1

    def snapshot(self) -> Dict[str, Any]:
        with self._lock:
            submitted = self.logical_submitted or 1
            return {
                "logical_submitted": self.logical_submitted,
                "logical_committed": self.logical_committed,
                "logical_failed": self.logical_failed,
                "attempts_committed": self.attempts_committed,
                "attempt_aborts": self.attempt_aborts,
                "abort_reasons": dict(self.abort_reasons),
                "maintenance_steps": self.maintenance_steps,
                "snapshot_queries": self.snapshot_queries,
                "business_rejections": self.business_rejections,
                # The strict false-abort metric: legitimate logical business
                # transactions that never committed after retries.
                "false_abort_rate": self.logical_failed / submitted,
                # Raw attempt-level abort ratio (deadlock victims etc.).
                "attempt_abort_rate": self.attempt_aborts
                / max(1, self.attempts_committed + self.attempt_aborts),
            }


class BusinessRejected(Exception):
    """A business-rule rejection (e.g. capacity full), not a system abort."""


class TxnAttempt:
    """One transaction attempt bound to a single catalog generation.

    All predicate/key locks acquired by this attempt are checked against
    ``catalog_view.generation``; the view is pinned until commit/abort.
    A retried logical transaction gets a brand-new ``TxnAttempt`` with a
    fresh pin and an empty lock set.
    """

    def __init__(
        self,
        engine: "PredicateLockEngine",
        attempt_id: str,
        logical_id: str,
        attempt_no: int,
        catalog_view: "CatalogView",
    ) -> None:
        self._engine = engine
        self.attempt_id = attempt_id
        self.logical_id = logical_id
        self.attempt_no = attempt_no
        self.catalog_view = catalog_view
        self.generation = catalog_view.generation
        self._records: List[LockRecord] = []
        self.write_set: Dict[Any, Any] = {}
        self.delete_set: set = set()
        self.committed = False
        self.aborted = False
        self.abort_reason: Optional[str] = None
        self.commit_seq: Optional[int] = None

    # -- reads / predicate locks --------------------------------------
    def read_range(self, rng: Range) -> List[Tuple[Any, Any]]:
        """Acquire an S predicate lock on ``rng`` and read committed rows."""
        record = self._acquire(rng, LockMode.SHARED)
        rows = self._engine.store.scan_range(rng)
        return rows

    def read_key(self, key: Any) -> Optional[Any]:
        """Acquire an S key lock and read one committed key."""
        self._acquire(Range.point(key), LockMode.SHARED)
        return self._engine.store.get(key)

    # -- writes / exclusive locks --------------------------------------
    def put(self, key: Any, value: Any) -> None:
        """Stage an upsert and acquire an X key/point lock."""
        self._acquire(Range.point(key), LockMode.EXCLUSIVE)
        self.write_set[key] = value
        self.delete_set.discard(key)

    def delete(self, key: Any) -> None:
        """Stage a deletion and acquire an X key/point lock."""
        self._acquire(Range.point(key), LockMode.EXCLUSIVE)
        self.delete_set.add(key)
        self.write_set.pop(key, None)

    def write_range(self, rng: Range) -> None:
        """Acquire an X predicate lock for a range update/delete."""
        self._acquire(rng, LockMode.EXCLUSIVE)

    # -- completion -----------------------------------------------------
    def commit(self) -> int:
        if self.committed or self.aborted:
            return self.commit_seq or 0
        engine = self._engine
        try:
            seq = engine.store.begin_commit()
            engine.store.publish(seq, self.write_set, self.delete_set)
            self.commit_seq = seq
            self.committed = True
            engine.recorder.record_commit(self, seq)
            engine.metrics.record_attempt_commit()
            return seq
        finally:
            engine.catalog.unpin(self.generation)
            engine.manager.release_all(self.attempt_id)
            engine.registry.deactivate(self.attempt_id)

    def abort(self, reason: str = "aborted") -> None:
        if self.committed or self.aborted:
            return
        self.aborted = True
        self.abort_reason = reason
        engine = self._engine
        engine.recorder.record_abort(self, reason)
        engine.metrics.record_attempt_abort(reason)
        engine.catalog.unpin(self.generation)
        engine.manager.release_all(self.attempt_id)
        engine.registry.deactivate(self.attempt_id)

    def all_lock_records(self) -> Tuple[LockRecord, ...]:
        return tuple(self._records)

    @property
    def finished(self) -> bool:
        return self.committed or self.aborted

    def _acquire(self, rng: Range, mode: LockMode) -> LockRecord:
        record = self._engine.manager.acquire(
            self.attempt_id,
            rng,
            mode,
            generation=self.generation,
            timeout=self._engine.acquire_timeout,
        )
        self._records.append(record)
        return record
