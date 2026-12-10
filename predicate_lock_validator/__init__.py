"""Serializable range-predicate lock engine with catalog/predicate generations.

The package implements the machinery described in the
``serializable-predicate-lock-validator`` task:

* canonical, generation-independent key ranges (``ranges.Range``) so old
  predicate locks keep covering keys that appear after index rebuilds or
  partition splits;
* a versioned catalog (``catalog.Catalog``) whose immutable views pin one
  consistent catalog + predicate generation per transaction attempt;
* a span lock manager (``lock_manager.SpanLockManager``) with S/X predicate
  and key locks, FIFO wait queues, wait-for-graph deadlock detection with
  stable victim selection and hard memory budgets;
* an attempt-scoped transaction runner (``engine.PredicateLockEngine``) that
  rolls back every failed attempt and retries with a fresh generation and
  fresh predicate set (no old/new predicate mixing);
* a serializability oracle and invariant/memory validator
  (``validator``);
* deterministic incident scenarios, chaos suite and strict acceptance
  runner (``acceptance``).

Only the Python standard library is required.
"""

from __future__ import annotations

from .catalog import Catalog, CatalogView, IndexVersion, Partition, RangeChange
from .engine import PredicateLockEngine, TxnAttempt
from .errors import (
    BudgetExceeded,
    CatalogError,
    DeadlockVictim,
    LogicalTxnFailed,
    LockWaitTimeout,
    PLVError,
    PredicateConflictAbort,
    SerializationFailure,
    TxnLimitExceeded,
)
from .lock_manager import LockMode, LockRecord, SpanLockManager, Waiter
from .ranges import Bound, Range
from .store import Snapshot, VersionedKVStore
from .validator import OracleReport, validate_committed_history, validate_memory_bounds

__version__ = "1.0.0"

__all__ = [
    "Bound",
    "Range",
    "LockMode",
    "LockRecord",
    "Waiter",
    "SpanLockManager",
    "Catalog",
    "CatalogView",
    "IndexVersion",
    "Partition",
    "RangeChange",
    "VersionedKVStore",
    "Snapshot",
    "PredicateLockEngine",
    "TxnAttempt",
    "OracleReport",
    "validate_committed_history",
    "validate_memory_bounds",
    "PLVError",
    "SerializationFailure",
    "DeadlockVictim",
    "PredicateConflictAbort",
    "LockWaitTimeout",
    "BudgetExceeded",
    "TxnLimitExceeded",
    "CatalogError",
    "LogicalTxnFailed",
    "__version__",
]
