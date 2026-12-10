"""Exception hierarchy for the predicate-lock validator."""

from __future__ import annotations


class PLVError(Exception):
    """Base class for all predicate-lock validator errors."""


class SerializationFailure(PLVError):
    """A transaction attempt must abort and be retried from scratch.

    The retry always starts a new attempt that pins the current catalog
    generation and re-acquires the whole predicate set; locks and
    predicates from the failed attempt are never carried over.
    """


class DeadlockVictim(SerializationFailure):
    """Raised in the attempt chosen as a wait-for-graph victim."""

    def __init__(self, txn: str, cycle: list[str] | None = None) -> None:
        self.txn = txn
        self.cycle = list(cycle or [])
        super().__init__(
            f"transaction {txn!r} chosen as deadlock victim; "
            f"cycle={self.cycle}"
        )


class PredicateConflictAbort(SerializationFailure):
    """Explicit serialization conflict requiring an abort/retry."""


class LockWaitTimeout(SerializationFailure):
    """A lock request was not granted within the configured timeout."""


class BudgetExceeded(PLVError):
    """A hard memory/resource cap was reached; backpressure instead of growth."""

    def __init__(self, resource: str, used: int, cap: int) -> None:
        self.resource = resource
        self.used = used
        self.cap = cap
        super().__init__(f"{resource}: usage {used} exceeds hard cap {cap}")


class TxnLimitExceeded(BudgetExceeded):
    """The cap on concurrent transaction attempts was reached."""


class CatalogError(PLVError):
    """A catalog/generation operation could not be served."""


class LogicalTxnFailed(PLVError):
    """A logical business transaction failed after all retry attempts."""

    def __init__(self, logical_id: str, attempts: int, last_error: BaseException | None) -> None:
        self.logical_id = logical_id
        self.attempts = attempts
        self.last_error = last_error
        super().__init__(
            f"logical transaction {logical_id!r} failed after {attempts} "
            f"attempts: {last_error!r}"
        )
