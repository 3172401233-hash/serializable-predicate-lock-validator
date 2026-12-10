"""Versioned catalog: one immutable view per predicate generation.

A *catalog generation* is a complete, immutable snapshot of the catalog at
one moment: the active index versions and the partition layout.  Every
serializable transaction attempt pins exactly one generation for its whole
life and resolves all of its predicates against that single view.  A retry
is a new attempt and therefore pins the current generation afresh -- the
old and new predicates are never combined inside one attempt.

Index rebuilds install a new generation with a swapped active index but
keep the same logical key coordinates; partition splits/merges install a
new layout whose ranges are still expressed in those same coordinates.
Old generations are retained while pinned by active attempts or old
snapshot queries, and the range-change history is a hard-bounded ring so
``历史范围`` memory has a real ceiling.
"""

from __future__ import annotations

import threading
import time
from collections import deque
from dataclasses import dataclass, field
from typing import Callable, Deque, Dict, Optional, Tuple

from .errors import CatalogError
from .ranges import Range


@dataclass(frozen=True)
class IndexVersion:
    """One version of a secondary/primary index within a catalog view."""

    name: str
    generation: int
    status: str = "active"  # "active" | "retired" | "building"
    key_count: int = 0


@dataclass(frozen=True)
class Partition:
    """A physical partition covering a canonical key range."""

    pid: str
    rng: Range
    generation: int


@dataclass(frozen=True)
class CatalogView:
    """Immutable catalog state for one generation."""

    generation: int
    indexes: Tuple[IndexVersion, ...]
    partitions: Tuple[Partition, ...]
    created_at: float

    def index(self, name: str = "primary") -> IndexVersion:
        for iv in self.indexes:
            if iv.name == name:
                return iv
        raise CatalogError(f"index {name!r} not present in generation {self.generation}")

    def partition_for(self, key: object) -> Partition:
        for part in self.partitions:
            if part.rng.contains(key):
                return part
        raise CatalogError(
            f"key {key!r} is not covered by any partition in gen {self.generation}"
        )

    def covering_ranges(self, rng: Range) -> Tuple[Partition, ...]:
        return tuple(p for p in self.partitions if p.rng.overlaps(rng))


@dataclass(frozen=True)
class RangeChange:
    """One catalog/topology change recorded in the bounded history."""

    seq: int
    generation: int
    kind: str
    detail: str
    added_ranges: Tuple[Range, ...] = ()
    removed_ranges: Tuple[Range, ...] = ()


GenerationListener = Callable[[int], None]


class Catalog:
    """Thread-safe catalog with monotonic generations and retention pins."""

    def __init__(
        self,
        clock: Callable[[], float] = time.monotonic,
        max_generations: int = 64,
        max_range_records: int = 4096,
    ) -> None:
        if max_generations < 1 or max_range_records < 1:
            raise ValueError("catalog caps must be positive")
        self._clock = clock
        self._lock = threading.RLock()
        self._cond = threading.Condition(self._lock)
        self._max_generations = max_generations
        self._max_range_records = max_range_records

        now = self._clock()
        primary = IndexVersion("primary", 0, "active", 0)
        root_partition = Partition("p0", Range.unbounded(), 0)
        self._views: Dict[int, CatalogView] = {
            0: CatalogView(0, (primary,), (root_partition,), now)
        }
        self._pins: Dict[int, int] = {0: 0}
        self._changes: Deque[RangeChange] = deque(maxlen=max_range_records)
        self._changes.append(
            RangeChange(
                0, 0, "init", "initial catalog with one unbounded partition",
                added_ranges=(Range.unbounded(),),
            )
        )
        self._change_seq = 1
        self._listeners: list[GenerationListener] = []

    # ------------------------------------------------------------------
    # reads / pins
    # ------------------------------------------------------------------
    @property
    def max_range_records(self) -> int:
        return self._max_range_records

    @property
    def max_generations(self) -> int:
        return self._max_generations

    def add_listener(self, listener: GenerationListener) -> None:
        with self._lock:
            self._listeners.append(listener)

    def current_generation(self) -> int:
        with self._lock:
            return self._views and max(self._views) or 0

    def current(self) -> CatalogView:
        with self._lock:
            return self._views[self.current_generation()]

    def view(self, generation: int) -> Optional[CatalogView]:
        with self._lock:
            return self._views.get(generation)

    def retained_generations(self) -> Tuple[int, ...]:
        """All generations whose immutable views are still retained."""
        with self._lock:
            return tuple(sorted(self._views))

    def pin(self, generation: Optional[int] = None) -> CatalogView:
        """Pin a generation (defaults to current) and return its frozen view."""
        with self._cond:
            if generation is None:
                generation = self.current_generation()
            view = self._views.get(generation)
            if view is None:
                raise CatalogError(
                    f"catalog generation {generation} is no longer retained"
                )
            self._pins[generation] = self._pins.get(generation, 0) + 1
            return view

    def unpin(self, generation: int) -> None:
        with self._cond:
            pins = self._pins.get(generation, 0)
            if pins <= 1:
                self._pins.pop(generation, None)
            else:
                self._pins[generation] = pins - 1
            self._prune_locked()
            self._cond.notify_all()

    def pin_count(self, generation: int) -> int:
        with self._lock:
            return self._pins.get(generation, 0)

    def changes(self) -> Tuple[RangeChange, ...]:
        with self._lock:
            return tuple(self._changes)

    def memory_stats(self) -> Dict[str, int]:
        with self._lock:
            return {
                "generations": len(self._views),
                "pinned_generations": sum(1 for n in self._pins.values() if n > 0),
                "total_pins": sum(self._pins.values()),
                "range_records": len(self._changes),
                "max_generations": self._max_generations,
                "max_range_records": self._max_range_records,
            }

    # ------------------------------------------------------------------
    # maintenance operations (all install a new immutable generation)
    # ------------------------------------------------------------------
    def rebuild_index(self, name: str = "primary", key_count: int = 0) -> CatalogView:
        """Build a new index version and atomically switch to it.

        The logical key order and all predicate coordinates are unchanged;
        only the physical index version changes.  Locks are canonical range
        locks and therefore keep working across the switch.
        """
        with self._cond:
            old = self.current()
            new_gen = old.generation + 1
            indexes = []
            found = False
            for iv in old.indexes:
                if iv.name == name:
                    found = True
                    indexes.append(IndexVersion(name, new_gen, "active", key_count))
                else:
                    indexes.append(IndexVersion(iv.name, new_gen, "active", iv.key_count))
            if not found:
                indexes.append(IndexVersion(name, new_gen, "active", key_count))
            view = CatalogView(new_gen, tuple(indexes), old.partitions, self._clock())
            change = RangeChange(
                self._next_seq(), new_gen, "index_rebuild",
                f"index {name!r} rebuilt with {key_count} keys",
            )
            self._install_locked(view, change)
            return view

    def split_partition(
        self, pid: str, boundary: object
    ) -> Tuple[CatalogView, str, str]:
        """Split partition ``pid`` at ``boundary`` into two child ranges.

        The left child is ``[lo, boundary)`` and the right child is
        ``[boundary, hi)``; the union is exactly the parent range, so any
        predicate covering the parent still covers both children and any
        key that newly belongs to a child range.
        """
        with self._cond:
            old = self.current()
            target = next((p for p in old.partitions if p.pid == pid), None)
            if target is None:
                raise CatalogError(f"partition {pid!r} not found")
            if not target.rng.contains(boundary):
                raise CatalogError(
                    f"split boundary {boundary!r} outside partition {pid!r} "
                    f"{target.rng}"
                )
            new_gen = old.generation + 1
            left_rng = Range(target.rng.lo, _exclusive_bound(boundary))
            right_rng = Range(_inclusive_bound(boundary), target.rng.hi)
            left_pid = f"{pid}.L"
            right_pid = f"{pid}.R"
            partitions = []
            for part in old.partitions:
                if part.pid == pid:
                    partitions.append(Partition(left_pid, left_rng, new_gen))
                    partitions.append(Partition(right_pid, right_rng, new_gen))
                else:
                    partitions.append(
                        Partition(part.pid, part.rng, new_gen)
                    )
            view = CatalogView(new_gen, old.indexes, tuple(partitions), self._clock())
            change = RangeChange(
                self._next_seq(), new_gen, "partition_split",
                f"split {pid!r} at {boundary!r}",
                added_ranges=(left_rng, right_rng),
                removed_ranges=(target.rng,),
            )
            self._install_locked(view, change)
            return view, left_pid, right_pid

    def merge_partitions(
        self, left_pid: str, right_pid: str, new_pid: Optional[str] = None
    ) -> CatalogView:
        """Merge two adjacent child partitions back into one range."""
        with self._cond:
            old = self.current()
            left = next((p for p in old.partitions if p.pid == left_pid), None)
            right = next((p for p in old.partitions if p.pid == right_pid), None)
            if left is None or right is None:
                raise CatalogError(
                    f"cannot merge {left_pid!r} and {right_pid!r}: missing partition"
                )
            merged_rng = _union_ranges(left.rng, right.rng)
            merged_pid = new_pid or f"{left_pid}+{right_pid}"
            new_gen = old.generation + 1
            partitions: list[Partition] = []
            for part in old.partitions:
                if part.pid == right_pid:
                    continue
                if part.pid == left_pid:
                    partitions.append(Partition(merged_pid, merged_rng, new_gen))
                else:
                    partitions.append(
                        Partition(part.pid, part.rng, new_gen)
                    )
            view = CatalogView(new_gen, old.indexes, tuple(partitions), self._clock())
            change = RangeChange(
                self._next_seq(), new_gen, "partition_merge",
                f"merged {left_pid!r} and {right_pid!r} into {merged_pid!r}",
                added_ranges=(merged_rng,),
                removed_ranges=(left.rng, right.rng),
            )
            self._install_locked(view, change)
            return view

    # ------------------------------------------------------------------
    # internals
    # ------------------------------------------------------------------
    def _next_seq(self) -> int:
        seq = self._change_seq
        self._change_seq += 1
        return seq

    def _install_locked(self, view: CatalogView, change: RangeChange) -> None:
        self._views[view.generation] = view
        self._pins.setdefault(view.generation, 0)
        self._changes.append(change)
        self._prune_locked()
        self._cond.notify_all()
        for listener in tuple(self._listeners):
            try:
                listener(view.generation)
            except Exception:  # noqa: BLE001 - a listener must not break catalog
                pass

    def _prune_locked(self) -> None:
        """Retire old generation metadata beyond the cap when unpinned."""
        generations = sorted(self._views)
        while len(generations) > self._max_generations:
            oldest = generations[0]
            if self._pins.get(oldest, 0) > 0:
                # Pinned views must stay; the active-txn/snapshot caps bound
                # how many such generations can exist.
                break
            del self._views[oldest]
            self._pins.pop(oldest, None)
            generations.pop(0)


def _inclusive_bound(value: object):
    from .ranges import Bound

    return Bound(value, True)


def _exclusive_bound(value: object):
    from .ranges import Bound

    return Bound(value, False)


def _union_ranges(left: Range, right: Range) -> Range:
    """Union of two adjacent/overlapping ranges as one bounding interval."""
    if left.lo is None or right.lo is None:
        lo = None
    else:
        lo = min(
            (left.lo, right.lo),
            key=lambda b: (b.value, 0 if b.inclusive else 1),
        )
    if left.hi is None or right.hi is None:
        hi = None
    else:
        hi = max(
            (left.hi, right.hi),
            key=lambda b: (b.value, 1 if b.inclusive else 0),
        )
    return Range(lo, hi)
