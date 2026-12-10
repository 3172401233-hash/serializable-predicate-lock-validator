"""Small versioned key-value store with bounded snapshot history.

Serializable transactions stage their writes and publish them through a
monotonic commit sequence at commit time.  Read-only old snapshot queries
pin a commit horizon and read the newest version at or below it, so they
observe the catalog/data state of the generation they started from even
while rebuilds and partition changes advance the catalog.

Version history has a real cap: after each publish, versions older than
the newest one visible to the oldest pinned snapshot are garbage
collected, and a hard ``max_versions`` backstop evicts obsolete versions
globally (raising ``BudgetExceeded`` only if even one version per key does
not fit).
"""

from __future__ import annotations

import threading
from collections import defaultdict, deque
from dataclasses import dataclass
from typing import Any, Deque, Dict, List, Optional, Set, Tuple

from .errors import BudgetExceeded
from .ranges import Range


@dataclass(frozen=True)
class Version:
    seq: int
    value: Any
    deleted: bool = False


@dataclass(frozen=True)
class Snapshot:
    sid: int
    seq: int


class VersionedKVStore:
    def __init__(
        self,
        max_versions: int = 50_000,
        max_snapshots: int = 64,
    ) -> None:
        if max_versions < 1 or max_snapshots < 1:
            raise ValueError("store caps must be positive")
        self._lock = threading.RLock()
        self._chains: Dict[Any, Deque[Version]] = defaultdict(deque)
        self._seq = 0
        self._version_count = 0
        self._snapshots: Dict[int, int] = {}
        self._snapshot_seq = 0
        self._max_versions = max_versions
        self._max_snapshots = max_snapshots

    # -- commit path ---------------------------------------------------
    def begin_commit(self) -> int:
        with self._lock:
            self._seq += 1
            return self._seq

    def publish(
        self,
        seq: int,
        writes: Dict[Any, Any],
        deletes: Optional[Set[Any]] = None,
    ) -> None:
        with self._lock:
            deletes = deletes or set()
            for key, value in writes.items():
                self._chains[key].append(Version(seq, value, False))
                self._version_count += 1
            for key in deletes:
                self._chains[key].append(Version(seq, None, True))
                self._version_count += 1
            self._gc_locked()
            self._enforce_hard_cap_locked()

    def seed(self, items: Dict[Any, Any]) -> int:
        """Bootstrap initial committed data (used before concurrency)."""
        seq = self.begin_commit()
        self.publish(seq, items, set())
        return seq

    def key_count(self) -> int:
        with self._lock:
            return sum(1 for chain in self._chains.values() if chain)

    def version_count(self) -> int:
        with self._lock:
            return self._version_count

    def commit_seq(self) -> int:
        with self._lock:
            return self._seq

    # -- snapshots -----------------------------------------------------
    def take_snapshot(self) -> Snapshot:
        with self._lock:
            if len(self._snapshots) >= self._max_snapshots:
                raise BudgetExceeded(
                    "pinned data snapshots", len(self._snapshots),
                    self._max_snapshots,
                )
            self._snapshot_seq += 1
            snap = Snapshot(self._snapshot_seq, self._seq)
            self._snapshots[snap.sid] = snap.seq
            return snap

    def release_snapshot(self, snap: Snapshot) -> None:
        with self._lock:
            self._snapshots.pop(snap.sid, None)
            self._gc_locked()

    def pinned_snapshot_count(self) -> int:
        with self._lock:
            return len(self._snapshots)

    # -- reads ---------------------------------------------------------
    def get(self, key: Any, snapshot: Optional[Snapshot] = None) -> Any:
        with self._lock:
            version = self._visible_version_locked(key, snapshot)
            if version is None or version.deleted:
                return None
            return version.value

    def scan_range(
        self, rng: Range, snapshot: Optional[Snapshot] = None
    ) -> List[Tuple[Any, Any]]:
        with self._lock:
            rows: List[Tuple[Any, Any]] = []
            for key, chain in self._chains.items():
                if not rng.contains(key):
                    continue
                version = self._visible_version_locked(key, snapshot, chain)
                if version is not None and not version.deleted:
                    rows.append((key, version.value))
            rows.sort(key=lambda row: row[0])
            return rows

    def _visible_version_locked(
        self,
        key: Any,
        snapshot: Optional[Snapshot],
        chain: Optional[Deque[Version]] = None,
    ) -> Optional[Version]:
        chain = chain if chain is not None else self._chains.get(key)
        if not chain:
            return None
        horizon = snapshot.seq if snapshot is not None else self._seq
        visible: Optional[Version] = None
        for version in chain:
            if version.seq <= horizon:
                visible = version
            else:
                break
        return visible

    # -- retention -----------------------------------------------------
    def _oldest_horizon_locked(self) -> int:
        if not self._snapshots:
            return self._seq
        return min(self._snapshots.values())

    def _gc_locked(self) -> None:
        """Drop versions superseded by the version visible at the horizon."""
        horizon = self._oldest_horizon_locked()
        for key, chain in list(self._chains.items()):
            if not chain:
                self._chains.pop(key, None)
                continue
            cutoff = -1
            for index, version in enumerate(chain):
                if version.seq <= horizon:
                    cutoff = index
                else:
                    break
            if cutoff > 0:
                for _ in range(cutoff):
                    chain.popleft()
                    self._version_count -= 1

    def _enforce_hard_cap_locked(self) -> None:
        """Backstop: never let total retained versions exceed the cap."""
        while self._version_count > self._max_versions:
            victim_key = None
            for key, chain in self._chains.items():
                if len(chain) > 1:
                    victim_key = key
                    break
            if victim_key is None:
                raise BudgetExceeded(
                    "retained key versions", self._version_count,
                    self._max_versions,
                )
            chain = self._chains[victim_key]
            chain.popleft()
            self._version_count -= 1
