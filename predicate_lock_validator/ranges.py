"""Canonical ordered key ranges.

A predicate lock is an interval in one stable logical key order.  Index
rebuilds change the physical index version and partition changes move
physical placement, but neither changes the coordinates of a logical
range.  Consequently a predicate acquired under catalog generation ``g``
still overlaps keys that are inserted into the same interval after a
later generation appears: the lock covers the *range*, not the set of
keys/index entries visible at acquisition time.

Endpoints carry an inclusivity flag so closed/open predicates
(``k = 5``, ``k BETWEEN 1 AND 10``, ``k > 10``) all map to exact
intervals and overlap tests are precise at boundary keys.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Optional

BoundValue = Any


@dataclass(frozen=True)
class Bound:
    """One interval endpoint. ``value=None`` denotes +/- infinity."""

    value: Optional[BoundValue]
    inclusive: bool = True

    def __post_init__(self) -> None:
        if self.value is None and not self.inclusive:
            raise ValueError("an unbounded endpoint cannot be exclusive")


@dataclass(frozen=True)
class Range:
    """A half-open-style interval with per-endpoint inclusivity.

    ``lo is None`` means negative infinity; ``hi is None`` means positive
    infinity.  Point locks are ``Range.point(k)`` (a closed singleton).
    """

    lo: Optional[Bound] = None
    hi: Optional[Bound] = None

    # -- constructors -------------------------------------------------
    @staticmethod
    def closed(lo: BoundValue, hi: BoundValue) -> "Range":
        """``[lo, hi]``."""
        return Range(Bound(lo, True), Bound(hi, True))

    @staticmethod
    def half_open(lo: BoundValue, hi: BoundValue) -> "Range":
        """``[lo, hi)`` -- the common key-range scan shape."""
        return Range(Bound(lo, True), Bound(hi, False))

    @staticmethod
    def point(key: BoundValue) -> "Range":
        """``{key}`` -- a key/point lock."""
        return Range(Bound(key, True), Bound(key, True))

    @staticmethod
    def at_least(key: BoundValue) -> "Range":
        """``[key, +inf)``."""
        return Range(Bound(key, True), None)

    @staticmethod
    def greater_than(key: BoundValue) -> "Range":
        """``(key, +inf)``."""
        return Range(Bound(key, False), None)

    @staticmethod
    def at_most(key: BoundValue) -> "Range":
        """``(-inf, key]``."""
        return Range(None, Bound(key, True))

    @staticmethod
    def less_than(key: BoundValue) -> "Range":
        """``(-inf, key)``."""
        return Range(None, Bound(key, False))

    @staticmethod
    def unbounded() -> "Range":
        """The whole key domain."""
        return Range(None, None)

    # -- predicates ---------------------------------------------------
    def contains(self, key: BoundValue) -> bool:
        """Whether ``key`` belongs to this interval."""
        if self.lo is not None:
            low_value = self.lo.value
            if key < low_value:
                return False
            if key == low_value and not self.lo.inclusive:
                return False
        if self.hi is not None:
            high_value = self.hi.value
            if key > high_value:
                return False
            if key == high_value and not self.hi.inclusive:
                return False
        return True

    def overlaps(self, other: "Range") -> bool:
        """Whether the two intervals share at least one possible key."""
        return not _ends_before(self.hi, other.lo) and not _ends_before(
            other.hi, self.lo
        )

    def is_point(self) -> bool:
        return (
            self.lo is not None
            and self.hi is not None
            and self.lo.value == self.hi.value
            and self.lo.inclusive
            and self.hi.inclusive
        )

    def __repr__(self) -> str:
        left = "-inf" if self.lo is None else (
            f"[{self.lo.value!r}" if self.lo.inclusive else f"({self.lo.value!r}"
        )
        right = "+inf" if self.hi is None else (
            f"{self.hi.value!r}]" if self.hi.inclusive else f"{self.hi.value!r})"
        )
        return f"Range({left}, {right})"


def _ends_before(hi: Optional[Bound], lo: Optional[Bound]) -> bool:
    """True when interval A's upper endpoint is strictly before B's lower.

    At equal endpoint values the intervals only touch at that value, so
    they overlap there exactly when both endpoints include the value.
    """
    if hi is None or lo is None:
        return False
    if hi.value < lo.value:
        return True
    if hi.value > lo.value:
        return False
    return not (hi.inclusive and lo.inclusive)
