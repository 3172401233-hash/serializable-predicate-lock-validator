"""Acceptance runner: incident scenarios, chaos suite, boundary and gates.

This module encodes the task's acceptance contract as executable checks:

* ``scenario_new_range_coverage`` -- an old generation's range predicate
  still conflicts with a key appearing inside it after index rebuild and
  partition split (no missed new ranges);
* ``scenario_stale_generation`` -- cross-generation disjoint locks grant
  immediately and a waiter survives repeated generation switches and is
  granted after the holder releases (no permanent false blocking);
* ``scenario_write_skew_retry`` -- concurrent check-then-insert bookings
  under maintenance and retries preserve the capacity invariant and the
  history is serializable (no retry-mixed predicate write skew);
* ``run_chaos_suite`` -- seeded multi-threaded mixed workloads with
  maintenance actors checked by the serializability oracle and memory
  validator;
* ``run_boundary_checks`` -- every memory cap really raises backpressure;
* the performance gate from :mod:`bench.benchmark` enforces 75%
  throughput, P99 <= +20% and <0.5% false aborts.
"""

from __future__ import annotations

import json
import random
import sys
import threading
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Callable, Dict, List, Optional

from .engine import PredicateLockEngine
from .txn import BusinessRejected
from .errors import BudgetExceeded, TxnLimitExceeded
from .lock_manager import LockMode
from .ranges import Range
from .validator import (
    InvariantViolation,
    validate_committed_history,
    validate_memory_bounds,
)

REPO_ROOT = Path(__file__).resolve().parent.parent
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))


def check(check_id: str, title: str, passed: bool, detail: str,
          metrics: Optional[Dict[str, Any]] = None) -> Dict[str, Any]:
    return {
        "id": check_id,
        "title": title,
        "passed": bool(passed),
        "detail": detail,
        "metrics": metrics or {},
    }


def _now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


# ----------------------------------------------------------------------
# Incident scenario 1: old predicate locks must cover new key ranges
# ----------------------------------------------------------------------
def scenario_new_range_coverage() -> Dict[str, Any]:
    engine = PredicateLockEngine(retry_backoff=0.0)
    # Key 7 is deliberately absent at lock time (a "new" key later appears).
    engine.seed({key: key for key in range(10) if key != 7})

    old_txn = engine.begin()
    predicate = Range.half_open(0, 10)  # [0, 10)
    rows = old_txn.read_range(predicate)
    gen_locked = old_txn.generation
    assert len(rows) == 9 and all(row[0] != 7 for row in rows)

    rebuilt = engine.rebuild_index("primary")
    split_view, left_pid, right_pid = engine.split_partition("p0", 5)
    current_gen = engine.catalog.current_generation()
    covered_children = split_view.covering_ranges(predicate)

    # A writer in the NEW generation inserts the previously absent key 7
    # inside the OLD generation's predicate interval.
    new_txn = engine.begin()
    assert new_txn.generation == current_gen
    queued = engine.manager.try_acquire(
        new_txn.attempt_id, Range.point(7), LockMode.EXCLUSIVE,
        new_txn.generation,
    )
    conflict_seen = queued is None and engine.manager.stats().waiters == 1

    # Resolve the old read: its release must wake the cross-generation writer.
    old_txn.commit()
    deadline = time.monotonic() + 2.0
    granted = None
    while time.monotonic() < deadline:
        granted = engine.manager.try_acquire(
            new_txn.attempt_id, Range.point(7), LockMode.EXCLUSIVE,
            new_txn.generation,
        )
        if granted is not None:
            break
        time.sleep(0.005)

    engine.manager.release_all(new_txn.attempt_id)
    new_txn.abort(reason="scenario-cleanup")
    report = validate_committed_history(engine.recorder)
    validate_memory_bounds(engine)

    passed = (
        gen_locked == 0
        and rebuilt.generation == 1
        and current_gen == 2
        and len(covered_children) == 2
        and conflict_seen
        and granted is not None
        and report.serializable
    )
    return check(
        "incident-new-range-coverage",
        "Old range predicate covers keys/ranges appearing after rebuild/split",
        passed,
        f"lock gen={gen_locked}, maintenance advanced to gen={current_gen}; "
        f"cross-gen insert of new key 7 conflicted={conflict_seen}, "
        f"woke after release={granted is not None}; oracle cycles="
        f"{len(report.cycles)}",
        {
            "lock_generation": gen_locked,
            "current_generation": current_gen,
            "partition_children_covering_predicate": len(covered_children),
            "cross_generation_conflict": conflict_seen,
            "waiter_woke": granted is not None,
            "oracle_cycles": len(report.cycles),
        },
    )


# ----------------------------------------------------------------------
# Incident scenario 2: old index versions must not block forever
# ----------------------------------------------------------------------
def scenario_stale_generation() -> Dict[str, Any]:
    engine = PredicateLockEngine(retry_backoff=0.0, acquire_timeout=3.0)
    engine.seed({1: "seed"})

    holder = engine.begin()
    holder.put(1, "held-value")  # X point lock held until commit
    old_gen = holder.generation

    for _ in range(3):
        engine.rebuild_index()
    assert engine.catalog.pin_count(old_gen) == 1  # holder still pins gen 0
    latest_gen = engine.catalog.current_generation()

    # A brand-new generation request on a DISJOINT range must be granted
    # immediately: generation mismatch is not a conflict.
    fresh = engine.begin()
    disjoint = engine.manager.try_acquire(
        fresh.attempt_id, Range.point(2), LockMode.EXCLUSIVE, fresh.generation
    )
    disjoint_granted = disjoint is not None and fresh.generation == latest_gen
    fresh.abort(reason="scenario-cleanup")

    # A real blocked waiter on the contended key, with generation switches
    # happening while it waits, must complete after the holder releases.
    outcome: Dict[str, Any] = {}

    def waiter_main() -> None:
        waiter_txn = engine.begin()
        try:
            waiter_txn.put(1, "waiter-value")
            waiter_txn.commit()
            outcome["acquired"] = True
            outcome["final_value"] = engine.store.get(1)
        except Exception as exc:  # noqa: BLE001
            outcome["error"] = f"{type(exc).__name__}: {exc}"
            if not waiter_txn.finished:
                waiter_txn.abort(reason="waiter-error")

    waiter_thread = threading.Thread(target=waiter_main, name="stale-gen-waiter")
    waiter_thread.start()
    time.sleep(0.05)
    engine.rebuild_index()  # switch while the waiter is queued
    time.sleep(0.02)
    holder.commit()  # publishes "held-value", releases X lock
    waiter_thread.join(timeout=10.0)

    thread_finished = not waiter_thread.is_alive()
    engine.health_check()
    validate_memory_bounds(engine)
    stats = engine.manager.stats()

    passed = (
        disjoint_granted
        and thread_finished
        and outcome.get("acquired") is True
        and outcome.get("final_value") == "waiter-value"
        and "error" not in outcome
        and stats.generation_events >= 4
    )
    return check(
        "incident-stale-index-no-permanent-block",
        "Old index generations never cause permanent false blocking",
        passed,
        f"disjoint cross-gen grant={disjoint_granted}; waiter finished="
        f"{thread_finished}, acquired={outcome.get('acquired')}, "
        f"final={outcome.get('final_value')!r}, error={outcome.get('error')}; "
        f"generation wake events={stats.generation_events}",
        {
            "old_generation_pinned": old_gen,
            "latest_generation": latest_gen,
            "disjoint_granted_immediately": disjoint_granted,
            "waiter_acquired": outcome.get("acquired", False),
            "waiter_error": outcome.get("error"),
            "generation_events": stats.generation_events,
        },
    )


# ----------------------------------------------------------------------
# Incident scenario 3: retry + mixed old/new predicates -> write skew
# ----------------------------------------------------------------------
def scenario_write_skew_retry(bookers_per_room: int = 4,
                               rooms: int = 6,
                               capacity: int = 2,
                               seed: int = 11) -> Dict[str, Any]:
    rng = random.Random(seed)
    engine = PredicateLockEngine(
        retry_backoff=0.001, acquire_timeout=5.0, max_retries=8
    )
    # One seeded reservation per room; capacity allows exactly one more.
    seed_items: Dict[int, str] = {}
    for room in range(rooms):
        seed_items[room * 100 + 1] = f"seed-{room}"
    engine.seed(seed_items)

    results: List[str] = []
    results_lock = threading.Lock()
    errors: List[str] = []
    stop = threading.Event()

    def booker(index: int) -> None:
        room = index % rooms
        slot = index // rooms
        booking_key = room * 100 + 10 + slot  # distinct key per booker
        try:
            def business(txn, room=room, booking_key=booking_key):
                room_range = Range.closed(room * 100 + 1, room * 100 + 99)
                rows = txn.read_range(room_range)
                if len(rows) >= capacity:
                    raise BusinessRejected(f"room {room} at capacity {capacity}")
                txn.put(booking_key, f"booking-{booking_key}")
                return "booked"

            outcome = engine.run(business, max_retries=8)
            with results_lock:
                results.append(outcome)
        except BusinessRejected:
            with results_lock:
                results.append("rejected")
        except Exception as exc:  # noqa: BLE001
            errors.append(f"booker-{index}: {type(exc).__name__}: {exc}")

    def maintenance() -> None:
        step = 0
        try:
            while not stop.is_set():
                kind = step % 3
                if kind == 0:
                    engine.rebuild_index()
                elif kind == 1:
                    _, left, right = engine.split_partition("p0", 600)
                    engine.merge_partitions(left, right, new_pid="p0")
                else:
                    engine.snapshot_query(Range.closed(0, rooms * 100))
                step += 1
                time.sleep(0.003)
        except Exception as exc:  # noqa: BLE001
            errors.append(f"skew-maintenance: {type(exc).__name__}: {exc}")

    booker_threads = [
        threading.Thread(target=booker, args=(i,), name=f"booker-{i}")
        for i in range(rooms * bookers_per_room)
    ]
    maint_thread = threading.Thread(target=maintenance, name="skew-maint",
                                    daemon=True)
    started = time.monotonic()
    for thread in booker_threads:
        thread.start()
    maint_thread.start()
    for thread in booker_threads:
        thread.join(timeout=30.0)
    stop.set()
    maint_thread.join(timeout=5.0)
    elapsed = time.monotonic() - started

    alive = [t.name for t in booker_threads if t.is_alive()]
    oracle = validate_committed_history(engine.recorder)
    engine.health_check()
    memory = validate_memory_bounds(engine)

    # Capacity invariant on the final committed state.
    room_counts = {}
    for room in range(rooms):
        rows = engine.store.scan_range(
            Range.closed(room * 100 + 1, room * 100 + 99)
        )
        room_counts[room] = len(rows)
    capacity_held = all(count <= capacity for count in room_counts.values())
    booked = results.count("booked")
    rejected = results.count("rejected")
    metrics = engine.metrics.snapshot()

    passed = (
        not alive
        and not errors
        and oracle.serializable
        and capacity_held
        and metrics["logical_failed"] == 0
        and booked + rejected == rooms * bookers_per_room
    )
    return check(
        "incident-retry-write-skew",
        "Retry with fresh generation/predicates prevents write skew",
        passed,
        f"booked={booked}, business-rejected={rejected}, errors={len(errors)}, "
        f"alive={alive}, oracle cycles={len(oracle.cycles)}, "
        f"room_counts={room_counts} (cap {capacity}), "
        f"deadlock cycles resolved={engine.manager.stats().deadlock_cycles}, "
        f"elapsed={elapsed:.2f}s",
        {
            "booked": booked,
            "rejected": rejected,
            "room_counts": room_counts,
            "capacity": capacity,
            "oracle_cycles": len(oracle.cycles),
            "logical_failed": metrics["logical_failed"],
            "deadlock_cycles": engine.manager.stats().deadlock_cycles,
            "attempt_aborts": metrics["attempt_aborts"],
            "abort_reasons": metrics["abort_reasons"],
            "memory_peak_locks": memory["predicate_locks_peak"],
            "memory_peak_waiters": memory["waiters_peak"],
            "errors": errors[:5],
        },
    )


# ----------------------------------------------------------------------
# Randomized chaos suite
# ----------------------------------------------------------------------
def run_chaos_case(seed: int, n_txns: int = 90, workers: int = 5,
                   maintenance: bool = True) -> Dict[str, Any]:
    rng = random.Random(seed)
    partitions = 8
    width = 16
    key_count = partitions * width
    engine = PredicateLockEngine(
        retry_backoff=0.001, acquire_timeout=5.0, max_retries=8
    )
    engine.seed({key: key for key in range(key_count)})
    errors: List[str] = []
    stop = threading.Event()
    per_worker = max(1, n_txns // workers)

    def business(worker_id: int) -> None:
        worker_rng = random.Random(seed * 1009 + worker_id)
        try:
            for _ in range(per_worker):
                part = worker_rng.randrange(partitions)
                lo = part * width
                hi = lo + width
                choice = worker_rng.random()

                def fn(txn, lo=lo, hi=hi, choice=choice,
                       worker_rng=worker_rng):
                    txn.read_range(Range.half_open(lo, hi))
                    if choice < 0.25:
                        txn.read_key(lo + worker_rng.randrange(width))
                    key = lo + worker_rng.randrange(width)
                    if choice < 0.9:
                        txn.put(key, worker_rng.randrange(1 << 20))
                    else:
                        txn.delete(key)
                        txn.put(key, worker_rng.randrange(1 << 20))

                engine.run(fn, max_retries=8)
        except Exception as exc:  # noqa: BLE001
            errors.append(f"worker-{worker_id}: {type(exc).__name__}: {exc}")

    def maintain() -> None:
        maint_rng = random.Random(seed + 31)
        step = 0
        try:
            while not stop.is_set():
                kind = maint_rng.randrange(4)
                if kind == 0:
                    engine.rebuild_index()
                elif kind == 1:
                    boundary = maint_rng.choice([32, 64, 96])
                    _, left, right = engine.split_partition("p0", boundary)
                    engine.merge_partitions(left, right, new_pid="p0")
                elif kind == 2:
                    engine.rebuild_index("secondary")
                else:
                    start = maint_rng.randrange(0, key_count - width)
                    generations = engine.catalog.retained_generations()
                    old_gen = (
                        maint_rng.choice(generations[:-1])
                        if len(generations) > 1 and maint_rng.random() < 0.7
                        else None
                    )
                    try:
                        engine.snapshot_query(
                            Range.half_open(start, start + width),
                            generation=old_gen,
                        )
                    except Exception:  # noqa: BLE001 - generation raced eviction
                        engine.snapshot_query(Range.half_open(start, start + width))
                step += 1
                time.sleep(0.004)
        except Exception as exc:  # noqa: BLE001
            errors.append(f"chaos-maintenance: {type(exc).__name__}: {exc}")

    threads = [threading.Thread(target=business, args=(wid,),
                                name=f"chaos-{seed}-w{wid}")
               for wid in range(workers)]
    maint_thread = threading.Thread(target=maintain,
                                   name=f"chaos-{seed}-maint", daemon=True)
    started = time.monotonic()
    for thread in threads:
        thread.start()
    if maintenance:
        maint_thread.start()
    for thread in threads:
        thread.join(timeout=30.0)
    stop.set()
    if maintenance:
        maint_thread.join(timeout=5.0)
    elapsed = time.monotonic() - started

    alive = [t.name for t in threads if t.is_alive()]
    oracle = validate_committed_history(engine.recorder)
    memory = validate_memory_bounds(engine)
    engine.health_check()
    metrics = engine.metrics.snapshot()
    stats = engine.manager.stats()

    ok = (
        not alive and not errors and oracle.serializable
        and metrics["logical_failed"] == 0
    )
    return {
        "seed": seed,
        "ok": ok,
        "elapsed_s": round(elapsed, 3),
        "committed_attempts": len(engine.recorder.committed),
        "aborted_attempts": len(engine.recorder.aborted),
        "logical_committed": metrics["logical_committed"],
        "logical_failed": metrics["logical_failed"],
        "logical_submitted": metrics["logical_submitted"],
        "oracle_cycles": oracle.cycles[:3],
        "conflict_pairs": oracle.conflict_pairs,
        "deadlock_cycles": stats.deadlock_cycles,
        "attempt_aborts": metrics["attempt_aborts"],
        "abort_reasons": metrics["abort_reasons"],
        "errors": errors[:5],
        "alive": alive,
        "memory_peak": {
            "predicate_locks": memory["predicate_locks_peak"],
            "waiters": memory["waiters_peak"],
            "wait_graph_edges": memory["wait_graph_edges_peak"],
            "active_txns": memory["registry"]["active_peak"],
            "retry_records": memory["registry"]["retry_records"],
            "generations": memory["catalog"]["generations"],
            "range_records": memory["catalog"]["range_records"],
        },
    }


def run_chaos_suite(case_count: int = 24) -> Dict[str, Any]:
    cases = [run_chaos_case(seed=1000 + i) for i in range(case_count)]
    passed = sum(1 for case in cases if case["ok"])
    aggregate = {
        "case_count": case_count,
        "cases_passed": passed,
        "cases_failed": case_count - passed,
        "total_committed_attempts": sum(c["committed_attempts"] for c in cases),
        "total_aborted_attempts": sum(c["aborted_attempts"] for c in cases),
        "total_logical_failed": sum(c["logical_failed"] for c in cases),
        "total_logical_submitted": sum(c["logical_submitted"] for c in cases),
        "total_oracle_cycles": sum(len(c["oracle_cycles"]) for c in cases),
        "total_deadlock_cycles": sum(c["deadlock_cycles"] for c in cases),
        "total_attempt_aborts": sum(c["attempt_aborts"] for c in cases),
        "max_memory_peak": {
            key: max(c["memory_peak"][key] for c in cases)
            for key in cases[0]["memory_peak"]
        },
        "failed_cases": [c for c in cases if not c["ok"]],
        "cases": cases,
    }
    aggregate["ok"] = (
        passed == case_count
        and aggregate["total_oracle_cycles"] == 0
        and aggregate["total_logical_failed"] == 0
    )
    return aggregate


# ----------------------------------------------------------------------
# Memory cap boundary checks
# ----------------------------------------------------------------------
def run_boundary_checks() -> List[Dict[str, Any]]:
    checks: List[Dict[str, Any]] = []

    # 1) predicate lock cap
    try:
        eng = PredicateLockEngine(max_predicate_locks=2, retry_backoff=0.0)
        txn = eng.begin()
        txn.put(1, 1)
        txn.put(2, 2)
        txn.put(3, 3)  # third granted lock exceeds cap
        checks.append(check("boundary-predicate-lock-cap",
                            "Predicate lock count has a hard cap", False,
                            "BudgetExceeded not raised"))
        txn.abort()
    except BudgetExceeded as exc:
        checks.append(check("boundary-predicate-lock-cap",
                            "Predicate lock count has a hard cap",
                            exc.resource == "granted predicate/key locks",
                            str(exc), {"used": exc.used, "cap": exc.cap}))

    # 2) waiter queue cap
    try:
        eng = PredicateLockEngine(max_waiters=1, retry_backoff=0.0)
        holder = eng.begin()
        holder.put(1, "h")
        w1 = eng.begin()
        assert eng.manager.try_acquire(w1.attempt_id, Range.point(1),
                                      LockMode.EXCLUSIVE, w1.generation) is None
        w2 = eng.begin()
        eng.manager.try_acquire(w2.attempt_id, Range.point(1),
                                LockMode.EXCLUSIVE, w2.generation)
        checks.append(check("boundary-waiter-cap",
                            "Wait queue length has a hard cap", False,
                            "BudgetExceeded not raised"))
        holder.abort(); w1.abort(); w2.abort()
    except BudgetExceeded as exc:
        checks.append(check("boundary-waiter-cap",
                            "Wait queue length has a hard cap",
                            exc.resource.startswith("wait queue"),
                            str(exc), {"used": exc.used, "cap": exc.cap}))

    # 3) wait-for graph edge cap (3 S holders vs 1 X waiter -> 3 edges)
    try:
        eng = PredicateLockEngine(max_wait_graph_edges=2, retry_backoff=0.0)
        holders = []
        for i in range(3):
            h = eng.begin()
            rec = eng.manager.try_acquire(h.attempt_id, Range.point(1),
                                          LockMode.SHARED, h.generation)
            assert rec is not None
            holders.append(h)
        waiter = eng.begin()
        eng.manager.try_acquire(waiter.attempt_id, Range.point(1),
                                LockMode.EXCLUSIVE, waiter.generation)
        checks.append(check("boundary-wait-graph-cap",
                            "Wait-for graph edge count has a hard cap", False,
                            "BudgetExceeded not raised"))
        for h in holders:
            h.abort()
        waiter.abort()
    except BudgetExceeded as exc:
        checks.append(check("boundary-wait-graph-cap",
                            "Wait-for graph edge count has a hard cap",
                            exc.resource.startswith("wait-for graph"),
                            str(exc), {"used": exc.used, "cap": exc.cap}))

    # 4) active transaction cap
    try:
        eng = PredicateLockEngine(max_active_txns=2, retry_backoff=0.0)
        t1 = eng.begin(); t2 = eng.begin()
        eng.begin()
        checks.append(check("boundary-active-txn-cap",
                            "Active transaction attempts have a hard cap",
                            False, "TxnLimitExceeded not raised"))
        t1.abort(); t2.abort()
    except TxnLimitExceeded as exc:
        checks.append(check("boundary-active-txn-cap",
                            "Active transaction attempts have a hard cap",
                            exc.resource == "active transaction attempts",
                            str(exc), {"used": exc.used, "cap": exc.cap}))

    # 5) retry record ring cap
    eng = PredicateLockEngine(max_retry_records=3, retry_backoff=0.0)
    for i in range(5):
        eng.registry.record_retry("L", i, "DeadlockVictim")
    retry_len = eng.registry.stats()["retry_records"]
    checks.append(check("boundary-retry-record-cap",
                         "Retry transaction records have a real ring cap",
                         retry_len == 3, f"retry records retained={retry_len} (cap 3)",
                         {"retry_records": retry_len, "cap": 3}))

    # 6) historical range record cap + generation eviction
    eng = PredicateLockEngine(max_range_records=5, max_generations=3,
                              retry_backoff=0.0)
    for _ in range(10):
        eng.rebuild_index()
    change_len = len(eng.catalog.changes())
    gen_after_eviction = eng.catalog.current_generation()
    checks.append(check("boundary-history-range-cap",
                        "Historical range records and old generations are bounded",
                        change_len == 5 and gen_after_eviction == 10
                        and eng.catalog.view(0) is None,
                        f"range records={change_len} (cap 5), current gen="
                        f"{gen_after_eviction}, gen0 retained="
                        f"{eng.catalog.view(0) is not None}",
                        {"range_records": change_len, "cap": 5,
                         "current_generation": gen_after_eviction}))

    # 7) snapshot pin cap
    try:
        eng = PredicateLockEngine(max_snapshots=2, retry_backoff=0.0)
        eng.store.take_snapshot()
        eng.store.take_snapshot()
        eng.store.take_snapshot()
        checks.append(check("boundary-snapshot-cap",
                            "Pinned old snapshots have a hard cap", False,
                            "BudgetExceeded not raised"))
    except BudgetExceeded as exc:
        checks.append(check("boundary-snapshot-cap",
                            "Pinned old snapshots have a hard cap",
                            exc.resource == "pinned data snapshots",
                            str(exc), {"used": exc.used, "cap": exc.cap}))

    # 8) memory validator passes on a healthy engine
    eng = PredicateLockEngine(retry_backoff=0.0)
    eng.seed({i: i for i in range(64)})
    txn = eng.begin()
    txn.read_range(Range.half_open(0, 64))
    txn.put(7, 70)
    txn.commit()
    snap = validate_memory_bounds(eng)
    checks.append(check("boundary-memory-validator-healthy",
                        "Memory validator reports all structures within caps",
                        True,
                        f"peaks locks={snap['predicate_locks_peak']} "
                        f"waiters={snap['waiters_peak']} "
                        f"edges={snap['wait_graph_edges_peak']}",
                        {"memory": {k: snap[k] for k in (
                            "predicate_locks_peak", "waiters_peak",
                            "wait_graph_edges_peak")}}))
    return checks


# ----------------------------------------------------------------------
# Top-level acceptance
# ----------------------------------------------------------------------
def run_acceptance(
    output: Optional[str | Path] = None,
    *,
    quick: bool = False,
    chaos_cases: Optional[int] = None,
    bench_duration: Optional[float] = None,
    bench_rounds: Optional[int] = None,
) -> Dict[str, Any]:
    started = time.monotonic()
    checks: List[Dict[str, Any]] = []

    checks.append(scenario_new_range_coverage())
    checks.append(scenario_stale_generation())
    checks.append(scenario_write_skew_retry())

    case_count = chaos_cases if chaos_cases is not None else (4 if quick else 24)
    chaos = run_chaos_suite(case_count)
    checks.append(check(
        "chaos-suite",
        f"Seeded concurrent chaos suite ({case_count} cases, maintenance)",
        chaos["ok"],
        f"passed={chaos['cases_passed']}/{chaos['case_count']}, "
        f"committed attempts={chaos['total_committed_attempts']}, "
        f"oracle cycles={chaos['total_oracle_cycles']}, "
        f"unresolved logical failures={chaos['total_logical_failed']}, "
        f"deadlock cycles resolved={chaos['total_deadlock_cycles']}",
        {"aggregate": {k: v for k, v in chaos.items() if k != "cases"},
         "failed_cases": chaos["failed_cases"][:3]},
    ))

    checks.extend(run_boundary_checks())

    from bench.benchmark import run_gate
    gate = run_gate(
        duration=bench_duration if bench_duration is not None else (0.6 if quick else 1.2),
        rounds=bench_rounds if bench_rounds is not None else (2 if quick else 3),
    )
    for gate_check in gate["checks"]:
        checks.append(check(
            f"perf-{gate_check['id']}",
            f"Performance gate: {gate_check['id']}",
            gate_check["passed"], gate_check["detail"],
        ))

    ok = all(item["passed"] for item in checks)
    report = {
        "tool": "serializable-predicate-lock-validator",
        "generated_at": _now_iso(),
        "quick": quick,
        "ok": ok,
        "elapsed_s": round(time.monotonic() - started, 2),
        "headline": {
            "serializability_violations": chaos["total_oracle_cycles"],
            "unrecoverable_deadlocks": chaos["total_logical_failed"],
            "false_abort_rate": max(
                [0.0] + [c["logical_failed"] / max(1, c["logical_committed"] + c["logical_failed"])
                         for c in chaos["cases"]]
            ),
            "throughput_ratio": gate["qps_ratio"],
            "p99_ratio": gate["p99_ratio"],
            "gate_ok": gate["ok"],
        },
        "checks": checks,
        "performance": {
            key: value for key, value in gate.items()
            if key not in ("checks", "baseline_runs", "loaded_runs")
        },
    }

    if output is not None:
        output_path = Path(output)
        output_path.parent.mkdir(parents=True, exist_ok=True)
        output_path.write_text(
            json.dumps(report, indent=2, ensure_ascii=False, default=str),
            encoding="utf-8",
        )
    return report
