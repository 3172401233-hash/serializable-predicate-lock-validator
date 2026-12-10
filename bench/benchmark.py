"""Performance gate for the generation-consistent predicate lock engine.

The gate interleaves baseline and loaded rounds and compares medians so a
noisy machine cannot decide the result from a single run:

* loaded throughput >= 75% of the baseline (task requirement);
* loaded P99 business-transaction latency <= 1.20x baseline;
* legitimate business false-abort rate < 0.5%;
* zero serializability cycles and zero unrecoverable deadlocks;
* every capped structure stays within its configured memory ceiling.

The measured business workload is partition-affine (each worker owns a
disjoint canonical range) so the numbers isolate the cost of predicate
locking plus concurrent index rebuild / partition change / old snapshot
maintenance; contended/deadlock behavior is covered by the deterministic
chaos and stress suites.

Usage:
    python3 -m bench.benchmark [--duration 2.0] [--rounds 5] [--workers 8]
                              [--output artifacts/benchmark-report.json]
"""

from __future__ import annotations

import argparse
import json
import random
import statistics
import sys
import threading
import time
from pathlib import Path
from typing import Any, Dict, List, Optional

from predicate_lock_validator import LockMode, PredicateLockEngine, Range
from predicate_lock_validator.validator import validate_memory_bounds

PARTITIONS = 8
KEYS_PER_PARTITION = 16
KEYS = PARTITIONS * KEYS_PER_PARTITION

THROUGHPUT_MIN_RATIO = 0.75
P99_MAX_RATIO = 1.20
FALSE_ABORT_MAX = 0.005


def percentile(samples: List[float], pct: float) -> float:
    if not samples:
        return 0.0
    ordered = sorted(samples)
    rank = max(0, min(len(ordered) - 1, int(pct / 100.0 * len(ordered))))
    return ordered[rank]


def _business_fn(rng, partition: int):
    lo = partition * KEYS_PER_PARTITION
    hi = lo + KEYS_PER_PARTITION
    part_range = Range.half_open(lo, hi)

    def fn(txn):
        # Serializable range read: S predicate lock over the whole partition.
        txn.read_range(part_range)
        if rng.random() < 0.5:
            txn.read_key(lo + rng.randrange(KEYS_PER_PARTITION))
        key = lo + rng.randrange(KEYS_PER_PARTITION)
        txn.put(key, rng.randrange(1 << 30))
        return key

    return fn


def run_phase(
    duration: float,
    loaded: bool,
    seed: int,
    workers: int = 8,
    caps: Optional[Dict[str, int]] = None,
) -> Dict[str, Any]:
    """Run one baseline (maintenance off) or loaded (maintenance on) phase."""
    caps = caps or {}
    engine = PredicateLockEngine(
        retry_backoff=0.0,
        acquire_timeout=10.0,
        **caps,
    )
    engine.seed({key: key for key in range(KEYS)})

    # Warm up: populate generations/JIT-less Python caches and ensure the
    # first measured window starts from a steady state.
    warm_rng = random.Random(seed + 10_000)
    for _ in range(120):
        partition = warm_rng.randrange(PARTITIONS)
        engine.run(_business_fn(warm_rng, partition), max_retries=4)

    latencies: List[float] = []
    latency_lock = threading.Lock()
    committed = 0
    count_lock = threading.Lock()
    errors: List[str] = []
    deadline = time.monotonic() + duration
    stop = threading.Event()

    def worker(worker_id: int) -> None:
        nonlocal committed
        worker_rng = random.Random(seed * 7919 + worker_id * 104729)
        # Affinity: worker w owns partition w (disjoint canonical ranges).
        partition = worker_id % PARTITIONS
        try:
            while time.monotonic() < deadline:
                started = time.monotonic()
                engine.run(_business_fn(worker_rng, partition), max_retries=8)
                elapsed = time.monotonic() - started
                with latency_lock:
                    latencies.append(elapsed)
                with count_lock:
                    committed += 1
        except Exception as exc:  # noqa: BLE001 - reported and fail the gate
            errors.append(f"worker-{worker_id}: {type(exc).__name__}: {exc}")

    maintenance: Optional[threading.Thread] = None
    if loaded:
        def maintain() -> None:
            maint_rng = random.Random(seed + 777)
            step = 0
            try:
                while not stop.is_set() and time.monotonic() < deadline + 0.5:
                    kind = step % 4
                    if kind == 0:
                        engine.rebuild_index("primary")
                    elif kind == 1:
                        _, left, right = engine.split_partition("p0", KEYS // 2)
                        engine.merge_partitions(left, right, new_pid="p0")
                    elif kind == 2:
                        engine.rebuild_index("secondary")
                    else:
                        engine.snapshot_query(Range.half_open(0, KEYS))
                    step += 1
                    time.sleep(0.002)
            except Exception as exc:  # noqa: BLE001
                errors.append(f"maintenance: {type(exc).__name__}: {exc}")

        maintenance = threading.Thread(target=maintain, name="maintenance", daemon=True)

    threads = [threading.Thread(target=worker, args=(wid,), name=f"biz-{wid}")
               for wid in range(workers)]
    started_at = time.monotonic()
    for thread in threads:
        thread.start()
    if maintenance is not None:
        maintenance.start()
    for thread in threads:
        thread.join()
    stop.set()
    if maintenance is not None:
        maintenance.join(timeout=5.0)
    elapsed_wall = max(time.monotonic() - started_at, 1e-9)

    memory = validate_memory_bounds(engine)
    engine.health_check()
    metrics = engine.metrics.snapshot()
    manager_stats = engine.manager.stats()

    return {
        "loaded": loaded,
        "seed": seed,
        "workers": workers,
        "duration_s": duration,
        "wall_s": elapsed_wall,
        "committed": committed,
        "qps": committed / elapsed_wall,
        "p50_us": percentile(latencies, 50) * 1e6,
        "p99_us": percentile(latencies, 99) * 1e6,
        "p99": percentile(latencies, 99),
        "samples": len(latencies),
        "errors": errors,
        "false_abort_rate": metrics["false_abort_rate"],
        "logical_failed": metrics["logical_failed"],
        "attempt_aborts": metrics["attempt_aborts"],
        "abort_reasons": metrics["abort_reasons"],
        "deadlock_cycles": manager_stats.deadlock_cycles,
        "generation_events": manager_stats.generation_events,
        "maintenance_steps": metrics["maintenance_steps"],
        "snapshot_queries": metrics["snapshot_queries"],
        "locks_peak": memory["predicate_locks_peak"],
        "waiters_peak": memory["waiters_peak"],
        "graph_edges_peak": memory["wait_graph_edges_peak"],
        "active_peak": memory["registry"]["active_peak"],
        "retry_records": memory["registry"]["retry_records"],
        "generations": memory["catalog"]["generations"],
        "range_records": memory["catalog"]["range_records"],
        "store_versions": memory["store_versions"],
    }


def _median(runs: List[Dict[str, Any]], key: str) -> float:
    return statistics.median(run[key] for run in runs)


def run_gate(
    duration: float = 1.5,
    rounds: int = 5,
    workers: int = 8,
) -> Dict[str, Any]:
    """Interleave baseline/loaded rounds and evaluate every threshold."""
    baseline_runs: List[Dict[str, Any]] = []
    loaded_runs: List[Dict[str, Any]] = []
    for round_no in range(rounds):
        seed = 42 + round_no
        baseline_runs.append(run_phase(duration, loaded=False, seed=seed,
                                        workers=workers))
        loaded_runs.append(run_phase(duration, loaded=True, seed=seed,
                                     workers=workers))

    baseline_qps = _median(baseline_runs, "qps")
    loaded_qps = _median(loaded_runs, "qps")
    baseline_p99 = _median(baseline_runs, "p99")
    loaded_p99 = _median(loaded_runs, "p99")
    qps_ratio = loaded_qps / baseline_qps if baseline_qps else 0.0
    p99_ratio = loaded_p99 / baseline_p99 if baseline_p99 else 1.0
    false_abort_rate = max(run["false_abort_rate"] for run in loaded_runs)
    logical_failed = sum(run["logical_failed"] for run in loaded_runs)
    errors = [err for run in loaded_runs + baseline_runs for err in run["errors"]]
    deadlock_cycles = sum(run["deadlock_cycles"] for run in loaded_runs)

    max_locks = max(run["locks_peak"] for run in loaded_runs)
    max_waiters = max(run["waiters_peak"] for run in loaded_runs)
    max_edges = max(run["graph_edges_peak"] for run in loaded_runs)
    max_active = max(run["active_peak"] for run in loaded_runs)
    max_retry = max(run["retry_records"] for run in loaded_runs)
    max_generations = max(run["generations"] for run in loaded_runs)
    max_range_records = max(run["range_records"] for run in loaded_runs)

    checks = [
        ("throughput", qps_ratio >= THROUGHPUT_MIN_RATIO,
         f"loaded/baseline qps median ratio {qps_ratio:.2%} "
         f"(require >= {THROUGHPUT_MIN_RATIO:.0%}); "
         f"baseline {baseline_qps:.0f} qps, loaded {loaded_qps:.0f} qps"),
        ("p99_latency", p99_ratio <= P99_MAX_RATIO,
         f"P99 ratio {p99_ratio:.2f}x (require <= {P99_MAX_RATIO:.2f}x); "
         f"baseline {baseline_p99*1e6:.0f}us, loaded {loaded_p99*1e6:.0f}us"),
        ("false_abort_rate", false_abort_rate < FALSE_ABORT_MAX,
         f"max logical false-abort rate {false_abort_rate:.4%} "
         f"(require < {FALSE_ABORT_MAX:.2%}); logical failures={logical_failed}"),
        ("zero_runtime_errors", not errors,
         f"worker/maintenance errors={len(errors)}" + (f" e.g. {errors[0]}" if errors else "")),
        ("zero_unrecoverable_deadlocks", logical_failed == 0 and not errors,
         f"detected cycles={deadlock_cycles} (all resolved by victim retry), "
         f"logical failures={logical_failed}"),
        ("memory_predicate_locks", max_locks <= 20_000,
         f"peak granted locks={max_locks} (cap 20000)"),
        ("memory_waiters", max_waiters <= 4_000,
         f"peak waiters={max_waiters} (cap 4000)"),
        ("memory_wait_graph", max_edges <= 200_000,
         f"peak wait-graph edges={max_edges} (cap 200000)"),
        ("memory_retry_txns", max_active <= 512 and max_retry <= 10_000,
         f"peak active={max_active} (cap 512), retry records={max_retry} (cap 10000)"),
        ("memory_history_ranges", max_generations <= 64 + 512 + 64
         and max_range_records <= 4_096,
         f"peak generations={max_generations} (retention bound), "
         f"range records={max_range_records} (cap 4096)"),
    ]
    return {
        "ok": all(passed for _, passed, _ in checks),
        "thresholds": {
            "throughput_min_ratio": THROUGHPUT_MIN_RATIO,
            "p99_max_ratio": P99_MAX_RATIO,
            "false_abort_max": FALSE_ABORT_MAX,
        },
        "baseline_qps_median": baseline_qps,
        "loaded_qps_median": loaded_qps,
        "qps_ratio": qps_ratio,
        "baseline_p99_us_median": baseline_p99 * 1e6,
        "loaded_p99_us_median": loaded_p99 * 1e6,
        "p99_ratio": p99_ratio,
        "false_abort_rate_max": false_abort_rate,
        "logical_failed_total": logical_failed,
        "deadlock_cycles_total": deadlock_cycles,
        "errors": errors,
        "memory_peaks": {
            "predicate_locks": max_locks,
            "waiters": max_waiters,
            "wait_graph_edges": max_edges,
            "active_txns": max_active,
            "retry_records": max_retry,
            "generations": max_generations,
            "range_records": max_range_records,
        },
        "checks": [
            {"id": cid, "passed": passed, "detail": detail}
            for cid, passed, detail in checks
        ],
        "baseline_runs": baseline_runs,
        "loaded_runs": loaded_runs,
    }


def main(argv: Optional[List[str]] = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--duration", type=float, default=1.5)
    parser.add_argument("--rounds", type=int, default=5)
    parser.add_argument("--workers", type=int, default=8)
    parser.add_argument("--output", type=str, default="")
    args = parser.parse_args(argv)

    report = run_gate(duration=args.duration, rounds=args.rounds,
                      workers=args.workers)
    print(f"baseline: qps={report['baseline_qps_median']:.0f} "
          f"p99={report['baseline_p99_us_median']:.0f}us")
    print(f"loaded:   qps={report['loaded_qps_median']:.0f} "
          f"p99={report['loaded_p99_us_median']:.0f}us")
    print(f"qps ratio:  {report['qps_ratio']:.2%} (require >= 75%)")
    print(f"p99 ratio:  {report['p99_ratio']:.2f}x (require <= 1.20x)")
    print(f"false abort: {report['false_abort_rate_max']:.4%} "
          f"(require < 0.50%), logical failures={report['logical_failed_total']}")
    print(f"deadlock cycles resolved: {report['deadlock_cycles_total']}")
    peaks = report["memory_peaks"]
    print("memory peaks: "
          f"locks={peaks['predicate_locks']} waiters={peaks['waiters']} "
          f"edges={peaks['wait_graph_edges']} active={peaks['active_txns']} "
          f"retry={peaks['retry_records']} gens={peaks['generations']} "
          f"range_records={peaks['range_records']}")
    for check in report["checks"]:
        print(f"[{'PASS' if check['passed'] else 'FAIL'}] {check['id']}: {check['detail']}")

    if args.output:
        output_path = Path(args.output)
        output_path.parent.mkdir(parents=True, exist_ok=True)
        serializable = {k: v for k, v in report.items()
                        if k not in ("baseline_runs", "loaded_runs")}
        serializable["baseline_runs"] = _compact_runs(report["baseline_runs"])
        serializable["loaded_runs"] = _compact_runs(report["loaded_runs"])
        output_path.write_text(json.dumps(serializable, indent=2, ensure_ascii=False),
                              encoding="utf-8")
        print(f"report written to {output_path}")

    if report["ok"]:
        print("OK: all performance and safety constraints satisfied")
        return 0
    print("FAILED: performance/safety gate did not pass")
    return 1


def _compact_runs(runs: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
    keep = {"seed", "qps", "p99_us", "committed", "false_abort_rate",
            "logical_failed", "deadlock_cycles", "maintenance_steps",
            "snapshot_queries", "locks_peak", "waiters_peak",
            "graph_edges_peak", "generations", "range_records"}
    return [{k: v for k, v in run.items() if k in keep} for run in runs]


if __name__ == "__main__":
    sys.exit(main())
