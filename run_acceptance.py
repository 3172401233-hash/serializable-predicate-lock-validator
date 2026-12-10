#!/usr/bin/env python3
"""Command-line entry point for the predicate-lock acceptance suite.

Examples:
    python3 run_acceptance.py --output artifacts/predicate-lock-report.json --strict
    python3 run_acceptance.py --quick
"""

from __future__ import annotations

import argparse
import json
import sys

from predicate_lock_validator.acceptance import run_acceptance


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--output",
        default="artifacts/predicate-lock-acceptance.json",
        help="write the full JSON report to this path (default: artifacts/...)",
    )
    parser.add_argument("--strict", action="store_true",
                        help="exit non-zero if any acceptance check fails")
    parser.add_argument("--quick", action="store_true",
                        help="smaller chaos suite and shorter performance gate")
    parser.add_argument("--chaos-cases", type=int, default=None)
    parser.add_argument("--bench-duration", type=float, default=None)
    parser.add_argument("--bench-rounds", type=int, default=None)
    args = parser.parse_args(argv)

    report = run_acceptance(
        output=args.output,
        quick=args.quick,
        chaos_cases=args.chaos_cases,
        bench_duration=args.bench_duration,
        bench_rounds=args.bench_rounds,
    )

    print(f"acceptance ok={report['ok']} elapsed={report['elapsed_s']}s")
    headline = report["headline"]
    print(
        f"headline: violations={headline['serializability_violations']} "
        f"unrecoverable_deadlocks={headline['unrecoverable_deadlocks']} "
        f"false_abort_rate={headline['false_abort_rate']:.4%} "
        f"throughput_ratio={headline['throughput_ratio']:.2%} "
        f"p99_ratio={headline['p99_ratio']:.2f}x"
    )
    for item in report["checks"]:
        marker = "PASS" if item["passed"] else "FAIL"
        print(f"[{marker}] {item['id']}: {item['detail']}")

    if args.output:
        print(f"report: {args.output}")

    if not report["ok"]:
        print("ACCEPTANCE FAILED", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
