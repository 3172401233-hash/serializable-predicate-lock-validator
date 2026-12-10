#!/usr/bin/env bash
# One-command verification for the serializable-predicate-lock-validator.
# Stdlib-only; works with system python3 (3.11+; developed on 3.14).
set -euo pipefail

cd "$(dirname "$0")"

PY="${PYTHON:-python3}"

echo "== compileall =="
"$PY" -m compileall -q predicate_lock_validator bench run_acceptance.py

echo "== unit tests (unittest) =="
"$PY" -m unittest discover -s tests -p 'test_*.py' -v

echo "== acceptance suite (strict) =="
"$PY" run_acceptance.py \
  --output artifacts/predicate-lock-acceptance.json --strict

echo "== performance/safety gate =="
"$PY" -m bench.benchmark \
  --duration "${BENCH_DURATION:-1.5}" \
  --rounds "${BENCH_ROUNDS:-5}" \
  --output artifacts/benchmark-report.json

echo "ALL CHECKS PASSED"
