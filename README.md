# serializable-predicate-lock-validator

A stdlib-only Python implementation of a **generation-consistent
serializable range-predicate lock engine** together with an invariant
validator, a deterministic incident/chaos acceptance suite and a
performance gate.

It fixes the three failure modes in the task story:

1. **Old predicate locks missing newly appearing key ranges** -- predicate
   locks are canonical intervals in one stable logical key order, not
   lists of index entries/keys visible at acquisition.  A lock on
   `[0, 10)` keeps conflicting with an insert of key `7` after an index
   rebuild and a partition split introduce new generations/ranges
   (`predicate_lock_validator/ranges.py`,
   `predicate_lock_validator/lock_manager.py`).
2. **Old index versions causing permanent false blocking** -- conflict
   checking is purely spatial on canonical spans and never scoped by
   index/catalog generation.  Lock records carry their generation for
   diagnostics only; a catalog switch broadcasts on the lock condition so
   waiters re-evaluate.  Old generations stay retained only while pinned by
   an active attempt or an old snapshot query and are pruned under a hard
   history cap (`predicate_lock_validator/catalog.py`).
3. **Retry mixing old/new predicates causing write skew** -- every retry
   is a brand-new `TxnAttempt` that pins the *current* catalog generation
   and owns an empty predicate/lock set; the failed attempt is fully
   rolled back (`release_all` + catalog unpin).  The serializability
   oracle rebuilds the committed conflict-precedence graph from lock
   stamps and rejects any cycle
   (`predicate_lock_validator/txn.py`,
   `predicate_lock_validator/validator.py`,
   `predicate_lock_validator/engine.py`).

## Guarantees and measured gates

| Requirement | Mechanism / gate | Result on the reference machine |
| --- | --- | --- |
| Out-of-order / non-serializable results = 0 | Conflict-graph oracle over every committed attempt in deterministic and seeded threaded chaos runs | 0 cycles across 56 unit tests, 24-case acceptance chaos (2160 attempts) and extra heavy chaos |
| Unrecoverable deadlocks = 0 | Wait-for graph cycle detection with stable youngest-victim; victim rolls back and `run` retries; post-run quiescence checks | Every injected barrier cycle resolved; all logical txns commit; no leftover waiters |
| Legitimate business false-abort rate < 0.5% | Automatic fresh-generation retry; false-abort = logical txns failing after all retries | `0.0000%` in the gate and chaos |
| Throughput >= 75% of baseline | Interleaved baseline/loaded median gate (maintenance threads on/off) | ~92-96% ratio |
| P99 increase <= 20% | Median P99 of business-transaction latency, baseline vs loaded | ~0.86-0.94x |
| Real memory caps | Hard caps with `BudgetExceeded` backpressure for predicate locks, wait queue + wait-for graph edges, active retry transactions + retry records, catalog generations + historical range records, plus snapshot/version caps | High-water marks far below caps; boundary tests prove each cap fires |

Numbers are produced by `python3 -m bench.benchmark` and
`python3 run_acceptance.py --strict`; the gate compares medians of
interleaved rounds so a noisy machine cannot fail from one sample.

## Layout

- `predicate_lock_validator/ranges.py` -- `Bound`/`Range` canonical
  intervals with exact endpoint inclusivity and overlap tests.
- `predicate_lock_validator/errors.py` -- abort/timeout/budget exception
  hierarchy.
- `predicate_lock_validator/catalog.py` -- monotonic catalog generations,
  immutable `CatalogView`, ref-counted pins, index rebuild and partition
  split/merge, bounded range-change history and generation pruning.
- `predicate_lock_validator/lock_manager.py` -- S/X span (predicate + key)
  locks, FIFO fairness queue, spatial conflict rule
  (`overlap and at least one X`), wait-for graph, stable victim selection,
  timeouts/cancel/release-all, peak stats and hard budgets.
- `predicate_lock_validator/store.py` -- versioned KV store with
  commit sequences, pinned old snapshots and bounded version retention.
- `predicate_lock_validator/txn.py` -- `TxnAttempt` (one pinned
  generation, staged writes), `TxnRegistry` caps, retry ring, metrics and
  history recorder.
- `predicate_lock_validator/engine.py` -- `PredicateLockEngine` facade,
  `run(fn)` retry loop with fresh attempts, maintenance actors and
  old-snapshot queries.
- `predicate_lock_validator/validator.py` -- serializability oracle
  (conflict graph + cycle detection) and memory-bound validation.
- `predicate_lock_validator/acceptance.py` -- the three incident
  reproductions, seeded chaos suite, cap boundary checks and the
  strict acceptance report.
- `bench/benchmark.py` -- baseline/loaded performance and safety gate.
- `tests/` -- 56 `unittest` tests (also collected by pytest).
- `run_acceptance.py` -- CLI for the acceptance report.
- `run_checks.sh` -- runs compile checks, the full test suite, the
  strict acceptance suite and the performance gate.

## Quick start

```sh
python3 --version            # Python 3.11+ (developed on 3.14), stdlib only

python3 -m unittest discover -s tests -p 'test_*.py' -v

python3 run_acceptance.py --output artifacts/predicate-lock-acceptance.json --strict

python3 -m bench.benchmark --duration 1.5 --rounds 5 \
  --output artifacts/benchmark-report.json

# Or everything at once:
./run_checks.sh
```

`pytest tests/` works as well (the tests are `unittest.TestCase` based and
`conftest.py` puts the repository root on `sys.path`).

## Using the API

```python
from predicate_lock_validator import PredicateLockEngine, Range

engine = PredicateLockEngine()          # all caps/timeouts have safe defaults
engine.seed({i: i for i in range(128)})

def business(txn):
    # One consistent catalog generation for this whole attempt.
    rows = txn.read_range(Range.half_open(0, 16))   # S predicate lock
    txn.put(7, sum(v for _, v in rows))             # X key lock + staged write
    return len(rows)

engine.run(business)                    # automatic fresh-generation retry

engine.rebuild_index()                  # index rebuild -> new catalog gen
engine.split_partition("p0", 64)       # partition change -> new ranges
engine.snapshot_query(Range.half_open(0, 16))  # old snapshot read

from predicate_lock_validator.validator import validate_committed_history
report = validate_committed_history(engine.recorder)
assert report.serializable
```

Manual attempts are available for deterministic scripts:

```python
txn = engine.begin()                    # pins the current catalog view
txn.read_range(Range.closed(0, 100))
# ... engine.manager.try_acquire(...) for scripted interleavings ...
txn.commit()                            # or txn.abort(reason=...)
```

## Design notes

- **One generation per attempt.** `begin()` pins a `CatalogView`; every
  lock stamp records that generation and the attempt never sees another
  one. `run()` re-executes the business function from scratch on any
  `SerializationFailure` (deadlock victim, wait timeout, explicit conflict)
  with a new id, new pin and empty lock set.
- **Correct conflict rule.** A lock conflicts iff spans overlap and at
  least one mode is X. Point locks are closed singleton ranges, so an
  insert of a not-yet-existing key inside a held S predicate is detected
  as a point-vs-range conflict (phantom protection).
- **No generation-scoped lock resources.** The wait graph and queues are
  global over canonical spans; a rebuild never abandons waiter state. The
  catalog listener wakes blocked acquirers on every switch.
- **Deadlock handling.** Cycle detection runs after every enqueue; the
  victim is the cycle member with the largest registration sequence (a
  stable, schedule-independent rule). The victim gets
  `DeadlockVictim`, its attempt rolls back, and the runner retries it.
  Cycle resolution is always progress-making because removing the victim's
  queued request breaks the cycle and its rollback releases held locks.
- **Bounded memory, not unbounded growth.** Configurable hard caps raise
  `BudgetExceeded`/`TxnLimitExceeded` (backpressure) instead of growing:
  granted locks, queue waiters, graph edges, active attempts, retry
  records (ring), catalog generations (pin-aware pruning) and range
  history (ring), plus data versions and pinned snapshots.
- **Old snapshot queries** pin both a data commit horizon and (optionally)
  an older catalog generation; they read versioned history and release all
  pins, so long queries cannot grow history without bound.

## Test coverage

- Range endpoint/overlap algebra and boundary semantics.
- Lock conflict matrix, phantom conflicts, FIFO wake-up, timeout/cancel,
  reentrancy, budgets and peak stats.
- Deterministic deadlock cycle victim selection and real-thread
  barrier-rendezvoused deadlock/retry resolution (repeated).
- Catalog generation pins/pruning/history caps and split/merge union
  preservation; store snapshot consistency and version GC caps.
- The three incident scenarios as executable assertions.
- Serializability oracle cycle detection on synthetic and real histories.
- Retry fresh-generation/empty-lock semantics, exhaustion and
  non-retryable business exceptions.
- 12-thread hot-key fan-out queue cascade and seeded multi-threaded chaos
  with rebuild/split/merge/snapshot maintenance.
- CLI/acceptance subprocess smoke tests and strict JSON report.

The acceptance runner writes a full JSON report (checks, per-case chaos
results, memory peaks and gate metrics) to
`artifacts/predicate-lock-acceptance.json`; the benchmark writes
`artifacts/benchmark-report.json`.
