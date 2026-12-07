# Changelog

Format: [Keep a Changelog](https://keepachangelog.com/en/1.1.0/).
Versioning: [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

---

## [Unreleased]

---

## [0.2.0] — 2026-12-06

**A minor, because two fixes change what callers get.** With `NODUS_REQUIRE_REDIS=true`
and no `REDIS_URL`, `get_queue()` now refuses to start (#4). A blocking Redis
`dequeue(timeout)` polls an atomic script instead of `BRPOP`, so an idle worker can
see a new job up to 0.5 s later, and a malformed payload is dead-lettered instead of
dropped (#6). Also: no job can be lost between Redis keys (#6), the in-memory backend
no longer hangs or drops readmitted jobs at capacity (#5), the `dev` extra runs the
Redis tests (#7), `py.typed`, packaging metadata, and CI. The Redis key layout is
unchanged, so a queue written by 0.1.0 keeps working.

### Added

- **`py.typed`.** The package's annotations are now read by type checkers in projects
  that use it. mypy is clean on the package and runs in CI.

### Changed

- **Packaging metadata.** The license is an SPDX expression (`MIT`) with the license
  file listed; Python 3.13 is declared, as CI now tests it; `Typing :: Typed` and
  Changelog/Issues links are added.

### Fixed

- **#4: `NODUS_REQUIRE_REDIS=true` refuses the in-memory queue when `REDIS_URL` is
  unset.** The flag was read only when `REDIS_URL` was set and Redis unreachable; with
  the variable missing (a typo, a secret not mounted), `get_queue()` returned a
  process-local queue that loses every job on restart, which is what the flag exists
  to prevent. Both paths now raise `RuntimeError` at startup, through one check.
  `force_memory=True` and `TESTING`/`TEST_MODE` still give memory. **Not additive:** a
  process that sets the flag without `REDIS_URL` used to start and now does not.
- **#5: the in-memory backend readmits stale and delayed jobs past capacity, instead of
  hanging or dropping them.** Its inner `queue.Queue` was bounded as well as
  `enqueue()` checking capacity. So `requeue_stale_jobs()` blocked forever on a full
  queue, with the job already out of the in-flight map, and a delayed job whose timer
  fired into a full queue raised `queue.Full` in the timer thread and was lost. The
  inner queue is unbounded now, and capacity is checked once, at admission, under a
  lock, so concurrent `enqueue()` calls can no longer see a raw `queue.Full` either.
  New work is still refused with `QueueSaturatedError`. This matches
  `RedisQueueBackend`, which readmits stale jobs past capacity.
- **#6: the Redis backend moves each job between keys in one atomic step.**
  `dequeue()` popped the job and recorded it in-flight as two commands, `fail()` read,
  removed and dead-lettered it as three, and `requeue_stale_jobs()` removed and re-pushed
  it as two. A worker crash or lost connection in between left the job in no key, where
  nothing could recover it. Each is now one Lua script. A blocking `dequeue(timeout)`
  polls the pop script (50 ms, doubling to 500 ms) instead of `BRPOP`, because a
  script cannot block: an idle worker can wait up to 0.5 s longer for a new job, and
  makes a few Redis calls a second. No minimum Redis version, and the key layout is
  unchanged, so a queue written by 0.1.0 keeps working. A payload that is not JSON
  with a `job_id`, or does not deserialise, is now dead-lettered instead of popped and
  dropped.
- **#7: the `dev` extra installs `fakeredis[lua]`.** It installed plain `fakeredis`,
  which cannot run the Redis backend's Lua scripts, so after `pip install -e ".[dev]"`
  13 of the 14 Redis backend tests failed with `unknown command 'evalsha'`. Without
  `lupa` that test file now skips with a reason instead. Development only: nothing
  installed at runtime changes.

---

## [0.1.0] — 2026-05-31

Initial release.

### Added

(This entry was corrected on 2026-12-05 to match the code that shipped. The
package code has not changed since the initial commit, so the corrections
describe 0.1.0 as released. The original entry named fields and methods that
do not exist.)

- **`QueueJobPayload`** — serialisable job envelope (dataclass). Fields:
  `job_id`, `task_name`, `idempotency_key` (defaults to `job_id`), `context`
  (dict), `retry_metadata` (dict), `enqueued_at` (UTC ISO 8601).
  `to_json()` / `from_json()`; `from_json()` drops unknown fields.

- **`DistributedQueueBackend`** — abstract base class both backends
  implement. Abstract: `enqueue`, `dequeue(timeout=5)`, `ack`,
  `fail(job_id, error="")`, `get_dlq_depth`. With defaults:
  `enqueue_delayed`, `process_delayed_jobs`, `requeue_stale_jobs`,
  `remove_dead_letter`, `drain_dead_letters`, `get_metrics`, `assert_ready`,
  `health_snapshot`.

- **`InMemoryQueueBackend`** — thread-safe in-process backend for dev and
  tests. In-flight tracking, DLQ, `threading.Timer` delayed enqueue, capacity
  limit. Test helpers: `qsize()`, `get_dead_letters()`, `get_inflight_ids()`.

- **`RedisQueueBackend(url, queue_name=..., max_queue_size=None, metrics=None,
  circuit_breaker_threshold=5, circuit_breaker_open_seconds=30.0)`** —
  LPUSH/BRPOP backend. Lua-script capacity guard. In-flight hash for
  visibility-timeout recovery (`requeue_stale_jobs`). Delayed jobs in a sorted
  set, promoted by `process_delayed_jobs()`. `fail()` moves a job straight to
  the DLQ (there is no attempt counting). Retries transient Redis errors with
  tenacity and has a circuit breaker. Requires the `[redis]` extra.

- **`QUEUE_NAME_DEFAULT`** — `"nodus:jobs"`.

- **`QueueMetrics`** — no-op base class; subclass and override hooks to wire
  Prometheus counters/gauges.

- **`QueueSaturatedError`** — raised when a backend rejects work at capacity.

- **`get_queue(*, force_memory=False, metrics=None, on_backend_change=None)`**
  — process-level singleton. Configured from the environment (`REDIS_URL`,
  `NODUS_QUEUE_NAME`, ...). Returns `RedisQueueBackend` when `REDIS_URL` is
  set and reachable, `InMemoryQueueBackend` otherwise.

- **`reset_queue()`** — clears singleton (for test isolation).

- **`validate_queue_backend()`** — raises if backend is unavailable.

- **`get_queue_health_snapshot()`** — returns health dict for monitoring.

- **`attempt_queue_backend_reconnect()`** — tries to restore Redis after
  degraded in-memory fallback.

- **53 tests** across 4 test files. The Redis backend tests
  (`test_redis_backend.py`) run against `fakeredis`, not a live server, and
  need `fakeredis[lua]` for the Lua scripts.

- **One required dependency:** `tenacity>=8.0.0` (retry logic in Redis
  operations). Optional `[redis]` extra adds `redis>=4.0.0`.

[0.2.0]: https://github.com/Masterplanner25/nodus-queue/releases/tag/v0.2.0
[0.1.0]: https://pypi.org/project/nodus-queue/0.1.0/
