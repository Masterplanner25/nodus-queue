"""Redis backend tests using fakeredis.

Needs fakeredis[lua], which the dev extra installs (#7). Skips when fakeredis
is missing, and when lupa is: without it fakeredis cannot run the backend's
Lua scripts, and 13 of these tests used to fail with "unknown command
'evalsha'". CI asserts lupa imports, so it never takes that skip.
"""
from __future__ import annotations

import json
import threading
import time
from unittest.mock import MagicMock

import pytest

from nodus_queue import QueueJobPayload, QueueMetrics, QueueSaturatedError

fakeredis = pytest.importorskip("fakeredis", reason="fakeredis not installed")
pytest.importorskip(
    "lupa",
    reason="fakeredis runs the backend's Lua scripts only with lupa; "
    "pip install -e '.[dev]' installs fakeredis[lua] (#7)",
)

try:
    import fakeredis.aioredis  # noqa: F401
except ImportError:
    pass


def _job(job_id: str = "j1", task: str = "t") -> QueueJobPayload:
    return QueueJobPayload(job_id=job_id, task_name=task)


def _make_backend(max_queue_size: int | None = None, metrics=None):
    """Build a RedisQueueBackend wired to a fakeredis instance."""
    from nodus_queue import RedisQueueBackend

    fake_redis = fakeredis.FakeRedis(decode_responses=True)

    backend = RedisQueueBackend.__new__(RedisQueueBackend)
    backend._redis = fake_redis
    backend._queue_name = "test:jobs"
    backend._max_queue_size = max_queue_size or 100
    backend._inflight_key = "test:jobs:inflight"
    backend._delayed_key = "test:jobs:delayed"
    backend._dlq_key = "test:jobs:dead"

    # The backend registers its own scripts, so this cannot miss a new one.
    backend._register_scripts()
    import redis as _r
    backend._redis_exceptions = (
        _r.ConnectionError, _r.TimeoutError, _r.BusyLoadingError
    )
    backend._failure_count = 0
    backend._open_until = 0.0
    backend._circuit_breaker_threshold = 5
    backend._circuit_breaker_open_seconds = 30.0
    backend._metrics = metrics or QueueMetrics()
    return backend


# ── Basic lifecycle ───────────────────────────────────────────────────────────

def test_enqueue_and_dequeue():
    q = _make_backend()
    q.enqueue(_job("j1"))
    result = q.dequeue(timeout=0)
    assert result is not None
    assert result.job_id == "j1"


def test_dequeue_returns_none_when_empty():
    q = _make_backend()
    result = q.dequeue(timeout=0)
    assert result is None


def test_job_added_to_inflight_on_dequeue():
    q = _make_backend()
    q.enqueue(_job("j1"))
    q.dequeue(timeout=0)
    assert q._redis.hget(q._inflight_key, "j1") is not None


def test_ack_removes_from_inflight():
    q = _make_backend()
    q.enqueue(_job("j1"))
    q.dequeue(timeout=0)
    q.ack("j1")
    assert q._redis.hget(q._inflight_key, "j1") is None


def test_fail_moves_to_dlq():
    q = _make_backend()
    q.enqueue(_job("j1"))
    q.dequeue(timeout=0)
    q.fail("j1", error="boom")
    assert q.get_dlq_depth() == 1
    entries = q.peek_dead_letters(1)
    assert entries[0]["job_id"] == "j1"
    assert entries[0]["error"] == "boom"


# ── Saturation ────────────────────────────────────────────────────────────────

def test_saturation_raises():
    q = _make_backend(max_queue_size=2)
    q.enqueue(_job("j1"))
    q.enqueue(_job("j2"))
    with pytest.raises(QueueSaturatedError):
        q.enqueue(_job("j3"))


# ── Delayed enqueue ───────────────────────────────────────────────────────────

def test_enqueue_delayed_and_process():
    q = _make_backend()
    # Set execute_at to the past so it's immediately ready
    job = _job("j-delayed")
    raw = job.to_json()
    import time as _time
    past_ts = _time.time() - 10
    q._redis.zadd(q._delayed_key, {raw: past_ts})

    promoted = q.process_delayed_jobs()
    assert promoted == 1
    result = q.dequeue(timeout=0)
    assert result is not None
    assert result.job_id == "j-delayed"


# ── Stale job recovery ────────────────────────────────────────────────────────

def test_requeue_stale_jobs():
    q = _make_backend()
    q.enqueue(_job("j1"))
    q.dequeue(timeout=0)
    # Manually set dequeued_at to the past
    entry = json.loads(q._redis.hget(q._inflight_key, "j1"))
    entry["dequeued_at"] = "2020-01-01T00:00:00+00:00"
    q._redis.hset(q._inflight_key, "j1", json.dumps(entry))

    requeued = q.requeue_stale_jobs(timeout_seconds=1)
    assert requeued == 1
    assert q._redis.hget(q._inflight_key, "j1") is None
    result = q.dequeue(timeout=0)
    assert result is not None
    assert result.job_id == "j1"


# ── DLQ management ────────────────────────────────────────────────────────────

def test_remove_dead_letter():
    q = _make_backend()
    q.enqueue(_job("j1"))
    q.dequeue(timeout=0)
    q.fail("j1")
    assert q.remove_dead_letter("j1") is True
    assert q.get_dlq_depth() == 0


def test_drain_dead_letters():
    q = _make_backend()
    for i in range(3):
        q.enqueue(_job(f"j{i}"))
        q.dequeue(timeout=0)
        q.fail(f"j{i}")
    assert q.drain_dead_letters() == 3
    assert q.get_dlq_depth() == 0


# ── Metrics ───────────────────────────────────────────────────────────────────

def test_metrics_on_enqueue():
    m = MagicMock(spec=QueueMetrics)
    q = _make_backend(metrics=m)
    q.enqueue(_job("j1"))
    m.on_enqueue.assert_called_once_with("redis", "accepted")


def test_metrics_on_dequeue():
    m = MagicMock(spec=QueueMetrics)
    q = _make_backend(metrics=m)
    q.enqueue(_job("j1"))
    m.reset_mock()
    q.dequeue(timeout=0)
    m.on_dequeue.assert_called_once_with("redis")


def test_metrics_on_failure():
    m = MagicMock(spec=QueueMetrics)
    q = _make_backend(metrics=m)
    q.enqueue(_job("j1"))
    q.dequeue(timeout=0)
    m.reset_mock()
    q.fail("j1", "boom")
    m.on_failure.assert_called_once_with("redis", "job")


def test_get_metrics_shape():
    q = _make_backend()
    q.enqueue(_job("j1"))
    q.dequeue(timeout=0)
    m = q.get_metrics()
    assert m["queue_depth"] == 0
    assert m["in_flight_count"] == 1
    assert m["delayed_jobs"] == 0


# ── Atomic moves (#6) ─────────────────────────────────────────────────────────
# dequeue, fail and requeue_stale_jobs each moved a job in two or three Redis
# calls; a crash between them left it in no key. A crash cannot be produced
# from a test, so each test makes the separate command the old code used for
# the second half raise, which leaves Redis as a crash there would.


def _connection_lost(*args, **kwargs):
    import redis as _r
    raise _r.ConnectionError("connection lost mid-move")


# closes: #6
def test_dequeue_records_in_flight_in_the_same_step_as_the_pop():
    b = _make_backend()
    b.enqueue(_job("J1"))
    b._redis.hset = _connection_lost          # the old second step
    job = b.dequeue(timeout=0)
    assert job is not None and job.job_id == "J1"
    del b._redis.hset
    assert b._redis.llen(b._queue_name) == 0
    assert list(b._redis.hkeys(b._inflight_key)) == ["J1"]
    entry = json.loads(b._redis.hget(b._inflight_key, "J1"))
    assert json.loads(entry["payload"])["job_id"] == "J1"
    assert "dequeued_at" in entry


# closes: #6
def test_fail_moves_in_flight_to_the_dlq_in_one_step():
    b = _make_backend()
    b.enqueue(_job("J1"))
    b.dequeue(timeout=0)
    b._redis.lpush = _connection_lost         # the old third step
    b.fail("J1", "boom")
    del b._redis.lpush
    assert b._redis.hlen(b._inflight_key) == 0
    (entry,) = b.peek_dead_letters(10)
    assert entry["job_id"] == "J1" and entry["error"] == "boom"
    assert json.loads(entry["payload_raw"])["task_name"] == "t"


# closes: #6
def test_requeue_moves_in_flight_back_in_one_step():
    b = _make_backend()
    b.enqueue(_job("J1"))
    b.dequeue(timeout=0)
    time.sleep(0.05)
    b._redis.lpush = _connection_lost         # the old second step
    assert b.requeue_stale_jobs(timeout_seconds=0) == 1
    del b._redis.lpush
    assert b._redis.hlen(b._inflight_key) == 0
    again = b.dequeue(timeout=0)
    assert again is not None and again.job_id == "J1"


# closes: #6
def test_requeue_skips_an_entry_that_changed_since_it_was_read():
    # A second recoverer, or a redelivery of the same job_id, got there first.
    b = _make_backend()
    b.enqueue(_job("J1"))
    b.dequeue(timeout=0)
    stale = b._redis.hget(b._inflight_key, "J1")
    b._redis.hset(b._inflight_key, "J1", stale.replace("dequeued_at", "dequeued_at "))
    moved = b._requeue_stale_script(keys=[b._inflight_key, b._queue_name],
                                    args=["J1", stale, "payload"])
    assert int(moved) == 0
    assert b._redis.llen(b._queue_name) == 0 and b._redis.hlen(b._inflight_key) == 1


# closes: #6
def test_blocking_dequeue_waits_for_a_job():
    b = _make_backend()
    threading.Timer(0.3, lambda: b.enqueue(_job("late"))).start()
    started = time.monotonic()
    job = b.dequeue(timeout=3)
    assert job is not None and job.job_id == "late"
    assert time.monotonic() - started < 2.0
    assert list(b._redis.hkeys(b._inflight_key)) == ["late"]


# closes: #6
def test_blocking_dequeue_returns_none_at_its_timeout():
    b = _make_backend()
    started = time.monotonic()
    assert b.dequeue(timeout=1) is None
    assert 0.9 <= time.monotonic() - started < 2.0


# closes: #6
def test_a_payload_without_a_job_id_is_dead_lettered_not_dropped():
    b = _make_backend()
    b._redis.lpush(b._queue_name, "not json")
    assert b.dequeue(timeout=0) is None
    assert b._redis.llen(b._queue_name) == 0 and b._redis.hlen(b._inflight_key) == 0
    (entry,) = b.peek_dead_letters(10)
    assert entry["payload_raw"] == "not json" and "malformed" in entry["error"]


# closes: #6
def test_a_payload_that_does_not_deserialise_is_dead_lettered_not_redelivered():
    b = _make_backend()
    b._redis.lpush(b._queue_name, json.dumps({"job_id": "J9"}))   # no task_name
    assert b.dequeue(timeout=0) is None
    assert b._redis.hlen(b._inflight_key) == 0
    (entry,) = b.peek_dead_letters(10)
    assert entry["job_id"] == "J9" and "malformed" in entry["error"]
