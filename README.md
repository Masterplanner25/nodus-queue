# nodus-queue

Distributed job queue with Dead Letter Queue, delayed jobs, in-flight tracking, and visibility-timeout recovery. Redis backend for multi-instance production; in-memory fallback for dev and tests. Zero hard dependencies beyond `tenacity`.

> **Status:** v0.2.0 — published on [PyPI](https://pypi.org/project/nodus-queue/).

## Install

```bash
pip install nodus-queue              # core + in-memory backend
pip install "nodus-queue[redis]"     # + Redis backend
```

## Quickstart

```python
from nodus_queue import QueueJobPayload, get_queue, reset_queue

# In dev/test — in-memory backend (automatic when REDIS_URL is unset)
q = get_queue()

job = QueueJobPayload(job_id="run-123", task_name="agent.run")
q.enqueue(job)

# Worker side
job = q.dequeue(timeout=5)   # blocks up to 5 seconds
if job:
    try:
        # ... process job ...
        q.ack(job.job_id)    # remove from in-flight
    except Exception as e:
        q.fail(job.job_id, str(e))   # move to DLQ
```

## Redis backend

```bash
REDIS_URL=redis://localhost:6379/0
```

```python
from nodus_queue import get_queue

q = get_queue()   # picks up REDIS_URL automatically
```

## Delayed jobs

```python
# Schedule a job to run after 30 seconds
q.enqueue_delayed(job, delay_seconds=30)

# Promote ready jobs (call periodically in Redis mode)
count = q.process_delayed_jobs()
```

## Crash recovery

```python
# On worker startup — re-enqueue jobs stuck in-flight for > 5 minutes
q.requeue_stale_jobs(timeout_seconds=300)
```

## Dead Letter Queue

```python
depth = q.get_dlq_depth()
q.drain_dead_letters()               # clear all
q.remove_dead_letter("job-id-123")  # remove one
```

## Optional Prometheus metrics

```python
from prometheus_client import CollectorRegistry, Counter, Gauge
from nodus_queue import QueueMetrics, get_queue

REGISTRY = CollectorRegistry()
enq = Counter("queue_enqueue_total", "...", ["backend", "outcome"], registry=REGISTRY)

class MyMetrics(QueueMetrics):
    def on_enqueue(self, backend, outcome):
        enq.labels(backend=backend, outcome=outcome).inc()
    # override other hooks as needed

q = get_queue(metrics=MyMetrics())
```

`get_queue()` returns a process-wide singleton, so `metrics` and `on_backend_change` take
effect only on the call that creates it. Once a backend exists they are ignored; call
`reset_queue()` first, or pass them on the first call.

## Backend change callback

```python
def on_change(event: str, payload: dict) -> None:
    print(f"Queue backend changed: {event} {payload}")

q = get_queue(on_backend_change=on_change)
```

The callback fires with `"degraded"` when `REDIS_URL` is set but Redis cannot be reached and
the queue falls back to memory, and with `"recovered"` when
`attempt_queue_backend_reconnect()` restores Redis. It does not fire when `REDIS_URL` is
unset.

## Environment variables

| Variable | Default | Purpose |
|---|---|---|
| `REDIS_URL` | — | Redis connection URL |
| `NODUS_QUEUE_NAME` | `nodus:jobs` | Key prefix for all queue Redis keys (fallback name: `AINDY_QUEUE_NAME`) |
| `NODUS_QUEUE_MAXSIZE` | `100` | Capacity for new work: `enqueue()` and `enqueue_delayed()` raise `QueueSaturatedError` at it. A stale job readmitted by `requeue_stale_jobs()` was already accepted, so it is queued even past the limit, on both backends (fallback names: `MAX_QUEUE_SIZE`, `AINDY_ASYNC_QUEUE_MAXSIZE`) |
| `NODUS_QUEUE_SATURATION_THRESHOLD` | the capacity limit | Reported as `saturation_threshold` in `get_metrics()`; capped at the capacity limit |
| `NODUS_REQUIRE_REDIS` | `false` | `get_queue()` raises `RuntimeError` at startup rather than use the in-memory queue, whether `REDIS_URL` is unset or Redis cannot be reached. `force_memory=True` and test mode still give memory (fallback name: `AINDY_REQUIRE_REDIS`) |
| `EXECUTION_MODE` | `thread` | `distributed` requires `REDIS_URL` |
| `ENV` | — | `production`/`prod` requires `REDIS_URL` |
| `TESTING` / `TEST_MODE` | — | `1`/`true`/`yes` selects the in-memory backend, even when `REDIS_URL` is set |

## What this is not

- **Not topic pub/sub.** `dequeue()` gives each job to exactly one worker (competing
  consumers, with ack, DLQ and visibility-timeout recovery). To publish one message to
  *every* subscriber, use [nodus-events](https://github.com/Masterplanner25/nodus-events)
  (`EventBus`: Redis pub/sub with a local fallback). The two delivery models are
  separate types on purpose; one `dequeue` cannot mean both.
- **No RabbitMQ or Kafka backend.** The backends are Redis and in-memory.
  `DistributedQueueBackend` is the extension point, and `RedisQueueBackend` the worked
  example; a broker backend will be added when a deployment needs one, not before.

## Extracted from

`AINDY/core/distributed_queue.py` in the A.I.N.D.Y. runtime.
