# Contributing to nodus-queue

## Setup

```bash
git clone https://github.com/Masterplanner25/nodus-queue.git
cd nodus-queue
pip install -e ".[dev]"
```

The Redis backend tests (`tests/test_redis_backend.py`) do not need a Redis
server: they run `RedisQueueBackend` against `fakeredis`. The backend uses Lua
scripts (`EVALSHA`), and fakeredis implements those only when the `lupa`
package is installed. The `dev` extra installs plain `fakeredis`, without
`lupa`, so install it as well:

```bash
pip install "fakeredis[lua]"
```

Without `lupa`, the 13 Lua-using tests in that file fail with
`unknown command 'evalsha'`. Without `fakeredis` at all, the file is skipped.

## Running tests

```bash
# Everything, including the Redis backend tests (needs fakeredis[lua])
pytest tests/ -q

# Without the Redis backend tests
pytest tests/ -q --ignore=tests/test_redis_backend.py
```

## Code style

- Python 3.11+
- `InMemoryQueueBackend` must remain a drop-in replacement for
  `RedisQueueBackend` — same `DistributedQueueBackend` protocol
- `QueueMetrics` is a noop base class — override hooks to add Prometheus
- Call `reset_queue()` between tests to clear the singleton
- `tmp_demo/` is excluded from git — do not commit demo artefacts

## Submitting changes

1. Fork the repo and create a branch from `main`
2. Add tests for any new behaviour
3. Ensure `pytest tests/ -q --ignore=tests/test_redis_backend.py` passes
4. Open a pull request with a description of what changes and why
