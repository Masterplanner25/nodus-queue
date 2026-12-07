# Contributing to nodus-queue

## Setup

```bash
git clone https://github.com/Masterplanner25/nodus-queue.git
cd nodus-queue
pip install -e ".[dev]"
```

The Redis backend tests (`tests/test_redis_backend.py`) do not need a Redis
server: they run `RedisQueueBackend` against `fakeredis`. The backend uses Lua
scripts (`EVALSHA`), which fakeredis runs only with the `lupa` package; the
`dev` extra installs `fakeredis[lua]`, so nothing more is needed. If `fakeredis`
or `lupa` is missing, that file is skipped with a reason, so check the skip line
before reading a run as complete.

## Running tests

```bash
# Everything, including the Redis backend tests; -rs lists any skip
pytest tests/ -q -rs

# Without the Redis backend tests
pytest tests/ -q --ignore=tests/test_redis_backend.py
```

## Lint and types

```bash
pip install ruff==0.17.6 mypy
ruff check .                               # rule set stated in pyproject.toml
mypy nodus_queue --ignore-missing-imports  # the package ships py.typed
```

## Code style

- Python 3.11+ (CI runs 3.11, 3.12 and 3.13)
- `InMemoryQueueBackend` must remain a drop-in replacement for
  `RedisQueueBackend` — same `DistributedQueueBackend` protocol
- `QueueMetrics` is a noop base class — override hooks to add Prometheus
- Call `reset_queue()` between tests to clear the singleton
- `tmp_demo/` is excluded from git — do not commit demo artefacts

## Submitting changes

`main` is protected: every change, the maintainer's included, goes through a pull
request, and nothing merges until the `test` check passes on a branch up to date with
`main`.

1. Create a branch from `main` (or from a fork).
2. Add tests for any new behaviour.
3. Add an entry under `[Unreleased]` in `CHANGELOG.md` in the same pull request, for
   any change a user could notice. Reference the issue number.
4. Run the whole suite with no skips, plus ruff and mypy.
5. Open a pull request saying what changes and why. CI (`.github/workflows/ci.yml`)
   runs ruff, mypy, the full suite on Python 3.11, 3.12 and 3.13, a build with
   `twine check`, and a smoke test of the installed wheel with no extras.
