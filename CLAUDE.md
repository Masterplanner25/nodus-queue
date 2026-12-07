# nodus-queue — Claude instructions

## What this is, and where it sits

A job queue: `QueueJobPayload`, an in-process `InMemoryQueueBackend`, a Redis
`RedisQueueBackend` (LPUSH, atomic Lua moves, capacity guard, in-flight tracking, delayed jobs,
DLQ), and the `get_queue()` process singleton that picks between them. Published to
**PyPI** as `nodus-queue`. One required dependency, `tenacity`; `redis` is the `[redis]`
extra.

How it relates to Nodus:

- It does **not** depend on `nodus-lang`, and it is **not** a registered dependent (not in
  `tools/nodus_lang_dependents.json` in `C:\dev\Coding Language`), so nodus-lang's release
  gates never run this suite.
- **nodus-sdk depends on it**: `nodus-sdk[redis]` pulls `nodus-queue[redis]`, and
  `nodus_sdk/bridges/redis.py` constructs `RedisQueueBackend(redis_url)` with the URL as the
  first positional argument. Renaming, reordering or making keyword-only the first parameter
  of `RedisQueueBackend.__init__` breaks that bridge, and nothing here would notice.
  Run nodus-sdk's suite (`C:\dev\nodus-sdk`) after changing the public API.
- **Scope, decided 2026-12-06 (#1):** a job queue only. Topic pub/sub (fan-out) is
  **nodus-events**' `EventBus`, a separate package, and stays out of this one; if it ever
  came here it would be a separate type, never a mode of `dequeue`. No RabbitMQ or Kafka
  backend until a consumer needs one (none did at the decision); `DistributedQueueBackend`
  is the extension point. README "What this is not" states this for users.

## Running and testing

```powershell
cd C:\dev\nodus-queue
& "C:/dev/Coding Language/.venv/Scripts/python.exe" -m pytest -q --ignore=tests/test_redis_backend.py
```

The language repo's `.venv` has this package installed editable.

**CI** (`.github/workflows/ci.yml`, one job named `test`) runs on every push and PR:
ruff, mypy, the **whole** suite (Redis backend file included; it asserts `lupa` imports) on
3.11, 3.12 and 3.13, a build plus `twine check`, and a smoke test of the installed wheel
with no extras (no `redis`; `get_queue()` falls back to memory; `RedisQueueBackend`'s
first parameter is still `url`, which nodus-sdk passes positionally). `test` is the
required status check on `main`; rename the job and the protection rule must change
with it.

**The Redis tests need `lupa`.** They run `RedisQueueBackend` against `fakeredis`, not a
server, and the backend's Lua scripts (`EVALSHA`) run in fakeredis only with `lupa`. The
`dev` extra installs `fakeredis[lua]` (#7; it installed plain `fakeredis` until then, and
13 tests failed with `unknown command 'evalsha'`), and `tests/test_packaging.py` pins
that. Without `lupa`, `tests/test_redis_backend.py` **skips** with a reason, so a local
"passed" can hide 14 tests: read the skip line. The language repo's `.venv` has no
`lupa`. On this machine, check that `lupa`'s native module imports before trusting a
run (Windows Application Control blocks unfamiliar DLLs).

Ruff runs in CI with the rule set stated in `pyproject.toml` (`E4`, `E7`, `E9`, `F`), pinned
to 0.17.6; mypy runs on `nodus_queue`. Both are clean, and the package ships `py.typed`: keep mypy
clean, since type checkers in consuming projects now read these annotations.

## Rules

- **`get_queue()` reads the environment** (`REDIS_URL`, `NODUS_REQUIRE_REDIS`,
  `NODUS_QUEUE_NAME`, `EXECUTION_MODE`, `ENV`, `TESTING`/`TEST_MODE`) and caches the
  backend in a module singleton. Several also accept an `AINDY_*` name as a fallback
  (`AINDY_REQUIRE_REDIS`, `AINDY_QUEUE_NAME`, `AINDY_ASYNC_QUEUE_MAXSIZE`); keep those when
  renaming, since an existing deployment may set only the old name. A test that calls it must pin those variables (the tests use
  `patch.dict(os.environ, {...})`) and call `reset_queue()` afterwards, or a `REDIS_URL` in
  the developer's shell leaks into the run.
- **In `RedisQueueBackend`, a job moves between keys in one Lua script, never in two
  commands** (#6): the list, the in-flight hash and the DLQ must always hold every job a
  crash could strand. `dequeue`, `fail` and `requeue_stale_jobs` used to take two or
  three calls, and a crash between them lost the job. A blocking `dequeue` polls the pop
  script, since scripts cannot block. Register a new script in `_register_scripts()`;
  the test helper calls it too.
- `InMemoryQueueBackend` must stay a drop-in for `RedisQueueBackend`: same
  `DistributedQueueBackend` protocol (CONTRIBUTING.md).
- `tmp_demo/` and `.nodus/` are gitignored artefacts; do not commit them.

## Version: one place

`pyproject.toml` (`version =`). There is no `__version__` in the package and no test pins
the version. `README.md` and `llms.txt` carry a status line naming the version; update them
when releasing.

## Release

Published on PyPI by hand. 0.1.0 has no tag or GitHub release; 0.2.0 is the first
with both (`v0.2.0`).

1. `CHANGELOG.md` `[Unreleased]` → `[X.Y.Z] — date`; bump `pyproject.toml`.
2. Run the suite. PR to `main` and merge it (`main` requires a PR).
3. Clear `dist/` and `build/` (they hold older builds), then `python -m build` from a clean
   tree and `python -m twine check dist/*`.
4. `python -m twine upload dist/nodus_queue-X.Y.Z*`. The account-scoped token lives in
   `~/.pypirc`. **Never write a token into any file in any repo.**
5. Tag `vX.Y.Z` and create the GitHub release **only after** the upload succeeds.
6. Confirm with `python -m pip install nodus-queue==X.Y.Z` in a fresh venv. PyPI's JSON API
   and simple index lag for minutes after an upload; that is not a failed upload.

## Repo mechanics

- **Default branch is `main`**, protected: a PR, the `test` check passing on an up-to-date
  branch, admins included; no force-push or deletion. Branches delete on merge. Branch,
  PR, the user merges.
- Commit with the `Co-Authored-By: Claude <model you are running> <noreply@anthropic.com>`
  trailer.
- A commit or PR body with `fix`/`close`/`resolve` before `#N` closes issue N on merge, even
  after "not". Only use them for issues the change resolves.
- `CHANGELOG.md` entries go in `[Unreleased]` in the same PR as the change.
- `Session Handoff Summary.md` at the root is gitignored: local notes on where work
  stopped, never committed.
- Write files containing backslashes with the editor tools, not shell heredocs.
