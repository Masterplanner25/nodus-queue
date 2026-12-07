# nodus-queue — Claude instructions

## What this is, and where it sits

A job queue: `QueueJobPayload`, an in-process `InMemoryQueueBackend`, a Redis
`RedisQueueBackend` (LPUSH/BRPOP, Lua capacity guard, in-flight tracking, delayed jobs,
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
- Open issue #1 (topic pub/sub and broker backends) records what this package does not do:
  it answers the job-queue half of Nodus#84, not the fan-out half.

## Running and testing

```powershell
cd C:\dev\nodus-queue
& "C:/dev/Coding Language/.venv/Scripts/python.exe" -m pytest -q --ignore=tests/test_redis_backend.py
```

The language repo's `.venv` has this package installed editable.

**CI** (`.github/workflows/ci.yml`, one job named `test`) runs on every push and PR:
ruff, mypy, the **whole** suite (Redis backend file included, with `fakeredis[lua]`) on
3.11, 3.12 and 3.13, a build plus `twine check`, and a smoke test of the installed wheel
with no extras (no `redis`; `get_queue()` falls back to memory; `RedisQueueBackend`'s
first parameter is still `url`, which nodus-sdk passes positionally). `test` is the
required status check on `main`; rename the job and the protection rule must change
with it.

**Why `--ignore=tests/test_redis_backend.py`.** Those tests do not talk to a Redis server;
they run `RedisQueueBackend` against `fakeredis`. But the backend uses Lua scripts
(`EVALSHA`), and fakeredis only implements them with the `lupa` package installed
(`fakeredis[lua]`, as the test file's docstring says). The `dev` extra in `pyproject.toml`
pins plain `fakeredis>=2.0.0`, without `[lua]`, so in an environment built from it (and in
the language repo's `.venv`) every Lua-using test fails with
`ResponseError: unknown command 'evalsha'`. The file skips only when fakeredis is missing
entirely. To run the Redis tests, install `fakeredis[lua]` into a venv first; on this
machine, check that `lupa`'s native module actually imports (Windows Application Control
blocks unfamiliar DLLs).

`CONTRIBUTING.md` says this too (fixed 2026-12-05). With `lupa` added via
`pip install --target` and put on `PYTHONPATH`, all 14 tests in the file pass.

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
- `InMemoryQueueBackend` must stay a drop-in for `RedisQueueBackend`: same
  `DistributedQueueBackend` protocol (CONTRIBUTING.md).
- `tmp_demo/` and `.nodus/` are gitignored artefacts; do not commit them.

## Version: one place

`pyproject.toml` (`version =`). There is no `__version__` in the package and no test pins
the version. `README.md` and `llms.txt` carry a status line naming the version; update them
when releasing.

## Release

Published on PyPI by hand; no tags or GitHub releases exist for past versions.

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
