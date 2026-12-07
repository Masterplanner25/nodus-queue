"""What the package declares, checked against what the tests need."""
from __future__ import annotations

import pathlib
import tomllib

import pytest

_PYPROJECT = pathlib.Path(__file__).resolve().parents[1] / "pyproject.toml"


# closes: #7
def test_the_dev_extra_installs_fakeredis_with_lua():
    # RedisQueueBackend registers Lua scripts, and fakeredis runs them only
    # with lupa. Plain fakeredis in the extra left 13 Redis tests failing
    # with "unknown command 'evalsha'" after pip install -e ".[dev]".
    if not _PYPROJECT.is_file():
        pytest.skip("source-tree check; pyproject.toml is not next to the tests")
    dev = tomllib.loads(_PYPROJECT.read_text(encoding="utf-8"))["project"]["optional-dependencies"]["dev"]
    fakeredis = [d for d in dev if d.replace(" ", "").lower().startswith("fakeredis")]
    assert fakeredis, f"the dev extra has no fakeredis: {dev}"
    assert all(d.replace(" ", "").lower().startswith("fakeredis[lua]") for d in fakeredis), fakeredis
