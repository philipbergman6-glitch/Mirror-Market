"""The repo's isolation guards (tests/_guards.py), for world/ tests too.

world/tests runs under world/pytest.ini, so tests/conftest.py does not reach it. The same two
guards go up here: no write inside data/history/, no outbound connection. A subprocess is not
covered (the guards patch this interpreter only); the build tests' fake exporters never connect.
"""
from __future__ import annotations

import pytest

from tests import _guards


@pytest.fixture(scope="session", autouse=True)
def _isolation_guards():
    with _guards.block_history_writes(), _guards.block_network():
        yield
