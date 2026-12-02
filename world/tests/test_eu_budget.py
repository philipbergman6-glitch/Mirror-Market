"""export_eu's time budgets: a slow source costs only its own section, and the whole mod fits its timeout.

E1 (2026-12-01): the EC TAXUD gateway answered 45 s read timeouts and HTTP 500s all morning; with
8/6 tries x 45 s per call the mod ran 851 s of world.build's 900 s, and past 900 s the build kills
the whole mod, FX, prices and EUDR with it. Each section now spends at most its own budget.

The exporter runs in its own interpreter (it rebinds config at import), from the repo root, with a
fake clock and a fake requests.get that never answers: every request costs its full timeout. Nothing
here opens the network and nothing sleeps for real.
"""
from __future__ import annotations

import json
import os
import sqlite3
import subprocess
import sys
from pathlib import Path

import pytest

REPO = Path(__file__).resolve().parents[2]
MODS = REPO / "world" / "mods"

# A clock that moves only when the exporter waits: a request that times out costs its timeout, a
# backoff costs its sleep. requests.get never answers.
FAKE = """
import requests
class Clock:
    t = 0.0
    def monotonic(self): return self.t
    def time(self): return self.t
    def sleep(self, s):
        assert s >= 0, s
        self.t += s
clock = Clock()
M.time = clock
calls = []
def never_answers(url, params=None, headers=None, timeout=None, **kw):
    calls.append((url, timeout))
    clock.t += timeout
    raise requests.ReadTimeout(f"Read timed out. (read timeout={timeout})")
M.requests.get = never_answers
"""


@pytest.fixture
def env(tmp_path: Path) -> dict[str, str]:
    db = tmp_path / "e.db"
    sqlite3.connect(db).close()
    return {"MW_DB": str(db), "MW_OUT": str(tmp_path / "out"), "MW_WORK": str(tmp_path / "work")}


def run(code: str, env: dict[str, str]) -> dict:
    prelude = f"import sys, json; sys.path.insert(0, {str(MODS)!r}); import export_eu as M; import _edition as E\n"
    clean = {k: v for k, v in os.environ.items() if not k.startswith("MW_")}
    r = subprocess.run([sys.executable, "-c", prelude + FAKE + code], cwd=REPO, env={**clean, **env},
                       capture_output=True, text=True, timeout=120)
    assert r.returncode == 0, r.stderr[-2000:]
    return json.loads(r.stdout.strip().splitlines()[-1])


def test_a_dead_taxud_costs_at_most_its_budget_and_says_why(env):
    got = run("""
out = M.imports(None)
print(json.dumps({"spent": clock.t, "budget": M.BUDGET_S["imports"], "series": out["series"],
                  "taxud_calls": sum(1 for u, _ in calls if u == M.TAXUD)}))
""", env)
    assert got["spent"] <= got["budget"]
    assert got["budget"] <= 180
    # Both series n/a. Beans carries the source's own failure and the budget that stopped its retries;
    # meal, asked nothing because beans spent the budget, says exactly that and claims no timeout.
    beans, meal = got["series"]
    assert [beans["state"], meal["state"]] == ["n/a", "n/a"]
    assert "EC TAXUD, Soya beans" in beans["reason"] and "Read timed out" in beans["reason"], beans["reason"]
    assert "time budget ran out" in beans["reason"], beans["reason"]
    assert "EC TAXUD, Soya meal" in meal["reason"], meal["reason"]
    assert "time budget ran out after 0 attempt(s)" in meal["reason"], meal["reason"]
    # No last-year query was spent on a product whose current year already failed.
    assert got["taxud_calls"] == 3, got


def test_a_dead_taxud_leaves_fx_prices_and_eudr_published(env, tmp_path):
    got = run("""
M.ecb_rates = lambda: ({"state": "ok", "usd_per_eur": 1.16}, [])
M.ec_prices = lambda rates: {"state": "ok", "series": []}
M.eudr = lambda: {"state": "ok"}
M.main()
d = json.loads((E.DATA / "eu.json").read_text())
print(json.dumps({k: d[k]["state"] for k in ("fx", "prices", "imports", "eudr")}
                 | {"series": [s["state"] for s in d["imports"]["series"]]}))
""", env)
    assert got == {"fx": "ok", "prices": "ok", "imports": "ok", "eudr": "ok", "series": ["n/a", "n/a"]}


def test_the_worst_case_fits_inside_the_build_timeout_with_room(env):
    """Every source dead, every request costing its full timeout: the mod still finishes, all n/a.

    Worst case = the sum of the section budgets (each section stops starting attempts when its
    budget is spent; an attempt's timeout and a backoff are capped at what is left):
        fx 90 + prices 150 + imports 180 + eudr 90 = 510 s  <  900 s world.build timeout.
    """
    sys.path.insert(0, str(REPO))
    from world.build import DEFAULT_TIMEOUT

    got = run("""
M.main()
d = json.loads((E.DATA / "eu.json").read_text())
print(json.dumps({"spent": clock.t, "budgets": M.BUDGET_S,
                  "states": {k: d[k]["state"] for k in ("fx", "prices", "eudr")},
                  "series": [s["state"] for s in d["imports"]["series"]]}))
""", env)
    worst = sum(got["budgets"].values())
    assert worst == 510  # the arithmetic in the docstring; change both together
    assert got["spent"] <= worst
    assert DEFAULT_TIMEOUT - worst >= 300  # room for parsing and a slow first byte, not just the waits
    assert got["states"] == {"fx": "n/a", "prices": "n/a", "eudr": "n/a"}
    assert got["series"] == ["n/a", "n/a"]
