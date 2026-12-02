"""--prev: the prior edition's state reaches EU revisions and policy change flags, and only that.

The exporters are imported in their own interpreter (they rebind config at import), from the repo
root, with world.build's environment. The network calls are replaced by fakes inside that process;
nothing here opens the network.
"""
from __future__ import annotations

import json
import os
import sqlite3
import subprocess
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pytest

REPO = Path(__file__).resolve().parents[2]
MODS = REPO / "world" / "mods"
TODAY = datetime.now(timezone.utc).date()


@pytest.fixture
def env(tmp_path: Path) -> dict[str, str]:
    db = tmp_path / "e.db"
    sqlite3.connect(db).close()
    return {"MW_DB": str(db), "MW_OUT": str(tmp_path / "out"), "MW_WORK": str(tmp_path / "work")}


def prev_bundle(tmp_path: Path, **states: dict) -> Path:
    d = tmp_path / "prev"
    (d / "state").mkdir(parents=True)
    for name, st in states.items():
        (d / "state" / f"{name}.json").write_text(json.dumps(st))
    return d


def run(module: str, code: str, env: dict[str, str]) -> dict:
    prelude = f"import sys, json; sys.path.insert(0, {str(MODS)!r}); import {module} as M; import _edition as E\n"
    clean = {k: v for k, v in os.environ.items() if not k.startswith("MW_")}
    r = subprocess.run([sys.executable, "-c", prelude + code], cwd=REPO, env={**clean, **env},
                       capture_output=True, text=True, timeout=180)
    assert r.returncode == 0, r.stderr[-2000:]
    return json.loads(r.stdout.strip().splitlines()[-1])


# ── EU: revisions against the prior edition's pull log ─────────────────────────────────────────
EU_FAKE = """
my = M.my_label(M.TODAY)
def rows(product, year, until):
    return [{"marketingYear": year, "week": w, "partnerCode": "US", "partner": "United States",
             "product": product, "kgEquivalent": 1_000_000.0} for w in range(1, 11)]
M.taxud_rows = rows
out = M.imports(E.read_state("eu"))
print(json.dumps({"my": my, "revision": [s["revision"] for s in out["series"]],
                  "log": out["pull_log"], "prior": E.prior_note("eu", E.read_state("eu"))}, default=str))
"""


def eu_log(my: str, kg: float) -> dict:
    yday = (datetime.now(timezone.utc) - timedelta(days=1)).isoformat(timespec="seconds")
    entry = {"marketing_year": my, "pulled_at": yday, "through_week": 10, "kg": kg}
    return {"pull_log": {"beans": [entry], "meal": [entry]}, "written_at": yday}


def test_eu_without_a_prior_edition_has_no_revision_and_says_so(env):
    got = run("export_eu", EU_FAKE, env)
    assert got["revision"] == [None, None]
    assert got["prior"]["state"] == "none"
    assert [len(v) for v in got["log"].values()] == [1, 1]  # this pull starts the next edition's log


def test_eu_with_a_prior_edition_measures_the_revision_against_its_pull_log(env, tmp_path):
    my = run("export_eu", "print(json.dumps(M.my_label(M.TODAY)))", env)
    env["MW_PREV"] = str(prev_bundle(tmp_path, eu=eu_log(my, 9_000_000.0)))
    got = run("export_eu", EU_FAKE, env)
    # 10 weeks x 1,000 t now against 9,000 t pulled yesterday for the same weeks: revised up 1,000 t.
    assert [r["delta_t"] for r in got["revision"]] == [1000.0, 1000.0]
    assert got["prior"]["state"] == "ok"
    assert [len(v) for v in got["log"].values()] == [2, 2]


# ── policy: a change stays flagged CHANGE_SHOW_DAYS days through the prior edition's state ──────
POLICY_FAKE = """
at = M.now()
flag = M.change_flag("eudr", "same", "same", at)
print(json.dumps({"flag": flag, "prior": E.prior_note("policy", M.PREV),
                  "state": M.policy_state([{"id": "gmo", "state": "ok", "status": {"last_change": None}},
                                           {"id": "eudr", "state": "n/a", "reason": "down"}])}))
"""


def test_policy_without_a_prior_edition_flags_no_old_change(env):
    got = run("export_policy", POLICY_FAKE, env)
    assert got["flag"] is None
    assert got["prior"]["state"] == "none"
    assert "eudr" not in got["state"]


def test_policy_with_a_prior_edition_keeps_a_recent_change_flagged_and_its_state_through_an_outage(env, tmp_path):
    change = {"at": (TODAY - timedelta(days=2)).isoformat() + "T08:00:00+00:00", "from_hash": "a", "to_hash": "same"}
    prior = {"items": {"eudr": {"list": None, "status": {"last_change": change, "key_dates_hash": "same"}}}}
    env["MW_PREV"] = str(prev_bundle(tmp_path, policy=prior))
    got = run("export_policy", POLICY_FAKE, env)
    assert got["flag"] == change
    assert got["prior"]["state"] == "ok"
    assert got["state"]["eudr"] == prior["items"]["eudr"]  # n/a this run: its history is kept
    assert got["state"]["gmo"] == {"list": None, "status": {"last_change": None, "key_dates_hash": None}}


def test_policy_drops_a_change_older_than_the_show_window(env, tmp_path):
    old = {"at": (TODAY - timedelta(days=30)).isoformat() + "T08:00:00+00:00", "from_hash": "a", "to_hash": "same"}
    prior = {"items": {"eudr": {"list": None, "status": {"last_change": old, "key_dates_hash": "same"}}}}
    env["MW_PREV"] = str(prev_bundle(tmp_path, policy=prior))
    assert run("export_policy", POLICY_FAKE, env)["flag"] is None
