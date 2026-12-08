"""EUDR dates are read from the Commission's current wording (since 4 Dec 2026), in the eu and policy mods.

4 Dec 2026 onward the EC EUDR page stopped saying "Large & medium-sized operators and traders, 30 December
2026" and now says "Large and medium-sized companies, as well as micro and small companies covered by the
EU Timber Regulation (EUTR): 30 December 2026". Both mods hard-failed on the old pattern in every
world-edition run from 4 to 8 Dec.

The fixtures are the page text and the Regulation 2025/2650 Art. 38 sentence as fetched on 8 Dec 2026.
Each exporter runs in its own interpreter (_edition rebinds config.DB_PATH at import) with a fake `get`;
nothing here opens the network.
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
FIX = Path(__file__).resolve().parent / "fixtures"
EC_PAGE = FIX / "eudr_ec_page_2026-12-08.html"
REG = FIX / "eudr_32025R2650_2026-12-08.html"

FAKE = """
class Resp:
    status_code = 200
    encoding = "utf-8"
    def __init__(self, text): self.text = text
def fake_get(url, *a, **k):
    body = REG_BODY if "32025R2650" in url else EC_BODY
    return Resp(open(body, encoding="utf-8").read().replace(OLD, NEW) if OLD else open(body, encoding="utf-8").read())
M.get = fake_get
"""


@pytest.fixture
def env(tmp_path: Path) -> dict[str, str]:
    db = tmp_path / "e.db"
    sqlite3.connect(db).close()
    return {**os.environ, "MW_DB": str(db), "MW_OUT": str(tmp_path / "out"), "MW_WORK": str(tmp_path / "work")}


def run(mod: str, env: dict[str, str], old: str = "", new: str = "") -> subprocess.CompletedProcess:
    code = (f"import sys, json; sys.path.insert(0, {str(MODS)!r}); import {mod} as M\n"
            f"EC_BODY, REG_BODY, OLD, NEW = {str(EC_PAGE)!r}, {str(REG)!r}, {old!r}, {new!r}\n"
            + FAKE + "print(json.dumps(M.eudr(), default=str))")
    return subprocess.run([sys.executable, "-c", code], cwd=REPO, env=env, capture_output=True, text=True)


def test_eu_reads_both_dates_and_the_timber_regulation_clause(env):
    r = run("export_eu", env)
    assert r.returncode == 0, r.stderr
    out = json.loads(r.stdout.strip().splitlines()[-1])
    assert out["state"] == "ok"
    assert out["large_operators_from"] == "2026-12-30"
    assert out["sme_from"] == "2027-06-30"
    assert out["also_from_then"] == "micro and small companies covered by the EU Timber Regulation (EUTR)"


def test_policy_states_the_dates_the_page_says(env):
    r = run("export_policy", env)
    assert r.returncode == 0, r.stderr
    out = json.loads(r.stdout.strip().splitlines()[-1])
    assert out["date"] == "2026-12-30"
    assert "EU Timber Regulation" in out["line"] and "30 Jun 2027" in out["line"]


@pytest.mark.parametrize("mod", ["export_eu", "export_policy"])
def test_a_moved_large_operator_date_still_fails(env, mod):
    r = run(mod, env, old="(EUTR): 30 December 2026", new="(EUTR): 30 June 2027")
    assert r.returncode != 0


def test_policy_fails_when_the_small_enterprise_date_moves(env):
    r = run("export_policy", env, old="(SMEs), 30 June 2027", new="(SMEs), 30 December 2027")
    assert r.returncode != 0
    assert "micro/small date sentence changed" in r.stderr + r.stdout
