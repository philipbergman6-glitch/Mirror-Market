"""landed's freight age budget: an issue past it withholds the mod with its reason, never shown as current (#742).

3 Dec 2026 (world-edition run 47071811650): the newest World Perspectives "Grain Vessel Market
Indications" was 19 Nov. WP skipped 26 Nov (Thanksgiving) and posts Thursday's issue after the
09:00 UTC build, so on 4 Dec the issue was 15 days old against a 14-day budget. The exporter entered
no freight, wrote `expires_on: null`, and the build gate failed landed as a malformed file.

The exporter runs in its own interpreter, from the repo root, with requests.get and the PDF reader
faked: the dated PDF URL answers for 19 Nov only, as WP's site did on 3 Dec. Nothing opens the network.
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

FAKE = """
from datetime import date
class Resp:
    content = b"%PDF-fake"
    def __init__(self, code): self.status_code = code
    def raise_for_status(self): pass
def get(url, **kw):
    if "worldperspectives.com" not in url:
        raise AssertionError(f"unexpected fetch {url}")
    return Resp(200 if url.endswith("/transportation-perspectives-19nov2026.pdf") else 404)
M.requests.get = get
M._pdf_text = lambda content, url: "Transportation Perspectives\\n19 November 2026\\nGrain Vessel Market Indications"
def no_ec():
    raise AssertionError("EC fetched before the freight budget was checked")
M.ec_fob = no_ec
"""


@pytest.fixture
def env(tmp_path: Path) -> dict[str, str]:
    db = tmp_path / "e.db"
    sqlite3.connect(db).close()
    return {"MW_DB": str(db), "MW_OUT": str(tmp_path / "out"), "MW_WORK": str(tmp_path / "work")}


def run(code: str, env: dict[str, str], today: str) -> dict:
    prelude = (f"import sys, json; sys.path.insert(0, {str(MODS)!r}); import export_landed as M\n"
               f"M.TODAY = date.fromisoformat({today!r})\n")
    clean = {k: v for k, v in os.environ.items() if not k.startswith("MW_")}
    r = subprocess.run([sys.executable, "-c", "from datetime import date\n" + prelude + FAKE + code], cwd=REPO,
                       env={**clean, **env}, capture_output=True, text=True, timeout=120)
    assert r.returncode == 0, r.stderr[-2000:]
    return json.loads(r.stdout.strip().splitlines()[-1])


def test_an_issue_on_the_last_day_of_its_budget_is_used(env):
    got = run("i = M.wp_issue(); print(json.dumps({'date': i['date'].isoformat(), 'url': i['url']}))",
              env, "2026-12-03")
    assert got == {"date": "2026-11-19",
                   "url": "https://worldperspectives.com/storage/media/transportation-perspectives-19nov2026.pdf"}


def test_an_issue_past_its_budget_withholds_landed_with_the_reason_and_writes_nothing(env):
    got = run("""
try:
    M.main()
    print(json.dumps({"exit": None}))
except SystemExit as e:
    print(json.dumps({"exit": str(e), "written": (M.E.DATA / "landed.json").exists()}))
""", env, "2026-12-04")
    assert got["written"] is False
    reason = got["exit"]
    assert reason is not None
    assert "2026-11-19" in reason and "15 days old" in reason and "14-day budget" in reason, reason
    assert "transportation-perspectives-19nov2026.pdf" in reason, reason
