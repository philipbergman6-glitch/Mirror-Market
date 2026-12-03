"""landed's freight age budget: past it the freight is withheld in its own scope, with its reason (#742).

3 Dec 2026 (world-edition run 47071811650): the newest World Perspectives "Grain Vessel Market
Indications" was 19 Nov. WP skipped 26 Nov (Thanksgiving) and posts Thursday's issue after the
09:00 UTC build, so on 4 Dec the issue was 15 days old against a 14-day budget. The exporter entered
no freight, wrote `expires_on: null`, and the build gate failed the whole mod as a malformed file.

Freight is one input. Past its budget every freight leg is n/a with the reason (issue date, URL, age,
budget); the EC FOB, the duty context and the independent freight checks still publish.

The exporter runs in its own interpreter, from the repo root. requests.get answers the dated WP PDF URL
for 19 Nov only, as WP's site did on 3 Dec; the EC block is the real 25 Nov file's soy row; every other
network or DB read is stubbed. Nothing opens the network.
"""
from __future__ import annotations

import json
import os
import sqlite3
import subprocess
import sys
from pathlib import Path

import pytest
import yaml

REPO = Path(__file__).resolve().parents[2]
MODS = REPO / "world" / "mods"
WP_19NOV = "https://worldperspectives.com/storage/media/transportation-perspectives-19nov2026.pdf"
OWN_REASON = {u["key"]: u["why"] for u in yaml.safe_load((MODS / "landed_register.yml").read_text())["unsourced"]}

FAKE = """
from datetime import date
class Resp:
    content = b"%PDF-fake"
    def __init__(self, code): self.status_code = code
    def raise_for_status(self): pass
def get(url, **kw):
    if "worldperspectives.com" not in url:
        raise AssertionError(f"unexpected fetch {url}")
    return Resp(200 if url == WP_PDF else 404)
M.requests.get = get
M._pdf_text = lambda content, url: "Transportation Perspectives\\n19 November 2026\\nGrain Vessel Market Indications"
EC_URL = "https://circabc.europa.eu/sd/a/2ddd7dcd-dff1-41b5-94b9-6cd207181a3c/oliseeds-world-prices.xlsx"
def col(name, v):
    return {"column": f"Soyabeans - {name}", "usd_t": v, "reason": None, "prev_week": None, "prev_usd_t": None}
M.ec_fob = lambda: {"url": EC_URL, "retrieved_at": M.NOW, "update": date(2026, 11, 26), "week": date(2026, 11, 25),
    "snippet": "stub", "publisher": "European Commission", "max_age_days": 21,
    "by_origin": {"us_gulf": col("US Gulf", 500.82), "ar_up_river": col("Argentina, Up River", 486.49),
                  "br_paranagua": col("Brazil, Paranagua", 501.18), "ua": col("Ukraine", 430.0)}}
def no_usgc(*a):
    raise AssertionError("USGC compared against a withheld table")
M.usgc_check = no_usgc
M.gtr_check = lambda: {"state": "n/a", "reason": "stub"}
M.bpi_check = lambda: {"retrieved_at": M.NOW, "reprints": []}
M.fob_checks = lambda conn, ec, window: []
M.dated_board = lambda conn, dest, window, assumptions, reg_by_id, unsourced: {"rows": [], "unavailable": []}
M.comex_china = lambda conn: {"state": "n/a", "reason": "stub"}
M.china_cnf_check = lambda conn: {"state": "n/a", "reason": "stub"}
"""


@pytest.fixture
def env(tmp_path: Path) -> dict[str, str]:
    db = tmp_path / "e.db"
    sqlite3.connect(db).close()
    return {"MW_DB": str(db), "MW_OUT": str(tmp_path / "out"), "MW_WORK": str(tmp_path / "work")}


def run(code: str, env: dict[str, str], today: str, wp_pdf: str = WP_19NOV) -> dict:
    prelude = ("from datetime import date\nimport sys, json\n"
               f"sys.path.insert(0, {str(MODS)!r}); import export_landed as M\n"
               f"M.TODAY = date.fromisoformat({today!r}); WP_PDF = {wp_pdf!r}\n")
    clean = {k: v for k, v in os.environ.items() if not k.startswith("MW_")}
    r = subprocess.run([sys.executable, "-c", prelude + FAKE + code], cwd=REPO,
                       env={**clean, **env}, capture_output=True, text=True, timeout=120)
    assert r.returncode == 0, r.stderr[-2000:]
    return json.loads(r.stdout.strip().splitlines()[-1])


def test_an_issue_on_the_last_day_of_its_budget_is_used(env):
    got = run("i = M.wp_issue(); print(json.dumps({'date': i['date'].isoformat(), 'withheld': M.freight_withheld(i)}))",
              env, "2026-12-03")
    assert got == {"date": "2026-11-19", "withheld": None}


def test_no_issue_in_the_scan_window_is_a_withheld_reason_not_a_crash(env):
    got = run("print(json.dumps({'withheld': M.freight_withheld(M.wp_issue())}))", env, "2026-12-04", wp_pdf="")
    assert "no World Perspectives issue" in got["withheld"] and "21 days" in got["withheld"], got


def test_past_its_budget_freight_is_withheld_with_the_reason_and_the_rest_publishes(env):
    landed = run("M.main(); print(open(M.E.DATA / 'landed.json', encoding='utf-8').read())", env, "2026-12-04")
    fr = landed["freight"]
    assert fr["state"] == "n/a"
    reason = fr["reason"]
    for part in ("2026-11-19", WP_19NOV, "15 days old", "14-day budget"):
        assert part in reason, reason
    assert fr["routes"] == [] and fr["expires_on"] is None  # no stale rate entered or shown as current
    # Every freight leg on every board is n/a with that reason; nothing is ranked.
    for board in landed["boards"]:
        assert board["ranked_count"] == 0 and board["winner"] is None
        for row in board["rows"]:
            leg = next(g for g in row["legs"] if g["component"] == "ocean_freight")
            assert leg["step"] is None and leg["source"] is None
            assert row["cfr_usd_mt"] is None
            # A route the register names as never published (Paranaguá, Ukraine to China) keeps that reason.
            own = OWN_REASON.get(f"ocean_freight:{row['origin']}:{board['destination']}")
            assert leg["miss"]["why"] == (own or reason), (row["origin"], board["destination"], leg["miss"])
    assert reason in landed["board_window"]["why"]
    # Not freight-dependent: still published.
    assert landed["ec"]["by_origin"]["us_gulf"]["usd_t"] == 500.82
    assert landed["boards"][0]["rows"][0]["fob_leg"]["usd_mt"] is not None
    assert landed["duty_cn"]
    assert landed["freight_checks"]["usgc"] == {"state": "n/a", "reason": reason}
    assert landed["duty_paid"]["state"] == "n/a" and landed["duty_paid"]["reason"] == reason
