"""chinaimport's 100ppi cross-check: a failed cross-check is withheld with its reason, never fatal (#734).

3 Dec 2026 (world-edition run 47059485177): 100ppi answered the 3 Dec day page before its table was
published, the parser raised FormatChanged, and the raise killed the whole mod, and landed with it.
100ppi is a cross-check only: the port spot, premiums, GACC and flash must still publish.

The fixtures are real pages captured 3 Dec 2026 ~08:37 UTC:
  100ppi_day_2026-12-03.html   the published 3 Dec table (豆粕 3280.00, 豆油 8816.00)
  100ppi_day_unpublished.html  the 4 Dec URL before publication: HTTP 200, table body 暂无数据

The exporter runs in its own interpreter, from the repo root, with a fake requests.Session.
Nothing here opens the network.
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
PUBLISHED = FIX / "100ppi_day_2026-12-03.html"
UNPUBLISHED = FIX / "100ppi_day_unpublished.html"

# One page for every URL. A 10jqka port spot whose China average meal is 3270 CNY/t on 3 Dec.
FAKE = """
from datetime import date
PAGE = open(PAGE_PATH, encoding="utf-8").read() if PAGE_PATH else PAGE_TEXT
class Resp:
    status_code = 200
    def __init__(self, text): self.text, self.encoding = text, None
    def raise_for_status(self): pass
class Cookies:
    def set(self, *a, **k): pass
class Session:
    def __init__(self): self.headers, self.cookies = {}, Cookies()
    def get(self, url, timeout=None): return Resp(PAGE)
M.requests.Session = Session
DAY = date(2026, 12, 3)
SPOT = {"state": "ok", "as_of": DAY, "national_meal": {"date": DAY, "cny_t": 3270.0}}
"""


@pytest.fixture
def env(tmp_path: Path) -> dict[str, str]:
    db = tmp_path / "e.db"
    sqlite3.connect(db).close()
    return {"MW_DB": str(db), "MW_OUT": str(tmp_path / "out"), "MW_WORK": str(tmp_path / "work")}


def run(code: str, env: dict[str, str], *, page: Path | None = None, text: str = "") -> tuple[dict, str]:
    prelude = (f"import sys, json; sys.path.insert(0, {str(MODS)!r}); import export_chinaimport as M\n"
               f"PAGE_PATH = {str(page) if page else ''!r}; PAGE_TEXT = {text!r}\n")
    clean = {k: v for k, v in os.environ.items() if not k.startswith("MW_")}
    r = subprocess.run([sys.executable, "-c", prelude + FAKE + code], cwd=REPO, env={**clean, **env},
                       capture_output=True, text=True, timeout=120)
    assert r.returncode == 0, r.stderr[-2000:]
    return json.loads(r.stdout.strip().splitlines()[-1]), r.stderr


def test_a_published_day_reads_the_meal_and_oil_rows_and_the_gap_to_10jqka(env):
    got, _ = run("print(json.dumps(M.E.plain(M.cross_check(SPOT))))", env, page=PUBLISHED)
    assert got["state"] == "ok"
    assert got["rows"]["豆粕"]["spot_cny_t"] == 3280.0
    assert got["rows"]["豆油"]["spot_cny_t"] == 8816.0
    assert got["meal_vs_10jqka_cny_t"] == 10.0  # 3280 on 100ppi less 3270 on 10jqka


def test_a_day_100ppi_has_not_published_is_withheld_as_not_yet_published(env):
    got, _ = run("print(json.dumps(M.E.plain(M.cross_check(SPOT))))", env, page=UNPUBLISHED)
    assert got["state"] == "n/a"
    assert "not published" in got["reason"] and "2026-12-03" in got["reason"], got["reason"]
    assert "rows" not in got and "meal_vs_10jqka_cny_t" not in got
    assert got["url"].endswith("/sf/day-2026-12-03.html")


def test_an_unrecognised_page_is_withheld_with_the_format_reason_and_said_loudly(env):
    page = "<html><body><table><tr><td>豆粕</td><td>see chart</td></tr></table></body></html>"
    got, err = run("print(json.dumps(M.E.plain(M.cross_check(SPOT))))", env, text=page)
    assert got["state"] == "n/a"
    assert "format changed" in got["reason"] and "豆粕 row did not parse" in got["reason"], got["reason"]
    assert "rows" not in got
    assert "100ppi" in err and "豆粕 row did not parse" in err, err  # loud on the build log


def test_the_mod_stays_ok_and_keeps_its_port_spot_when_100ppi_is_unrecognisable(env):
    got, _ = run("""
M.feedtrade = lambda conn: ({"state": "ok"}, {"state": "ok"})
M.port_spot = lambda conn: SPOT
M.crush_status = lambda spot: {"state": "n/a", "reason": "stub"}
M.gacc = lambda: {"state": "ok"}
M.flash = lambda: {"state": "ok"}
M.main()
print(open(M.E.DATA / "chinaimport.json", encoding="utf-8").read())
""", env, text="<html><body>豆粕 nothing tabular</body></html>")
    assert got["state"] == "ok"
    assert got["port_spot"]["state"] == "ok"
    assert got["cross_check"]["state"] == "n/a"
    assert "format changed" in got["cross_check"]["reason"]
