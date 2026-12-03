"""chinaimport's USDA FAS flash sales: a listing the CDN serves for the wrong page is retried, then withheld.

3 Dec 2026 (local builds 08:27, 08:33, 13:39 UTC): `FormatChanged: no export-sales items in the FAS
listing` killed the whole mod, and landed with it. Cause: the Azure CDN in front of the FAS newsroom
caches `/newsroom/search` with the query string ignored, so an edge answers our page-1 request with
whatever page last filled it. Some edges held page 71 of the same feed (2019 items, older slugs).

The fixtures are real responses to our exact listing URL, captured 3 Dec 2026 ~14:10 UTC:
  fas_listing_2026-12-03_page1.html   "Currently on page 1" (rendered for USDA's own `_usda_monitor_ts` probe)
  fas_listing_2026-12-03_page71.html  "Currently on page 71", items dated 2019

The exporter runs in its own interpreter with a fake requests.get. Nothing here opens the network.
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
PAGE1 = FIX / "fas_listing_2026-12-03_page1.html"
PAGE71 = FIX / "fas_listing_2026-12-03_page71.html"

# LISTINGS: the listing bodies served in turn (the last one repeats). Any other path is an item page
# ITEM (default: one dated 2019, outside every window, so it is never parsed).
FAKE = """
import json
LISTINGS = [open(p, encoding="utf-8").read() for p in LISTING_PATHS]
LISTINGS = [s.replace(a, b) for s in LISTINGS for a, b in [REPLACE]] if REPLACE else LISTINGS
CALLS = []
class Resp:
    status_code = 200
    def __init__(self, text): self.text = text
    def raise_for_status(self): pass
def get(url, headers=None, timeout=None):
    CALLS.append(url)
    if url == M.FAS_LIST:
        n = sum(1 for u in CALLS if u == M.FAS_LIST)
        return Resp(LISTINGS[min(n, len(LISTINGS)) - 1])
    return Resp(ITEM)
M.requests.get = get
M.FAS_RETRY_PAUSE_S = 0
"""
OLD_ITEM = '<html><time datetime="2019-01-02T09:00:00-05:00">2 Jan 2019</time></html>'


@pytest.fixture
def env(tmp_path: Path) -> dict[str, str]:
    db = tmp_path / "e.db"
    sqlite3.connect(db).close()
    return {"MW_DB": str(db), "MW_OUT": str(tmp_path / "out"), "MW_WORK": str(tmp_path / "work")}


def run_flash(env: dict[str, str], listings: list[Path], *, replace: tuple[str, str] | None = None,
              item: str = OLD_ITEM) -> tuple[dict, list[str], str]:
    prelude = (f"import sys; sys.path.insert(0, {str(MODS)!r}); import export_chinaimport as M\n"
               f"LISTING_PATHS = {[str(p) for p in listings]!r}; REPLACE = {replace!r}; ITEM = {item!r}\n")
    code = "out = M.flash()\nprint(json.dumps({'flash': M.E.plain(out), 'calls': CALLS}))"
    clean = {k: v for k, v in os.environ.items() if not k.startswith("MW_")}
    r = subprocess.run([sys.executable, "-c", prelude + FAKE + code], cwd=REPO, env={**clean, **env},
                       capture_output=True, text=True, timeout=120)
    assert r.returncode == 0, r.stderr[-2000:]
    got = json.loads(r.stdout.strip().splitlines()[-1])
    return got["flash"], got["calls"], r.stderr


def listing_calls(calls: list[str]) -> int:
    return sum(1 for u in calls if "/newsroom/search" in u)


def test_a_page_71_listing_on_every_try_withholds_flash_with_the_page_named_and_loud(env):
    got, calls, err = run_flash(env, [PAGE71])
    assert got["state"] == "n/a"
    assert "page 71" in got["reason"] and "CDN" in got["reason"], got["reason"]
    assert listing_calls(calls) > 1  # retried, not given up at the first edge
    assert "days" not in got and "totals" not in got  # nothing published as "no flash"
    assert "flash sales withheld" in err and "page 71" in err, err  # loud on the build log


def test_a_page_71_edge_is_retried_and_the_page_1_listing_is_used(env):
    got, calls, _ = run_flash(env, [PAGE71, PAGE71, PAGE1])
    assert got["state"] == "ok", got.get("reason")
    assert listing_calls(calls) == 3
    assert got["source"]["listing_tries"] == 3
    # every listed page-1 item was opened
    assert {c.rsplit("/", 1)[-1] for c in calls if "/newsroom/export-sales" in c} >= {
        "export-sales-china-113", "export-sales-spain-2"}


def test_a_page_1_listing_of_another_news_type_is_not_read_as_flash_sales(env):
    # The cache key ignores the query, so a page-1 listing rendered for another filter is just as
    # possible. Its pager links carry the filter it was rendered for.
    got, _, _ = run_flash(env, [PAGE1], replace=("news_type%3A10106", "news_type%3A10101"))
    assert got["state"] == "n/a"
    assert "news_type:10101" in got["reason"], got["reason"]


def test_an_item_page_that_changed_format_withholds_flash_only(env):
    # A listed item inside the window without its FAS-ESR id: a format change, scoped to the section.
    item = '<html><time datetime="2099-01-02T09:00:00-05:00">x</time><p>Private exporters</p></html>'
    got, _, err = run_flash(env, [PAGE1], item=item)
    assert got["state"] == "n/a"
    assert "format changed" in got["reason"] and "FAS-ESR" in got["reason"], got["reason"]
    assert "flash sales withheld" in err, err


def test_the_mod_stays_ok_with_flash_na_when_every_edge_serves_page_71(env):
    prelude = (f"import sys; sys.path.insert(0, {str(MODS)!r}); import export_chinaimport as M\n"
               f"LISTING_PATHS = {[str(PAGE71)]!r}; REPLACE = None; ITEM = {OLD_ITEM!r}\n")
    code = """
M.feedtrade = lambda conn: ({"state": "ok"}, {"state": "ok"})
M.port_spot = lambda conn: {"state": "n/a", "reason": "stub"}
M.crush_status = lambda spot: {"state": "n/a", "reason": "stub"}
M.gacc = lambda: {"state": "ok"}
M.main()
print(open(M.E.DATA / "chinaimport.json", encoding="utf-8").read().replace(chr(10), " "))
"""
    clean = {k: v for k, v in os.environ.items() if not k.startswith("MW_")}
    r = subprocess.run([sys.executable, "-c", prelude + FAKE + code], cwd=REPO, env={**clean, **env},
                       capture_output=True, text=True, timeout=120)
    assert r.returncode == 0, r.stderr[-2000:]  # exit 0: world.build runs landed after it
    got = json.loads(r.stdout.strip().splitlines()[-1])
    assert got["state"] == "ok"
    assert got["premiums"]["state"] == "ok" and got["gacc"]["state"] == "ok"
    assert got["flash"]["state"] == "n/a" and "page 71" in got["flash"]["reason"]
