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
    def __init__(self, text, headers=None): self.text, self.headers = text, headers or {}
    def raise_for_status(self): pass
def get(url, headers=None, timeout=None):
    CALLS.append(url)
    if url == M.FAS_LIST:
        n = sum(1 for u in CALLS if u == M.FAS_LIST)
        return Resp(LISTINGS[min(n, len(LISTINGS)) - 1], LISTING_HEADERS)
    return Resp(ITEMS.get(url.removeprefix(M.FAS), ITEM))
M.requests.get = get
M.FAS_RETRY_PAUSE_S = 0
if NOW:
    class PinnedNow(M.datetime):
        @classmethod
        def now(cls, tz=None):
            return M.datetime.fromisoformat(NOW).astimezone(tz)
    M.datetime = PinnedNow
"""
OLD_ITEM = '<html><time datetime="2019-01-02T09:00:00-05:00">2 Jan 2019</time></html>'
# The 3 Dec page-1 fixture was saved without its headers. Its pager names the request that rendered it,
# USDA's own monitor probe `_usda_monitor_ts=1796166766` = 2026-12-01 23:12:46 UTC, so that is its
# Last-Modified (the header FAS sends is Drupal's render time: probed 8 Dec 2026, see the README).
PAGE1_HEADERS = {"Last-Modified": "Tue, 01 Dec 2026 23:12:46 GMT", "Age": "0"}
PAGE1_CAPTURED = "2026-12-03T14:10:00+00:00"   # 09:10 ET: the window ends Wed 2 Dec


@pytest.fixture
def env(tmp_path: Path) -> dict[str, str]:
    db = tmp_path / "e.db"
    sqlite3.connect(db).close()
    return {"MW_DB": str(db), "MW_OUT": str(tmp_path / "out"), "MW_WORK": str(tmp_path / "work")}


def prelude_for(listings: list[Path], *, replace: tuple[str, str] | None = None, item: str = OLD_ITEM,
                items: dict[str, str] | None = None, headers: dict[str, str] | None = None,
                now: str | None = None) -> str:
    headers = PAGE1_HEADERS if headers is None else headers
    return (f"import sys; sys.path.insert(0, {str(MODS)!r}); import export_chinaimport as M\n"
            f"LISTING_PATHS = {[str(p) for p in listings]!r}; REPLACE = {replace!r}; ITEM = {item!r}\n"
            f"ITEMS = {items or {}!r}; LISTING_HEADERS = {headers!r}; NOW = {now!r}\n")


def run_flash(env: dict[str, str], listings: list[Path], **kw) -> tuple[dict, list[str], str]:
    prelude = prelude_for(listings, **kw)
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
    prelude = prelude_for([PAGE71])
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


def day(got: dict, iso: str) -> dict:
    return next(d for d in got["days"] if d["date"] == iso)


def test_a_day_after_the_listing_snapshot_is_not_checked_never_a_day_without_a_flash(env):
    # The 3 Dec page-1 listing was rendered 1 Dec 23:12 UTC. A run at 3 Dec 14:10 UTC has a window to
    # Wed 2 Dec, whose flashes (released ~08:30 ET) that snapshot could not list.
    got, _, _ = run_flash(env, [PAGE1], now=PAGE1_CAPTURED)
    assert got["state"] == "ok", got.get("reason")
    assert got["window"][1] == "2026-12-02"
    dec2 = day(got, "2026-12-02")
    assert dec2["announcements"] is None and dec2["checked"] is False, dec2
    assert dec2["not_checked"] == "listing snapshot from 2026-12-01 23:12 UTC; flashes since not seen"
    dec1 = day(got, "2026-12-01")  # 10:00 ET on 1 Dec is before the render: covered
    assert dec1["checked"] is True and dec1["announcements"] == []
    assert got["checked_through"] == "2026-12-01"
    assert got["source"]["listing_last_modified"] == "Tue, 01 Dec 2026 23:12:46 GMT"
    assert got["source"]["listing_rendered_at"] == "2026-12-01T23:12:46+00:00"


def test_a_listing_without_last_modified_withholds_flash(env):
    # Without its render time the snapshot cannot be dated, so no day could be called checked.
    got, _, err = run_flash(env, [PAGE1], headers={}, now=PAGE1_CAPTURED)
    assert got["state"] == "n/a"
    assert "Last-Modified" in got["reason"], got["reason"]
    assert "flash sales withheld" in err


def test_a_flash_reached_after_the_snapshot_shows_but_its_day_stays_not_checked(env):
    # A related link can reach a flash the snapshot predates: it is read from FAS and counted, but other
    # flashes that day may still be missing, so the day is not called checked.
    item = ('<html><time datetime="2026-12-02T08:31:00-05:00">2 Dec</time><p>Private exporters reported sales '
            'of 132,000 metric tons of soybeans for delivery to China during the 2026/2027 marketing year. '
            'FAS-ESR-115-26</p>###</html>')
    got, _, _ = run_flash(env, [PAGE1], items={"/newsroom/export-sales-china-114": item}, now=PAGE1_CAPTURED)
    assert got["state"] == "ok", got.get("reason")
    dec2 = day(got, "2026-12-02")
    assert dec2["announcements"] == ["FAS-ESR-115-26"] and dec2["soy"][0]["tonnes"] == 132000
    assert dec2["checked"] is False
    assert dec2["not_checked"] == "listing snapshot from 2026-12-01 23:12 UTC; other flashes since may be missing"
    assert got["totals"]["china_t"] == 132000 and got["complete"] is False


def test_a_snapshot_rendered_after_the_last_release_checks_every_day(env):
    got, _, _ = run_flash(env, [PAGE1], headers={"Last-Modified": "Wed, 02 Dec 2026 15:00:00 GMT"},
                          now=PAGE1_CAPTURED)  # 10:00 ET on 2 Dec
    assert got["complete"] is True and got["checked_through"] == "2026-12-02"
    assert all(d["checked"] and d["announcements"] == [] for d in got["days"])
