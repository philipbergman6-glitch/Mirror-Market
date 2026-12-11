"""The globe front page links through to the site (E2 audit, cluster A: S3, M16).

The globe draws a room's "market page" link, the ladder's row links and the
masthead's Morning Scan / Markets control from one attribute the template
writes: `#world-front[data-market-pages]`, the same registry list the site nav
is built from (`market_nav`). So a room links only to a page this run renders,
and the room-to-market mapping lives in data, never in a per-market branch.
"""

from __future__ import annotations

import json
import re
from pathlib import Path

import pytest
from bs4 import BeautifulSoup

from app.markets import load_markets
from scripts import generate_site
from tests.test_site_contract import site_db  # noqa: F401  (fixture)

REPO = Path(__file__).resolve().parent.parent

pytestmark = pytest.mark.usefixtures("site_db")


def _render(out: Path, bundle: Path) -> BeautifulSoup:
    results = generate_site.generate_site(output_dir=out, only="world", world_bundle=bundle)
    assert [(r.name, r.ok) for r in results] == [("world", True)]
    return BeautifulSoup((out / "index.html").read_text(encoding="utf-8"), "html.parser")


def test_the_globe_carries_every_market_page_and_the_scan(tmp_path, world_bundle):
    soup = _render(tmp_path / "docs", world_bundle)
    host = soup.select_one("#world-front")
    pages = json.loads(host["data-market-pages"])
    markets = load_markets()
    assert [p["slug"] for p in pages] == list(markets)
    for p in pages:
        assert p["href"] == markets[p["slug"]].url and p["name"] == markets[p["slug"]].name
    # The same hrefs the nav prints: one registry, two readers.
    nav = {a["href"] for a in soup.select("nav.market-nav a")}
    assert {p["href"] for p in pages} <= nav
    assert host["data-scan-href"] == "scan.html"


def test_the_front_page_has_one_h1_and_it_is_the_worlds(tmp_path, world_bundle):
    soup = _render(tmp_path / "docs", world_bundle)
    h1 = soup.select("h1")
    assert [h.get("id") for h in h1] == ["h-orbit"]
    assert soup.select_one(".masthead .site-brand").get_text(" ", strip=True) == "Mirror Market"


def test_the_one_edition_line_says_daily_not_live(tmp_path, world_bundle):
    soup = _render(tmp_path / "docs", world_bundle)
    assert "daily, not live" in soup.select_one(".mast-meta").get_text(" ", strip=True)


def test_real_earth_is_the_only_view():
    """Owner, 2026-12-11: the drawn paper globe is deleted. The template sets
    earth-real before first paint, unconditionally; no query, switch or mod
    flag brings the paper globe back."""
    template = (REPO / "app" / "templates" / "world.html.j2").read_text(encoding="utf-8")
    sources = [template, (REPO / "world" / "app.js").read_text(encoding="utf-8")]
    sources += [p.read_text(encoding="utf-8") for p in (REPO / "world" / "mods").glob("*.js")]
    assert "classList.add('earth-real')" in template
    for text in sources:
        assert "earth-drawn" not in text and "earth=drawn" not in text and "MW.REAL" not in text
        assert "Drawn globe" not in text


def test_the_room_to_market_map_is_read_from_the_bundle_not_a_table():
    """Invariant 5: the market is a parameter. app.js builds country -> market
    from world.json's own market list."""
    app = (REPO / "world" / "app.js").read_text(encoding="utf-8")
    assert "MARKET_OF[m.iso] = slug" in app
    for slug in load_markets():
        assert not re.search(rf"\b[A-Z]{{2}}: '{slug}'", app), f"a hard-coded country -> {slug} entry"


def test_the_eu_room_reads_its_members_from_world_json_not_a_list_in_app_js():
    """Invariant 5: the EU member list lives in config.MARKETS["europe"]["region"] and reaches the
    page as world.json's country_regions (world/edition_views.country_regions)."""
    app = (REPO / "world" / "app.js").read_text(encoding="utf-8")
    assert "D.country_regions" in app
    assert not re.search(r"'(?:[A-Z]{2} ){5,}", app), "a hard-coded ISO member list"
    exporter = (REPO / "world" / "export_world.py").read_text(encoding="utf-8")
    assert 'payload["country_regions"] = country_regions(markets)' in exporter
    assert "m.map_country" in exporter and "MARKET_COUNTRY" not in exporter


def test_every_market_page_links_back_to_its_room_on_the_globe(tmp_path):
    """E2 S3, the other direction: a market page opens its country's room (#country=XX), Europe the
    EU's (#country=EU). The code is the registry's (Market.room_code), never a per-market branch."""
    out = tmp_path / "docs"
    markets = load_markets()
    for slug in markets:
        results = generate_site.generate_site(output_dir=out, only=slug)
        assert [r.ok for r in results] == [True]
    expected = {"cbot": "US", "dalian": "CN", "brazil": "BR", "argentina": "AR", "india": "IN",
                "europe": "EU", "south_africa": "ZA", "nigeria": "NG"}
    for slug, code in expected.items():
        soup = BeautifulSoup((out / markets[slug].url).read_text(encoding="utf-8"), "html.parser")
        links = soup.select(f'a[href="../index.html#country={code}"]')
        assert links, f"{slug}: no link to its room on the globe"
        assert "globe" in links[0].get_text(" ", strip=True).lower()


def test_the_site_nav_hides_whole_until_the_chrome_scrolls_away():
    """With the view switch gone the site links are the nav's only children:
    hiding only them left an empty chip beside the finder (Bugbot, #802)."""
    template = (REPO / "app" / "templates" / "world.html.j2").read_text(encoding="utf-8")
    assert "html:not(.chrome-gone) .world-front .mast__site { display: none; }" in template
    assert ".mast__site [data-site] { display: none; }" not in template
