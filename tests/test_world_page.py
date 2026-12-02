"""The globe as the site's front page (W2, contract C2).

`generate_site --world-bundle DIR` renders index.html from world.html.j2
(extending `_base`) and publishes the page's files plus `DIR/data` under
`<candidate>/world/`. A missing bundle fails the run: the front page is never
a tombstone.
"""

from __future__ import annotations

import json
import re
from pathlib import Path

import pytest
from bs4 import BeautifulSoup

from app import world_page
from scripts import generate_site
from tests.test_site_contract import site_db  # noqa: F401  (fixture)

REPO = Path(__file__).resolve().parent.parent

# Every render reads the registry's tier probe; an empty schema DB is enough.
pytestmark = pytest.mark.usefixtures("site_db")


def _render(out: Path, bundle: Path) -> BeautifulSoup:
    results = generate_site.generate_site(output_dir=out, only="world", world_bundle=bundle)
    assert [(r.name, r.relpath, r.ok) for r in results] == [("world", "index.html", True)]
    return BeautifulSoup((out / "index.html").read_text(encoding="utf-8"), "html.parser")


def test_the_front_page_is_the_globe_in_the_site_chrome(tmp_path, world_bundle):
    out = tmp_path / "docs"
    soup = _render(out, world_bundle)

    # The site's chrome: stamp, overflow marker, key, nav.
    assert soup.select_one('meta[name="mirror-market-generated-at"]')["content"]
    assert soup.select_one('meta[name="qa-overflow"]') is not None
    assert len(soup.select("details#how-to-read")) == 1
    nav = [a.get_text(strip=True) for a in soup.select("nav.market-nav a")]
    assert nav[:2] == ["Globe", "Scan"]
    assert soup.select_one('nav.market-nav a[href="index.html"]')["class"] == ["current"]
    assert soup.select_one('nav.market-nav a[href="scan.html"]') is not None

    # The globe: its own markup, its files under world/.
    assert soup.select_one("#globe") is not None and soup.select_one("#copy") is not None
    scripts = [s["src"] for s in soup.select("script[src]")]
    assert scripts[:3] == ["world/vendor/globe.gl.min.js", "world/vendor/topojson-client.min.js", "world/app.js"]
    styles = [link["href"] for link in soup.select('link[rel="stylesheet"]')]
    assert "world/world.css" in styles and "world/mods/spreads.css" in styles


def test_the_page_files_and_the_bundle_data_land_under_world(tmp_path, world_bundle):
    out = tmp_path / "docs"
    _render(out, world_bundle)
    for rel in ("app.js", "world.css", "mods/spreads.js", "vendor/globe.gl.min.js",
                "vendor/LICENSE.topojson-client", "vendor/CREDITS.txt",
                "vendor/earth/blue-marble-ng.webp", "vendor/earth/topology.webp", "data/world.json", "data/spreads.json"):
        assert (out / "world" / rel).is_file(), rel
    # Exactly what the gate will look for, so a good render passes it.
    missing = [a for a in world_page.published_assets() if not (out / a).is_file()]
    assert missing == []


def test_nothing_from_an_earlier_bundle_survives(tmp_path, world_bundle):
    out = tmp_path / "docs"
    stale = out / "world" / "data" / "options.json"
    stale.parent.mkdir(parents=True)
    stale.write_text("{}", encoding="utf-8")
    _render(out, world_bundle)
    assert not stale.exists()


@pytest.mark.parametrize("only", [None, "world"])
def test_a_missing_bundle_fails_the_run_before_any_page(tmp_path, only):
    out = tmp_path / "docs"
    with pytest.raises(world_page.WorldBundleError, match="no data/world.json"):
        generate_site.generate_site(output_dir=out, only=only, world_bundle=tmp_path / "nowhere")
    assert not (out / "index.html").exists()
    assert not (out / "scan.html").exists()


def test_an_unreadable_world_json_fails_the_run(tmp_path):
    bundle = tmp_path / "b"
    (bundle / "data").mkdir(parents=True)
    (bundle / "data" / "world.json").write_text("{not json", encoding="utf-8")
    with pytest.raises(world_page.WorldBundleError, match="not readable JSON"):
        generate_site.generate_site(output_dir=tmp_path / "docs", only="world", world_bundle=bundle)


def test_a_market_dev_build_needs_no_bundle(tmp_path):
    results = generate_site.generate_site(output_dir=tmp_path / "docs", only="cbot",
                                          world_bundle=tmp_path / "nowhere")
    assert [r.name for r in results] == ["market:cbot"]


def test_the_bundle_comes_from_the_flag_then_the_env_then_world_out(tmp_path, monkeypatch):
    assert world_page.resolve_bundle(tmp_path / "x") == tmp_path / "x"
    monkeypatch.setenv(world_page.BUNDLE_ENV, str(tmp_path / "env"))
    assert world_page.resolve_bundle(None) == tmp_path / "env"
    monkeypatch.delenv(world_page.BUNDLE_ENV)
    assert world_page.resolve_bundle(None) == REPO / "world" / "out"


def test_the_cli_passes_the_bundle_through(tmp_path, world_bundle):
    out = tmp_path / "docs"
    code = generate_site.main(["--only", "world", "--output-dir", str(out),
                               "--world-bundle", str(world_bundle)])
    assert code == 0
    assert (out / "world" / "data" / "world.json").is_file()


def test_every_vendor_file_app_js_fetches_is_published():
    """app.js names its vendor files in string literals, which no tag parser
    sees; the explicit list in app.world_page must cover every one."""
    app_js = (REPO / "world" / "app.js").read_text(encoding="utf-8")
    fetched = set(re.findall(r"['\"`](vendor/[\w./-]+)['\"`]", app_js))
    assert fetched, "app.js names no vendor file: the scan is broken"
    assert fetched <= set(world_page.VENDOR_FILES)


def test_the_globe_uses_the_fonts_base_already_loads():
    """read_source drops the globe's font link because _base loads it; that is
    only true while the two URLs are the same."""
    pattern = r'href="(https://fonts\.googleapis\.com/css2[^"]+)"'
    world = re.findall(pattern, (REPO / "world" / "index.html").read_text(encoding="utf-8"))
    base = re.findall(pattern, (REPO / "app" / "templates" / "_base.html.j2").read_text(encoding="utf-8"))
    assert world and world == base


def test_the_source_refuses_a_third_party_script(tmp_path):
    (tmp_path / "index.html").write_text(
        '<html><head><link rel="stylesheet" href="world.css"></head>'
        '<body><script src="https://cdn.example.com/x.js"></script></body></html>',
        encoding="utf-8",
    )
    with pytest.raises(world_page.WorldBundleError, match="not a file inside world/"):
        world_page.read_source(tmp_path)


def test_app_js_resolves_its_fetches_against_its_own_folder():
    """Served from <site>/world/, the page's document is <site>/index.html, so
    a bare 'data/world.json' would 404. Every fetch goes through BASE."""
    sources = [REPO / "world" / "app.js", *sorted((REPO / "world" / "mods").glob("*.js"))]
    for path in sources:
        code = path.read_text(encoding="utf-8")
        bare = re.findall(r"fetch\(\s*['\"`](?!\$\{)", code)
        assert not bare, f"{path.name} fetches a document-relative URL"
        assert not re.findall(r"ImageUrl\(\s*['\"]", code), f"{path.name} loads a document-relative image"
    assert "const BASE" in (REPO / "world" / "app.js").read_text(encoding="utf-8")


def test_a_failed_globe_fails_the_run_instead_of_tombstoning(tmp_path, world_bundle, monkeypatch):
    """The front page is never a tombstone: a globe that cannot render fails
    the run, the same rule as the scan."""
    def _boom(*a, **k):
        raise RuntimeError("template exploded")

    monkeypatch.setattr(generate_site, "_render_world", _boom)
    with pytest.raises(RuntimeError, match="template exploded"):
        generate_site.generate_site(output_dir=tmp_path / "docs", only="world", world_bundle=world_bundle)
    assert not (tmp_path / "docs" / "index.html").exists()


def test_a_bundle_with_a_folder_in_its_data_is_refused(tmp_path, world_bundle):
    (world_bundle / "data" / "options_raw").mkdir()
    with pytest.raises(world_page.WorldBundleError, match="non-file entry: options_raw"):
        generate_site.generate_site(output_dir=tmp_path / "docs", only="world", world_bundle=world_bundle)


def test_the_page_shows_the_bundles_own_edition_date(tmp_path, world_bundle):
    """The date is the bundle's (edition.json), never the render's: a bundle
    carried forward after a failed morning build shows its older date."""
    soup = _render(tmp_path / "docs", world_bundle)
    stamp = soup.select_one("[data-world-edition]")
    assert stamp["data-world-edition"] == "2026-12-01"
    line = stamp.parent.get_text(" ", strip=True)
    assert "Tue 01 Dec 2026" in line and "CBOT session Mon 30 Nov" in line


def test_a_null_session_renders_no_session_rather_than_inventing_one(tmp_path, world_bundle):
    path = world_bundle / "edition.json"
    edition = json.loads(path.read_text(encoding="utf-8"))
    path.write_text(json.dumps(dict(edition, session=None)), encoding="utf-8")
    soup = _render(tmp_path / "docs", world_bundle)
    assert "CBOT session" not in soup.select_one("[data-world-edition]").parent.get_text()


def test_a_bundle_without_edition_json_fails_the_run(tmp_path, world_bundle):
    (world_bundle / "edition.json").unlink()
    with pytest.raises(world_page.WorldBundleError, match="no edition.json"):
        generate_site.generate_site(output_dir=tmp_path / "docs", only="world", world_bundle=world_bundle)
    assert not (tmp_path / "docs" / "index.html").exists()


@pytest.mark.parametrize(
    ("change", "message"),
    [
        ({"edition_date": None}, "edition_date None is not a date"),
        ({"generated_at": "2026-12-01T06:58:12"}, "has no timezone"),
        ({"session": "yesterday"}, "is not a date or null"),
        ({"exporters": {}}, "exporters is not a non-empty object"),
        ({"exporters": {"world": {"state": "ok"}}}, "lacks state, reason or seconds"),
        ({"exporters": {"world": {"state": "maybe", "reason": None, "seconds": 1}}}, "is not ok or failed"),
        ({"exporters": {"world": {"state": "failed", "reason": "x", "seconds": 1}}}, "world exporter did not run ok"),
    ],
)
def test_a_malformed_edition_json_fails_the_run(tmp_path, world_bundle, change, message):
    path = world_bundle / "edition.json"
    path.write_text(json.dumps({**json.loads(path.read_text(encoding="utf-8")), **change}), encoding="utf-8")
    with pytest.raises(world_page.WorldBundleError, match=message):
        world_page.check_bundle(world_bundle)


def test_an_edition_json_missing_a_field_names_it(world_bundle):
    path = world_bundle / "edition.json"
    edition = json.loads(path.read_text(encoding="utf-8"))
    del edition["session"]
    path.write_text(json.dumps(edition), encoding="utf-8")
    with pytest.raises(world_page.WorldBundleError, match="missing session"):
        world_page.check_bundle(world_bundle)


def test_the_hosted_page_carries_no_intraday_strip_and_never_asks_for_its_file(tmp_path, world_bundle):
    """Nothing refreshes data/intraday.json on Pages (world.build skips the intraday step, no feed
    runs beside the site). world/index.html marks the strip's files data-standalone; the front page
    drops them, so nothing on it can request data/intraday.json. The Mac standalone page keeps them."""
    soup = _render(tmp_path / "docs", world_bundle)
    html = (tmp_path / "docs" / "index.html").read_text(encoding="utf-8")
    assert not re.search(r"intraday\.(js|css|json)|mod-intraday", html) and soup.select("[data-standalone]") == []
    assert not any("intraday" in a for a in world_page.published_assets())
    assert not (tmp_path / "docs" / "world" / "mods" / "intraday.js").exists()
    standalone = BeautifulSoup((REPO / "world" / "index.html").read_text(encoding="utf-8"), "html.parser")
    assert [t.name for t in standalone.select("[data-standalone]")] == ["link", "div", "script"]
    assert "hosted: !!document.getElementById('world-front')" in (REPO / "world" / "app.js").read_text(encoding="utf-8")
    assert "HOSTED" not in (REPO / "world" / "mods" / "intraday.js").read_text(encoding="utf-8")


def test_the_exporter_states_are_published_so_a_failed_mod_shows_its_own_reason(tmp_path, world_bundle):
    """E1: a failed mod drew "data/options.json 404", not the reason world.build recorded.

    The page now gets the states as `world/data/edition.json`: per exporter its state and reason
    only, the runner's filesystem paths cut to their last part and world.build's exit-code prefix
    dropped (the state already says it failed).
    """
    path = world_bundle / "edition.json"
    edition = json.loads(path.read_text(encoding="utf-8"))
    edition["exporters"]["options"]["reason"] = (
        "exit 1: no stored option book under /home/runner/work/_temp/world-books/sessions"
    )
    path.write_text(json.dumps(edition), encoding="utf-8")

    out = tmp_path / "docs"
    _render(out, world_bundle)
    published = out / "world" / "data" / "edition.json"
    text = published.read_text(encoding="utf-8")
    assert json.loads(text) == {
        "edition_date": "2026-12-01",
        "session": "2026-11-30",
        "exporters": {
            "world": {"state": "ok", "reason": None},
            "spreads": {"state": "ok", "reason": None},
            "options": {"state": "failed", "reason": "no stored option book under …/sessions"},
        },
    }
    assert "/home/runner" not in text and "seconds" not in text
    assert "world/data/edition.json" in world_page.published_assets()


def test_a_bundle_whose_data_already_holds_edition_json_is_refused(tmp_path, world_bundle):
    (world_bundle / "data" / "edition.json").write_text("{}", encoding="utf-8")
    with pytest.raises(world_page.WorldBundleError, match="edition.json"):
        world_page.publish(tmp_path / "docs", world_bundle, source=world_page.read_source())


def test_the_globe_and_the_scan_state_one_layer_health(tmp_path, world_bundle, monkeypatch):
    """QA S5 (1 Dec 2026): the globe said "all answered" while the scan said CONAB had failed.

    At site time the published world.json's `layer_health` is restamped from the same
    data_freshness rows and the same masthead rule the scan renders, so the two pages carry one
    count and one late list, whatever the bundle was built from.
    """
    import pandas as pd

    import analysis.health
    import pipeline.query

    now = pd.Timestamp.now(tz="UTC").tz_localize(None)
    blank = {"rows_fetched": 1, "keys_returned": None, "keys_expected": None, "observed_at": pd.NaT,
             "fetch_started_at": pd.NaT, "fetch_completed_at": pd.NaT, "stored_at": pd.NaT}
    rows = pd.DataFrame([
        {"layer_name": "prices", "last_success": now, "last_attempt": now, "status": "success", **blank},
        {"layer_name": "conab", "last_success": now - pd.Timedelta(days=3), "last_attempt": now,
         "status": "failed", **blank},
    ])
    monkeypatch.setattr(pipeline.query, "read_freshness", lambda: rows)
    monkeypatch.setattr(analysis.health, "run_health_check", lambda: {"issues": []})
    # The bundle's own (build-time) view says something else: the site must not publish it.
    data = world_bundle / "data" / "world.json"
    data.write_text(json.dumps({"layer_health": {"summary": "41/41 layers on schedule", "late": []}}))

    out = tmp_path / "docs"
    for page in ("world", "scan"):
        results = generate_site.generate_site(output_dir=out, only=page, world_bundle=world_bundle)
        assert [r.ok for r in results] == [True]

    health = json.loads((out / "world" / "data" / "world.json").read_text(encoding="utf-8"))["layer_health"]
    scan = (out / "scan.html").read_text(encoding="utf-8")
    counted = re.search(r"(\d+/\d+) layers on schedule", scan).group(1)
    assert health["summary"] == f"{counted} layers on schedule"
    # The scan's "Stale:" note, layer by layer: the globe's late list is the same list, same reasons.
    note = BeautifulSoup(scan, "html.parser").select_one(".stale-note").get_text(" ")
    listed = " ".join(note.split()).removeprefix("Stale:").removesuffix("— everything else current.")
    assert listed.strip() == ", ".join(f"{x['name']} ({x['age']})" for x in health["late"])
    conab = next(x for x in health["late"] if x["name"] == "conab")
    assert conab["age"] == "upstream failure · last good 3d ago"
    assert "prices" not in {x["name"] for x in health["late"]}
    # The bundle's copy is left as built: only the published file is restamped.
    assert json.loads(data.read_text())["layer_health"]["summary"] == "41/41 layers on schedule"
