from datetime import date, datetime, timezone

from config import PRODUCTION_LAYERS
from trust.site_promotion import expected_site_paths, verify_site_candidate


def _pages() -> dict[str, str]:
    generated = '<meta name="mirror-market-generated-at" content="2026-08-18T12:00:00+00:00">'
    key = '<details id="how-to-read"></details>'
    pages = {
        path: f"<!doctype html><html><head>{generated}</head><body>{key}</body></html>"
        for path in expected_site_paths()
    }
    nav = "".join(f'<a href="{path}">{path}</a>' for path in expected_site_paths())
    layers = "".join(f'<tr data-layer="{row[0]}"></tr>' for row in PRODUCTION_LAYERS)
    legs = "".join(
        f'<div data-benchmark="{name}" data-as-of="2026-08-17"></div>'
        for name in ("Soybeans", "Soybean Oil", "Soybean Meal")
    )
    # The headline's rules read scan.html: the globe took index.html (W2,
    # 2026-12-01) and carries no layer table, benchmarks or crush of its own.
    pages["scan.html"] = f"""<!doctype html><html><head>{generated}
      <meta name="mirror-market-layer-count" content="{len(PRODUCTION_LAYERS)}">
      </head><body>{key}{nav}<section id="briefing"><a href="briefing.html">Read the full briefing</a></section>
      {layers}{legs}<div data-derived="crush" data-aligned="true" data-as-of="2026-08-17"></div>
      </body></html>"""
    # The globe's edition date, rendered from the bundle's edition.json.
    pages["index.html"] = pages["index.html"].replace(
        "<body>", '<body><b data-world-edition="2026-08-18">Tue 18 Aug 2026</b>'
    )
    # The briefing text lives on its own page (wayfinding pass, 2026-10-07).
    pages["briefing.html"] = f"""<!doctype html><html><head>{generated}</head><body>{key}{nav}
      <section id="briefing"><div class="briefing">Daily briefing</div></section></body></html>"""
    # The accuracy ledger (AL2 #641), before any pass: the stated empty state.
    pages["accuracy.html"] = f"""<!doctype html><html><head>{generated}</head><body>{key}{nav}
      <div class="acc" data-ledger-state="empty"><section id="summary">
      <div class="empty-state">No verification pass has run yet.</div></section></div></body></html>"""
    return pages


def test_complete_candidate_satisfies_promotion_contract():
    verdict = verify_site_candidate(
        _pages(),
        today=date(2026, 8, 18),
        now=datetime(2026, 8, 18, 13, tzinfo=timezone.utc),
    )

    assert verdict.verified is True
    assert verdict.failures == ()


def test_contract_rejects_missing_briefing_tombstone_and_stale_benchmark():
    pages = _pages()
    pages["briefing.html"] = pages["briefing.html"].replace(
        '<div class="briefing">Daily briefing</div>', "No briefing data"
    )
    pages["scan.html"] = pages["scan.html"].replace(
        'data-as-of="2026-08-17"', 'data-as-of="2026-07-01"', 1
    )
    pages["players.html"] = pages["players.html"].replace(
        "<body>", '<body><div class="tomb">could not be generated today</div>'
    )

    verdict = verify_site_candidate(
        pages,
        today=date(2026, 8, 18),
        now=datetime(2026, 8, 18, 13, tzinfo=timezone.utc),
    )

    assert verdict.verified is False
    assert "daily briefing is absent" in verdict.failures
    assert "daily briefing fallback is visible" in verdict.failures
    assert "unexpected tombstone: players.html" in verdict.failures
    assert any("benchmark outside cadence" in failure for failure in verdict.failures)


def test_contract_rejects_missing_urls_broken_links_and_count_drift():
    pages = _pages()
    del pages["players.html"]
    pages["scan.html"] = pages["scan.html"].replace(
        f'content="{len(PRODUCTION_LAYERS)}"', 'content="25"'
    )

    verdict = verify_site_candidate(
        pages,
        today=date(2026, 8, 18),
        now=datetime(2026, 8, 18, 13, tzinfo=timezone.utc),
    )

    assert "missing expected URL: players.html" in verdict.failures
    assert "broken internal link: scan.html -> players.html" in verdict.failures
    assert any("source/layer count mismatch" in failure for failure in verdict.failures)


def test_every_page_the_masthead_links_to_is_in_the_promotion_contract():
    """A nav link to a page outside the contract ships a site whose nav 404s.

    The masthead is the authority: it is defined once in ``_base.html.j2`` and
    every page extends it, so a page reachable from the nav must be verified
    before upload or a failed build silently publishes a dead link.
    """
    import re
    from pathlib import Path

    base = Path("app/templates/_base.html.j2").read_text(encoding="utf-8")
    linked = {
        href.split("/")[-1]
        for href in re.findall(r'href="\{\{ *nav\.(\w+) *\}\}"', base)
    }
    nav_targets = set(re.findall(r'href="(?:\{\{[^}]*\}\})?([\w./-]*\.html)"', base))
    contract = set(expected_site_paths())
    for target in nav_targets:
        assert target.split("/")[-1] in {p.split("/")[-1] for p in contract}, target
    assert "workstation.html" in contract
    assert "origins.html" in contract
    assert "briefing.html" in contract
    assert linked or nav_targets     # the masthead links to something at all


def test_contract_rejects_a_dead_cross_page_anchor_and_a_missing_key():
    """A "Deeper" link to `markets/x.html#block-ledger` passes a file-exists
    check even when that page renders no such block; the gate must read the
    target. And a page that rendered without the key took the template's
    test-only branch in production."""
    pages = _pages()
    pages["scan.html"] = pages["scan.html"].replace(
        "<section id=", '<a href="markets/cbot.html#block-ledger">deeper</a>'
        '<a href="briefing.html#briefing">ok</a><section id=', 1
    )
    pages["players.html"] = pages["players.html"].replace('<details id="how-to-read"></details>', "")

    verdict = verify_site_candidate(
        pages,
        today=date(2026, 8, 18),
        now=datetime(2026, 8, 18, 13, tzinfo=timezone.utc),
    )

    assert "dead anchor: scan.html -> markets/cbot.html#block-ledger" in verdict.failures
    assert not any("briefing.html#briefing" in f for f in verdict.failures)
    assert "how-to-read key is absent: players.html" in verdict.failures


def test_the_globe_front_page_carries_none_of_the_headline_rules():
    """index.html is the globe (W2, 2026-12-01): its numbers load from the
    world bundle at view time, so a layer table, benchmark cards or a crush
    card in its static HTML would be a second, drifting copy. The headline's
    rules moved with the headline to scan.html."""
    pages = _pages()
    assert "data-benchmark" not in pages["index.html"]

    verdict = verify_site_candidate(
        pages,
        today=date(2026, 8, 18),
        now=datetime(2026, 8, 18, 13, tzinfo=timezone.utc),
    )

    assert verdict.failures == ()


def test_the_scan_page_is_held_to_the_headline_rules():
    pages = _pages()
    pages["scan.html"] = pages["scan.html"].replace('data-derived="crush"', 'data-derived="nothing"')
    pages["scan.html"] = pages["scan.html"].replace('data-benchmark="Soybean Oil"', 'data-x="y"')

    verdict = verify_site_candidate(
        pages,
        today=date(2026, 8, 18),
        now=datetime(2026, 8, 18, 13, tzinfo=timezone.utc),
    )

    assert "required crush calculation lacks aligned eligible inputs" in verdict.failures
    assert "benchmark observation timestamp missing: Soybean Oil" in verdict.failures


def test_scan_html_is_a_contract_url():
    assert {"index.html", "scan.html", "briefing.html"} <= set(expected_site_paths())


def test_the_accuracy_ledger_is_in_the_contract_and_must_render_its_summary():
    assert "accuracy.html" in expected_site_paths()
    assert "accuracy.html" in expected_site_paths(with_world=False)
    now = datetime(2026, 8, 18, 13, tzinfo=timezone.utc)

    pages = _pages()
    pages["accuracy.html"] = pages["accuracy.html"].replace('data-ledger-state="empty"', "")
    verdict = verify_site_candidate(pages, today=date(2026, 8, 18), now=now)
    assert "accuracy ledger is absent" in verdict.failures

    pages = _pages()
    pages["accuracy.html"] = pages["accuracy.html"].replace("No verification pass has run yet.", "")
    verdict = verify_site_candidate(pages, today=date(2026, 8, 18), now=now)
    assert "accuracy ledger empty state is unlabelled" in verdict.failures

    pages = _pages()
    pages["accuracy.html"] = pages["accuracy.html"].replace('data-ledger-state="empty"', 'data-ledger-state="ok"')
    verdict = verify_site_candidate(pages, today=date(2026, 8, 18), now=now)
    assert "accuracy ledger pass id or records hash is not rendered" in verdict.failures

    # Refused (owner 2026-12-08): a labelled state that never blocks promotion;
    # an unlabelled one is a broken render.
    pages = _pages()
    pages["accuracy.html"] = pages["accuracy.html"].replace('data-ledger-state="empty"', 'data-ledger-state="refused"')
    verdict = verify_site_candidate(pages, today=date(2026, 8, 18), now=now)
    assert "accuracy ledger refused state is unlabelled" in verdict.failures


def test_the_rendered_accuracy_page_satisfies_the_contract(tmp_path):
    """The real template, both states, through the whole contract: dead links,
    the language scan, the generated stamp, the ledger rule."""
    from scripts import generate_site
    from tests.test_accuracy_page import _verify

    now = datetime(2026, 11, 26, 9, tzinfo=timezone.utc)
    stamp = '<meta name="mirror-market-generated-at" content="2026-11-26T09:00:00+00:00">'
    empty = tmp_path / "empty"
    empty.mkdir()
    records = tmp_path / "records"
    _verify(tmp_path, records, "0.1510", "6.66")
    malformed = tmp_path / "malformed"
    _verify(tmp_path, malformed, "0.1510", "6.66")
    for path in malformed.rglob("*.jsonl"):
        path.write_text(path.read_text(encoding="utf-8").replace('"result": "', '"result": "bogus ')
                        .replace('"result":"', '"result":"bogus '), encoding="utf-8")
    for directory in (empty, records, malformed):
        pages = {path: html.replace(
                     '<meta name="mirror-market-generated-at" content="2026-08-18T12:00:00+00:00">', stamp)
                 for path, html in _pages().items()}
        out = tmp_path / f"docs-{directory.name}"
        known = frozenset(expected_site_paths())
        page = generate_site._render_accuracy(out, [], now=now, records_dir=directory, known_pages=known)
        pages["accuracy.html"] = page.read_text(encoding="utf-8")
        verdict = verify_site_candidate(pages, today=date(2026, 11, 26), now=now)
        assert not [f for f in verdict.failures if "accuracy" in f or "claim" in f], verdict.failures
        if directory is malformed:  # the refused state really rendered, and promotion passes it
            assert 'data-ledger-state="refused"' in pages["accuracy.html"]


def test_a_candidate_that_lost_a_globe_file_is_refused():
    """The globe's script, styles, vendor bundle and data are not a[href]
    targets, so the link crawl never sees them; a candidate missing one would
    publish a blank front page. They are published assets, checked by name."""
    from trust.site_promotion import PUBLISHED_ASSETS

    for required in (
        "world/app.js",
        "world/world.css",
        "world/vendor/globe.gl.min.js",
        "world/vendor/LICENSE.globe.gl",
        "world/vendor/topojson-client.min.js",
        "world/vendor/LICENSE.topojson-client",
        "world/vendor/countries-110m.json",
        "world/vendor/LICENSE.world-atlas",
        "world/vendor/earth/blue-marble-ng.webp",
        "world/vendor/earth/topology.webp",
        "world/vendor/LICENSE.three-globe",
        "world/vendor/CREDITS.txt",
        "world/data/world.json",
    ):
        assert required in PUBLISHED_ASSETS, required

    assets = set(PUBLISHED_ASSETS) - {"world/data/world.json"}
    verdict = verify_site_candidate(
        _pages(),
        today=date(2026, 8, 18),
        now=datetime(2026, 8, 18, 13, tzinfo=timezone.utc),
        assets=assets,
    )
    assert verdict.failures == ("missing published asset: world/data/world.json",)


def test_an_undated_globe_is_refused_and_an_older_date_is_not():
    """The globe must say which edition it shows. A carried-forward bundle
    (the morning build failed) is published with its older date: that is the
    honest state, so the gate sets no age limit on it."""
    pages = _pages()
    pages["index.html"] = pages["index.html"].replace('data-world-edition="2026-08-18"', 'data-world-edition="2026-08-15"')
    verdict = verify_site_candidate(
        pages, today=date(2026, 8, 18), now=datetime(2026, 8, 18, 13, tzinfo=timezone.utc)
    )
    assert verdict.failures == ()

    pages["index.html"] = pages["index.html"].replace('data-world-edition="2026-08-15"', "")
    verdict = verify_site_candidate(
        pages, today=date(2026, 8, 18), now=datetime(2026, 8, 18, 13, tzinfo=timezone.utc)
    )
    assert verdict.failures == ("globe edition date is not rendered: index.html",)


def test_a_link_to_a_globe_room_is_a_route_checked_against_the_registry():
    """The globe opens a room from `index.html#country=XX` (world/app.js parseHash): a route, not an
    element id. A market page's backlink (E2 S3) is valid when XX is a room the registry knows —
    a market's country or region code, or a region member; any other code is a dead room."""
    pages = _pages()
    pages["markets/cbot.html"] = pages["markets/cbot.html"].replace(
        "<body>", '<body><a href="../index.html#country=US">globe</a>'
        '<a href="../index.html#country=EU">eu</a><a href="../index.html#country=DE">de</a>'
        '<a href="../index.html#country=XX">bad</a>', 1
    )
    verdict = verify_site_candidate(
        pages,
        today=date(2026, 8, 18),
        now=datetime(2026, 8, 18, 13, tzinfo=timezone.utc),
    )
    rooms = [f for f in verdict.failures if "index.html#" in f]
    assert rooms == ["dead globe room: markets/cbot.html -> index.html#country=XX"]
