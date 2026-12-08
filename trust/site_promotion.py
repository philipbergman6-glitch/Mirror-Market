"""Promotion contract for the generated v1 site candidate.

This is the bridge into the existing trusted-edition vocabulary while v2
dataset contracts are still being piloted. It verifies a private candidate;
the workflow promotes that directory only when this verdict is green.
"""

from __future__ import annotations

import re
from dataclasses import dataclass
from datetime import date, datetime, timedelta, timezone
from pathlib import PurePosixPath
from urllib.parse import urlsplit

from bs4 import BeautifulSoup

from app.accuracy_ledger import EMPTY_REASON, REFUSED_PREFIX
from app.markets import load_markets
from app.world_page import WORLD_URL_PREFIX
from app.world_page import published_assets as world_published_assets
from config import LAYER_MAX_DATA_AGE_DAYS, PRODUCTION_LAYERS
from pricing.policy import scan

CORE_BENCHMARKS = ("Soybeans", "Soybean Oil", "Soybean Meal")

# Published files that are NOT pages. They are uploaded with the site and may
# be linked from it, but they carry no <head>, no generation meta and no links
# of their own — so they belong in the link allow-list rather than in
# `expected_site_paths`, which is crawled and timestamp-checked as HTML. The
# masthead links the manifest so a reader can check the age of what they are
# pricing off; without this entry that link reads as broken and blocks every
# promotion.
PUBLISHED_ASSETS = (
    "manifest.json",
    # The vendored chart renderer (#332): TradingView's open-source
    # lightweight-charts bundle, copied from app/assets/ by generate_site.
    # It draws the workstation's contract-row chart from data already in the
    # page — a candidate without it would publish charts that silently fall
    # back to the plain SVG, so its absence fails promotion rather than
    # shipping quietly degraded. The licence file rides with it because
    # Apache-2.0 redistribution keeps the licence text alongside.
    "assets/lightweight-charts.standalone.production.js",
    "assets/LICENSE.lightweight-charts",
    # The headline's chart renderer (M15, 2026-12-02): Plotly's MIT "finance"
    # partial bundle, self-hosted instead of the full 4.6 MB build from
    # cdn.plot.ly. scan.html draws its 15 figures with it; without it every
    # figure is a blank div, so its absence fails promotion. Market pages draw
    # no Plotly figure and load none.
    # The bundle is npm plotly.js-finance-dist-min@2.35.0 byte for byte, plus one trailing
    # comment on its last line (a pragma for a local secret scanner that misreads
    # `mapboxAccessToken=y.mapboxAccessToken` as a credential).
    "assets/plotly-finance-2.35.0.min.js",
    "assets/LICENSE.plotly",
    # The globe's share card (og:image / twitter:image, 2026-12-02): an
    # absolute URL a chat app fetches, not an a[href] the crawl sees.
    "assets/og-globe.png",
    # The globe front page (W2, 2026-12-01): its stylesheets, scripts, vendor
    # bundle with licences and credits, and the edition's world.json. None is
    # an a[href] target, so the link crawl below never sees them, and a
    # candidate that lost one would publish a blank front page. The list is
    # read from world/index.html plus app.world_page's vendor list, so a mod
    # added to the page is gated without an edit here.
    # The real Earth's colour map (world/vendor/earth/blue-marble-ng.webp,
    # #710) is NASA Blue Marble: Next Generation, cloud-free, public domain
    # (credit "NASA"), fetched from NASA GIBS layer BlueMarble_NextGeneration;
    # world/vendor/CREDITS.txt records the URL and hash. The day's cloud
    # texture (world/data/clouds.webp, NASA GIBS VIIRS) is not listed: an
    # edition may withhold it, and the page then says why.
    *world_published_assets(),
)


def expected_site_paths(*, with_world: bool = True) -> tuple[str, ...]:
    """Every page a promotable candidate carries.

    ``with_world=False`` drops the globe (index.html): the deploy workflows
    gate the *data pages* that way when the world bundle is missing, so the
    DB seed and history are still saved from a verified run while the site
    itself is not published (E1, 2026-12-01). Never a publishable candidate.
    """
    return (
        # The globe (W2, 2026-12-01): the front page since the owner's
        # decision of 2026-12-01. Its numbers load from world/data/ at view
        # time, so it carries none of the headline rules below.
        *(("index.html",) if with_world else ()),
        # The headline, moved off index.html by the globe. It keeps every
        # rule the front page used to carry (layer table, benchmarks, crush).
        "scan.html",
        # The full briefing text (wayfinding pass, 2026-10-07): moved off the
        # headline onto its own page. In the contract because the masthead and
        # headline section 11 both link to it, and because the "daily briefing
        # is absent" check below now reads it here.
        "briefing.html",
        # The accuracy ledger (AL2 #641): a nav utility on every page, so a
        # run that failed to build it would ship a nav that 404s. Its content
        # rule below reads it here, like the briefing's.
        "accuracy.html",
        "players.html",
        # The Phase 2 origin comparison. In the contract rather than optional
        # for the same reason every market URL is: the masthead links to it from
        # every page, so a run that failed to build it would ship a site whose
        # nav 404s.
        "origins.html",
        # The Phase 3 futures workstation, in the contract for exactly the same
        # reason as origins above: the masthead links to it from every page.
        "workstation.html",
        # The Phase 4 opportunity board — the PUBLIC edition. Same reason again:
        # the masthead links to it from every page.
        #
        # The private edition is deliberately NOT here and never will be. It is
        # written outside docs/ (config.OPPORTUNITY_PRIVATE_OUTPUT_DIR), so the
        # promotion contract cannot see it and the Pages upload cannot carry it.
        # A private edition that appeared in this tuple would be a private
        # edition somebody eventually published.
        "opportunities.html",
        *(market.url for market in load_markets().values()),
    )


@dataclass(frozen=True)
class SitePromotionVerdict:
    verified: bool
    failures: tuple[str, ...]
    generated_at: datetime | None = None


def _local_target(source: str, href: str) -> str | None:
    parsed = urlsplit(href)
    if parsed.scheme or parsed.netloc or href.startswith(("#", "data:", "mailto:")):
        return None
    raw = parsed.path
    if not raw:
        return source
    target = PurePosixPath(source).parent / raw
    parts: list[str] = []
    for part in target.parts:
        if part == "..":
            if parts:
                parts.pop()
        elif part not in ("", "."):
            parts.append(part)
    return "/".join(parts) or "index.html"


# The globe's room route (world/app.js parseHash): `index.html#country=XX` opens a room. It is a
# route, not an element id, so it is checked against the rooms the registry knows instead.
_GLOBE_PAGE = "index.html"
_GLOBE_ROOM = re.compile(r"^country=([A-Za-z]{2})$")


def _globe_rooms() -> frozenset[str]:
    """Every room a link may open: each market's country and room code, and each region member."""
    rooms: set[str] = set()
    for market in load_markets().values():
        rooms.update((market.map_country, market.room_code))
        if market.region is not None:
            rooms.update(market.region.members)
    return frozenset(rooms)


def verify_site_candidate(
    pages: dict[str, str],
    *,
    today: date | None = None,
    now: datetime | None = None,
    assets: set[str] | None = None,
    with_world: bool = True,
) -> SitePromotionVerdict:
    """Verify a complete generated-site mapping keyed by relative URL.

    ``assets`` is the set of non-page published files the caller found (see
    ``PUBLISHED_ASSETS``). ``None`` means the caller did not look, and the
    check is skipped — the pre-existing callers that pass pages alone keep
    their exact behaviour. Passing a set turns the link allow-list into a
    real check: an asset that is linked but absent is a 404 on a live page,
    which the allow-list would otherwise hide.

    ``with_world=False`` verifies the data pages alone (``expected_site_paths``):
    the globe page and its ``world/`` files are not required, and links to
    them are not counted broken. Only the seed/history path uses it; nothing
    verified that way is ever published.
    """
    now = now or datetime.now(timezone.utc)
    today = today or now.date()
    failures: list[str] = []
    expected = expected_site_paths(with_world=with_world)
    globe = () if with_world else ("index.html", WORLD_URL_PREFIX)
    required_assets = tuple(a for a in PUBLISHED_ASSETS if not a.startswith(globe))
    missing = [path for path in expected if path not in pages]
    failures.extend(f"missing expected URL: {path}" for path in missing)
    if assets is not None:
        failures.extend(
            f"missing published asset: {asset}"
            for asset in required_assets
            if asset not in assets
        )

    parsed_pages: dict[str, BeautifulSoup] = {}
    globe_rooms: frozenset[str] | None = None
    generated_values: list[datetime] = []
    for path in expected:
        html = pages.get(path)
        if html is None:
            continue
        soup = BeautifulSoup(html, "html.parser")
        parsed_pages[path] = soup
        if soup.select_one(".tomb") or "could not be generated today" in soup.get_text(" "):
            failures.append(f"unexpected tombstone: {path}")

        stamp = soup.select_one('meta[name="mirror-market-generated-at"]')
        raw_stamp = stamp.get("content", "") if stamp else ""
        try:
            generated = datetime.fromisoformat(raw_stamp)
            if generated.tzinfo is None:
                raise ValueError("timezone missing")
            generated_values.append(generated)
        except (TypeError, ValueError):
            failures.append(f"invalid generation timestamp: {path}")

        # The semantic contract, at the gate rather than only in CI. A page
        # that claims a settlement, an official close, an executable price, a
        # firm offer or a traded price no source supports is a *worse* edition
        # to publish than a tombstoned one: it is wrong and it looks right.
        # The catalogue lives in `pricing.policy` so this check, the contract
        # tests and any future surface all read one list. No price type is
        # passed: nothing on a public page is a proven settlement or an
        # attested statement, and a denial in the same sentence still passes.
        for violation in scan(html, surface=path):
            failures.append(f"misleading claim: {violation.describe()}")

        # The key renders on every page from _base.html.j2 (wayfinding pass,
        # 2026-10-07). The template guards it behind `how_to_read is defined`
        # so focused tests can render without it; this is the check that a
        # production page did not quietly take that branch.
        if soup.select_one("details#how-to-read") is None:
            failures.append(f"how-to-read key is absent: {path}")

        for link in soup.select("a[href]"):
            href = str(link.get("href", ""))
            target = _local_target(path, href)
            if (target is not None and target not in pages and target not in PUBLISHED_ASSETS
                    and not target.startswith(globe)):
                failures.append(f"broken internal link: {path} -> {target}")
            elif target in pages:
                # A cross-page anchor (the headline's "Deeper" lines point at
                # `markets/<slug>.html#block-<id>`) is dead when the target
                # page renders no such id — a brief drops two blocks — and a
                # file-exists check cannot see that. Same-page `#…` hrefs are
                # not reached here (`_local_target` returns None for them).
                fragment = urlsplit(href).fragment
                room = _GLOBE_ROOM.match(fragment) if target == _GLOBE_PAGE else None
                if room:
                    if globe_rooms is None:
                        globe_rooms = _globe_rooms()
                    if room.group(1).upper() not in globe_rooms:
                        failures.append(f"dead globe room: {path} -> {target}#{fragment}")
                elif fragment:
                    target_soup = parsed_pages.get(target) or BeautifulSoup(pages[target], "html.parser")
                    parsed_pages.setdefault(target, target_soup)
                    if target_soup.find(id=fragment) is None:
                        failures.append(f"dead anchor: {path} -> {target}#{fragment}")

    briefing_page = parsed_pages.get("briefing.html")
    if briefing_page is not None:
        briefing = briefing_page.select_one("#briefing .briefing")
        if briefing is None or not briefing.get_text(strip=True):
            failures.append("daily briefing is absent")
        if "No briefing data" in briefing_page.get_text(" "):
            failures.append("daily briefing fallback is visible")

    # The ledger renders either its summary or the stated empty state ("No
    # verification pass has run yet."). A page with neither is a broken
    # render. A failing *check* never reaches here as a failure: a red row is
    # content, and a verification result never blocks a deploy (spec #639).
    accuracy_page = parsed_pages.get("accuracy.html")
    if accuracy_page is not None:
        ledger = accuracy_page.select_one("[data-ledger-state]")
        state = ledger.get("data-ledger-state") if ledger else None
        summary = accuracy_page.select_one("#summary")
        if state not in ("ok", "empty", "refused") or summary is None:
            failures.append("accuracy ledger is absent")
        elif state == "refused" and REFUSED_PREFIX not in summary.get_text(" "):
            # Owner 2026-12-08: unreadable records refuse the ledger, labelled,
            # and never block the deploy; the build log carries the alarm.
            failures.append("accuracy ledger refused state is unlabelled")
        elif state == "empty" and EMPTY_REASON not in summary.get_text(" "):
            failures.append("accuracy ledger empty state is unlabelled")
        elif state == "ok" and (accuracy_page.select_one("[data-latest-pass]") is None
                                or accuracy_page.select_one("[data-records-sha256]") is None):
            failures.append("accuracy ledger pass id or records hash is not rendered")

    # The globe's edition date, rendered by the server from the bundle's
    # edition.json: the one statement of which day the front page shows. A
    # carried-forward bundle is allowed (its older date is the honest state);
    # an undated one is not.
    world_page_soup = parsed_pages.get("index.html")
    if world_page_soup is not None:
        stamp_el = world_page_soup.select_one("[data-world-edition]")
        raw_edition = str(stamp_el.get("data-world-edition", "")) if stamp_el else ""
        try:
            date.fromisoformat(raw_edition)
        except ValueError:
            failures.append("globe edition date is not rendered: index.html")

    # The headline's rules, on the headline: scan.html since the globe took
    # index.html (W2). The globe draws from world/data/ in the browser, so
    # its static HTML has no layer table or benchmark to check; its data is
    # gated as a published asset instead (PUBLISHED_ASSETS).
    scan_page = parsed_pages.get("scan.html")
    if scan_page is not None:
        # The headline's section 11 is now a pointer at briefing.html; the
        # fallback sentence must not leak onto the scan page either.
        if "No briefing data" in scan_page.get_text(" "):
            failures.append("daily briefing fallback is visible")

        expected_count = len(PRODUCTION_LAYERS)
        count_meta = scan_page.select_one('meta[name="mirror-market-layer-count"]')
        try:
            rendered_count = int(count_meta.get("content", "")) if count_meta else -1
        except ValueError:
            rendered_count = -1
        freshness_count = len(scan_page.select("tr[data-layer]"))
        if rendered_count != expected_count or freshness_count != expected_count:
            failures.append(
                "source/layer count mismatch: "
                f"catalog={expected_count}, metadata={rendered_count}, health={freshness_count}"
            )

        benchmark_dates: dict[str, date] = {}
        for name in CORE_BENCHMARKS:
            card = scan_page.select_one(f'[data-benchmark="{name}"]')
            raw = card.get("data-as-of", "") if card else ""
            try:
                observed = date.fromisoformat(raw)
                benchmark_dates[name] = observed
                age = (today - observed).days
                if age < 0 or age > LAYER_MAX_DATA_AGE_DAYS["prices"]:
                    failures.append(f"benchmark outside cadence: {name} as of {raw}")
            except (TypeError, ValueError):
                failures.append(f"benchmark observation timestamp missing: {name}")

        crush = scan_page.select_one('[data-derived="crush"]')
        crush_date = crush.get("data-as-of", "") if crush else ""
        if crush is None or crush.get("data-aligned") != "true":
            failures.append("required crush calculation lacks aligned eligible inputs")
        elif {value.isoformat() for value in benchmark_dates.values()} != {crush_date}:
            failures.append("crush observation date is not aligned with core benchmark inputs")

    generated_at = min(generated_values) if generated_values else None
    if generated_values and (
        max(generated_values) > now + timedelta(minutes=5)
        or min(generated_values) < now - timedelta(hours=6)
    ):
        failures.append("generation timestamp is outside the promotion window")
    return SitePromotionVerdict(not failures, tuple(dict.fromkeys(failures)), generated_at)


# ---------------------------------------------------------------------------
# The second gate: a candidate must not know LESS than what it replaces
# ---------------------------------------------------------------------------
#
# ``verify_site_candidate`` above asks whether a candidate is internally
# sound. That was sufficient while there was one build a day rebuilding
# everything from an empty database: a candidate that generated at all had
# just fetched every layer.
#
# A price-only refresh breaks that assumption, and breaks it silently. Its
# database is seeded from the committed history CSVs, which cover the
# snapshot-only tables and nothing else — so on a fresh runner a fast refresh
# has fresh prices, fresh FX, a fresh curve, and **no PSD, no weather, no
# COT, no crop progress at all**. Every block over those layers renders as a
# legal empty state with a stated reason, every page passes the contract
# above, and the result is a structurally perfect edition that has thrown
# away two thirds of what the site knew an hour earlier.
#
# No amount of checking the candidate against itself finds that. It is only
# visible against the edition being replaced, which is what this gate does.


@dataclass(frozen=True)
class RefreshVerdict:
    """Whether a candidate may replace the currently published edition."""

    promotable: bool
    failures: tuple[str, ...]
    regressions: tuple[str, ...] = ()


_UNUSABLE_STATUSES = frozenset({"not-run", "failed"})


def verify_refresh_is_not_a_regression(
    candidate: dict | None,
    public: dict | None,
    *,
    with_world: bool = True,
) -> RefreshVerdict:
    """Compare two edition manifests (``app.manifest``); refuse a regression.

    Three rules, in the order a failure would matter:

    1. **Both manifests must be readable and same-schema.** A missing or
       unparseable candidate manifest is a refusal, not a pass — the whole
       gate is the comparison, so being unable to make it is being unable to
       clear it. A missing *public* manifest is different and is allowed
       through: the first build after this ships has nothing to compare
       against, and blocking there would wedge the deploy permanently.

    2. **No layer may go backwards.** For every layer the public edition
       observed, the candidate must carry an observation at least as new. A
       null against a date is the failure mode described above and is the
       loudest form of it.

    3. **No page may go missing or tombstone** that the public edition had.

    Rule 2 also covers a latency entry that is not a layer (the ICE CT/SB
    entry, #669), read from the ``latency`` block: the layer it is carved
    from reports only its newest ticker's date.

    ``with_world=False`` (a data check run without the world bundle, never
    published) does not count the globe page (index.html) as lost; every
    layer and every other page is held to the same rules.

    Note what is *not* checked: that the candidate is newer. A rebuild of the
    same data is a legitimate promotion (a template fix, a rendering change),
    and requiring a newer observation would block it.
    """
    failures: list[str] = []
    regressions: list[str] = []

    if not candidate:
        return RefreshVerdict(False, ("candidate manifest is missing or unreadable",))
    if candidate.get("schema_version") != 1:
        return RefreshVerdict(
            False,
            (f"candidate manifest schema {candidate.get('schema_version')!r} is not readable",),
        )

    if not public:
        # Nothing to regress against. Stated, not silent: the log line is how
        # an operator tells "first build" from "the gate never ran".
        return RefreshVerdict(True, (), ())
    if public.get("schema_version") != 1:
        return RefreshVerdict(
            True, (), (f"public manifest schema {public.get('schema_version')!r} not comparable",)
        )

    def _coverage(manifest: dict) -> dict[str, dict]:
        return {row["layer"]: row for row in manifest.get("coverage", []) if "layer" in row}

    cand_cov, pub_cov = _coverage(candidate), _coverage(public)
    for layer, pub_row in pub_cov.items():
        pub_observed = pub_row.get("observed_at")
        if pub_observed is None:
            continue
        cand_row = cand_cov.get(layer)
        if cand_row is None:
            regressions.append(f"{layer}: present in the published edition, absent here")
            continue
        cand_observed = cand_row.get("observed_at")
        if cand_observed is None:
            regressions.append(
                f"{layer}: published edition observed {pub_observed}, this candidate has none"
            )
        elif cand_observed < pub_observed:
            regressions.append(
                f"{layer}: observation went backwards, {pub_observed} -> {cand_observed}"
            )
        # A layer that is present and current but whose *run* failed is not a
        # regression in what we know — last_success is preserved by design and
        # the surfaces already say so. Only lost observations count here.
        if (
            cand_row.get("status") in _UNUSABLE_STATUSES
            and pub_row.get("status") not in _UNUSABLE_STATUSES
            and cand_observed is None
        ):
            regressions.append(f"{layer}: {pub_row.get('status')} -> {cand_row.get('status')}")

    # A latency entry carved out of a layer (ICE CT/SB, #669) states its own
    # observation, which the layer's coverage row — the newest bar of any of
    # its tickers — hides. It is held to the same rule. Entries that are
    # layers are not compared twice.
    def _entries(manifest: dict, layers: dict[str, dict]) -> dict[str, dict]:
        return {
            row["layer"]: row
            for row in (manifest.get("latency") or {}).get("layers", [])
            if "layer" in row and row["layer"] not in layers
        }

    cand_entries = _entries(candidate, cand_cov)
    for entry, pub_row in _entries(public, pub_cov).items():
        pub_observed = pub_row.get("observed_at")
        if pub_observed is None:
            continue
        cand_observed = (cand_entries.get(entry) or {}).get("observed_at")
        if cand_observed is None:
            regressions.append(
                f"{entry}: published edition observed {pub_observed}, this candidate has none"
            )
        elif cand_observed < pub_observed:
            regressions.append(
                f"{entry}: observation went backwards, {pub_observed} -> {cand_observed}"
            )

    def _pages(manifest: dict) -> dict[str, bool]:
        return {
            page["url"]: bool(page.get("ok"))
            for page in manifest.get("edition", {}).get("pages", [])
            if "url" in page
        }

    cand_pages, pub_pages = _pages(candidate), _pages(public)
    for url, was_ok in pub_pages.items():
        if not was_ok or (not with_world and url == "index.html"):
            continue
        if url not in cand_pages:
            regressions.append(f"{url}: published edition has this page, this candidate does not")
        elif not cand_pages[url]:
            regressions.append(f"{url}: published edition rendered this page, this candidate did not")

    failures.extend(regressions)
    return RefreshVerdict(not failures, tuple(dict.fromkeys(failures)), tuple(regressions))
