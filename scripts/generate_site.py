"""Site orchestrator — owns the page list and the failure-isolation policy.

M8 #150 demoted ``scripts/generate_html.py`` to the *headline page's* renderer:
one entry in this list, not the thing that also builds everything else. This
module owns what is genuinely site-wide — which pages exist, what happens when
one of them fails, and the market nav every page carries.

Failure isolation, three levels (M8):

    block raises     -> empty state carrying reason "generation error"
                        (app/blocks.py; same *shape* as a missing source, a
                        deliberately different *reason*)
    page fails       -> a TOMBSTONE at that page's URL, never yesterday's file
    globe or scan    -> the run fails. The globe is the front page and the
      fails             scan is the headline; there is no product without
                        either, and the front page is never a tombstone.
    no world bundle  -> the run fails before any page is written (C2).

Why the tombstone matters: a failed page cannot simply leave yesterday's HTML
in a candidate artifact. Every requested page is regenerated or replaced with
a dated tombstone. The promotion contract rejects every tombstoned candidate,
so the last trustworthy public edition remains available while the failure is
reported.

The front page (W2, 2026-12-01): ``index.html`` is the globe, rendered from
``app/templates/world.html.j2`` around ``world/index.html``, with its files
and a world bundle's ``data/`` published under ``world/`` (app.world_page).
The headline moved to ``scan.html``.

Usage:
    python scripts/generate_site.py                # every page
    python scripts/generate_site.py --world-bundle DIR   # the globe's data
                                                   # (default $MIRROR_WORLD_BUNDLE,
                                                   # else world/out)
    python scripts/generate_site.py --only cbot    # one market, for the dev loop
    python scripts/generate_site.py --only world   # the globe front page
    python scripts/generate_site.py --only scan    # the headline
    python scripts/generate_site.py --only workstation
    python scripts/generate_site.py --only opportunities
    python scripts/generate_site.py --only accuracy   # the accuracy ledger
"""

from __future__ import annotations

import argparse
import logging
import shutil
import sys
import time
import traceback
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path

from jinja2 import Environment

PROJECT_ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(PROJECT_ROOT))

from app.block_builders import (  # noqa: E402
    SiteContext,
    build_blocks,
    hazard_flag_rows,
    ledger_hazard_views,
)
from app.blocks import BLOCK_IDS, BRIEF_BLOCK_IDS  # noqa: E402
from app.markets import (  # noqa: E402
    TIER_BRIEF,
    TIER_PAGE,
    TIER_STUB,
    compute_tiers,
    load_markets,
    nav_items,
    relative_root,
)
from app.templating import site_environment  # noqa: E402
from config import setup_logging  # noqa: E402

log = logging.getLogger(__name__)

OUTPUT_DIR = PROJECT_ROOT / "docs"
TEMPLATE_DIR = PROJECT_ROOT / "app" / "templates"

# Static files shipped verbatim beside the pages. Today: the vendored
# lightweight-charts bundle (TradingView's Apache-2.0 charting library — the
# workstation's contract-row chart draws OUR stored data with it, at view
# time, with no request leaving the page), Plotly's MIT "finance" partial
# bundle for scan.html's figures (M15), and their licence texts. Everything
# here must also appear in `trust.site_promotion.PUBLISHED_ASSETS`, or the
# promotion gate will treat a build that lost one as complete.
ASSETS_SOURCE_DIR = PROJECT_ROOT / "app" / "assets"

# Per-page size budget (M8). docs/index.html is ~7 MB of inline Plotly series
# today; M2 moves most of that onto the CBOT page, so the budget is what stops
# it landing there unclipped. Asserted in tests/test_site_contract.py — a
# budget that is not tested is a wish.
PAGE_SIZE_BUDGET_BYTES = 1_500_000

# Market pages get a much tighter one (M21 #250). They ran 13–19 KB before the
# ledger drill-down shipped its series inline, and inline series are exactly the
# thing that grows without anyone noticing — the prototype went 26 KB → 89 KB on
# five unclipped legs. Asserted in tests/test_site_contract.py.
MARKET_PAGE_SIZE_BUDGET_BYTES = 150_000

TEMPLATE_BY_TIER = {
    TIER_PAGE: "market_page.html.j2",
    TIER_BRIEF: "market_brief.html.j2",
    TIER_STUB: "market_stub.html.j2",
}


@dataclass
class PageResult:
    name: str
    relpath: str
    path: Path
    ok: bool
    error: str | None = None


def _env() -> Environment:
    # Autoescape is the default-deny stance (#313): externally derived text —
    # a commodity name from an API, a signal message built from fetched rows —
    # renders inert unless a template explicitly says otherwise. Chart and
    # table fragments that genuinely are HTML pass through `| safe` at the
    # exact spot they are embedded, so every trusted fragment is visible in
    # the template rather than implied by a global off switch.
    return site_environment()


def _write(output_dir: Path, relpath: str, html: str) -> Path:
    path = output_dir / relpath
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(html, encoding="utf-8")
    size_kb = path.stat().st_size / 1024
    if path.stat().st_size > PAGE_SIZE_BUDGET_BYTES:
        log.warning(
            "%s is %.0f KB, over the %.0f KB per-page budget",
            relpath, size_kb, PAGE_SIZE_BUDGET_BYTES / 1024,
        )
    else:
        log.info("wrote %s (%.0f KB)", relpath, size_kb)
    return path


def _tombstone(output_dir: Path, relpath: str, page_name: str, error: str, nav: list[dict], now) -> Path:
    """Overwrite a failed page with a dated error — never leave yesterday's file."""
    html = _env().get_template("tombstone.html.j2").render(
        page_name=page_name,
        error=error,
        root=relative_root(relpath),
        market_nav=nav_items_at(nav, relative_root(relpath)),
        current_page=None,
        current_market=None,
        day_line=now.strftime("%A %d %B %Y").upper(),
        generated_at=now.strftime("%Y-%m-%d %H:%M UTC"),
        generated_at_iso=now.isoformat(),
    )
    return _write(output_dir, relpath, html)


def _copy_assets(output_dir: Path) -> None:
    """Ship ``app/assets/`` verbatim to ``<output>/assets/``.

    A missing bundle is not a broken build — the inline SVG fallback still
    draws — but it IS a missing published asset, and the promotion contract
    fails the candidate rather than promoting a site whose charts silently
    lost their renderer.
    """
    target = output_dir / "assets"
    target.mkdir(parents=True, exist_ok=True)
    for source in sorted(ASSETS_SOURCE_DIR.iterdir()):
        if source.is_file():
            shutil.copy2(source, target / source.name)
            log.info("copied asset %s (%.0f KB)", source.name, source.stat().st_size / 1024)


def nav_items_at(nav: list[dict], root: str) -> list[dict]:
    """Re-root the shared nav for a page at a different depth."""
    return [dict(item, href=root + item["href"]) for item in nav]


# ---------------------------------------------------------------------------
# Page renderers
# ---------------------------------------------------------------------------
def _scan_layer_health(now: datetime) -> dict:
    """The scan masthead's layer grading of this run's rows, shaped for the globe (QA S5).

    The same three calls `generate_html.generate` makes for the scan's masthead: the freshness
    items, the health check, and `_build_masthead` over both. A failure fails the front page.
    """
    from analysis.health import run_health_check
    from scripts.generate_html import _build_freshness_items, _build_masthead
    from world.edition_views import layer_health

    items = _build_freshness_items()
    masthead = _build_masthead(items, now, run_health_check())
    return layer_health(items, masthead, read_at=now.isoformat(timespec="seconds"))


def _render_world(
    output_dir: Path, nav: list[dict], *, now: datetime, bundle: Path, **_
) -> Path:
    """The globe front page: world/index.html in the site's chrome.

    The bundle was checked before any page rendered; :func:`world_page.publish`
    checks it again, because this is the call that copies it.
    """
    from app import world_page

    source = world_page.read_source()
    edition = world_page.read_edition(bundle)
    world_page.publish(output_dir, bundle, source=source)
    world_page.stamp_layer_health(output_dir, _scan_layer_health(now))
    relpath = "index.html"
    root = relative_root(relpath)
    html = _env().get_template("world.html.j2").render(
        world=source,
        edition=edition,
        asset_root=root + world_page.WORLD_URL_PREFIX,
        root=root,
        market_nav=nav_items_at(nav, root),
        current_page="world",
        current_market=None,
        day_line=now.strftime("%A %d %B %Y").upper(),
        generated_at=now.strftime("%Y-%m-%d %H:%M UTC"),
        generated_at_iso=now.isoformat(),
    )
    return _write(output_dir, relpath, html)


def _render_scan(
    output_dir: Path, nav: list[dict], *, now: datetime, public_trust_state=None, **_
) -> Path:
    from scripts.generate_html import generate

    # One edition, one stamp: the scan takes the clock every other page and
    # the manifest already carry. Its own render runs ~15-20 s, and a later
    # stamp made the post-deploy smoke fail every page (#444).
    artifacts = generate(
        output_dir=output_dir,
        market_nav=nav,
        include_players=False,
        public_trust_state=public_trust_state,
        generated_at=now,
    )
    return artifacts["dashboard"]


def _render_accuracy(
    output_dir: Path, nav: list[dict], *, now: datetime, records_dir: str | Path | None = None,
    known_pages: frozenset[str] = frozenset(), **_
) -> Path:
    """The public accuracy ledger (AL2 #641), from the committed verification records alone.

    ``known_pages`` are the edition's page paths, so a record whose page is no
    longer published is named rather than linked (a dead link would fail the
    promotion contract, and a verification record must never block a deploy).
    Records it cannot read (owner 2026-12-08) render the labelled refused
    state, never a ledger built on them and never a blocked deploy; the
    refusal is loud here instead: an error in the build log and a GitHub
    Actions annotation on the run.
    """
    import config
    from app import accuracy_ledger

    directory = Path(records_dir) if records_dir is not None else config.VERIFICATION_RECORDS_DIR
    ledger = accuracy_ledger.ledger_from(directory, now=now, known_pages=frozenset(known_pages))
    if ledger["state"] == "refused":
        log.error("ACCURACY LEDGER REFUSED: %s", ledger["reason"])
        print(f"::error title=Accuracy ledger refused::{ledger['reason']}", flush=True)
    relpath = "accuracy.html"
    root = relative_root(relpath)
    html = _env().get_template("accuracy.html.j2").render(
        ledger=ledger,
        root=root,
        market_nav=nav_items_at(nav, root),
        current_page="accuracy",
        current_market=None,
        day_line=now.strftime("%A %d %B %Y").upper(),
        generated_at=now.strftime("%Y-%m-%d %H:%M UTC"),
        generated_at_iso=now.isoformat(),
    )
    return _write(output_dir, relpath, html)


def _render_players(output_dir: Path, nav: list[dict], **_) -> Path:
    from scripts.generate_players import generate_players_page

    return generate_players_page(output_dir / "players.html", market_nav=nav)


def _render_origins(output_dir: Path, nav: list[dict], *, ctx, now, markets, **_) -> Path:
    """The Phase 2 origin-comparison page.

    Reuses the site context so the eight market pages and this one read one
    database through one connection — and, more importantly, so a price this
    page ranks on is the same row the owning market page renders.
    """
    from analysis.futures.privacy import AUDIENCE_PUBLIC
    from app.origins_page import build_view

    def render(view: dict, root: str) -> str:
        return _env().get_template("origins.html.j2").render(
            origins=view,
            root=root,
            market_nav=nav_items_at(nav, root),
            current_page="origins",
            current_market=None,
            day_line=now.strftime("%A %d %B %Y").upper(),
            generated_at=now.strftime("%Y-%m-%d %H:%M UTC"),
            generated_at_iso=now.isoformat(),
        )

    relpath = "origins.html"
    root = relative_root(relpath)
    # S2 #374 §7.3: the hazard views the ledger rows carry, computed once on
    # the shared context and handed over — this page never builds a ledger row.
    hazards = ledger_hazard_views(markets, ctx)
    # The public edition reads the committed assumption tier only — policy
    # rates — so it is blocked by design on every machine, the desk's included
    # (B12 #409). A costed chain renders only in the private edition below.
    view = build_view(ctx.conn, today=now.date(), audience=AUDIENCE_PUBLIC, hazards=hazards)
    path = _write(output_dir, relpath, render(view, root))
    _archive_origin_rankings(view)
    _write_private_origins(ctx, now, render, hazards)
    return path


def _write_private_origins(ctx, now, render, hazards=None) -> None:
    """The desk's costed edition. Isolated: it must never fail the public page.

    Reads the private assumption tier (``data/reference/assumptions/private/``,
    gitignored) on top of the policy rates, and writes to ``data/workspace/``
    through :func:`app.origins_page.private_origins_target`, the same path
    guard the private workstation and opportunity editions use, so a moved
    constant cannot land a broker's freight indication inside ``docs/``.

    It is **not archived**: ``origin_rankings`` round-trips through
    ``data/history/*.csv``, which is committed, so an archived private ranking
    would publish the desk's numbers by construction (invariant 4).
    """
    from analysis.futures.privacy import AUDIENCE_PRIVATE
    from app.origins_page import build_view, private_origins_target

    try:
        target = private_origins_target()
        target.parent.mkdir(parents=True, exist_ok=True)
        view = build_view(ctx.conn, today=now.date(), audience=AUDIENCE_PRIVATE, hazards=hazards)
        # Root is "" rather than a computed prefix: the private file does not
        # sit inside docs/, so its relative links back to the public site would
        # be wrong at any depth.
        target.write_text(render(view, ""), encoding="utf-8")
        log.info("wrote the private origins edition to %s", target)
    except Exception:  # noqa: BLE001 — the workspace must never fail the site
        log.warning("could not write the private origins edition", exc_info=True)


def _archive_origin_rankings(view: dict) -> None:
    """Persist what this run published, without letting a write failure kill the page.

    The archive is what makes "what changed since yesterday" possible at all,
    and it is genuinely unrecoverable later — the assumption set that produced
    a ranking expires out of the working files by design. But a page that
    rendered correctly must still be published if the write fails, so this is
    isolated rather than inline.
    """
    from analysis.origins.history import archive_ranking

    for ranking in view.get("rankings", ()):
        try:
            archive_ranking(ranking)
        except Exception:  # noqa: BLE001 — archiving must never fail a render
            log.warning(
                "could not archive the %s / %s origin ranking",
                ranking.destination.key,
                ranking.requested_window.describe(),
                exc_info=True,
            )


def _archive_hazard_flags(ctx, markets, now) -> None:
    """Persist the cyclone flags this edition published (spec §7.4).

    Modelled on ``_archive_origin_rankings``: isolated, a write failure logs
    and never fails a render. The deploy workflow's history export runs after
    site generation, so the rows reach ``data/history/`` with no workflow
    change. A quiet day writes nothing.
    """
    from pipeline.store import save_hazard_flags

    try:
        rows = hazard_flag_rows(ctx, markets, run_date=now.date())
        written = save_hazard_flags(rows)
        if written:
            log.info("archived %d published hazard flag(s)", written)
    except Exception:  # noqa: BLE001 — archiving must never fail a render
        log.warning("could not archive the hazard flags this edition published", exc_info=True)


def _render_opportunities(output_dir: Path, nav: list[dict], *, ctx, now, **_) -> Path:
    """The Phase 4 opportunity board — TWO artifacts from ONE engine run.

    The public edition goes to ``docs/opportunities.html``. The private edition,
    which carries the trader's own working file, is written to
    ``config.OPPORTUNITY_PRIVATE_OUTPUT_DIR`` — deliberately outside ``docs/``,
    because ``docs/`` is what the Pages deploy uploads and a private note must
    not be able to land there through a path mistake.

    One engine run for both: two runs would archive twice and, worse, could
    disagree — which on this page means the public edition showing a row the
    private one already knows was dismissed.
    """
    from analysis.opportunities import engine as engine_mod
    from analysis.opportunities.domain import AUDIENCE_PUBLIC
    from app.opportunities_page import build_view

    result = engine_mod.run(ctx.conn, today=now.date())

    def render(view: dict, relpath: str, root: str) -> str:
        return _env().get_template("opportunities.html.j2").render(
            opportunities=view,
            root=root,
            market_nav=nav_items_at(nav, root),
            current_page="opportunities",
            current_market=None,
            day_line=now.strftime("%A %d %B %Y").upper(),
            generated_at=now.strftime("%Y-%m-%d %H:%M UTC"),
            generated_at_iso=now.isoformat(),
        )

    relpath = "opportunities.html"
    root = relative_root(relpath)
    public = build_view(ctx.conn, today=now.date(), audience=AUDIENCE_PUBLIC, result=result)
    path = _write(output_dir, relpath, render(public, relpath, root))

    _write_private_opportunities(ctx, now, result, render)
    return path


def _write_private_opportunities(ctx, now, result, render) -> None:
    """The private edition. Isolated: it must never fail the public page.

    A workspace that cannot be written is a local inconvenience; a public page
    that fails is a tombstone in the candidate and a blocked deploy. They are
    not the same severity and are not treated as one.

    The destination is checked by :func:`analysis.futures.privacy.
    assert_private_path` rather than assumed — the same guard the private
    workstation writer runs, for the same reason: a dismissed-opportunity note
    written into ``docs/`` because a constant moved is unrecoverable once the
    deploy has run.
    """
    from analysis.futures.privacy import assert_private_path, private_output_dir
    from analysis.opportunities.domain import AUDIENCE_PRIVATE
    from app.opportunities_page import build_view

    try:
        private_dir = private_output_dir()
        private_dir.mkdir(parents=True, exist_ok=True)
        target = assert_private_path(
            private_dir / "opportunities.html", where="private opportunities"
        )
        view = build_view(
            ctx.conn, today=now.date(), audience=AUDIENCE_PRIVATE, result=result
        )
        # Root is "" rather than a computed prefix: the private file does not
        # sit inside docs/, so its relative links back to the public site would
        # be wrong at any depth. They are left pointing at the site root, and
        # the page is explicitly not a published artifact.
        target.write_text(render(view, "opportunities.html", ""), encoding="utf-8")
        log.info("wrote the private opportunity edition to %s", target)
    except Exception:  # noqa: BLE001 — the workspace must never fail the site
        log.warning("could not write the private opportunity edition", exc_info=True)


def _render_workstation(output_dir: Path, nav: list[dict], *, ctx, now, **_) -> Path:
    """The Phase 3 futures workstation — TWO artifacts, on the Phase 4 pattern.

    Shares the site context for the same reason the origins page does: a hedge
    sized on this page must be sized on the same curve row the CBOT market page
    renders, and two connections are two snapshots.

    The public edition goes to ``docs/workstation.html`` with the book,
    exposure, limits, clearing and entered-option sections rendered absent. The
    private edition — the one the desk actually works from — is written to
    ``config.OPPORTUNITY_PRIVATE_OUTPUT_DIR``, outside ``docs/``, because that
    directory is what the Pages deploy uploads and an entered position must not
    be able to land there through a path mistake.
    """
    from analysis.futures.privacy import AUDIENCE_PUBLIC, assert_no_client_records
    from app.workstation_page import build_view

    relpath = "workstation.html"
    root = relative_root(relpath)

    def render(view: dict, link_root: str) -> str:
        return _env().get_template("workstation.html.j2").render(
            workstation=view,
            root=link_root,
            market_nav=nav_items_at(nav, link_root),
            current_page="workstation",
            current_market=None,
            day_line=now.strftime("%A %d %B %Y").upper(),
            generated_at=now.strftime("%Y-%m-%d %H:%M UTC"),
            generated_at_iso=now.isoformat(),
        )

    public = build_view(
        ctx.conn, today=now.date(), generated_at=now, audience=AUDIENCE_PUBLIC,
    )
    # Checked here, at the last moment before the bytes are written, and not
    # only in a test: a leak must fail this page — which becomes a tombstone
    # and blocks the promotion contract — rather than be published and noticed.
    assert_no_client_records(public, where="docs/workstation.html")
    path = _write(output_dir, relpath, render(public, root))

    _write_private_workstation(ctx, now, render)
    return path


def _write_private_workstation(ctx, now, render) -> None:
    """The desk's edition. Isolated: it must never fail the public page.

    Same severity split as the private opportunity board — a workspace that
    cannot be written is a local inconvenience, while a public page that fails
    is a tombstone in the candidate and a blocked deploy.

    The destination is checked by :func:`analysis.futures.privacy.
    assert_private_path` rather than assumed. The check is cheap and the thing
    it prevents — a book written into ``docs/`` because a constant moved — is
    unrecoverable once the deploy has run.
    """
    from analysis.futures.privacy import (
        AUDIENCE_PRIVATE,
        assert_private_path,
        private_output_dir,
    )
    from app.workstation_page import build_view

    try:
        private_dir = private_output_dir()
        private_dir.mkdir(parents=True, exist_ok=True)
        target = assert_private_path(private_dir / "workstation.html", where="private workstation")
        view = build_view(
            ctx.conn, today=now.date(), generated_at=now, audience=AUDIENCE_PRIVATE,
        )
        # Root is "" rather than a computed prefix: the private file does not
        # sit inside docs/, so its relative links back to the public site would
        # be wrong at any depth.
        target.write_text(render(view, ""), encoding="utf-8")
        # The desk file opens from data/workspace/ (file:// or otherwise), so
        # the chart bundle must sit beside it — the docs/ copy is unreachable
        # from there, and without this the desk edition silently draws the
        # SVG fallback forever.
        _copy_assets(private_dir)
        log.info("wrote the private workstation edition to %s", target)
    except Exception:  # noqa: BLE001 — the workspace must never fail the site
        log.warning("could not write the private workstation edition", exc_info=True)


def verification_withholdings(
    records_dir: str | Path | None = None, *, now: datetime | None = None,
) -> tuple[tuple, frozenset[str]]:
    """The series the committed accuracy records withhold (AL13 #653), read once per site build,
    and the ledger-row anchors ``accuracy.html`` will render (a withheld block links only those).

    Never fails the build: records that cannot be read withhold nothing and
    say so loudly (an error in the build log and an annotation on the run),
    as the accuracy ledger's own refusal does. A withholding no block route
    covers is shown, and said the same way.
    """
    import config
    from app import accuracy_ledger, verification_response

    directory = Path(records_dir) if records_dir is not None else config.VERIFICATION_RECORDS_DIR
    try:
        assessment = verification_response.assess_directory(directory)
        ledger = accuracy_ledger.ledger_from(directory, now=now or datetime.now(timezone.utc))
    except Exception as exc:  # noqa: BLE001 — a verification result never fails the build (spec #639)
        detail = " ".join(f"{type(exc).__name__}: {exc}".split())  # one line: an annotation ends at a newline
        log.error("ACCURACY WITHHOLDING NOT APPLIED: %s", detail, exc_info=True)
        print(f"::error title=Accuracy withholding not applied::{detail}", flush=True)
        return (), frozenset()
    anchors = frozenset(row["anchor"] for row in ledger["data"]["discrepancies"] if row.get("anchor")) \
        if ledger["state"] == "ok" else frozenset()
    for each in assessment.unroutable():
        page, stratum, series = each.key
        detail = (f"{series} on {page} (stratum {stratum}, as of {each.observation_date}) is due to be "
                  "withheld but no block route covers it (config.VERIFY_WITHHOLD_ROUTES): it is still shown")
        log.error("ACCURACY WITHHOLDING NOT APPLIED: %s", detail)
        print(f"::error title=Accuracy withholding not applied::{detail}", flush=True)
    for each in assessment.withholdings:
        if each.route is not None:
            log.warning("accuracy withholding due: %s", each.reason)
    return assessment.withholdings, anchors


def _render_market(output_dir: Path, nav: list[dict], *, slug: str, markets, tiers, ctx, now,
                   withholdings: tuple = (), ledger_anchors: frozenset[str] = frozenset()) -> Path:
    from app.verification_response import withhold_blocks

    market = markets[slug]
    tier = tiers[slug]
    relpath = market.url
    root = relative_root(relpath)

    block_ids = BLOCK_IDS if tier.tier == TIER_PAGE else BRIEF_BLOCK_IDS
    blocks = build_blocks(market, tier, ctx, markets=markets, block_ids=block_ids)
    # AL13 #653: a series the accuracy records withhold renders its block's
    # empty state, labelled withheld, with the reason and the ledger row it rests on.
    try:
        blocks = withhold_blocks(blocks, slug, withholdings, ledger_anchors=ledger_anchors)
    except Exception as exc:  # noqa: BLE001 — a verification result never fails the build (spec #639)
        detail = " ".join(f"{slug}: {type(exc).__name__}: {exc}".split())
        log.error("ACCURACY WITHHOLDING NOT APPLIED: %s", detail, exc_info=True)
        print(f"::error title=Accuracy withholding not applied::{detail}", flush=True)

    html = _env().get_template(TEMPLATE_BY_TIER[tier.tier]).render(
        market=market,
        tier=tier,
        blocks=blocks,
        root=root,
        market_nav=nav_items_at(nav, root),
        current_market=slug,
        current_page="market",
        day_line=now.strftime("%A %d %B %Y").upper(),
        generated_at=now.strftime("%Y-%m-%d %H:%M UTC"),
        generated_at_iso=now.isoformat(),
    )
    return _write(output_dir, relpath, html)


# ---------------------------------------------------------------------------
# Orchestration
# ---------------------------------------------------------------------------
# Pages whose failure fails the run instead of tombstoning: the front page
# and the headline. Neither is ever published as a tombstone.
FATAL_PAGES = frozenset({"world", "scan"})


def generate_site(
    *,
    output_dir: str | Path = OUTPUT_DIR,
    only: str | None = None,
    public_trust_state=None,
    world_bundle: str | Path | None = None,
    without_world: bool = False,
) -> list[PageResult]:
    """Render every page, isolating failures. Returns one result per page.

    ``without_world`` renders every page but the globe and needs no bundle:
    the deploy workflows' data check when the bundle is missing, so the seed
    and history are still saved from a verified run (E1, 2026-12-01). Such a
    candidate is never published (``trust.site_promotion`` ``with_world``).

    ``world_bundle`` is the globe's data (contract C2): an explicit path, else
    ``$MIRROR_WORLD_BUNDLE``, else ``world/out``. It is checked before any
    page is written whenever the globe is in the run, and a missing one
    raises :class:`app.world_page.WorldBundleError`.
    """
    from app import world_page

    setup_logging()
    output_dir = Path(output_dir)
    now = datetime.now(timezone.utc)

    markets = load_markets()
    tiers = compute_tiers(markets)
    nav = nav_items(tiers, markets=markets)
    names = ["world", "scan", "accuracy", "players", "origins", "workstation", "opportunities", *markets]
    if only and only not in names:
        raise SystemExit(f"--only {only!r} matches no page; known: {', '.join(names)}")
    if without_world and only:
        raise SystemExit("--without-world renders every page but the globe; it does not combine with --only")
    bundle = world_page.resolve_bundle(world_bundle)
    if only in (None, "world") and not without_world:
        # Before anything is written: a run that cannot publish the front
        # page must not leave a half-built candidate behind it either.
        world_page.check_bundle(bundle)
    # Assets are copied even for a --only dev build: the one page being
    # iterated on may be the page that needs the chart bundle.
    _copy_assets(output_dir)

    # One connection and one cache for every market page: eight pages x nine
    # blocks would otherwise re-read the CBOT reference leg eight times.
    ctx = SiteContext.open(today=now.date(), now=now)

    pages: list[tuple[str, str, callable, dict]] = [
        ("world", "index.html", _render_world, {"now": now, "bundle": bundle}),
        ("scan", "scan.html", _render_scan,
         {"public_trust_state": public_trust_state, "now": now}),
        ("accuracy", "accuracy.html", _render_accuracy, {"now": now}),
        ("players", "players.html", _render_players, {}),
        ("origins", "origins.html", _render_origins, {"ctx": ctx, "now": now, "markets": markets}),
        ("workstation", "workstation.html", _render_workstation, {"ctx": ctx, "now": now}),
        ("opportunities", "opportunities.html", _render_opportunities, {"ctx": ctx, "now": now}),
    ]
    withholdings, ledger_anchors = verification_withholdings(now=now)
    for slug, market in markets.items():
        pages.append((
            f"market:{slug}",
            market.url,
            _render_market,
            {"slug": slug, "markets": markets, "tiers": tiers, "ctx": ctx, "now": now,
             "withholdings": withholdings, "ledger_anchors": ledger_anchors},
        ))

    # The ledger links a record's page only while the edition publishes it.
    for name, _relpath, _render, kwargs in pages:
        if name == "accuracy":
            kwargs["known_pages"] = frozenset(relpath for _n, relpath, _r, _k in pages)

    if only:
        wanted = {only, f"market:{only}"}
        pages = [p for p in pages if p[0] in wanted]
    if without_world:
        pages = [p for p in pages if p[0] != "world"]

    results: list[PageResult] = []
    started = time.perf_counter()
    try:
        for name, relpath, render, kwargs in pages:
            try:
                path = render(output_dir, nav, **kwargs)
                results.append(PageResult(name, relpath, path, ok=True))
            except Exception as exc:  # noqa: BLE001 — isolation is the point
                if name in FATAL_PAGES:
                    log.error("%s page failed — there is no site without it", name)
                    raise
                detail = "".join(traceback.format_exception_only(type(exc), exc)).strip()
                log.error("%s failed: %s", name, detail, exc_info=True)
                path = _tombstone(output_dir, relpath, name, detail, nav, now)
                results.append(PageResult(name, relpath, path, ok=False, error=detail))
        # What was published is archived only for a whole edition — the same
        # rule as the manifest: a `--only cbot` dev build published nothing.
        if not only:
            _archive_hazard_flags(ctx, markets, now)
    finally:
        ctx.close()

    failed = [r for r in results if not r.ok]
    log.info("generated %d page(s), %d tombstone(s)", len(results) - len(failed), len(failed))

    # The manifest describes the whole edition, so it is written only for a
    # whole edition. A `--only cbot` dev build would otherwise leave a
    # manifest claiming one page — and the fast-refresh gate reads page
    # coverage, so that manifest would block the next real promotion.
    if not only:
        _write_manifest(output_dir, now, results, time.perf_counter() - started)
    return results


def _write_manifest(
    output_dir: Path, now, results: list[PageResult], seconds: float
) -> None:
    """Write the edition manifest. Isolated: it must never fail a good build.

    The manifest is how the next run proves it is not a regression, so losing
    it is a real cost — but it is a cost paid *next* time. Failing this build
    over it would turn a reporting problem into an outage.
    """
    from app.manifest import build_manifest, write_manifest

    try:
        manifest = build_manifest(
            generated_at=now,
            pages=[{"name": r.name, "url": r.relpath, "ok": r.ok} for r in results],
            generation_seconds=round(seconds, 3),
        )
        path = write_manifest(output_dir, manifest)
        log.info("wrote %s (%s edition, %.2fs)", path.name, manifest["edition"]["mode"], seconds)
    except Exception:  # noqa: BLE001
        log.warning("could not write the edition manifest", exc_info=True)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Generate the Mirror Market static site.")
    parser.add_argument(
        "--only",
        metavar="PAGE",
        help="render one page only: world, scan, accuracy, players, origins, workstation, "
        "opportunities, or a market slug",
    )
    parser.add_argument("--output-dir", default=str(OUTPUT_DIR))
    parser.add_argument(
        "--world-bundle",
        metavar="DIR",
        help="the globe's data: a world bundle with data/world.json "
        "(default $MIRROR_WORLD_BUNDLE, else world/out). Required for a full run.",
    )
    parser.add_argument(
        "--without-world",
        action="store_true",
        help="every page but the globe, no bundle needed: the data check a deploy runs when "
        "the bundle is missing. Never a publishable candidate.",
    )
    args = parser.parse_args(argv)

    results = generate_site(
        output_dir=args.output_dir, only=args.only, world_bundle=args.world_bundle,
        without_world=args.without_world,
    )

    # Tombstones diagnose page failures inside the private candidate; the
    # promotion contract prevents them reaching Pages.
    failed = [r for r in results if not r.ok]
    for result in failed:
        log.error("TOMBSTONE %s at %s: %s", result.name, result.relpath, result.error)
    return 1 if failed else 0


if __name__ == "__main__":
    raise SystemExit(main())
