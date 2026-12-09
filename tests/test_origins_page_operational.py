"""The origin page as a workflow: readiness, renewals, and the flip table.

Rendered, not just built. The page is the only place a trader meets any of
this, and the two failures that matter are both rendering failures: a command
whose ``<VALUE>`` placeholder a browser eats as a tag (the site renders with
autoescape on since #313), and a blocked page that names no way forward.

Both the empty set and a complete one are exercised. The complete one comes
from ``tests/fixtures/assumptions_complete/`` — invented values, loaded through
``MIRROR_ASSUMPTIONS_DIR``, and never from the shipped directory, which is
correctly empty and would leave the success path unrendered forever.
"""

from __future__ import annotations

import sqlite3
from datetime import date, datetime, timezone
from pathlib import Path

import pytest
from bs4 import BeautifulSoup

import config
from analysis.futures.privacy import AUDIENCE_PRIVATE
from analysis.origins.assumptions import AssumptionSet, load_assumptions
from app.origins_page import build_view
from pipeline import schema

TODAY = date(2026, 8, 18)
FIXTURE_SET = Path(__file__).parent / "fixtures" / "assumptions_complete"


@pytest.fixture
def db(tmp_path):
    """One realistic session of all three origin legs into North China."""
    conn = sqlite3.connect(str(tmp_path / "origins.db"))
    for ddl in (
        schema._CREATE_GULF_BIDS,
        schema._CREATE_ARGENTINA_FOB,
        schema._CREATE_BRAZIL_SPOT,
        schema._CREATE_CURRENCIES,
        schema._CREATE_ORIGIN_RANKINGS,
    ):
        conn.execute(ddl)
    conn.executemany(
        "INSERT INTO gulf_bids (report_date, commodity, location, delivery, average, "
        "futures_month) VALUES (?,?,?,?,?,?)",
        [
            ("2026-08-17", "Soybeans", "Gulf Coast Ports", "Sep¹", 12.6875, 11),
            ("2026-08-17", "Soybeans", "Gulf Coast Ports", "Sep²", 12.6975, 11),
        ],
    )
    conn.executemany(
        "INSERT INTO argentina_fob (date, product, position, ship_from, ship_to, "
        "price_usd_mt) VALUES (?,?,?,?,?,?)",
        [("2026-08-17", "Soybeans", "12019000190C", "2026-09", "2026-10", 452.0)],
    )
    conn.executemany(
        "INSERT INTO brazil_spot_prices (Date, commodity, price_brl, unit) VALUES (?,?,?,?)",
        [("2026-08-17", "Soybean (AgRural Paranaguá FOB)", 2433.33, "BRL/MT")],
    )
    conn.executemany(
        "INSERT INTO currencies (pair, Date, Open, High, Low, Close) VALUES (?,?,?,?,?,?)",
        [("BRL/USD", "2026-08-17", 0.1958, 0.1959, 0.1957, 0.19584)],
    )
    conn.commit()
    yield conn
    conn.close()


def _render(view: dict) -> BeautifulSoup:
    """Through the site's own environment, exactly as deployed."""
    from scripts.generate_site import _env

    now = datetime(2026, 8, 18, 21, 0, tzinfo=timezone.utc)
    html = _env().get_template("origins.html.j2").render(
        origins=view,
        root="",
        market_nav=[],
        current_page="origins",
        current_market=None,
        day_line="TUESDAY 18 AUGUST 2026",
        generated_at=now.strftime("%Y-%m-%d %H:%M UTC"),
        generated_at_iso=now.isoformat(),
    )
    return BeautifulSoup(html, "html.parser")


def _section(soup: BeautifulSoup, section_id: str) -> str:
    node = soup.select_one(f"#section-{section_id}")
    assert node is not None, section_id
    return node.get_text("\n", strip=True)


# ---------------------------------------------------------------------------
# The blocked page still tells a trader what to do
# ---------------------------------------------------------------------------
def test_a_page_with_nothing_entered_names_every_input_and_the_command_for_it(db):
    view = build_view(db, today=TODAY, assumptions=AssumptionSet(assumptions=()))
    soup = _render(view)
    readiness = _section(soup, "readiness")

    assert "Route readiness" in readiness
    for component in ("Ocean freight", "Elevation", "Marine insurance",
                      "Destination port costs", "Financing / carry", "Quality adjustment"):
        assert component in readiness, component
    assert "python scripts/enter_assumption.py" in readiness


def test_the_placeholder_survives_rendering_rather_than_being_eaten_as_a_tag(db):
    """<VALUE> must survive rendering as text, never be eaten as a tag."""
    view = build_view(db, today=TODAY, assumptions=AssumptionSet(assumptions=()))
    readiness = _section(_render(view), "readiness")
    assert "--value <VALUE>" in readiness
    assert "--entered-by <you@example.com>" in readiness


def test_no_rendered_command_carries_a_suggested_number(db):
    view = build_view(db, today=TODAY, assumptions=AssumptionSet(assumptions=()))
    for window_view in view["views"]:
        for route in window_view["readiness"]["routes"]:
            for requirement in route["requirements"]:
                assert "--value <VALUE>" in requirement["command"]


def test_the_declared_leg_with_no_price_series_says_so_rather_than_listing_inputs(db):
    view = build_view(db, today=TODAY, assumptions=AssumptionSet(assumptions=()))
    readiness = _section(_render(view), "readiness")
    assert "no PNW price series is ingested" in readiness


# ---------------------------------------------------------------------------
# The complete page — the success path, from a fixture set
# ---------------------------------------------------------------------------
@pytest.fixture
def complete(monkeypatch):
    monkeypatch.setenv("MIRROR_ASSUMPTIONS_DIR", str(FIXTURE_SET))
    # The desk stack sits in the fixture's private/ tier; only the private
    # audience reads it (B12 #409), exactly as the desk edition does.
    return load_assumptions(FIXTURE_SET, audience=AUDIENCE_PRIVATE)


def test_every_supported_route_reads_ready_once_its_inputs_are_entered(db, complete):
    view = build_view(db, today=TODAY, assumptions=complete)
    default = next(v for v in view["views"] if v["is_default"])
    routes = {r["leg_id"]: r for r in default["readiness"]["routes"]}
    for leg_id in ("us_gulf", "br_paranagua", "ar_up_river"):
        assert routes[leg_id]["is_ready"], leg_id
    assert routes["us_pnw"]["is_ready"] is False  # declared, no price series
    assert default["readiness"]["ready_count"] == 3
    assert default["readiness"]["route_count"] == 3


def test_the_flip_table_names_which_input_would_change_the_answer(db, complete):
    view = build_view(db, today=TODAY, assumptions=complete)
    default = next(v for v in view["views"] if v["is_default"])
    sensitivity = default["sensitivity"]
    assert sensitivity["flip_moves"], "a ranked board must produce a flip table"
    fragile = sensitivity["most_fragile"]
    assert fragile is not None
    assert fragile["move"] is not None
    assert fragile["leader"] != fragile["challenger"]

    rendered = _section(_render(view), "sensitivity")
    assert "Which input flips it" in rendered


def test_a_shared_input_is_rendered_as_unable_to_flip_rather_than_as_a_big_number(db, complete):
    view = build_view(db, today=TODAY, assumptions=complete)
    default = next(v for v in view["views"] if v["is_default"])
    shared = [m for m in default["sensitivity"]["flip_moves"] if m["shared"]]
    assert shared, "duty, VAT and discharge are entered once for the destination"
    assert all(m["move"] is None and m["reason"] for m in shared)


def test_a_qualified_duty_rate_renders_with_its_caveat_on_the_waterfall(db, complete):
    """B22 #485: the US-origin duty is conditional, and the rendered rung says so."""
    view = build_view(db, today=TODAY, assumptions=complete)
    waterfall = _section(_render(view), "waterfall")
    assert "FIXTURE caveat — assumes a Section 301 exclusion" in waterfall


def test_the_renewals_section_reports_a_clear_queue_when_nothing_lapses(db, complete):
    view = build_view(db, today=TODAY, assumptions=complete)
    renewals = next(s for s in view["sections"] if s["id"] == "renewals")
    assert renewals["data"]["nothing_due"] is True
    assert "Nothing has expired" in _section(_render(view), "renewals")


def test_the_renewals_section_names_the_owner_and_what_goes_dark(db, complete):
    """A lapse is only actionable if it says who renews it and what it costs."""
    from dataclasses import replace

    aging = AssumptionSet(
        assumptions=tuple(
            replace(item, expires_on=date(2026, 8, 25))
            if item.id == "fixture.ocean_freight.br_paranagua" else item
            for item in complete.assumptions
        ),
        loaded_from=complete.loaded_from,
    )
    view = build_view(db, today=TODAY, assumptions=aging)
    renewals = next(s for s in view["sections"] if s["id"] == "renewals")
    lapsing = {row["id"]: row for row in renewals["data"]["expiring"]}
    assert lapsing["fixture.ocean_freight.br_paranagua"]["days_to_expiry"] == 7
    assert lapsing["fixture.ocean_freight.br_paranagua"]["routes_blocked"] == ["br_paranagua"]

    rendered = _section(_render(view), "renewals")
    assert "fixture.ocean_freight.br_paranagua" in rendered
    assert "br_paranagua" in rendered


def test_a_lapsed_input_blocks_the_route_and_the_page_says_which_one(db, complete):
    from dataclasses import replace

    lapsed = AssumptionSet(
        assumptions=tuple(
            replace(item, expires_on=date(2026, 8, 10))
            if item.id == "fixture.ocean_freight.br_paranagua" else item
            for item in complete.assumptions
        ),
        loaded_from=complete.loaded_from,
    )
    view = build_view(db, today=TODAY, assumptions=lapsed)
    default = next(v for v in view["views"] if v["is_default"])
    brazil = next(
        r for r in default["readiness"]["routes"] if r["leg_id"] == "br_paranagua"
    )
    assert brazil["is_ready"] is False
    assert brazil["blocking"] == ["ocean_freight"]
    freight = next(
        r for r in brazil["requirements"] if r["component"] == "ocean_freight"
    )
    assert freight["status"] == "expired"
    assert freight["entered_by"] == "fixture"

    # and the landed total is withheld rather than computed without it
    row = next(
        r for r in default["decision"]["rows"] if r["origin_key"] == "br_paranagua"
    )
    assert row["landed_usd_mt"] is None


def test_the_fixture_set_is_never_what_the_site_loads():
    """config points at the shipped directory; the override is a test-only door."""
    import config

    assert Path(config.ASSUMPTIONS_DIR).resolve() != FIXTURE_SET.resolve()


# ---------------------------------------------------------------------------
# Cyclone hazard chips (S2 #374 slice 4, #390)
# ---------------------------------------------------------------------------
def test_the_origins_board_carries_the_hazard_chip_per_resolved_leg(db):
    view_for = {
        "us_gulf:cif": {"state": "flag", "severity": "warning", "partial": False, "chip": "storm",
                        "chip_class": "hz-warning", "text": "Francine (NHC): tropical-storm-force winds",
                        "level": "ts_force", "storm": "Francine", "storm_id": "al062024", "source": "NHC",
                        "first_arrival_h": 24, "first_arrival_at": "2024-09-12T00:00:00Z",
                        "reason": None, "uncovered": [], "anchor": "markets/cbot.html#block-weather"},
        "brazil:paranagua": {"state": "not_covered", "severity": None, "partial": False,
                             "chip": "storm: not covered", "chip_class": "hz-quiet",
                             "text": "Paranaguá: South Atlantic — no publishable cyclone source",
                             "level": None, "storm": None, "storm_id": None, "source": None,
                             "first_arrival_h": None, "first_arrival_at": None,
                             "reason": "South Atlantic — no publishable cyclone source",
                             "uncovered": [], "anchor": "markets/brazil.html#block-weather"},
    }
    view = build_view(db, today=TODAY, hazards=view_for)
    rows = {row["origin_key"]: row for row in view["views"][0]["decision"]["rows"]}
    assert rows["us_gulf"]["hazard"] is view_for["us_gulf:cif"]
    assert rows["br_paranagua"]["hazard"] is view_for["brazil:paranagua"]
    assert rows["ar_up_river"]["hazard"] is None  # resolved, but not in the dict handed over
    chips = _render(view).select("#section-decision a.hz-chip")
    assert {c.get_text(strip=True) for c in chips} == {"storm", "storm: not covered"}
    gulf = next(c for c in chips if c.get_text(strip=True) == "storm")
    assert gulf["href"] == "markets/cbot.html#block-weather"
    assert gulf["title"] == "Francine (NHC): tropical-storm-force winds"
    assert "hz-warning" in gulf["class"]


def test_no_hazards_handed_over_means_no_chip_anywhere(db):
    view = build_view(db, today=TODAY)
    assert all(row["hazard"] is None for row in view["views"][0]["decision"]["rows"])
    # Scoped to the board: the "How to read" key legitimately shows the chip swatches.
    assert not _render(view).select("#section-decision .hz-chip")


def test_synthetic_private_route_through_cost_ranking_sensitivity_and_hedge(db, complete):
    """SYNTHETIC DRILL: no participant, quote, or commercial decision is recorded."""
    from analysis.futures.domain import Side
    from analysis.futures.hedge import propose_hedge
    from tests.test_futures_hedge import BEANS, curve, exposure

    view = build_view(db, today=TODAY, assumptions=complete, audience=AUDIENCE_PRIVATE)
    default = next(v for v in view["views"] if v["is_default"])
    gulf = next(row for row in default["decision"]["rows"] if row["origin_key"] == "us_gulf")
    assert default["decision"]["window_start"] == "2026-09-01"
    assert gulf["incoterm"] == "CIF barge"
    assert gulf["grade"]
    assert gulf["landed_usd_mt"] == pytest.approx(668.21, abs=0.3)  # US-origin duty, B22 #485
    components = {step["component"] for step in gulf["steps"]}
    assert {"elevation", "ocean_freight", "marine_insurance", "financing",
            "destination_port_costs", "quality_adjustment"} <= components
    assert gulf["rank"] is not None
    assert default["sensitivity"]["flip_moves"]
    # Independent, explicitly assumed drill exposure. A landed quote does not
    # establish the desk's position, pricing convention, or hedge mandate.
    hedge = propose_hedge(exposure(Side.LONG, basis_source="SYNTHETIC DRILL assumption"),
                          curve("Soybeans", BEANS), as_of=TODAY)
    assert hedge.legs[0].contract.symbol == "ZSX26"
    assert hedge.legs[0].contracts == 73
    assert hedge.residual_mt == pytest.approx(66.3234, abs=0.001)
    assert hedge.basis_risk_usd_per_mt_move == 10_000
    rendered = _render(view).get_text(" ", strip=True)
    assert "PRIVATE" in rendered.upper() and "FIXTURE" in rendered


def test_an_fob_board_observed_days_apart_is_withheld_with_its_reason(db, complete):
    """The page says *why* the FOB board is empty — never a bare 'no data'."""
    db.execute("UPDATE gulf_bids SET report_date = '2026-08-13'")
    db.commit()
    view = build_view(db, today=TODAY, assumptions=complete)
    fob = _section(_render(view), "fob")

    assert "withheld" in fob.lower()
    assert "4 days apart" in fob
    assert "leads the next by" not in fob


def test_the_brazil_row_is_withheld_with_the_missing_port_margin_named(db, complete):
    """B21 #483: AgRural's level is an on-truck port bid, not FOB vessel.

    With every post-FOB rung entered and only the truck-to-vessel port margin
    absent, the page must withhold the Brazil total and say which rung is
    missing — never read the bid as FOB and cost the cargo from there.
    """
    without_bridge = AssumptionSet(
        assumptions=tuple(
            item for item in complete.assumptions
            if item.id != "fixture.origin_port_costs.br_paranagua"
        ),
        loaded_from=complete.loaded_from,
    )
    view = build_view(db, today=TODAY, assumptions=without_bridge)
    default = next(v for v in view["views"] if v["is_default"])
    brazil = next(
        r for r in default["readiness"]["routes"] if r["leg_id"] == "br_paranagua"
    )
    assert brazil["is_ready"] is False
    assert brazil["blocking"] == ["origin_port_costs"]
    assert brazil["incoterm"] == "DAP truck"

    row = next(r for r in default["decision"]["rows"] if r["origin_key"] == "br_paranagua")
    assert row["landed_usd_mt"] is None
    assert "FOB" not in row["label"]

    soup = _render(view)
    assert "Origin port costs are not entered for this route" in _section(soup, "decision")
    readiness = _section(soup, "readiness")
    assert "--component origin_port_costs" in readiness
    assert "--origin br_paranagua" in readiness


# ── #775: the "since the previous run" diff never reads backwards ────────


def _archive_previous_run(conn, run_date: date, today: date) -> None:
    """Archive a ranking struck on run_date, for the window today's page defaults to."""
    from analysis.origins.comparison import build_ranking
    from analysis.origins.history import ranking_rows
    from analysis.origins.sources import offered_windows

    windows = offered_windows(today)
    ranking = build_ranking(
        conn, destination_key=next(iter(config.DESTINATION_PORTS)),
        window=windows[1] if len(windows) > 1 else windows[0],
        today=run_date, assumptions=AssumptionSet(assumptions=()),
    )
    for row in ranking_rows(ranking):
        row["generated_at"] = f"{run_date.isoformat()}T21:00:00+00:00"
        conn.execute(
            f"INSERT INTO origin_rankings ({', '.join(row)}) VALUES ({', '.join('?' * len(row))})",
            list(row.values()),
        )
    conn.commit()


def _changes_section(view: dict) -> dict:
    return next(s for s in view["sections"] if s["id"] == "changes")


def test_a_diff_against_a_run_newer_than_todays_rows_is_withheld(db):
    """Run B (08-18) archived its ranking off the 08-18 Gulf bids, then failed smoke.

    Today's database is the older seed: its bids end 08-17. Before #775 the
    page diffed 08-17 against 08-18 as a move "since the previous run".
    """
    today = date(2026, 8, 19)
    db.execute(
        "INSERT INTO gulf_bids (report_date, commodity, location, delivery, average, futures_month) "
        "VALUES ('2026-08-18', 'Soybeans', 'Gulf Coast Ports', 'Sep¹', 12.9, 11)"
    )
    _archive_previous_run(db, date(2026, 8, 18), today)
    db.execute("DELETE FROM gulf_bids WHERE report_date = '2026-08-18'")
    db.commit()

    section = _changes_section(build_view(db, today=today, assumptions=AssumptionSet(assumptions=())))

    assert section["state"] == "empty"
    assert section["data"] == {}
    assert "us_gulf observed 2026-08-17, older than 2026-08-18" in section["reason"]
    assert section["reason"].endswith("the run archived rows this database does not hold")  # no ticket refs in public copy


def test_a_diff_against_an_older_run_is_still_drawn(db):
    today = date(2026, 8, 19)
    db.execute("DELETE FROM gulf_bids")
    db.execute(
        "INSERT INTO gulf_bids (report_date, commodity, location, delivery, average, futures_month) "
        "VALUES ('2026-08-14', 'Soybeans', 'Gulf Coast Ports', 'Sep¹', 12.5, 11)"
    )
    _archive_previous_run(db, date(2026, 8, 14), today)
    db.execute(
        "INSERT INTO gulf_bids (report_date, commodity, location, delivery, average, futures_month) "
        "VALUES ('2026-08-17', 'Soybeans', 'Gulf Coast Ports', 'Sep¹', 12.6875, 11)"
    )
    db.commit()

    section = _changes_section(build_view(db, today=today, assumptions=AssumptionSet(assumptions=())))

    assert section["state"] == "ok"
    assert section["data"]["previous_run"] == "2026-08-14"
