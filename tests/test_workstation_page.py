"""The workstation page: every section present, every empty state explained.

The page is where a wrong label does the damage, so these tests are mostly
about words: what is called a settlement, what is called a position, and what
says it was not routed.
"""

from __future__ import annotations

import sqlite3
from datetime import date, datetime

import pytest
import yaml
from bs4 import BeautifulSoup

from analysis.futures import options as options_mod
from analysis.futures.privacy import AUDIENCE_PRIVATE
from app.workstation_page import (
    REFERENCE_LABEL,
    SECTION_SPECS,
    WORKSTATION_COMMODITIES,
    build_view,
)
from pipeline import schema

AS_OF = date(2026, 8, 18)
GENERATED = datetime(2026, 8, 18, 21, 30)

CURVE_ROWS = [
    ("Soybeans", "2026-11-01", "Nov 2026", "ZSX26.CBT", 1167.75),
    ("Soybeans", "2027-01-01", "Jan 2027", "ZSF27.CBT", 1183.00),
    ("Soybeans", "2027-03-01", "Mar 2027", "ZSH27.CBT", 1191.25),
    ("Soybean Meal", "2026-12-01", "Dec 2026", "ZMZ26.CBT", 310.80),
    ("Soybean Meal", "2027-01-01", "Jan 2027", "ZMF27.CBT", 313.30),
    ("Soybean Oil", "2026-12-01", "Dec 2026", "ZLZ26.CBT", 68.18),
    ("Soybean Oil", "2027-01-01", "Jan 2027", "ZLF27.CBT", 68.10),
]


@pytest.fixture
def conn():
    connection = sqlite3.connect(":memory:")
    for ddl in schema.ALL_SCHEMAS:
        connection.execute(ddl)
    connection.executemany(
        "INSERT INTO forward_curve (commodity, contract_month, label, ticker, close, "
        "observation_date, volume, open_interest, fetched_date) "
        "VALUES (?,?,?,?,?,'2026-08-18',4210,NULL,'2026-08-18')",
        CURVE_ROWS,
    )
    # The provider's own front-month series, so the page can show it labelled.
    connection.executemany(
        "INSERT INTO prices (commodity, Date, Open, High, Low, Close, Volume) "
        "VALUES (?,?,NULL,NULL,NULL,?,NULL)",
        [("Soybeans", f"2026-08-{day:02d}", 1100.0 + day) for day in range(3, 19)],
    )
    # The one open-interest number this stack has: weekly, whole product,
    # dated to the CFTC report Tuesday rather than to the price session.
    connection.executemany(
        "INSERT INTO cot (commodity, Date, total_open_interest) VALUES (?,?,?)",
        [("Soybeans", "2026-08-11", 812_345.0), ("Soybean Meal", "2026-08-11", 601_200.0)],
    )
    connection.commit()
    yield connection
    connection.close()


@pytest.fixture
def empty_positions(tmp_path):
    return str(tmp_path / "positions")


def view(conn, positions_dir):
    # The private edition: these tests are about what the desk sees. The public
    # edition's redaction is pinned in tests/test_workstation_privacy.py.
    return build_view(
        conn, today=AS_OF, generated_at=GENERATED, positions_dir=positions_dir,
        audience=AUDIENCE_PRIVATE,
    )


def section(page, section_id):
    return next(s for s in page["sections"] if s["id"] == section_id)


# ---------------------------------------------------------------------------
# Shape
# ---------------------------------------------------------------------------


def test_every_declared_section_is_built_in_order(conn, empty_positions):
    page = view(conn, empty_positions)
    assert [s["id"] for s in page["sections"]] == [spec[0] for spec in SECTION_SPECS]
    assert [s["no"] for s in page["sections"]] == [
        f"{i:02d}" for i in range(1, len(SECTION_SPECS) + 1)
    ]


def test_a_non_ok_section_always_names_its_reason(conn, empty_positions):
    for block in view(conn, empty_positions)["sections"]:
        if block["state"] != "ok":
            assert block["reason"].strip(), block["id"]


def test_the_page_stamps_its_session_and_its_method(conn, empty_positions):
    page = view(conn, empty_positions)
    assert page["as_of"] == "2026-08-18"
    assert page["method_version"] == "phase3.futures.v1"
    assert page["generated_at"] == GENERATED.isoformat()


def test_the_working_set_is_the_soy_complex(conn, empty_positions):
    rows = section(view(conn, empty_positions), "contracts")["data"]["commodities"]
    assert [row["commodity"] for row in rows] == list(WORKSTATION_COMMODITIES)


# ---------------------------------------------------------------------------
# Nothing here is a settlement, and nothing here is a position
# ---------------------------------------------------------------------------


def test_every_price_on_the_page_is_labelled_a_delayed_close(conn, empty_positions):
    page = view(conn, empty_positions)
    for row in section(page, "contracts")["data"]["commodities"]:
        for leg in row["legs"]:
            assert leg["price_label"] == "delayed close"
            assert leg["settlement_proven"] is False
            assert leg["price_type"] == "delayed_close"


def test_the_provider_section_denies_settlement_authority_and_routing(conn, empty_positions):
    data = section(view(conn, empty_positions), "provider")["data"]
    assert data["provider"]["settlement_authoritative"] is False
    assert data["provider"]["delayed"] is True
    assert "no connection to any venue, broker or execution system" in data["no_routing_note"]


def test_open_interest_is_reported_unavailable_rather_than_zero(conn, empty_positions):
    page = view(conn, empty_positions)
    curve = section(page, "curve")["data"]
    assert all(row["open_interest_available"] is False for row in curve["commodities"])
    assert "no honest way to derive it" in curve["open_interest_note"]
    for row in section(page, "contracts")["data"]["commodities"]:
        for leg in row["legs"]:
            assert leg["open_interest"] is None


def test_whole_product_open_interest_comes_from_cot_and_says_it_is_not_per_month(
    conn, empty_positions
):
    """The one open-interest number this stack actually has, and its caveats.

    It is weekly, it covers every listed month at once, and it is dated to the
    CFTC report Tuesday (11 Aug) rather than to the price session (18 Aug).
    Each of those three is a way the number could be misread, so each is
    carried on the row rather than left to the reader.
    """
    curve = section(view(conn, empty_positions), "curve")["data"]
    beans = next(row for row in curve["commodities"] if row["commodity"] == "Soybeans")
    aggregate = beans["aggregate_open_interest"]
    assert aggregate["contracts"] == 812_345.0
    assert aggregate["report_date"] == "2026-08-11"      # not the 18th
    assert aggregate["scope"] == "all contract months combined"
    assert "CFTC" in aggregate["source"]
    # And it has not leaked onto a contract row, where it would claim to be
    # one month's open interest.
    assert beans["open_interest_available"] is False
    assert "a whole-product figure attributed to one month would be wrong" in (
        curve["open_interest_note"]
    )


def test_a_commodity_with_no_cot_row_reports_no_open_interest_rather_than_zero(
    conn, empty_positions
):
    """Soybean Oil has no COT row in this fixture. Absence stays absence."""
    curve = section(view(conn, empty_positions), "curve")["data"]
    oil = next(row for row in curve["commodities"] if row["commodity"] == "Soybean Oil")
    assert oil["aggregate_open_interest"] is None


def test_every_products_termination_rule_is_named_on_the_page(conn, empty_positions):
    """The page states each product's rule, and states which products have none.

    The ``not_encoded`` list is empty today because all nine are encoded — the
    list stays because it is what the page would say if a tenth arrived without
    a rule, and an absent list would leave that silence unlabelled.
    """
    data = section(view(conn, empty_positions), "provider")["data"]
    assert data["not_encoded"] == []
    rules = {row["commodity"]: row for row in data["expiry_rules"]}
    assert len(rules) == 9
    assert all(row["confidence"] == "documented" for row in rules.values())
    assert rules["Soybeans"]["first_notice_rule"] == "last_business_day_of_prior_month"
    assert rules["Sugar"]["rule"] == "ice_sugar_last_trading_day"
    assert rules["Cotton"]["rule"] == "ice_cotton_last_trading_day"
    # Sugar's FND absence is a fact about the contract, not a gap in this
    # project, and the page distinguishes the two.
    assert rules["Sugar"]["first_notice_rule"] == "no_notice_day_mechanism"
    assert "no notice day" in rules["Sugar"]["first_notice_note"]
    assert rules["Soybeans"]["first_notice_note"] == ""


def test_the_continuous_series_is_never_offered_as_hedgeable(conn, empty_positions):
    """The provider series is shown, labelled with the roll it does not disclose;
    a stitched series is withheld entirely until the stored history is long enough."""
    data = section(view(conn, empty_positions), "provider")["data"]["continuous"]
    beans = data["Soybeans"]["provider_series"]
    assert beans["available"] is True
    assert beans["hedgeable"] is False
    assert beans["roll_method"] == "provider_front_month"
    assert "does not publish its roll dates" in beans["adjustment_note"]
    # And our own stitched alternative is absent rather than padded.
    assert data["Soybeans"]["available"] is False
    assert "does not pad it" in data["Soybeans"]["reason"]


# ---------------------------------------------------------------------------
# The hedge, with and without a book
# ---------------------------------------------------------------------------


def test_with_no_book_the_hedge_is_a_labelled_reference_calculation(conn, empty_positions):
    page = view(conn, empty_positions)
    assert page["is_reference_calculation"] is True
    hedge = section(page, "hedge")
    assert hedge["state"] == "ok"
    assert hedge["data"]["is_reference"] is True
    assert "not a position and no position has been entered" in hedge["data"]["reference_label"]
    assert page["reference_label"] == REFERENCE_LABEL


def test_the_reference_hedge_sizes_a_thousand_tonnes_and_says_which_month(conn, empty_positions):
    proposal = section(view(conn, empty_positions), "hedge")["data"]["proposals"][0]
    assert proposal["exposure"]["quantity_mt"] == pytest.approx(1_000.0)
    # 1,000 / 136.0777 = 7.35 -> 7 contracts.
    assert proposal["legs"][0]["contracts"] == 7
    assert proposal["legs"][0]["symbol"].startswith("ZS")


def test_the_crush_hedge_is_offered_beside_it_with_its_own_note(conn, empty_positions):
    data = section(view(conn, empty_positions), "hedge")["data"]
    assert data["crush"] is not None
    symbols = [leg["symbol"][:2] for leg in data["crush"]["legs"]]
    assert set(symbols) == {"ZS", "ZM", "ZL"}
    assert "hedge one position once" in data["crush_note"]


def test_the_book_section_says_where_a_position_would_have_to_come_from(conn, empty_positions):
    block = section(view(conn, empty_positions), "book")
    assert block["state"] == "empty"
    assert "ingests no account or clearing feed" in block["reason"]


def test_an_entered_book_replaces_the_reference_calculation(conn, tmp_path):
    (tmp_path / "book.yml").write_text(yaml.safe_dump({
        "physical": [{
            "commodity": "Soybeans", "quantity": 20_000, "unit": "mt", "side": "long",
            "average_cost_usd_mt": 415.0, "mark_contract": "ZSX26",
            "current_basis_usd_mt": -12.5, "location": "NOLA",
        }],
        "limits": [{"key": "net_mt", "scope": "Soybeans", "maximum": 10_000}],
    }), encoding="utf-8")
    page = view(conn, str(tmp_path))
    assert page["is_reference_calculation"] is False
    hedge = section(page, "hedge")["data"]
    assert hedge["is_reference"] is False
    assert hedge["proposals"][0]["exposure"]["quantity_mt"] == pytest.approx(20_000)

    book = section(page, "book")
    assert book["state"] == "ok"
    assert book["data"]["valuation"]["positions"][0]["key"] == "Soybeans @ NOLA"
    assert "not proven exchange settlements" in book["data"]["valuation"]["mark_note"]
    # The limit is crossed twice over, and the page says so rather than blocking.
    assert book["data"]["valuation"]["breaches"]


def test_a_breached_limit_reaches_the_alerts_section(conn, tmp_path):
    (tmp_path / "book.yml").write_text(yaml.safe_dump({
        "physical": [{
            "commodity": "Soybeans", "quantity": 20_000, "unit": "mt", "side": "long",
            "average_cost_usd_mt": 415.0, "mark_contract": "ZSX26",
            "current_basis_usd_mt": -12.5,
        }],
        "limits": [{"key": "net_mt", "scope": "Soybeans", "maximum": 10_000}],
    }), encoding="utf-8")
    alerts = section(view(conn, str(tmp_path)), "alerts")
    assert alerts["state"] == "ok"
    assert any(a["kind"] == "limit_breach" for a in alerts["data"]["alerts"])


def test_a_malformed_position_file_fails_the_page_rather_than_rendering_an_empty_book(conn, tmp_path):
    """'Nothing entered' and 'entered wrongly' are different states, and only
    one of them is safe to render as an empty book."""
    from analysis.futures.positions import PositionError

    (tmp_path / "book.yml").write_text("physical:\n  - commodity: Rapeseed\n    quantity: 1\n",
                                       encoding="utf-8")
    with pytest.raises(PositionError):
        view(conn, str(tmp_path))


# ---------------------------------------------------------------------------
# Scenarios, ticket, calendar, options
# ---------------------------------------------------------------------------


def test_scenarios_run_against_the_sized_hedge(conn, empty_positions):
    panel = section(view(conn, empty_positions), "scenarios")["data"]["panels"][0]
    assert panel["commodity"] == "Soybeans"
    assert panel["quantity_mt"] == pytest.approx(1_000.0)
    assert len(panel["results"]) >= 3
    names = {result["scenario"]["name"] for result in panel["results"]}
    assert any("basis" in name.lower() for name in names)


def test_a_usd_exposure_gets_no_fx_scenarios(conn, empty_positions):
    panel = section(view(conn, empty_positions), "scenarios")["data"]["panels"][0]
    for result in panel["results"]:
        for shock in result["scenario"]["shocks"]:
            assert shock["kind"] != "fx"


def test_the_ticket_section_carries_the_banner_and_both_formats(conn, empty_positions):
    data = section(view(conn, empty_positions), "ticket")["data"]
    assert data["banner"] == "PROPOSAL — NOT ROUTED"
    assert "has not been sent to any venue" in data["disclaimer"]
    ticket = data["tickets"][0]
    assert data["banner"] in ticket["text"]
    assert "PROPOSAL" in ticket["json"]
    assert ticket["id"]


def test_calendar_labels_schedule_basis_and_external_sources(conn, empty_positions):
    data = section(view(conn, empty_positions), "calendar")["data"]
    assert data["events"]
    assert all(event["confidence"] in ("rule", "published_schedule") for event in data["events"])
    assert "NOPA's figures are hand-entered" in data["scope_note"]


def test_the_options_section_reports_no_chain_and_offers_the_manual_route(conn, empty_positions):
    data = section(view(conn, empty_positions), "options")["data"]
    assert data["available"] is False
    assert "No source ingested by this project publishes an option chain" in data["reason"]
    assert "Enter the premium or the implied volatility" in data["manual_workflow"]
    assert data["model"] == "black76"
    assert data["model_assumptions"]


# ---------------------------------------------------------------------------
# Degraded states
# ---------------------------------------------------------------------------


def test_an_empty_database_renders_every_section_as_a_reasoned_empty_state(empty_positions):
    conn = sqlite3.connect(":memory:")
    for ddl in schema.ALL_SCHEMAS:
        conn.execute(ddl)
    page = build_view(conn, today=AS_OF, generated_at=GENERATED, positions_dir=empty_positions)
    states = {s["id"]: s for s in page["sections"]}
    assert states["contracts"]["state"] == "empty"
    assert "Layer 11 fetch has not run" in states["contracts"]["reason"]
    assert states["hedge"]["state"] == "empty"
    assert states["ticket"]["state"] == "empty"
    # The calendar and the options statement need no market data at all.
    assert states["calendar"]["state"] == "ok"
    assert states["options"]["state"] == "ok"
    conn.close()


def test_a_curve_stitched_from_two_sessions_is_flagged_rather_than_used(empty_positions):
    conn = sqlite3.connect(":memory:")
    for ddl in schema.ALL_SCHEMAS:
        conn.execute(ddl)
    conn.executemany(
        "INSERT INTO forward_curve (commodity, contract_month, label, ticker, close, "
        "observation_date, fetched_date) VALUES (?,?,?,?,?,?, '2026-08-18')",
        [
            ("Soybeans", "2026-11-01", "Nov 2026", "ZSX26.CBT", 1167.75, "2026-08-18"),
            ("Soybeans", "2027-01-01", "Jan 2027", "ZSF27.CBT", 1183.00, "2026-08-17"),
        ],
    )
    conn.commit()
    page = build_view(conn, today=AS_OF, generated_at=GENERATED, positions_dir=empty_positions)
    row = next(
        r for r in section(page, "contracts")["data"]["commodities"] if r["commodity"] == "Soybeans"
    )
    assert row["coherent"] is False
    assert "2026-08-17" in row["coherence_note"]
    alerts = section(page, "alerts")["data"]["alerts"]
    assert any("not a single session" in a["message"] for a in alerts)
    conn.close()


def test_a_stitched_curve_says_it_dropped_legs_and_strikes_only_one_session(empty_positions):
    """Invariant 8 on the page: spreads use only the legs that share a session."""
    from scripts.generate_site import _env

    conn = sqlite3.connect(":memory:")
    for ddl in schema.ALL_SCHEMAS:
        conn.execute(ddl)
    conn.executemany(
        "INSERT INTO forward_curve (commodity, contract_month, label, ticker, close, "
        "observation_date, fetched_date) VALUES (?,?,?,?,?,?, '2026-08-18')",
        [
            ("Soybeans", "2026-11-01", "Nov 2026", "ZSX26.CBT", 1167.75, "2026-08-18"),
            ("Soybeans", "2027-01-01", "Jan 2027", "ZSF27.CBT", 1183.00, "2026-08-18"),
            ("Soybeans", "2027-03-01", "Mar 2027", "ZSH27.CBT", 1250.00, "2026-08-17"),
        ],
    )
    conn.commit()
    page = build_view(conn, today=AS_OF, generated_at=GENERATED, positions_dir=empty_positions)
    curve = next(
        r for r in section(page, "curve")["data"]["commodities"] if r["commodity"] == "Soybeans"
    )
    assert curve["coherent"] is False
    assert [(sp["near"], sp["far"]) for sp in curve["spreads"]] == [("ZSX26", "ZSF27")]
    assert all(sp["same_session"] for sp in curve["spreads"])

    html = _env().get_template("workstation.html.j2").render(
        workstation=page, root="", market_nav=[], current_page="workstation",
        generated_at="2026-08-18 21:30",
    )
    text = " ".join(html.split())
    assert "off-session legs were dropped" in text
    assert "ZSH27 observed 2026-08-17" in text
    assert "struck across legs that are not one session" not in text
    conn.close()


# ---------------------------------------------------------------------------
# Options: the chain is still unavailable, and the hand-entered ladder works
# ---------------------------------------------------------------------------


def test_the_options_section_is_empty_but_says_why_when_nothing_is_entered(
    conn, empty_positions, tmp_path
):
    data = section(
        build_view(conn, today=AS_OF, generated_at=GENERATED,
                   positions_dir=empty_positions, options_dir=str(tmp_path / "none"),
                   audience=AUDIENCE_PRIVATE),
        "options",
    )["data"]
    assert data["available"] is False                 # the chain, still
    # And the two absences are stated separately: ours and the market's.
    assert "no source ingested by this project" in data["reason"].lower()

    entered = section(
        build_view(conn, today=AS_OF, generated_at=GENERATED,
                   positions_dir=empty_positions, options_dir=str(tmp_path / "none"),
                   audience=AUDIENCE_PRIVATE),
        "options_entered",
    )
    assert entered["state"] == "empty"
    assert "no options entered" in entered["reason"].lower()


def test_a_hand_entered_option_is_valued_against_the_board_and_labelled_a_model_value(
    conn, empty_positions, tmp_path
):
    """The end-to-end fill: a broker quote in a file, priced off our own curve.

    ZSX26 prints 1167.75 in the fixture curve, so the 1200 call is out of the
    money and its delta must be below 0.5. Everything on the row is stamped
    manual and carries the source string from the file.
    """
    ladder = tmp_path / "options"
    ladder.mkdir()
    (ladder / "book.yml").write_text(
        "options:\n"
        "  - underlying: ZSX26\n    right: call\n    strike: 1200\n"
        "    expiry: 2026-10-23\n    quoted_on: 2026-08-18\n"
        "    source: Broker XYZ 15:40 CT\n    implied_volatility: 0.185\n",
        encoding="utf-8",
    )
    data = section(
        build_view(conn, today=AS_OF, generated_at=GENERATED,
                   positions_dir=empty_positions, options_dir=str(ladder),
                   audience=AUDIENCE_PRIVATE),
        "options_entered",
    )["data"]
    row = data["entered"][0]
    assert row["valued"] is True
    assert row["forward"] == 1167.75
    assert 0.0 < row["greeks"]["delta"] < 0.5
    assert row["price_type"] == "manual"
    assert "Broker XYZ" in row["volatility_source"]
    assert "4.0%" in data["rate_note"]


def test_a_malformed_options_document_fails_the_page_rather_than_rendering_empty(
    conn, empty_positions, tmp_path
):
    """Same rule as the position book: entered wrongly is not entered nothing."""
    ladder = tmp_path / "options"
    ladder.mkdir()
    (ladder / "bad.yml").write_text("options:\n  - right: call\n", encoding="utf-8")
    with pytest.raises(options_mod.OptionEntryError):
        build_view(conn, today=AS_OF, generated_at=GENERATED,
                   positions_dir=empty_positions, options_dir=str(ladder),
                   audience=AUDIENCE_PRIVATE)


def test_a_mark_shows_its_own_session_not_the_build_date(conn, tmp_path):
    """B48 (#626): an ICE bar lands one weekday after CBOT, so a cotton mark is
    a session older than the page's ``marked`` build date. The mark says which."""
    conn.execute(
        "INSERT INTO forward_curve (commodity, contract_month, label, ticker, close, "
        "observation_date, volume, open_interest, fetched_date) "
        "VALUES ('Cotton','2026-12-01','Dec 2026','CTZ26.NYB',66.50,'2026-08-17',900,NULL,'2026-08-18')"
    )
    conn.commit()
    (tmp_path / "book.yml").write_text(yaml.safe_dump({
        "physical": [{
            "commodity": "Cotton", "quantity": 500, "unit": "mt", "side": "long",
            "average_cost_usd_mt": 1400.0, "mark_contract": "CTZ26",
            "current_basis_usd_mt": 0.0, "location": "Memphis",
        }],
    }), encoding="utf-8")
    page = view(conn, str(tmp_path))
    position = section(page, "book")["data"]["valuation"]["positions"][0]
    assert position["mark_date"] == "2026-08-17"

    from scripts.generate_site import _env

    html = _env().get_template("workstation.html.j2").render(
        workstation=page, root="", market_nav=[], current_page="workstation",
        generated_at="2026-08-18 21:30",
    )
    text = " ".join(html.split())
    assert "session 2026-08-17" in text


def test_a_contract_past_its_first_notice_day_is_flagged_on_the_curve(conn, empty_positions):
    """E2 audit m11 (2026-12-01): ZMZ26 and ZLZ26 listed as ordinary rows with
    first notice 2026-11-30 on a 1 Dec page. Past the notice day the contract is
    in delivery, and the row says so; a contract before it says nothing."""
    from scripts.generate_site import _env

    page = build_view(conn, today=date(2026, 11, 2), generated_at=GENERATED, positions_dir=empty_positions)
    html = _env().get_template("workstation.html.j2").render(
        workstation=page, root="", market_nav=[], current_page="workstation",
        generated_at="2026-11-02 21:30",
    )
    rows = {
        " ".join(tr.get_text(" ").split()).split(" ")[0]: " ".join(tr.get_text(" ").split())
        for tr in BeautifulSoup(html, "html.parser").select("tr.crow")
    }
    assert "past first notice" in rows["ZSX26"]   # FND 2026-10-30
    assert "first notice" not in rows["ZSF27"].replace("First notice", "")
    assert "past first notice" not in rows["ZMZ26"]  # FND 2026-11-30, still ahead


# ---------------------------------------------------------------------------
# US crush pace (#708): NASS (Layer 39) beside NOPA (hand-entered), never mixed
# ---------------------------------------------------------------------------

NOPA_HEADER = "report_month,release_date,crush_bu,oil_stocks_lb,source_url\n"


def _seed_nass(connection):
    # The 3 Aug 2026 release (June 2026 data), released before AS_OF.
    connection.executemany(
        "INSERT INTO nass_fats_oils (month_end, item, value, withheld, unit, release_date) "
        "VALUES (?,?,?,?,?,'2026-08-03')",
        [
            ("2026-06-30", "soybeans_crushed", 6_150_000, 0, "short_tons"),
            ("2026-06-30", "crude_oil_produced", 2_400_000, 0, "thousand_lb"),
            ("2026-06-30", "meal_produced", 4_550_000, 0, "short_tons"),
            ("2026-06-30", "crude_oil_stocks", None, 1, "thousand_lb"),
        ],
    )


def _nopa_file(tmp_path, rows=""):
    path = tmp_path / "nopa.csv"
    path.write_text(NOPA_HEADER + rows, encoding="utf-8")
    return str(path)


def _pace_view(conn, positions_dir, nopa_path):
    return build_view(
        conn, today=AS_OF, generated_at=GENERATED, positions_dir=positions_dir,
        audience=AUDIENCE_PRIVATE, nopa_path=nopa_path,
    )


def test_crush_pace_sits_right_after_the_board_crush():
    ids = [spec[0] for spec in SECTION_SPECS]
    assert ids[ids.index("crush") + 1] == "crush_pace"


def test_crush_pace_shows_nass_labelled_and_nopa_separately(conn, empty_positions, tmp_path):
    _seed_nass(conn)
    nopa = _nopa_file(tmp_path, "2026-07,2026-08-17,198000000,1300000000,https://example.org/jul\n")
    page = _pace_view(conn, empty_positions, nopa)
    s = section(page, "crush_pace")
    assert s["state"] == "ok"
    nass = s["data"]["nass"]
    assert nass["label"] == "NASS, all US crushers"
    assert nass["months"][0]["month"] == "2026-06"
    assert nass["months"][0]["release_date"] == "2026-08-03"
    assert nass["months"][0]["cells"]["crude_oil_stocks"]["state"] == "withheld"
    # AS_OF 2026-08-18: the July report (17 Aug) is out and entered; nothing missing.
    assert [r["report_month"] for r in s["data"]["nopa"]["rows"]] == ["2026-07"]
    # AS_OF 2026-08-18: Jun (15 Jul) and May (15 Jun) reports are due too and not entered.
    assert s["data"]["nopa"]["missing_releases"] == ["2026-07-15", "2026-06-15"]


def test_crush_pace_renders_the_label_release_dates_and_derived_words(conn, empty_positions, tmp_path):
    from scripts.generate_site import _env

    _seed_nass(conn)
    page = _pace_view(conn, empty_positions, _nopa_file(tmp_path))
    html = _env().get_template("workstation.html.j2").render(
        workstation=page, root="", market_nav=[], current_page="workstation",
        generated_at="2026-08-18 21:30",
    )
    block = BeautifulSoup(html, "html.parser").select_one("#section-crush_pace")
    text = " ".join(block.get_text(" ").split())
    assert "NASS, all US crushers" in text
    assert "released 2026-08-03" in text
    assert "6,150,000" in text and "short tons" in text
    assert "withheld" in text
    assert "derived" in text
    # NOPA's own release of 17 Aug is out by AS_OF and not entered: named, not filled.
    assert "2026-08-17" in text and "not entered" in text
    assert "Crush, bu derived" in text
    nass_card = block.select_one(".nass-card")
    assert "NOPA" not in nass_card.get_text(" ").replace("never NOPA", "")


def test_crush_pace_labels_a_repeated_month_as_of_its_release_not_released(conn, empty_positions, tmp_path):
    from scripts.generate_site import _env

    _seed_nass(conn)
    # The 1 Sep release (July data) repeats June: June's row now carries 1 Sep.
    conn.executemany(
        "INSERT OR REPLACE INTO nass_fats_oils (month_end, item, value, withheld, unit, release_date) "
        "VALUES (?,?,?,?,?,'2026-09-01')",
        [("2026-07-31", "soybeans_crushed", 6_200_000, 0, "short_tons"),
         ("2026-06-30", "soybeans_crushed", 6_160_000, 0, "short_tons")],
    )
    page = build_view(
        conn, today=date(2026, 9, 2), generated_at=GENERATED, positions_dir=empty_positions,
        audience=AUDIENCE_PRIVATE, nopa_path=_nopa_file(tmp_path),
    )
    html = _env().get_template("workstation.html.j2").render(
        workstation=page, root="", market_nav=[], current_page="workstation",
        generated_at="2026-09-02 21:30",
    )
    rows = BeautifulSoup(html, "html.parser").select("#section-crush_pace .nass-card tbody tr")
    cells = {r.select("td")[0].get_text(strip=True): r.select("td")[1].get_text(" ", strip=True) for r in rows}
    assert cells["July 2026"] == "released 2026-09-01"
    assert cells["June 2026"] == "as of the 2026-09-01 release"
    note = BeautifulSoup(html, "html.parser").select_one("#section-crush_pace .nass-card").get_text(" ")
    assert "first-release date is not stored" in " ".join(note.split())


def test_crush_pace_with_nothing_stored_or_entered_says_why(conn, empty_positions, tmp_path):
    page = _pace_view(conn, empty_positions, _nopa_file(tmp_path))
    s = section(page, "crush_pace")
    assert s["state"] == "ok"
    assert s["data"]["nass"]["months"] == ()
    assert "no NASS Fats & Oils release stored" in s["data"]["nass"]["reason"]
    assert s["data"]["nopa"]["rows"] == []


def test_calendar_rows_link_to_the_stored_values(conn, empty_positions, tmp_path):
    _seed_nass(conn)
    nopa = _nopa_file(tmp_path, "2026-07,2026-08-17,198000000,1300000000,https://example.org/jul\n")
    events = {e["key"]: e for e in section(_pace_view(conn, empty_positions, nopa), "calendar")["data"]["events"]}
    nass = events["nass_crush"]
    assert nass["stored_href"] == "#section-crush_pace"
    assert nass["stored_value"] == "June 2026: 6,150,000 short tons crushed"
    assert nass["last_observed"] == "2026-08-03"
    nopa_event = events["nopa"]
    assert nopa_event["stored_href"] == "#section-crush_pace"
    assert nopa_event["stored_value"] == "July 2026: 198,000,000 bu crushed (entered)"
    assert nopa_event["last_observed"] == "2026-08-17"


def test_calendar_nopa_row_with_no_entry_links_nothing(conn, empty_positions, tmp_path):
    events = {e["key"]: e for e in section(
        _pace_view(conn, empty_positions, _nopa_file(tmp_path)), "calendar")["data"]["events"]}
    assert events["nopa"]["stored_value"] is None
    assert events["nopa"]["stored_href"] is None
