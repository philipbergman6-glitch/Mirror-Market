"""The nine block builders and the ported headline sections (M18 #214).

What these pin, in order of how expensive the bug would be:

1. **Units.** A price is published in USD/MT off a registry pointer. Getting
   this wrong ships a soybean price out by a factor of 36.7 or by the exchange
   rate, and it looks perfectly plausible on the page.
2. **The market is a parameter.** Adding a market must not need code, and no
   builder may branch on which market it is looking at.
3. **A number is one session's number.** Basis and crush are struck on a date
   both/all legs printed; there is no cross-day arithmetic.
4. **An empty block says why.** Including when the builder itself blows up.
"""

from __future__ import annotations

import sqlite3
from dataclasses import replace
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

import pandas as pd
import pytest

import config
from analysis.futures.crush import (
    MIN_DAYS_TO_EXPIRY,
    CrushContracts,
    crush_contract_candidates,
)
from analysis.futures.domain import contracts_from
from app import block_builders
from app import markets as markets_mod
from app.block_builders import SiteContext, build_blocks
from app.markets import block_reads, compute_tiers, load_markets
from app.sections import (
    CHART_WINDOW_SESSIONS,
    clip,
    emerging_markets_section,
    forward_curves_section,
    relative_value_section,
    risk_monitor_section,
    seasonal_section,
    section,
)
from fetchers.akshare import crush_delivery_months
from pipeline import schema
from pipeline.units import native_label
from tests.sqlite_reads import tables_read

# Anchored to the clock, not to a literal date. A frozen anchor rots: the
# seeded rows are struck at `TODAY - offset`, but
# `test_a_full_page_renders_real_numbers_not_a_placeholder` goes through
# `generate_site()`, which builds its own context from `datetime.now(utc)`
# rather than taking one. With a literal anchor the fixture's rows aged one
# day per real day until they fell outside the freshness window and the page
# stopped rendering a price — green on 2026-08-19, red on 2026-08-22 against a
# docs-only commit (#297). Matching UTC exactly is deliberate: `date.today()`
# is local and would disagree with the renderer for part of every day.
TODAY = datetime.now(timezone.utc).date()


def _day(offset: int) -> str:
    return (TODAY - timedelta(days=offset)).isoformat()


# A MAGyP band still open on `_day(0)`: a band that has sailed is withheld
# (B41 #550), so a fixed month would stop rendering once the calendar passed it.
_OPEN_BAND = TODAY.strftime("%Y-%m")


def _crush_candidates() -> tuple[CrushContracts, ...]:
    """The three nearest listed crush periods at TODAY, from the roll rule.

    Derived, never spelled out: a fixture that names ZSU26 by hand is a test
    that starts failing the session Sep 2026 stops trading (it did, 2026-09-08
    to 2026-09-19, and took the daily deploy down with it).
    """
    return crush_contract_candidates(TODAY, count=3)


def _expected_crush() -> CrushContracts:
    """The period `named_board_crush` must pick: nearest with every leg still
    carrying at least MIN_DAYS_TO_EXPIRY sessions."""
    for candidate in _crush_candidates():
        legs = (candidate.bean, candidate.meal, candidate.oil)
        if all((leg.days_to_expiry(TODAY) or 0) >= MIN_DAYS_TO_EXPIRY for leg in legs):
            return candidate
    raise AssertionError("no crush period with all legs eligible in the next three")


@pytest.fixture
def seeded(tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
    """A DB carrying one real row per market source, at known numbers."""
    db_path = tmp_path / "blocks.db"
    conn = sqlite3.connect(str(db_path))
    for ddl in (
        schema._CREATE_PRICES,
        schema._CREATE_WEATHER,
        schema._CREATE_PSD,
        schema._CREATE_CURRENCIES,
        schema._CREATE_DCE_FUTURES,
        schema._CREATE_DCE_CONTRACT_BARS,
        schema._CREATE_ARGENTINA_FOB,
        schema._CREATE_GULF_BIDS,
        schema._CREATE_INDIA_DOMESTIC,
        schema._CREATE_BRAZIL_SPOT,
        schema._CREATE_SAFEX,
        schema._CREATE_SAGIS_DELIVERIES,
        schema._CREATE_EC_OILSEED_PRICES,
        schema._CREATE_FORWARD_CURVE,
        schema._CREATE_CONTRACT_BARS,
    ):
        conn.execute(ddl)

    # CBOT: cents/bu, cents/lb, USD/short ton — three different native units
    # on one table, which is the whole reason `unit` is a registry pointer.
    for offset in (0, 1, 5, 21):
        conn.execute("INSERT INTO prices (commodity, Date, Close) VALUES (?,?,?)",
                     ("Soybeans", _day(offset), 1050.0 + offset))
        conn.execute("INSERT INTO prices (commodity, Date, Close) VALUES (?,?,?)",
                     ("Soybean Oil", _day(offset), 52.0))
        conn.execute("INSERT INTO prices (commodity, Date, Close) VALUES (?,?,?)",
                     ("Soybean Meal", _day(offset), 300.0))
    # CBOT's crush is struck on NAMED contracts out of `forward_curve`, not on
    # the continuous front-month series in `prices`. The three nearest crush
    # periods at TODAY are seeded from the roll rule itself, so the fixture
    # rolls with the calendar; the period the calculation must pick carries
    # the known numbers, the ones behind it sit a little higher.
    expected = _expected_crush()
    for offset, candidate in enumerate(_crush_candidates()):
        bump = 0.0 if candidate == expected else 12.0 * (offset + 1)
        for contract, close in (
            (candidate.bean, 1050.0 + bump),
            (candidate.meal, 300.0 + bump / 4),
            (candidate.oil, 52.0 + bump / 24),
        ):
            conn.execute(
                "INSERT INTO forward_curve (commodity, contract_month, label, ticker, close, "
                "observation_date, fetched_date) VALUES (?,?,?,?,?,?,?)",
                (contract.spec.name, contract.contract_month_date.isoformat(),
                 contract.symbol, contract.provider_symbol, close, _day(0), _day(0)),
            )
    # Two Gulf locations on one report date — the averaging case. Quoted over
    # the front named contract, whose own close is the board leg (#512).
    gulf_contract = contracts_from("Soybeans", TODAY, count=1)[0]
    for location, average in (("NOLA", 11.20), ("TEXAS", 11.60)):
        conn.execute(
            "INSERT INTO gulf_bids (report_date, commodity, location, delivery, average, "
            "futures_month, futures_month_high) VALUES (?,?,?,?,?,?,?)",
            (_day(0), "Soybeans", location, "SPOT", average,
             gulf_contract.month, gulf_contract.month),
        )
    conn.execute(
        "INSERT INTO contract_bars (commodity, ticker, contract_month, Date, Close, "
        "fetched_date) VALUES (?,?,?,?,?,?)",
        ("Soybeans", gulf_contract.provider_symbol, gulf_contract.contract_month_date.isoformat(),
         _day(0), 1050.0, _day(0)),
    )
    conn.execute("INSERT INTO currencies (pair, Date, Close) VALUES (?,?,?)",
                 ("BRL/USD", _day(0), 0.20))
    # Dalian: four price keys — the crush triplet plus the standalone No.1
    # food bean (M13a #249). CNY/MT, converted at CNY/USD.
    conn.execute("INSERT INTO currencies (pair, Date, Close) VALUES (?,?,?)",
                 ("CNY/USD", _day(0), 0.14))
    for key, close in (
        ("DCE Soybean No.2", 3600.0),
        ("DCE Soybean Oil", 8000.0),
        ("DCE Soybean Meal", 3000.0),
        ("DCE Soybean No.1", 4900.0),
    ):
        conn.execute("INSERT INTO dce_futures (commodity, Date, Close) VALUES (?,?,?)",
                     (key, _day(0), close))
    # The crush legs, one named month (B29 #503): the nearest crush month
    # whose delivery has not begun, so the fixture rolls with the calendar.
    month = crush_delivery_months(TODAY)[0]
    for key, (root, _months), close in zip(
        config.DCE_CRUSH_MONTH_ROOTS, config.DCE_CRUSH_MONTH_ROOTS.values(),
        (3600.0, 8000.0, 3000.0), strict=True,
    ):
        conn.execute(
            "INSERT INTO dce_contract_bars (commodity, contract, delivery_month, Date, Close, "
            "Volume, Open_Interest) VALUES (?,?,?,?,?,?,?)",
            (key, f"{root}{month[2:4]}{month[5:7]}", month, _day(0), close, 100.0, 100.0),
        )
    conn.execute("INSERT INTO brazil_spot_prices (Date, commodity, price_brl) VALUES (?,?,?)",
                 (_day(0), "Soybean (CEPEA)", 2000.0))
    conn.execute("INSERT INTO brazil_spot_prices (Date, commodity, price_brl) VALUES (?,?,?)",
                 (_day(0), "Soybean (AgRural Paranaguá FOB)", 2100.0))
    conn.execute("INSERT INTO weather (region, Date, temp_max, temp_min, precipitation) "
                 "VALUES (?,?,?,?,?)", ("US Midwest (Iowa)", _day(0), 41.0, 20.0, 0.0))
    conn.execute("INSERT INTO psd (commodity, country, year, attribute, value, unit) "
                 "VALUES (?,?,?,?,?,?)", ("Soybeans", "United States", 2026, "Production", 120.0, "1000 MT"))
    conn.execute("INSERT INTO psd (commodity, country, year, attribute, value, unit) "
                 "VALUES (?,?,?,?,?,?)", ("Soybeans", "United States", 2025, "Production", 100.0, "1000 MT"))
    conn.commit()

    monkeypatch.setattr(markets_mod, "get_connection", lambda: sqlite3.connect(str(db_path)))
    monkeypatch.setattr(config, "DB_PATH", str(db_path))
    ctx = SiteContext(conn=conn, today=TODAY)
    try:
        yield ctx
    finally:
        conn.close()


@pytest.fixture
def registry():
    return load_markets()


def _block(blocks, block_id):
    return next(b for b in blocks if b.id == block_id)


def _build(slug, seeded, registry, tier=None):
    return build_blocks(registry[slug], tier, seeded, markets=registry)


# ---------------------------------------------------------------------------
# Units — the expensive bug
# ---------------------------------------------------------------------------
def test_cbot_price_is_published_in_usd_per_metric_ton(seeded, registry):
    price = _block(_build("cbot", seeded, registry), "price")
    assert price.state == "ok"
    headline = price.data["headline"]
    # 1050 cents/bu x 36.7437 bu/MT / 100 = 385.8 USD/MT. A raw 1050 on the
    # page would read as a plausible price and be wrong by 2.7x.
    assert headline["home_value"] == 1050.0
    assert round(headline["usd_mt"], 1) == 385.8


def test_a_home_currency_leg_is_converted_at_its_own_days_rate(seeded, registry):
    price = _block(_build("brazil", seeded, registry), "price")
    assert price.state == "ok"
    # BRL 2,000/MT at 0.20 USD per BRL = USD 400/MT.
    assert round(price.data["headline"]["usd_mt"], 1) == 400.0


def test_a_missing_fx_rate_empties_the_block_rather_than_printing_the_local_number(
    seeded, registry
):
    seeded.conn.execute("DELETE FROM currencies")
    seeded.conn.commit()
    ctx = SiteContext(conn=seeded.conn, today=TODAY)
    price = _block(build_blocks(registry["brazil"], None, ctx, markets=registry), "price")
    # The leg still renders — but its USD/MT is None, never the BRL number
    # relabelled as dollars.
    assert price.data["headline"]["usd_mt"] is None
    assert price.data["headline"]["home_value"] == 2000.0


def test_a_usd_native_price_leg_is_not_relabelled_as_the_home_currency(seeded, registry):
    """#230: Argentina's official FOB is dollars, and ARS 451.67/MT is a lie.

    At ~1,400 ARS/USD the peso figure would be ~632,000 — the page was stating
    a number wrong by three orders of magnitude, in a shape that reads as a
    plausible dual-quote. A `usd_per_mt` venue has one observation in one unit,
    so there is no second view to print. Same answer the ledger gives
    (`test_a_usd_native_leg_is_not_dual_quoted`).
    """
    for product, price in (("Soybeans", 451.67), ("Sunflower Oil", 1367.33)):
        seeded.conn.execute(
            "INSERT INTO argentina_fob (date, product, position, ship_from, ship_to, price_usd_mt) "
            "VALUES (?,?,?,?,?,?)",
            (_day(0), product, f"pos-{product}", _OPEN_BAND, _OPEN_BAND, price),
        )
    seeded.conn.commit()

    price = _block(_build("argentina", seeded, registry), "price")
    assert price.state == "ok"
    assert "home_currency" not in price.data  # the unit belongs to the leg
    for leg in price.data["legs"]:
        assert leg["has_home_quote"] is False
        assert leg["home_unit"] == "USD/MT"
    assert round(price.data["headline"]["usd_mt"], 2) == 451.67


def test_a_native_unit_leg_keeps_the_venues_own_unit_on_the_price_block(seeded, registry):
    """The other half of #230: cents/bu was being labelled "USD ... /MT" too."""
    price = _block(_build("cbot", seeded, registry), "price")
    headline = price.data["headline"]
    assert headline["has_home_quote"] is True
    assert headline["home_unit"] == native_label("Soybeans")

    brazil = _block(_build("brazil", seeded, registry), "price")
    assert brazil.data["headline"]["home_unit"] == "BRL/MT"


def test_the_footer_states_the_venues_unit_not_the_countrys_currency(registry):
    """#230's page-level half — "Argentina quotes in ARS" was false."""
    assert registry["argentina"].quote_unit == "USD/MT"
    assert registry["europe"].quote_unit == "USD/MT"
    assert registry["brazil"].quote_unit == "BRL/MT"


def test_several_quotes_on_one_date_are_averaged_and_say_so(seeded, registry):
    basis = _block(_build("cbot", seeded, registry), "basis")
    assert basis.state == "ok"
    # $11.20 and $11.60 per bushel -> mean $11.40 -> 418.9 USD/MT.
    assert round(basis.data["local_usd_mt"], 1) == 418.9
    price_rows = seeded.series(registry["cbot"].basis)["Soybeans"]
    assert price_rows[-1][2] == 2  # the count travels with the mean


def test_dalian_renders_four_price_keys_with_no1_last_and_labelled(seeded, registry):
    """M13a #249: DCE Soybean No.1 is a fourth price key, never the headline.

    The two beans are different animals — No.2 is the imported/GMO crush bean
    the crush and the vs-CBOT premium key off, No.1 the domestic non-GMO food
    bean with no CBOT counterpart — so the key alone cannot carry that and
    both beans state their animal via `key_labels`.
    """
    price = _block(_build("dalian", seeded, registry), "price")
    assert price.state == "ok"
    keys = [leg["key"] for leg in price.data["legs"]]
    assert keys == [
        "DCE Soybean No.2",  # headline, hoisted first
        "DCE Soybean Oil",
        "DCE Soybean Meal",
        "DCE Soybean No.1",  # last: the crush triplet stays contiguous
    ]
    legs = {leg["key"]: leg for leg in price.data["legs"]}
    assert legs["DCE Soybean No.2"]["is_headline"]
    assert not legs["DCE Soybean No.1"]["is_headline"]
    assert legs["DCE Soybean No.1"]["label"] == "domestic non-GMO food bean"
    assert legs["DCE Soybean No.2"]["label"] == "imported/GMO crush bean"
    assert legs["DCE Soybean Oil"]["label"] is None  # unlabelled keys render bare
    # CNY 4,900/MT at 0.14 USD per CNY — converted like any home_per_mt leg.
    assert round(legs["DCE Soybean No.1"]["usd_mt"], 1) == 686.0


def test_no1_is_absent_from_crush_legs_and_the_dalian_ledger(registry):
    """M13 #165: No.1 gets no ledger row and no place in the crush arithmetic."""
    dalian = registry["dalian"]
    assert "DCE Soybean No.1" not in dalian.crush.legs.values()
    assert "DCE Soybean No.1" not in (dalian.basis.keys if dalian.basis else ())
    no1_legs = [
        leg_id for leg_id, leg in config.LEDGER_LEGS.items()
        if leg.get("key") == "DCE Soybean No.1"
    ]
    assert no1_legs == []


def test_key_labels_naming_an_unknown_key_fail_at_load(registry):
    raw = {
        "layer": "dce",
        "table": "dce_futures",
        "date_column": "Date",
        "key_column": "commodity",
        "keys": ["DCE Soybean No.2"],
        "value_column": "Close",
        "unit": "home_per_mt",
        "quote_kind": "board",
        "key_labels": {"DCE Soybean No.1 ": "typo key"},
    }
    with pytest.raises(ValueError, match="key_labels"):
        markets_mod._source(raw, slug="dalian", block="price")


# ---------------------------------------------------------------------------
# One session's number
# ---------------------------------------------------------------------------
def test_basis_is_struck_on_a_session_both_legs_printed(seeded, registry):
    basis = _block(_build("cbot", seeded, registry), "basis")
    assert basis.data["as_of"] == _day(0)
    assert round(basis.data["basis_usd_mt"], 1) == round(
        basis.data["local_usd_mt"] - basis.data["board_usd_mt"], 1)


def test_both_basis_legs_carry_their_quote_kind(seeded, registry):
    """Two prices side by side, each naming its animal — the ledger's Kind rule.

    The Gulf leg is an AMS cash bid for barge-delivered beans and the leg it is
    struck against is a CBOT settlement. The block header stamps one kind and
    cannot label two, so the pair goes in the data.
    """
    basis = _block(_build("cbot", seeded, registry), "basis")
    assert basis.data["local_quote_kind"] == "physical"
    assert basis.data["board_quote_kind"] == "board"


def test_a_basis_with_no_shared_session_is_empty_not_a_cross_day_subtraction(
    seeded, registry
):
    """The board's only close is on _day(0); the local leg printed on _day(3).

    India's leg strikes against the reference series; the Gulf leg against the
    named contract its slot is quoted over (#512). Neither borrows a session.
    """
    _seed_india_mandi(seeded.conn)
    seeded.conn.execute("UPDATE india_domestic_prices SET Date = ?", (_day(3),))
    seeded.conn.execute("UPDATE gulf_bids SET report_date = ?", (_day(3),))
    seeded.conn.commit()
    ctx = SiteContext(conn=seeded.conn, today=TODAY)
    india = _block(build_blocks(registry["india"], None, ctx, markets=registry), "basis")
    assert india.state == "empty"
    assert "share no session" in india.reason
    gulf = _block(build_blocks(registry["cbot"], None, ctx, markets=registry), "basis")
    assert gulf.state == "empty"
    assert "no close is stored" in gulf.reason


def _seed_india_mandi(conn) -> None:
    """India's daily leg at the real 2026-08-11 level, plus its FX rate."""
    for key, close in (("Soybean (NCDEX Indore spot)", 67250.0), ("Soybean (Mandi MH)", 67000.0)):
        conn.execute("INSERT INTO india_domestic_prices (Date, commodity, Close, unit) "
                     "VALUES (?,?,?,?)", (_day(0), key, close, "INR/MT"))
    conn.execute("INSERT INTO currencies (pair, Date, Close) VALUES (?,?,?)",
                 ("INR/USD", _day(0), 0.0105))
    conn.commit()


def test_a_still_filling_mh_day_is_stored_but_the_reader_shows_the_last_complete_one(
    seeded, registry
):
    """#621: MSAMB's newest day is read while APMC lots are still arriving
    (11-24: 22 lots @ ₹77,025 at read, 37 @ ₹76,500 by D+1 afternoon). It stays
    stored, but block 01 and the ledger leg show the last complete day, under
    its own date. NULL — never learned — is not a reason to hide a row."""
    _seed_india_mandi(seeded.conn)
    seeded.conn.execute(
        "INSERT INTO india_domestic_prices (Date, commodity, Close, unit, filling) VALUES (?,?,?,?,?)",
        (_day(1), "Soybean (Mandi MH)", 66000.0, "INR/MT", 0),
    )
    seeded.conn.execute(
        "UPDATE india_domestic_prices SET filling = 1 WHERE commodity = 'Soybean (Mandi MH)' AND Date = ?",
        (_day(0),),
    )
    seeded.conn.execute("INSERT INTO currencies (pair, Date, Close) VALUES (?,?,?)",
                        ("INR/USD", _day(1), 0.0105))
    seeded.conn.commit()
    ctx = SiteContext(conn=seeded.conn, today=TODAY)

    price = _block(build_blocks(registry["india"], None, ctx, markets=registry), "price")
    legs = {leg["key"]: leg for leg in price.data["legs"]}
    assert legs["Soybean (Mandi MH)"]["as_of"] == _day(1)
    assert legs["Soybean (Mandi MH)"]["home_value"] == 66000.0
    assert legs["Soybean (NCDEX Indore spot)"]["as_of"] == _day(0)  # NULL flag: shown

    leg = next(leg for leg in registry["india"].ledger.legs if leg.key == "Soybean (Mandi MH)")
    assert ctx.leg_prints(leg)[-1][:2] == (date.fromisoformat(_day(1)), 66000.0)
    stored = seeded.conn.execute(
        "SELECT COUNT(*) FROM india_domestic_prices WHERE commodity = 'Soybean (Mandi MH)'"
    ).fetchone()[0]
    assert stored == 2  # nothing dropped


def test_every_registry_filling_column_is_a_column_of_its_table(registry):
    """The unwindowed read swallows a SQL error as "no data", so a mistyped
    `filling_column` would blank a price block silently. Pinned here instead."""
    conn = sqlite3.connect(":memory:")
    for ddl in schema.ALL_SCHEMAS:
        conn.executescript(ddl)
    declared = [
        source
        for market in registry.values()
        for source in (market.price, market.basis)
        if source is not None and source.filling_column is not None
    ]
    assert declared, "India's price leg declares one (#621)"
    for source in declared:
        cols = {row[1] for row in conn.execute(f"PRAGMA table_info({source.table})")}
        assert source.filling_column in cols, (source.table, source.filling_column)


# ---------------------------------------------------------------------------
# #370 — the MH thin-day label, and #621's filling reason on the ledger leg
# ---------------------------------------------------------------------------
MH = "Soybean (Mandi MH)"
FILLING_REASON = "MSAMB fills through D+1"


def _seed_mh_history(conn, *, newest_lots: float | None, filling_lots: float | None = None) -> None:
    """Two weeks of complete MSAMB days at MSAMB's own shape (weekdays 120
    lots, Saturday 85, Sunday 18), then the newest complete day at
    ``newest_lots`` on ``_day(1)``, and optionally a still-filling ``_day(0)``.
    Every date sits after the 2026-11-10 count break while the clock does."""
    for offset in range(15, 1, -1):
        day = TODAY - timedelta(days=offset)
        lots = {5: 85.0, 6: 18.0}.get(day.weekday(), 120.0)
        conn.execute(
            "INSERT INTO india_domestic_prices (Date, commodity, Close, Volume, unit, filling) "
            "VALUES (?,?,?,?,?,?)", (day.isoformat(), MH, 66000.0, lots, "INR/MT", 0))
    conn.execute(
        "INSERT INTO india_domestic_prices (Date, commodity, Close, Volume, unit, filling) "
        "VALUES (?,?,?,?,?,?)", (_day(1), MH, 66500.0, newest_lots, "INR/MT", 0))
    if filling_lots is not None:
        conn.execute(
            "INSERT INTO india_domestic_prices (Date, commodity, Close, Volume, unit, filling) "
            "VALUES (?,?,?,?,?,?)", (_day(0), MH, 99000.0, filling_lots, "INR/MT", 1))
    conn.execute("INSERT INTO india_domestic_prices (Date, commodity, Close, unit) VALUES (?,?,?,?)",
                 (_day(0), "Soybean (NCDEX Indore spot)", 67250.0, "INR/MT"))
    for offset in range(0, 16):
        conn.execute("INSERT INTO currencies (pair, Date, Close) VALUES (?,?,?)",
                     ("INR/USD", _day(offset), 0.0105))
    conn.commit()


def _india_views(seeded, registry):
    ctx = SiteContext(conn=seeded.conn, today=TODAY)
    blocks = build_blocks(registry["india"], None, ctx, markets=registry)
    price, ledger = _block(blocks, "price"), _block(blocks, "ledger")
    assert price.state == "ok" and ledger.state == "ok", (price.reason, ledger.reason)
    legs = {leg["key"]: leg for leg in price.data["legs"]}
    rows = {row["leg_id"]: row for row in ledger.data["rows"]}
    return price, legs, rows


def test_a_thin_mh_day_is_labelled_on_block_01_and_the_ledger_leg_and_still_shown(
    seeded, registry
):
    """#370 option 2: label, never drop or patch — the 18-lot day is still the
    print, at its own price, with the count and the baseline beside it."""
    _seed_mh_history(seeded.conn, newest_lots=18.0)
    _, legs, rows = _india_views(seeded, registry)
    label = "thin day · 18 lots (typical weekday ~120)"
    assert legs[MH]["as_of"] == _day(1) and legs[MH]["home_value"] == 66500.0
    assert legs[MH]["thin_day"] == label
    assert rows["india:mandi_mh"]["as_of"] == _day(1)
    assert rows["india:mandi_mh"]["thin_day"] == label
    # NCDEX declares no thin-day rule: one poll is not a median over lots.
    assert legs["Soybean (NCDEX Indore spot)"]["thin_day"] is None
    assert rows["india:ncdex_indore"]["thin_day"] is None


def test_an_mh_day_at_or_above_half_the_weekday_median_carries_no_label(seeded, registry):
    _seed_mh_history(seeded.conn, newest_lots=60.0)  # exactly half of 120: not under
    _, legs, rows = _india_views(seeded, registry)
    assert legs[MH]["thin_day"] is None
    assert rows["india:mandi_mh"]["thin_day"] is None


def test_a_filling_day_is_never_labelled_thin_and_only_the_ledger_leg_names_it(
    seeded, registry
):
    """#621 owner decision: the ledger leg says why the shown day is not the
    newest stored one; never the partial count or price, never block 01."""
    _seed_mh_history(seeded.conn, newest_lots=120.0, filling_lots=5.0)
    price, legs, rows = _india_views(seeded, registry)
    mh_row = rows["india:mandi_mh"]
    assert legs[MH]["as_of"] == _day(1) and legs[MH]["thin_day"] is None
    assert mh_row["thin_day"] is None
    d1, d0 = (TODAY - timedelta(days=1)), TODAY
    assert mh_row["filling_note"] == (
        f"last complete {d1:%m-%d} · {d0:%m-%d} stored, still filling ({FILLING_REASON})"
    )
    assert "99000" not in mh_row["filling_note"] and "5 lots" not in mh_row["filling_note"]
    assert rows["india:ncdex_indore"]["filling_note"] is None
    assert "still filling" not in repr(price.data)


def test_no_filling_note_once_the_day_is_complete(seeded, registry):
    _seed_mh_history(seeded.conn, newest_lots=120.0)
    _, _, rows = _india_views(seeded, registry)
    assert rows["india:mandi_mh"]["filling_note"] is None


def _render_india(conn, tmp_path):
    """The real India page. A weather pin makes it a full page (ledger, basis,
    weather), so the propagation ledger renders beside block 01."""
    from scripts import generate_site

    conn.execute("INSERT INTO weather (region, Date, temp_max, temp_min, precipitation) "
                 "VALUES (?,?,?,?,?)", ("India Madhya Pradesh", _day(0), 30.0, 18.0, 0.0))
    conn.commit()
    results = generate_site.generate_site(output_dir=tmp_path, only="india")
    assert all(result.ok for result in results), results
    return (tmp_path / "markets" / "india.html").read_text(encoding="utf-8")


def test_the_thin_label_reaches_the_india_page_in_block_01_and_the_ledger(
    seeded, registry, tmp_path
):
    _seed_mh_history(seeded.conn, newest_lots=18.0)
    html = _render_india(seeded.conn, tmp_path)
    assert 'class="tier-pill page"' in html or "tier-pill page" in html
    assert html.count("18 lots (typical weekday ~120)") == 2  # block 01 + ledger leg


@pytest.mark.parametrize("newest_lots, filling_lots", [(60.0, None), (120.0, 5.0)])
def test_no_public_page_labels_a_day_above_threshold_or_a_filling_day(
    seeded, registry, tmp_path, newest_lots, filling_lots
):
    """The label must never fire where the rule says it cannot: a complete day
    at or over half the weekday median, or a 5-lot day still filling."""
    _seed_mh_history(seeded.conn, newest_lots=newest_lots, filling_lots=filling_lots)
    html = _render_india(seeded.conn, tmp_path)
    assert "thin day" not in html
    if filling_lots is not None:
        assert html.count("still filling") == 1  # the ledger leg, nowhere else


def test_an_unmigrated_db_fails_loudly_and_a_missing_table_stays_empty(registry):
    """#624 review nit 1: the unwindowed read swallowed every SQL error, so a DB
    `init_database()` never migrated blanked the whole India block — NCDEX
    headline included — with no error. Only a missing table is data."""
    source = registry["india"].price
    conn = sqlite3.connect(":memory:")
    assert SiteContext(conn=conn, today=TODAY).series(source) == {key: [] for key in source.keys}
    conn.execute(
        "CREATE TABLE india_domestic_prices (Date TEXT, commodity TEXT, Close REAL, Volume REAL)"
    )
    with pytest.raises(sqlite3.OperationalError, match="no such column"):
        SiteContext(conn=conn, today=TODAY).series(source)


def test_a_thin_day_rule_must_name_keys_the_source_carries(registry):
    raw = dict(config.MARKETS["india"]["price"])
    raw["thin_day"] = {**raw["thin_day"], "keys": ["Soybean (Mandi XX)"]}
    with pytest.raises(ValueError, match="thin_day"):
        markets_mod._source(raw, slug="india", block="price")


def test_a_filling_column_must_carry_its_reason(registry):
    raw = {k: v for k, v in config.MARKETS["india"]["price"].items() if k != "filling_reason"}
    with pytest.raises(ValueError, match="filling_reason"):
        markets_mod._source(raw, slug="india", block="price")


def test_indias_basis_carries_its_policy_spread_caveat(seeded, registry):
    """M19 #222: the number alone cannot show that no cargo can close it."""
    _seed_india_mandi(seeded.conn)
    ctx = SiteContext(conn=seeded.conn, today=TODAY)
    basis = _block(build_blocks(registry["india"], None, ctx, markets=registry), "basis")
    assert basis.state == "ok"
    # INR 67,250/MT at 0.0105 = USD 706/MT against a 1050 c/bu board = USD 386.
    assert round(basis.data["basis_usd_mt"]) == 320
    assert basis.data["arbitrage"] == "policy_blocked"
    assert "tariff wall" in basis.data["caveat"]
    # One session is not a range, and the block says which it has.
    assert basis.data["avg"] is None
    assert "history building" in basis.data["history_note"]


def test_the_policy_spread_caveat_reaches_the_markup(seeded, registry):
    """A caveat the template drops is the same as no caveat at all."""
    from jinja2 import Environment, FileSystemLoader

    _seed_india_mandi(seeded.conn)
    ctx = SiteContext(conn=seeded.conn, today=TODAY)
    basis = _block(build_blocks(registry["india"], None, ctx, markets=registry), "basis")
    env = Environment(loader=FileSystemLoader("app/templates"), autoescape=True)
    html = env.get_template("blocks/04_basis.html.j2").render(block=basis)
    assert "tariff wall" in html
    assert "alert-warn" in html

    cbot = _block(_build("cbot", seeded, registry), "basis")
    open_html = env.get_template("blocks/04_basis.html.j2").render(block=cbot)
    assert "alert-warn" not in open_html  # an open basis carries no warning


def test_the_cbot_crush_names_its_three_contracts(seeded, registry):
    """The board crush is e.g. ZSX26/ZMZ26/ZLZ26, not three anonymous front months.

    `prices` still holds the continuous ZS=F/ZM=F/ZL=F series and the block no
    longer reads it: a margin off a series whose underlying contract changes on
    the provider's own schedule names nothing and can be placed nowhere.

    The expected period is derived from the roll rule at TODAY, the same way
    the fixture seeds it, so this test says "the nearest eligible period" and
    never a month that will one day expire under it.
    """
    expected = _expected_crush()
    crush = _block(_build("cbot", seeded, registry), "crush")
    assert crush.state == "ok"
    assert crush.data["legs_named"] is True
    assert crush.data["contract_basis"] == "named_contract"
    assert [crush.data["legs"][role]["symbol"] for role in ("bean", "meal", "oil")] == list(
        expected.symbols
    )
    assert {
        role: crush.data["legs"][role]["contract_month"] for role in ("bean", "meal", "oil")
    } == {
        "bean": expected.bean.delivery_month,
        "meal": expected.meal.delivery_month,
        "oil": expected.oil.delivery_month,
    }
    assert crush.data["settlement_proven"] is False


def test_the_cbot_crush_is_withheld_when_the_legs_span_two_sessions(seeded, registry):
    """One session for all three legs, or no number at all."""
    seeded.conn.execute(
        "UPDATE forward_curve SET observation_date = ? WHERE commodity = 'Soybean Oil'",
        (_day(3),),
    )
    seeded.conn.commit()
    ctx = SiteContext(conn=seeded.conn, today=TODAY)
    crush = _block(build_blocks(registry["cbot"], None, ctx, markets=registry), "crush")
    assert crush.state == "empty"
    assert "session" in crush.reason


def test_the_cbot_crush_is_withheld_when_a_leg_is_missing(seeded, registry):
    seeded.conn.execute("DELETE FROM forward_curve WHERE commodity = 'Soybean Oil'")
    seeded.conn.commit()
    ctx = SiteContext(conn=seeded.conn, today=TODAY)
    crush = _block(build_blocks(registry["cbot"], None, ctx, markets=registry), "crush")
    assert crush.state == "empty"
    assert "Soybean Oil" in crush.reason


def test_the_dalian_crush_names_its_one_delivery_month(seeded, registry):
    """B29 #503: struck on named contracts of one month, and labelled with it."""
    crush = _block(_build("dalian", seeded, registry), "crush")
    assert crush.state == "ok"
    assert crush.data["contract_basis"] == "named_contract"
    assert crush.data["legs_named"] is True
    # No DCE trading calendar is encoded, so no last trade proves it placeable.
    assert crush.data["hedgeable"] is False
    months = {leg["contract_month"] for leg in crush.data["legs"].values()}
    assert len(months) == 1
    assert crush.data["period_label"] == f"{months.pop()} crush"


def test_no_market_ships_a_provisional_crush_today(registry):
    """Argentina was the only one, and its meal leg is now cross-checked.

    23040010100B was the inferred code M5 #147 / M7 #149 flagged; #162
    matched it against dataset 358's labelled "Harina de soja, Pellets, de
    harina de extracción" on 52 of 52 business days, so the caveat would now
    be a false warning on a verified number.
    """
    assert registry["argentina"].crush.provisional is False
    assert [m.slug for m in registry.values() if m.crush and m.crush.provisional] == []


def test_a_provisional_crush_still_carries_its_caveat_into_the_block(seeded, registry):
    """The mechanism outlives its first user.

    Pinned against a synthetic descriptor rather than Argentina, so that
    verifying a market's codes can never quietly delete this coverage.
    """
    for product, price in (("Soybeans", 449.0), ("Soybean Oil", 1201.0), ("Soybean Meal", 345.0)):
        seeded.conn.execute(
            "INSERT INTO argentina_fob (date, product, position, ship_from, ship_to, price_usd_mt) "
            "VALUES (?,?,?,?,?,?)",
            (_day(0), product, f"pos-{product}", _OPEN_BAND, _OPEN_BAND, price),
        )
    seeded.conn.commit()

    argentina = registry["argentina"]
    verified = _block(_build("argentina", seeded, registry), "crush")
    assert verified.state == "ok"
    assert verified.data["provisional"] is False
    assert verified.data["provisional_note"] is None

    caveated = dict(registry, argentina=replace(
        argentina, crush=replace(argentina.crush, provisional=True)))
    block = _block(
        build_blocks(caveated["argentina"], None, seeded, markets=caveated), "crush")
    assert block.data["provisional"] is True
    assert "not cross-checked" in block.data["provisional_note"]


# ---------------------------------------------------------------------------
# The market is a parameter
# ---------------------------------------------------------------------------
def test_no_builder_branches_on_a_market_slug():
    source = Path(block_builders.__file__).read_text(encoding="utf-8")
    for slug in load_markets():
        assert f'== "{slug}"' not in source, f"block_builders branches on {slug}"
        assert f"== '{slug}'" not in source


def test_every_market_builds_every_block_without_raising(seeded, registry):
    tiers = compute_tiers(registry, today=TODAY)
    for slug in registry:
        blocks = _build(slug, seeded, registry, tiers[slug])
        assert [b.id for b in blocks] == list(
            __import__("app.blocks", fromlist=["BLOCK_IDS"]).BLOCK_IDS)
        for block in blocks:
            assert block.state == "ok" or block.reason.strip()


def _seed_jse_mtm(conn) -> None:
    """AL10 #650: the South Africa price block's source, the JSE MTM headline (Layer 18b)."""
    from pipeline import schema as _schema

    conn.execute(_schema._CREATE_JSE_MTM_CURVE)
    conn.execute(_schema._CREATE_JSE_MTM_PRICES)
    for offset, mtm in ((1, 9460.0), (0, 9387.0)):
        conn.execute("INSERT INTO jse_mtm_prices (Date, commodity, Close, Volume, open_interest, contract) "
                     "VALUES (?,?,?,?,?,?)", (_day(offset), "Soybean (SAFEX)", mtm, 606.0, 5505.0, "MAR27"))
        conn.execute("INSERT INTO jse_mtm_curve (Date, commodity, contract, contract_month, mtm, volume, "
                     "open_interest, headline, section) VALUES (?,?,?,?,?,?,?,?,?)",
                     (_day(offset), "Soybean (SAFEX)", "MAR27", "2027-03", mtm, 606.0, 5505.0, 1,
                      "SOYA BEANS FUTURE"))


@pytest.mark.parametrize("slug, block_id", sorted(config.AVAILABILITY_BASKET_BLOCKS))
def test_a_basket_grade_builder_reads_only_what_block_reads_derives(seeded, registry, slug, block_id):
    """B37 #534: the derivation the availability basket is checked against
    must name every table the real builder reads, so it is run, struck end to
    end, under a read recorder (the Gulf basis and cash legs have their own,
    tighter fixtures in test_availability_basket / test_processor_cash)."""
    for product in ("Soybeans", "Soybean Oil", "Soybean Meal"):
        seeded.conn.execute(
            "INSERT INTO argentina_fob (date, product, position, ship_from, ship_to, price_usd_mt) "
            "VALUES (?,?,?,?,?,?)",
            (_day(0), product, f"pos-{product}", _OPEN_BAND, _OPEN_BAND, 450.0),
        )
    for pair, rate in (("ARS/USD", 0.0007), ("INR/USD", 0.012), ("ZAR/USD", 0.055)):
        seeded.conn.execute("INSERT INTO currencies (pair, Date, Close) VALUES (?,?,?)",
                            (pair, _day(0), rate))
    _seed_jse_mtm(seeded.conn)
    seeded.conn.commit()

    (state, reason, _data), read = tables_read(seeded.conn, lambda: block_builders.BUILDERS[block_id](
        registry[slug], seeded, markets=registry,
    ))
    assert state == "ok", reason  # struck end to end, so every read happened
    derived = block_reads(registry[slug], block_id, registry)
    assert read <= set(derived), f"{slug} {block_id} read {sorted(read - set(derived))}, which block_reads omits"


def test_a_builder_that_raises_becomes_a_reasoned_empty_state(
    seeded, registry, monkeypatch
):
    def explode(*_args, **_kwargs):
        raise RuntimeError("boom")

    monkeypatch.setitem(block_builders.BUILDERS, "price", explode)
    price = _block(_build("cbot", seeded, registry), "price")
    assert price.state == "empty"
    assert price.reason == "generation error"


def test_the_ledger_renders_its_registry_counterpart_set(seeded, registry):
    """M12 #161 chose the sets and M19 #223 built the block; see
    tests/test_propagation_ledger.py for the row contract itself."""
    tiers = compute_tiers(registry, today=TODAY)
    ledger = _block(_build("cbot", seeded, registry, tiers["cbot"]), "ledger")
    assert ledger.state == "ok", ledger.reason
    assert [row["leg_id"] for row in ledger.data["rows"]][0] == "cbot:board"


def test_the_origin_ledger_caption_reaches_the_markup_beside_kind_chips(seeded, registry):
    """B33 #516: the caption defers to each row's Kind chip, so every chip it
    points at must come from the price-semantics vocabulary (invariant 3)."""
    from app.templating import site_environment
    from pricing.semantics import QUOTE_KIND_LABELS

    statement = markets_mod.LEDGER_RULE_STATEMENTS["origin"]
    tiers = compute_tiers(registry, today=TODAY)
    ledger = _block(_build("cbot", seeded, registry, tiers["cbot"]), "ledger")
    assert ledger.data["rule_statement"] == statement
    for row in ledger.data["rows"]:
        if row["kind"]:
            assert row["kind_label"] in QUOTE_KIND_LABELS.values(), row["leg_id"]
    html = site_environment().get_template("blocks/02_ledger.html.j2").render(block=ledger)
    assert statement in html


def test_a_market_with_no_counterpart_set_renders_absent_not_empty(seeded, registry):
    """Europe has no ledger by decision — a legal configuration.

    `absent` says "no such thing exists here"; `empty` would say "we tried and
    got nothing", which would be a report of an outage that is not happening.
    (Nigeria left this set on 2026-11-05 when the AFEX leg, Layer 36, gave it
    a one-leg ledger on India's precedent.)
    """
    for slug in ("europe",):
        ledger = _block(_build(slug, seeded, registry), "ledger")
        assert ledger.state == "absent"
        assert ledger.reason


def test_news_is_never_ok(seeded, registry):
    for slug in registry:
        news = _block(_build(slug, seeded, registry), "news")
        assert news.state == "absent"
        assert news.reason


# ---------------------------------------------------------------------------
# Supporting blocks
# ---------------------------------------------------------------------------
def test_weather_alerts_use_the_configured_thresholds(seeded, registry):
    weather = _block(_build("cbot", seeded, registry), "weather")
    assert weather.state == "ok"
    # 41C is over WEATHER_EXTREME_HEAT_C; the dry reading is its own alert,
    # as it is in the briefing (#355) — heat no longer swallows it.
    assert {a["alert"] for a in weather.data["alerts"]} >= {"Extreme heat", "Dry conditions"}


def test_every_weather_card_carries_the_role_that_puts_it_on_this_page(seeded, registry):
    """M14 #207: Dalian's second pin is in Brazil and Europe's are rapeseed —
    an unlabelled card reads as this market's own soy crop."""
    weather = _block(_build("cbot", seeded, registry), "weather")
    card = weather.data["regions"][0]
    assert card["role"] == registry["cbot"].weather_roles[card["region"]]


def test_an_out_of_season_card_is_tagged_not_hidden(seeded, registry):
    """August in Mato Grosso: nothing in the ground. The reading still
    renders — the tag prices it (M14 #207).

    Pinned to a July session, never TODAY: Mato Grosso is in season Oct–Mar,
    so a wall-clock anchor turned this red on 2026-10-01 and took the daily
    deploy down with it (#349).
    """
    july = date(TODAY.year - 1, 7, 15)
    seeded.conn.execute(
        "INSERT INTO weather (region, Date, temp_max, temp_min, precipitation) "
        "VALUES (?,?,?,?,?)", ("Brazil Mato Grosso", july.isoformat(), 30.0, 18.0, 5.0))
    ctx = SiteContext(conn=seeded.conn, today=july)
    weather = _block(_build("brazil", ctx, registry), "weather")
    card = next(r for r in weather.data["regions"] if r["region"] == "Brazil Mato Grosso")
    assert card["season_note"] == "out of season — planting ~Oct"
    assert card["temp_max"] == 30.0


def test_supply_demand_is_stamped_annual_and_carries_yoy(seeded, registry):
    sd = _block(_build("cbot", seeded, registry), "supply_demand")
    assert sd.state == "ok"
    production = next(line for line in sd.data["lines"] if line["attribute"] == "Production")
    assert production["yoy_pct"] == pytest.approx(20.0)
    assert "annual" in sd.data["cadence_note"]


def test_a_flows_leg_carries_its_attribution(seeded, registry):
    seeded.conn.execute(
        "INSERT INTO sagis_deliveries (commodity, season_year, week_number, week_end, week_total) "
        "VALUES (?,?,?,?,?)", ("Soybeans", 2026, 22, _day(4), 12345.0))
    seeded.conn.commit()
    ctx = SiteContext(conn=seeded.conn, today=TODAY)
    sd = _block(build_blocks(registry["south_africa"], None, ctx, markets=registry), "supply_demand")
    assert sd.data["flows"]["attribution"] == config.SAGIS_ATTRIBUTION


def test_currency_block_states_that_the_rate_is_not_simultaneous(seeded, registry):
    fx = _block(_build("brazil", seeded, registry), "currency")
    assert fx.state == "ok"
    assert fx.data["home_per_usd"] == pytest.approx(5.0)
    assert "not simultaneous" in fx.data["conversion_note"]


def test_the_numeraire_has_no_currency_block(seeded, registry):
    fx = _block(_build("cbot", seeded, registry), "currency")
    assert fx.state == "absent"
    assert "numeraire" in fx.reason


# ---------------------------------------------------------------------------
# Rendered pages
# ---------------------------------------------------------------------------
def test_a_full_page_renders_real_numbers_not_a_placeholder(
    seeded, registry, tmp_path, monkeypatch, world_bundle
):
    from scripts import generate_site

    monkeypatch.setattr(generate_site, "_render_world", lambda *a, **k: tmp_path / "index.html")
    monkeypatch.setattr(generate_site, "_render_scan", lambda *a, **k: tmp_path / "scan.html")
    monkeypatch.setattr(generate_site, "_render_players", lambda *a, **k: tmp_path / "players.html")
    (tmp_path / "index.html").write_text("x")
    (tmp_path / "scan.html").write_text("x")
    (tmp_path / "players.html").write_text("x")

    results = generate_site.generate_site(output_dir=tmp_path, world_bundle=world_bundle)
    assert all(result.ok for result in results)
    html = (tmp_path / "markets" / "cbot.html").read_text(encoding="utf-8")
    assert "builder not built yet" not in html   # M17's placeholder is gone
    assert "$385.8" in html                # the converted headline price
    assert "no source" in html or "no data" in html  # empty states still labelled


# ---------------------------------------------------------------------------
# Headline sections
# ---------------------------------------------------------------------------
def test_a_section_that_is_not_ok_must_name_its_reason():
    with pytest.raises(ValueError):
        section("empty", "   ")


@pytest.mark.parametrize("builder", [
    relative_value_section,
    risk_monitor_section,
    forward_curves_section,
    seasonal_section,
    emerging_markets_section,
])
def test_every_ported_section_degrades_to_a_reasoned_empty_state(builder):
    result = builder(None)
    assert result["state"] == "empty"
    assert result["reason"].strip()


@pytest.mark.parametrize("builder", [
    relative_value_section,
    risk_monitor_section,
    forward_curves_section,
    seasonal_section,
    emerging_markets_section,
])
def test_no_ported_section_returns_markup(builder):
    """The point of the port: a builder returns data, never HTML.

    ``chart_html`` is the one exception — a Plotly figure is a library
    artifact, not markup we assembled — so it is excluded by name.
    """
    def walk(value, path="data"):
        if isinstance(value, str):
            assert "<div" not in value and "<span" not in value, f"markup at {path}"
        elif isinstance(value, dict):
            for key, item in value.items():
                if key in ("chart_html",):
                    continue
                walk(item, f"{path}.{key}")
        elif isinstance(value, (list, tuple)):
            for index, item in enumerate(value):
                walk(item, f"{path}[{index}]")

    walk(builder(_SAMPLE_SECTION_INPUT.get(builder.__name__)))


_SAMPLE_SECTION_INPUT = {
    "emerging_markets_section": {
        "countries": {
            "South Africa": {
                "psd": {"Production": {"value": 2000.0, "unit": "1000 MT", "yoy_pct": 4.0}},
                "psd_year": 2026,
                "currency": {"pair": "ZAR/USD", "close": 0.055, "weekly_chg": -0.4},
                "weather": [{"region": "South Africa Free State", "alerts": []}],
                "south_africa_domestic": {
                    "soybean_safex_zar": 8000.0, "soybean_safex_usd": 440.0,
                    "safex_cbot_basis_usd": 54.0, "soybean_safex_date": "2026-08-11",
                },
                "south_africa_deliveries": {
                    "attribution": config.SAGIS_ATTRIBUTION,
                    "soybeans": {"week_total_mt": 12000.0, "progressive_mt": 800000.0,
                                 "week_number": 22, "season_label": "2026/27", "yoy_pct": 21.9},
                },
            },
        },
    },
}


def test_emerging_markets_renders_every_country_through_one_shape():
    result = emerging_markets_section(_SAMPLE_SECTION_INPUT["emerging_markets_section"])
    assert result["state"] == "ok"
    country = result["data"]["countries"][0]
    titles = [group["title"] for group in country["groups"]]
    assert "SAFEX · JSE MTM" in titles                # the JSE's mark, never "settlement" (#157, #706)
    assert not any("settlement" in title.lower() for title in titles)
    assert any("SAGIS" in title for title in titles)
    sagis = next(g for g in country["groups"] if "SAGIS" in g["title"])
    assert sagis["note"] == config.SAGIS_ATTRIBUTION  # reproduction condition


def test_india_says_the_feed_is_quiet_rather_than_omitting_the_series():
    result = emerging_markets_section({"countries": {"India": {"weather": []}}})
    assert result["data"]["countries"][0]["notes"]


# ---------------------------------------------------------------------------
# Chart budget
# ---------------------------------------------------------------------------
def test_chart_series_are_clipped_to_the_window_the_chart_reads():
    import pandas as pd

    frame = pd.DataFrame({"Close": range(4000)})
    assert len(clip(frame)) == CHART_WINDOW_SESSIONS
    assert clip(frame)["Close"].iloc[-1] == 3999  # the newest rows, not the oldest


def test_block_reads_are_bounded_by_cadence():
    assert block_builders.LOOKBACK_DAYS_BY_CADENCE["daily"] <= 400


def test_a_board_in_native_units_has_no_home_currency_margin(seeded, registry):
    """CBOT's legs are cents/bu, cents/lb and USD/short ton.

    Combining them with MT-per-MT yields produces a number in no unit at all.
    It printed as "USD -820/MT" beside a +$66.9 margin until this was pinned.
    """
    crush = _block(_build("cbot", seeded, registry), "crush")
    assert crush.data["margin_usd_mt"] is not None
    assert crush.data["margin_home"] is None


def test_the_cec_estimates_panel_survived_the_port():
    """Layer 25's panel landed on main mid-build (#204) — it must not vanish.

    It is a revision series, so all three numbers matter, and the USDA line is
    a *lag* not a divergence: PSD has carried the CEC's own final crop exactly
    for three seasons.
    """
    result = emerging_markets_section({"countries": {"South Africa": {
        "south_africa_estimates": {
            "attribution": "Source: Crop Estimates Committee (CEC)",
            "soybeans": {
                "season_year": 2026, "production_t": 2_500_000.0, "revision_pct": 1.25,
                "yoy_pct": -3.4, "forecast_label": "7th forecast",
                "release_date": "2026-07-28", "prev_release_date": "2026-06-25",
                "prior_season_year": 2025, "area_ha": 1_200_000.0, "yield_t_ha": 2.08,
                "usda_psd_t": 2_400_000.0, "usda_psd_year": 2025, "vs_usda_pct": 4.2,
            },
        },
    }}})
    group = next(g for g in result["data"]["countries"][0]["groups"]
                 if g["title"].startswith("CEC official"))
    assert [c["label"] for c in group["cards"]] == ["2026 crop", "Revision", "YoY"]
    assert "implied yield 2.08 t/ha" in group["note"]
    assert "lag, not disagreement" in group["note"]
    assert "Crop Estimates Committee" in group["note"]


# ---------------------------------------------------------------------------
# Section templates render (#226)
# ---------------------------------------------------------------------------
# The builder returning the right dict is only half the contract: the section
# template reads keys off it, and a key the builder never set is an
# UndefinedError at render time — which tombstones the headline page and, with
# it, the whole deploy. These run the builder output through the real template,
# so a missing key fails here instead of on `main`.


def _render_section(name: str, data: dict) -> str:
    from jinja2 import Environment, FileSystemLoader

    from scripts.generate_html import TEMPLATE_DIR

    env = Environment(loader=FileSystemLoader(str(TEMPLATE_DIR)), autoescape=True)
    return env.get_template(f"sections/{name}.html.j2").render(s=data)


def _oil_pair(**over) -> dict:
    base = {
        "soy_oil": 1_150.0, "soy_oil_weekly_chg": 1.2, "soy_oil_as_of": "2026-08-11",
        "palm_oil": 1_020.0, "palm_oil_weekly_chg": -0.4, "palm_oil_as_of": "2026-08-11",
    }
    return {**base, **over}


def test_the_palm_panel_renders_though_only_rapeseed_carries_a_spread():
    """The two oil panels share one template loop that asks for a spread.

    Palm has none, and the *missing* key — not a None one — is what raised
    UndefinedError on the headline page and failed the deploy (#226).
    """
    result = relative_value_section({"oil_vs_palm": _oil_pair()})
    assert result["state"] == "ok"
    assert result["data"]["oil_vs_palm"]["spread_usd_mt"] is None

    html = _render_section("relative_value", result["data"])
    assert "Palm Oil" in html
    assert "1,020.00" in html
    assert "spread" not in html.lower()  # no spread block on a pair without one


def test_the_rapeseed_panel_still_renders_its_spread():
    result = relative_value_section({
        "oil_vs_rapeseed": {
            "soy_oil": 1_150.0, "soy_oil_weekly_chg": 1.2,
            "rapeseed_oil": 1_310.0, "rapeseed_oil_weekly_chg": 0.8,
            "rapeseed_oil_cny": 9_400.0, "spread_usd_mt": 160.0,
        },
    })
    html = _render_section("relative_value", result["data"])
    assert "Rapeseed − soy oil spread" in html
    assert "+160.0" in html
    assert "CZCE rapeseed oil premium" in html


def test_both_oil_panels_render_side_by_side():
    result = relative_value_section({
        "oil_vs_palm": _oil_pair(),
        "oil_vs_rapeseed": {
            "soy_oil": 1_150.0, "rapeseed_oil": 1_310.0, "spread_usd_mt": 160.0,
        },
    })
    html = _render_section("relative_value", result["data"])
    assert "Soy Oil vs Palm Oil" in html
    assert "Soy Oil vs CZCE Rapeseed Oil" in html
    assert html.count("Rapeseed − soy oil spread") == 1


# ---------------------------------------------------------------------------
# Competing-oil weather strip (M14 #207 / M24 #271)
# ---------------------------------------------------------------------------
def _weather_frame(temp_max: float, precip: float) -> pd.DataFrame:
    return pd.DataFrame({
        "Date": [pd.Timestamp("2026-08-10"), pd.Timestamp("2026-08-11")],
        "temp_max": [temp_max - 1, temp_max],
        "temp_min": [18.0, 18.0],
        "precipitation": [precip, precip],
        "is_forecast": [0, 0],
    })


@pytest.fixture
def stub_weather(monkeypatch: pytest.MonkeyPatch):
    """Palm belt hot, prairies mild — the strip's two lines, deterministically."""
    import pipeline.query as query

    readings = {
        "Indonesia Riau (Sumatra)": _weather_frame(41.0, 2.0),
        "Malaysia Sabah (Borneo)": _weather_frame(31.0, 5.0),
        "Canada Saskatchewan (Saskatoon)": _weather_frame(24.0, 3.0),
        "Canada Alberta (central)": _weather_frame(23.0, 4.0),
    }
    monkeypatch.setattr(
        query, "read_weather",
        lambda region=None: readings.get(region, pd.DataFrame()).copy(),
    )


def test_the_headline_carries_a_competing_oil_weather_strip(stub_weather):
    """Palm and canola price legs render on the four-oil board and nowhere
    else, so M14's standing rule puts their weather there too."""
    result = relative_value_section({"oil_vs_palm": _oil_pair()})
    belts = result["data"]["competing_oil_weather"]["belts"]
    assert [b["belt"] for b in belts] == ["Palm", "Canola prairies"]

    palm = belts[0]
    assert [r["region"] for r in palm["regions"]] == [
        "Indonesia Riau (Sumatra)", "Malaysia Sabah (Borneo)",
    ]
    # 41C is over WEATHER_EXTREME_HEAT_C.
    assert [a["alert"] for a in palm["regions"][0]["alerts"]] == ["Extreme heat"]
    assert palm["regions"][0]["as_of"] == "2026-08-11"


def test_the_strip_states_the_palm_yield_lag(stub_weather):
    """Palm weather does not price palm today — the strip must say so, or the
    reader prices a 9-to-12-month lag as this week's news."""
    result = relative_value_section({"oil_vs_palm": _oil_pair()})
    html = _render_section("relative_value", result["data"])
    assert "Competing-Oil Weather" in html
    assert "9–12 month" in html
    assert "Indonesia Riau (Sumatra)" in html
    # A strip, not region cards — M2 #144 took those off the headline.
    assert "mc-val" not in html.split("Competing-Oil Weather")[1].split("<hr")[0]


def test_a_missing_pin_is_named_rather_than_dropped(monkeypatch: pytest.MonkeyPatch):
    """A belt line quietly rendered from one pin reads as a covered belt."""
    import pipeline.query as query

    monkeypatch.setattr(
        query, "read_weather",
        lambda region=None: (
            _weather_frame(30.0, 2.0)
            if region == "Indonesia Riau (Sumatra)" else pd.DataFrame()
        ),
    )
    result = relative_value_section({"oil_vs_palm": _oil_pair()})
    palm = result["data"]["competing_oil_weather"]["belts"][0]
    assert palm["missing"] == ["Malaysia Sabah (Borneo)"]

    html = _render_section("relative_value", result["data"])
    assert "no observed rows for Malaysia Sabah (Borneo)" in html


def test_the_strip_says_nothing_when_the_weather_layer_is_unreadable(
    monkeypatch: pytest.MonkeyPatch,
):
    """Its own read, its own failure — the oil panels survive it."""
    import pipeline.query as query

    def boom(region=None):
        raise sqlite3.OperationalError("no such table: weather")

    monkeypatch.setattr(query, "read_weather", boom)
    result = relative_value_section({"oil_vs_palm": _oil_pair()})
    assert "competing_oil_weather" not in result["data"]
    assert result["data"]["oil_vs_palm"]


# ---------------------------------------------------------------------------
# B8 #402 — the rapeseed spread renders its strike session, or its reason
# ---------------------------------------------------------------------------
def test_the_rapeseed_spread_renders_struck_on_beside_the_number():
    result = relative_value_section({
        "oil_vs_rapeseed": {
            "soy_oil": 1_150.0, "soy_oil_as_of": "2026-10-06",
            "rapeseed_oil": 1_310.0, "rapeseed_oil_as_of": "2026-10-05",
            "rapeseed_oil_cny": 9_400.0,
            "spread_usd_mt": 160.0, "struck_on": "2026-10-05",
            "spread_fx_observed_on": "2026-10-03",
            "spread_reason": None, "spread_reason_code": None,
        },
    })
    panel = result["data"]["oil_vs_rapeseed"]
    assert panel["struck_on"] == "2026-10-05"
    html = _render_section("relative_value", result["data"])
    assert "+160.0" in html
    assert "struck 2026-10-05" in html
    assert "FX 2026-10-03" in html


def test_a_withheld_rapeseed_spread_renders_its_reason_not_a_number():
    result = relative_value_section({
        "oil_vs_rapeseed": {
            "soy_oil": 1_150.0, "soy_oil_as_of": "2026-10-06",
            "rapeseed_oil": 1_310.0, "rapeseed_oil_as_of": "2026-09-30",
            "rapeseed_oil_cny": 9_400.0,
            "spread_usd_mt": None, "struck_on": None,
            "spread_fx_observed_on": None,
            "spread_reason_code": "no_common_session",
            "spread_reason": "no common session: soy oil last printed 2026-10-06, CZCE rapeseed oil 2026-09-30",
        },
    })
    html = _render_section("relative_value", result["data"])
    assert "Rapeseed − soy oil spread" in html
    assert "no common session" in html
    assert "2026-09-30" in html
    assert "+160.0" not in html
    # Both legs still on the page.
    assert "1,150.00" in html and "1,310.00" in html


# ---------------------------------------------------------------------------
# 06 Weather — "Storms — the port leg" (S2 #374 slice 4, #390)
# ---------------------------------------------------------------------------
import re  # noqa: E402

from app.templating import site_environment  # noqa: E402
from tests.cyclone_fixtures import ensure_cyclone_tables, seed_francine, seed_quiet  # noqa: E402

STORM_NOW = datetime(2026, 10, 7, 20, 0, tzinfo=timezone.utc)


def _storms(slug, seeded, registry, now):
    """The storms payload alone — the fixture seeds weather rows for CBOT only,
    and the shape of the port list is a registry fact, not a weather one."""
    ctx = SiteContext(conn=seeded.conn, today=TODAY, now=now)
    return block_builders._storm_rows(registry[slug], ctx)


def _weather_html(slug, seeded, registry, now) -> str:
    """Block 06 rendered whole. A market the fixture gave no weather row is
    given one, so the block is `ok` and the storms section is reachable."""
    region = registry[slug].weather_regions[0]
    if not seeded.conn.execute("SELECT 1 FROM weather WHERE region = ?", (region,)).fetchone():
        seeded.conn.execute(
            "INSERT INTO weather (region, Date, temp_max, temp_min, precipitation) VALUES (?,?,?,?,?)",
            (region, TODAY.isoformat(), 25.0, 15.0, 1.0))
        seeded.conn.commit()
    ctx = SiteContext(conn=seeded.conn, today=TODAY, now=now)
    weather = _block(_build(slug, ctx, registry), "weather")
    assert weather.state == "ok", weather.reason
    return site_environment().get_template("blocks/06_weather.html.j2").render(
        block={"data": weather.data, "id": "weather"}, root="../"
    )


def test_storm_rows_follow_the_ledger(seeded, registry):
    """§8.3: the ports of every leg on the page's ledger, in declared leg
    order, each once — derived from the registry, never hard-coded."""
    seed_quiet(seeded.conn, STORM_NOW)
    expected = {
        "cbot": (["New Orleans", "Paranaguá", "Rosario (up-river)", "North China (Qingdao)"],
                 ["Burns Harbor (CBOT delivery)"]),
        "dalian": (["North China (Qingdao)", "Paranaguá", "New Orleans"],
                   ["Burns Harbor (CBOT delivery)"]),
        "brazil": (["Paranaguá", "New Orleans", "Rosario (up-river)"],
                   ["Burns Harbor (CBOT delivery)"]),
        "argentina": (["Rosario (up-river)", "Paranaguá", "New Orleans"],
                      ["Burns Harbor (CBOT delivery)"]),
        "south_africa": (["Durban", "Rosario (up-river)", "Paranaguá", "New Orleans"],
                         ["Randfontein (JSE reference)", "Burns Harbor (CBOT delivery)"]),
        "india": ([], ["Indore (mandi hub)"]),
    }
    for slug, (ports, not_exposed) in expected.items():
        storms = _storms(slug, seeded, registry, STORM_NOW)
        assert [p["short"] for p in storms["ports"]] == ports, slug
        assert [p["short"] for p in storms["not_exposed"]] == not_exposed, slug


def test_flagged_port_renders_an_alert_line(seeded, registry):
    now = seed_francine(seeded.conn, "010")
    html = _weather_html("cbot", seeded, registry, now)
    assert 'class="alert alert-warn"' in html
    assert ("New Orleans: Francine (NHC adv 10, Hurricane, category 1, 65 kt) — "
            "tropical-storm-force winds forecast from Thu 12 Sep 00:00Z") in html
    # The port row carries the same chip as the ledger.
    storms = _storms("cbot", seeded, registry, now)
    nola = next(p for p in storms["ports"] if p["place_id"] == "P-NOLA")
    assert nola["state"] == "flag" and nola["chip"] == "storm" and nola["chip_class"] == "hz-warning"
    assert 'Storms — the port leg · NHC + JTWC · checked 04:00Z 11 Sep' in html


def test_explicit_no_storm_line(seeded, registry):
    seed_quiet(seeded.conn, STORM_NOW)
    html = _weather_html("cbot", seeded, registry, STORM_NOW)
    assert "No active storm threatens New Orleans, North China (Qingdao)" in html
    assert 'class="alert alert-ok">No active storm' in html


def test_no_storm_line_is_withheld_when_no_port_is_clear(seeded, registry):
    """"No storm threatens a covered port" on a page with no covered port
    would be an empty reassurance. No real page is in that position today,
    so the ledger is narrowed to its South Atlantic legs."""
    seed_quiet(seeded.conn, STORM_NOW)
    brazil = registry["brazil"]
    south_atlantic = tuple(leg for leg in brazil.ledger.legs
                           if leg.leg_id in ("brazil:paranagua", "argentina:fob"))
    narrowed = replace(brazil, ledger=replace(brazil.ledger, legs=south_atlantic))
    ctx = SiteContext(conn=seeded.conn, today=TODAY, now=STORM_NOW)
    storms = block_builders._storm_rows(narrowed, ctx)
    assert [p["state"] for p in storms["ports"]] == ["not_covered", "not_covered"]
    assert storms["clear_line"] is None


def test_not_covered_caption(seeded, registry):
    seed_quiet(seeded.conn, STORM_NOW)
    html = _weather_html("brazil", seeded, registry, STORM_NOW)
    assert ("Paranaguá: South Atlantic — no publishable cyclone source — "
            "absence of a flag is not a clear reading") in html
    assert "not covered</span>" in html


def test_not_exposed_caption(seeded, registry):
    seed_quiet(seeded.conn, STORM_NOW)
    html = _weather_html("india", seeded, registry, STORM_NOW)
    assert ("Not exposed, so not assessed: Indore (mandi hub) (inland pricing hub — "
            "agency wind radii are valid only over water)") in html
    assert "No active storm threatens" not in html


def test_port_rain_slot_is_empty_until_footprint_weather_lands(seeded, registry):
    seed_quiet(seeded.conn, STORM_NOW)
    ctx = SiteContext(conn=seeded.conn, today=TODAY, now=STORM_NOW)
    assert ctx.port_rain("P-NOLA") is None
    storms = _storms("cbot", seeded, registry, STORM_NOW)
    assert all(p["port_rain"] is None for p in storms["ports"])
    assert "port rain" not in _weather_html("cbot", seeded, registry, STORM_NOW)


def test_market_without_a_ledger_has_no_storms_section(seeded, registry):
    seed_quiet(seeded.conn, STORM_NOW)
    assert _storms("europe", seeded, registry, STORM_NOW) is None
    assert "Storms — the port leg" not in _weather_html("europe", seeded, registry, STORM_NOW)


def test_times_are_absolute_utc(seeded, registry):
    now = seed_francine(seeded.conn, "010")
    storms = _storms("cbot", seeded, registry, now)
    line = storms["flagged"][0]["text"]
    assert "Thu 12 Sep 00:00Z" in line and "03:00Z" in line
    # A lead time appears only in brackets, anchored to the advisory — never bare.
    assert re.search(r"(?<![(\w])\+\d+ h(?! from)", line) is None
    assert "in 24 h" not in line


def test_a_source_failure_is_a_warm_empty_state_not_a_clear_port(seeded, registry):
    now = seed_francine(seeded.conn, "010")
    seeded.conn.execute("UPDATE data_freshness SET status = 'failed', last_success = NULL "
                        "WHERE layer_name = 'cyclones_nhc'")
    seeded.conn.commit()
    html = _weather_html("cbot", seeded, registry, now)
    assert '<span class="es-label">no reading</span>New Orleans: NHC layer cyclones_nhc' in html
    assert "No active storm threatens New Orleans" not in html
    assert "No active storm threatens North China (Qingdao)" in html


def test_storm_rows_alone_make_the_block_ok(registry, tmp_path):
    """§8.3: ok when it has regions, OR a river reading, OR any storm row."""
    conn = sqlite3.connect(str(tmp_path / "storms-only.db"))
    conn.execute(schema._CREATE_WEATHER)
    ensure_cyclone_tables(conn)
    seed_quiet(conn, STORM_NOW)
    ctx = SiteContext(conn=conn, today=TODAY, now=STORM_NOW)
    weather = _block(_build("cbot", ctx, registry), "weather")
    assert weather.state == "ok", weather.reason
    assert weather.data["regions"] == []
    assert weather.data["storms"]["ports"]
    # Every value is the agencies' reading; the method caption names them.
    assert "National Hurricane Center" in weather.data["storms"]["method"]
    conn.close()


# ---------------------------------------------------------------------------
# Demo-day honesty fixes (fix/market-stubs-demo)
# ---------------------------------------------------------------------------
from app.blocks import BRIEF_BLOCK_IDS, stub_rows  # noqa: E402
from app.markets import TIER_STUB, TierResult, compute_tier  # noqa: E402

_RV = re.compile(r'<span class="rv">(.*?)</span>', re.S)


def _render_stub(slug, ctx, registry, tier) -> str:
    """The stub page exactly as `generate_site._render_market` renders it."""
    blocks = build_blocks(registry[slug], tier, ctx, markets=registry, block_ids=BRIEF_BLOCK_IDS)
    return site_environment().get_template("market_stub.html.j2").render(
        market=registry[slug], tier=tier, blocks=blocks, root="../", market_nav=[],
        current_market=slug, current_page="market", day_line="MONDAY",
        generated_at="2026-11-16 06:00 UTC", generated_at_iso="2026-11-16T06:00:00+00:00",
    )


def _seed_india_dark(conn) -> None:
    """India as it stands on the live site: mandi rows 39 days old, the layer failing."""
    conn.execute(schema._CREATE_DATA_FRESHNESS)
    for offset in (39, 40):
        for key, close in (("Soybean (NCDEX Indore spot)", 62000.0), ("Soybean (Mandi MH)", 63500.0)):
            conn.execute("INSERT INTO india_domestic_prices (Date, commodity, Close, unit) "
                         "VALUES (?,?,?,?)", (_day(offset), key, close, "INR/MT"))
        conn.execute("INSERT INTO currencies (pair, Date, Close) VALUES (?,?,?)",
                     ("INR/USD", _day(offset), 0.0113))
    conn.execute("INSERT INTO currencies (pair, Date, Close) VALUES (?,?,?)",
                 ("INR/USD", _day(0), 0.0113))
    for region in ("India Madhya Pradesh", "India Maharashtra"):
        conn.execute("INSERT INTO weather (region, Date, temp_max, temp_min, precipitation) "
                     "VALUES (?,?,?,?,?)", (region, _day(0), 30.0, 18.0, 0.0))
    conn.execute("INSERT INTO data_freshness (layer_name, last_success, last_attempt, "
                 "rows_fetched, status) VALUES (?,?,?,?,?)",
                 ("india_domestic", f"{_day(39)} 23:52:57", f"{_day(0)} 09:32:36", 0, "failed"))
    conn.commit()


def test_every_india_stub_row_carries_a_reason_and_any_standing_gate(seeded, registry, monkeypatch):
    """QA 2026-11-16: 6 of 7 India stub rows rendered a blank reason.

    An `ok` block has no reason by construction; the stub printed that empty
    string. Each row now says where the block stands, and the price row names
    our failed ingest *and*, when one is recorded, the source-side gate. The
    Agmarknet captcha gate (#449) was lifted from Layer 16 on 2026-11-17 by
    re-sourcing, so the mechanism is exercised with an injected gate.
    """
    _seed_india_dark(seeded.conn)
    tier = compute_tier(registry["india"], seeded.conn, today=TODAY)
    assert tier.tier == TIER_STUB
    ctx = SiteContext(conn=seeded.conn, today=TODAY)

    reasons = [r.strip() for r in _RV.findall(_render_stub("india", ctx, registry, tier))]
    assert len(reasons) == len(BRIEF_BLOCK_IDS)
    assert all(reasons), f"blank stub reason(s): {reasons}"
    price = reasons[0]
    assert "39d old" in price and "failed upstream" in price
    assert "captcha" not in price  # no gate recorded → none invented

    monkeypatch.setattr(config, "LAYER_STANDING_GATES",
                        {"india_domestic": "the publisher demands a captcha (#449)"})
    tier = compute_tier(registry["india"], seeded.conn, today=TODAY)
    gated = [r.strip() for r in _RV.findall(_render_stub("india", ctx, registry, tier))]
    assert "captcha" in gated[0] and "#449" in gated[0]


def test_every_market_stub_renders_a_reason_on_every_row(seeded, registry):
    """Every market, stubbed on whatever the seeded DB holds, renders no blank row."""
    for slug, market in registry.items():
        tier = replace(compute_tier(market, seeded.conn, today=TODAY), tier=TIER_STUB)
        html = _render_stub(slug, seeded, registry, tier)
        reasons = [r.strip() for r in _RV.findall(html)]
        assert reasons and all(reasons), f"{slug}: blank stub reason(s): {reasons}"


def test_stub_rows_fails_loudly_on_a_block_with_no_reason():
    from types import SimpleNamespace

    blank = SimpleNamespace(id="price", title="Local price", is_ok=False, reason="  ")
    with pytest.raises(ValueError, match="no reason"):
        stub_rows([blank], TierResult("x", TIER_STUB, False, (), {}))


def test_a_stub_ok_block_counted_by_the_tier_says_it_is_held_not_drawn(seeded, registry):
    _seed_india_dark(seeded.conn)
    tier = compute_tier(registry["india"], seeded.conn, today=TODAY)
    assert "weather" in tier.present
    blocks = build_blocks(registry["india"], tier, seeded, markets=registry,
                          block_ids=BRIEF_BLOCK_IDS)
    rows = dict(stub_rows(blocks, tier))
    assert rows["Weather"].startswith(f"current to {_day(0)}")
    assert "a stub renders no blocks" in rows["Weather"]


def test_the_standing_gate_never_rides_on_a_healthy_ingest(seeded, registry):
    """The captcha note explains a failure; it must not appear beside a success."""
    seeded.conn.execute(schema._CREATE_DATA_FRESHNESS)
    seeded.conn.execute("INSERT INTO data_freshness (layer_name, last_success, status) "
                        "VALUES (?,?,?)", ("india_domestic", _day(0), "success"))
    seeded.conn.commit()
    assert markets_mod._ingest_status(seeded.conn, "india_domestic") is None


def test_every_standing_gate_names_a_production_layer_and_an_issue():
    for layer, reason in config.LAYER_STANDING_GATES.items():
        assert layer in config.LAYER_MAX_DATA_AGE_DAYS, layer
        assert re.search(r"#\d+", reason), f"{layer}: a standing gate must cite its evidence issue"


def test_europe_currency_reason_does_not_call_eur_the_numeraire(seeded, registry):
    """QA: 'Europe quotes in EUR, the site numeraire' — the site displays USD/MT.

    Since QA M10 (2026-12-01) Europe's block 05 is the ECB EUR/USD; with no row stored it is
    empty and names the pair, never a numeraire."""
    assert registry["europe"].currency_pair == "EUR/USD"
    fx = _block(_build("europe", seeded, registry), "currency")
    assert fx.state == "empty"
    assert "numeraire" not in fx.reason
    assert "EUR/USD" in fx.reason
    # CBOT really is in the numeraire, and still says so.
    cbot = _block(_build("cbot", seeded, registry), "currency")
    assert "quotes in USD, the site numeraire" in cbot.reason


def test_a_pairless_non_usd_market_without_a_reason_fails_at_load():
    raw = {**{k: v for k, v in config.MARKETS["europe"].items() if k != "currency_absent_reason"},
           "currency_pair": None}
    with pytest.raises(ValueError, match="currency_absent_reason"):
        markets_mod._market("europe", raw)


def _seed_brazil_fx_move(conn, *, prior_day: int, prior_fx: float | None) -> None:
    """BRL flat at home, BRL/USD up 5% — a USD move with no home move."""
    for key, brl in (("Soybean (CEPEA)", 2000.0), ("Soybean (AgRural Paranaguá FOB)", 2100.0)):
        conn.execute("INSERT INTO brazil_spot_prices (Date, commodity, price_brl) VALUES (?,?,?)",
                     (_day(prior_day), key, brl))
    if prior_fx is not None:
        conn.execute("INSERT INTO currencies (pair, Date, Close) VALUES (?,?,?)",
                     ("BRL/USD", _day(prior_day), prior_fx))
    conn.execute("UPDATE currencies SET Close = 0.21 WHERE pair = 'BRL/USD' AND Date = ?", (_day(0),))
    conn.commit()


def test_the_price_card_move_is_the_usd_move_the_headline_ledger_prints(seeded, registry):
    """QA: South Africa '$540.3 +2.1% session' while the ledger said USD +0.4%.

    The card's % sits beside a USD/MT figure, so it is the USD move, each print
    at its own session's FX — and the same number the headline ledger prints,
    because both call `_usd_move`.
    """
    _seed_brazil_fx_move(seeded.conn, prior_day=1, prior_fx=0.20)
    ctx = SiteContext(conn=seeded.conn, today=TODAY)
    price = _block(build_blocks(registry["brazil"], None, ctx, markets=registry), "price")
    for leg in price.data["legs"]:
        assert leg["chg_1_pct"] == pytest.approx(5.0)       # USD: 0.20 -> 0.21
        assert leg["home_chg_1_pct"] == pytest.approx(0.0)  # BRL: flat
    _, _, ledger = block_builders.headline_ledger(registry, ctx)
    row = next(r for r in ledger["rows"] if r["market_slug"] == "brazil")
    assert row["usd_chg_pct"] == pytest.approx(5.0)
    html = site_environment().get_template("blocks/01_price.html.j2").render(block=price)
    assert '+5.0%</span> <span class="muted">USD session' in html


def test_a_card_with_no_usd_move_labels_the_home_move_as_home_currency(seeded, registry):
    """No FX rate inside the cap for the prior print: no USD move can be struck
    honestly, so the card shows the venue's own move, labelled with its unit."""
    _seed_brazil_fx_move(seeded.conn, prior_day=config.FX_ALIGNMENT_MAX_GAP_DAYS + 6, prior_fx=None)
    ctx = SiteContext(conn=seeded.conn, today=TODAY)
    price = _block(build_blocks(registry["brazil"], None, ctx, markets=registry), "price")
    headline = price.data["headline"]
    assert headline["chg_1_pct"] is None
    assert headline["home_chg_1_pct"] == pytest.approx(0.0)
    html = site_environment().get_template("blocks/01_price.html.j2").render(block=price)
    assert f"{headline['home_unit']} session" in html
    assert "USD session" not in html


@pytest.mark.parametrize(("value", "shown", "css"), [
    (-0.04, "0.0%", "muted"),
    (0.04, "0.0%", "muted"),
    (0.0, "0.0%", "muted"),
    (-0.06, "-0.1%", "down"),
    (0.06, "+0.1%", "up"),
])
def test_a_move_that_rounds_to_zero_reads_neutral(value, shown, css):
    """QA: a red '-0.0%' on the Dalian and Argentina currency cards."""
    macros = site_environment().from_string(
        "{% import 'blocks/_macros.html.j2' as f %}{{ f.pct(v) }}|{{ f.signed(v) }}"
    )
    pct, signed = macros.render(v=value).split("|")
    assert pct == f'<span class="{css}">{shown}</span>'
    assert signed == f'<span class="{css}">{shown[:-1]}</span>'
