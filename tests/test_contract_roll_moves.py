"""A price leg whose rows name their contract never subtracts two contracts (#706, #737).

The JSE MTM headline is the month with the largest open interest, so it rolls
(Dec-26 → Mar-27) as positions move. A move from a Dec-26 mark to a Mar-27 mark
is a calendar spread wearing a session-change label (LAYERS.md → roll-day
discontinuities). Across a roll the move is struck on the new month's own prior
mark (`jse_mtm_curve`, tests/test_price_block_jse_roll.py); here the curve holds
no such mark, so the move is withheld with the reason. Values: the JSE's own AGR
files, 2026-10-28 → 2026-12-01, as stored by scripts/backfill_jse_mtm.py.
"""

from __future__ import annotations

import sqlite3
from datetime import date

import pytest

from app import block_builders
from app.block_builders import SiteContext, ledger_block, price_block
from app.markets import load_markets
from pipeline import schema

SOY, SUN = "Soybean (SAFEX)", "Sunflower (SAFEX)"
# (Date, contract, MTM, volume, open interest)
SOY_ROWS = [
    ("2026-10-28", "DEC26", 9118.0, 362.0, 7725.0), ("2026-10-29", "DEC26", 8960.0, 687.0, 7581.0),
    ("2026-10-30", "DEC26", 9072.0, 383.0, 7574.0), ("2026-11-02", "DEC26", 9068.0, 585.0, 7472.0),
    ("2026-11-03", "DEC26", 9058.0, 896.0, 7386.0), ("2026-11-05", "DEC26", 8873.0, 563.0, 7228.0),
    ("2026-11-06", "DEC26", 8861.0, 490.0, 7005.0), ("2026-11-09", "DEC26", 8850.0, 872.0, 7033.0),
    ("2026-11-10", "DEC26", 8856.0, 511.0, 6941.0), ("2026-11-11", "DEC26", 9084.0, 780.0, 6875.0),
    ("2026-11-12", "DEC26", 9108.0, 672.0, 6666.0), ("2026-11-13", "DEC26", 9075.0, 413.0, 6642.0),
    ("2026-11-16", "DEC26", 9140.0, 626.0, 6338.0), ("2026-11-17", "DEC26", 9217.0, 775.0, 6160.0),
    ("2026-11-18", "DEC26", 9205.0, 1017.0, 5666.0), ("2026-11-19", "DEC26", 9277.0, 524.0, 5513.0),
    ("2026-11-20", "DEC26", 9288.0, 481.0, 5413.0), ("2026-11-23", "DEC26", 9121.0, 837.0, 5225.0),
    ("2026-11-24", "MAR27", 9180.0, 2924.0, 6820.0), ("2026-11-25", "MAR27", 9225.0, 745.0, 6949.0),
    ("2026-11-26", "MAR27", 9296.0, 469.0, 7011.0), ("2026-11-27", "MAR27", 9132.0, 599.0, 6974.0),
    ("2026-11-30", "MAR27", 9299.0, 551.0, 7031.0), ("2026-12-01", "MAR27", 9269.0, 1986.0, 5490.0),
]
SUN_ROWS = [
    ("2026-11-24", "DEC26", 9911.0, 400.0, 1804.0), ("2026-11-25", "DEC26", 9854.0, 340.0, 1697.0),
    ("2026-11-26", "MAR27", 9161.0, 470.0, 1667.0), ("2026-11-27", "MAR27", 9112.0, 626.0, 1876.0),
    ("2026-11-30", "MAR27", 9218.0, 498.0, 1939.0), ("2026-12-01", "MAR27", 9425.0, 465.0, 1917.0),
]
TODAY = date(2026, 12, 2)


def _connect(soy=SOY_ROWS, sun=SUN_ROWS) -> sqlite3.Connection:
    conn = sqlite3.connect(":memory:")
    for ddl in (schema._CREATE_PRICES, schema._CREATE_CONTRACT_BARS, schema._CREATE_CURRENCIES,
                schema._CREATE_JSE_MTM_PRICES, schema._CREATE_JSE_MTM_CURVE):
        conn.execute(ddl)
    days = sorted({row[0] for row in (*soy, *sun)})
    for day in days:
        conn.execute("INSERT INTO currencies (pair, Date, Close) VALUES ('ZAR/USD', ?, 0.0575)", (day,))
        conn.execute("INSERT INTO prices (commodity, Date, Close, Volume) VALUES ('Soybeans', ?, 1050, 1)", (day,))
    for key, rows in ((SOY, soy), (SUN, sun)):
        conn.executemany(
            "INSERT INTO jse_mtm_prices (Date, commodity, Close, Volume, open_interest, contract) "
            "VALUES (?,?,?,?,?,?)",
            [(d, key, mtm, vol, oi, c) for d, c, mtm, vol, oi in rows],
        )
    conn.commit()
    return conn


@pytest.fixture
def registry():
    return load_markets()


def _legs(registry, conn) -> dict[str, dict]:
    state, reason, data = price_block(registry["south_africa"], SiteContext(conn=conn, today=TODAY), markets=registry)
    assert state == "ok", reason
    return {leg["key"]: leg for leg in data["legs"]}, data


def test_the_sa_price_source_names_its_contract_column(registry):
    assert registry["south_africa"].price.contract_column == "contract"


def test_a_move_across_a_roll_without_the_new_months_prior_mark_is_withheld_with_the_reason(registry):
    legs, _ = _legs(registry, _connect())
    soy, sun = legs[SOY], legs[SUN]
    # Session move: MAR27 on both ends — shown. 9269 vs 9299 ZAR at one rate.
    assert soy["home_chg_1_pct"] == pytest.approx((9269 - 9299) / 9299 * 100)
    # 21 obs back is DEC26 9,072 (2026-10-30): another contract, and no MAR27 mark stored — withheld.
    assert soy["chg_21_pct"] is None and soy["home_chg_21_pct"] is None
    assert ("21-obs move withheld: no like-for-like session move: rolled from Dec 2026 to Mar 2027 "
            "and no Mar 2027 close is stored for 2026-10-30") in soy["move_notes"]
    # Sunflower rolled on 11-26; 5 obs back is DEC26 on 11-24.
    assert sun["chg_5_pct"] is None
    assert ("5-obs move withheld: no like-for-like session move: rolled from Dec 2026 to Mar 2027 "
            "and no Mar 2027 close is stored for 2026-11-24") in sun["move_notes"]
    assert sun["home_chg_1_pct"] == pytest.approx((9425 - 9218) / 9218 * 100)
    assert (soy["contract"], sun["contract"]) == ("MAR27", "MAR27")


def test_signals_read_only_the_current_contracts_run(registry, monkeypatch):
    seen: list = []
    monkeypatch.setattr(block_builders, "_signal_chips", lambda rows, key: seen.append(rows) or [])
    _, data = _legs(registry, _connect())
    # MAR27 has 6 sessions — fewer than signals need: withheld, with the roll named.
    assert seen == []
    assert data["signals_note"].startswith("signals withheld — contract rolled DEC26 → MAR27 on 2026-11-24")


def test_one_contract_throughout_shows_every_move(registry):
    soy = [(d, "MAR27", mtm, v, oi) for d, _, mtm, v, oi in SOY_ROWS]
    legs, data = _legs(registry, _connect(soy=soy, sun=[(d, "MAR27", m, v, oi) for d, _, m, v, oi in SUN_ROWS]))
    assert legs[SOY]["home_chg_21_pct"] == pytest.approx((9269 - 9072) / 9072 * 100)
    assert not any("contract rolled" in note for note in legs[SOY]["move_notes"])
    assert data["signals_note"] is None


def _ledger_sa(registry, conn, today: date) -> dict:
    state, reason, data = ledger_block(registry["south_africa"], SiteContext(conn=conn, today=today), markets=registry)
    assert state == "ok", reason
    return next(r for r in data["rows"] if r["leg_id"] == "south_africa:safex")


def test_the_ledger_leg_withholds_a_move_across_a_roll_without_the_new_months_prior_mark(registry):
    # Newest soy print 11-24 is MAR27; the one before, 11-23, is DEC26.
    row = _ledger_sa(registry, _connect(soy=SOY_ROWS[:19], sun=SUN_ROWS[:1]), date(2026, 11, 25))
    assert row["usd_chg_pct"] is None and row["home_chg_pct"] is None
    assert row["move_note"] == ("move withheld: no like-for-like session move: rolled from Dec 2026 to Mar 2027 "
                                "and no Mar 2027 close is stored for 2026-11-23")


def test_the_ledger_leg_moves_inside_one_contract(registry):
    row = _ledger_sa(registry, _connect(), TODAY)
    assert row["home_chg_pct"] == pytest.approx((9269 - 9299) / 9299 * 100)


def test_the_ledger_range_names_the_contracts_it_spans(registry):
    row = _ledger_sa(registry, _connect(), TODAY)
    assert row["band"]["has_range"]
    assert row["band"]["window_note"] == (
        "spans 2 contracts (DEC26, MAR27), rolled DEC26 → MAR27 on 2026-11-24; "
        "a roll is a calendar-spread step, not a market move"
    )
    notes = {w["label"]: w.get("roll_note") for w in row["drill"]["windows"]}
    assert notes["30d"] == row["band"]["window_note"]


def test_two_contracts_on_one_session_hard_fail(registry):
    conn = _connect()
    conn.execute("DROP TABLE jse_mtm_prices")
    conn.execute("CREATE TABLE jse_mtm_prices (Date TEXT, commodity TEXT, Close REAL, Volume REAL, "
                 "open_interest REAL, contract TEXT)")
    conn.executemany("INSERT INTO jse_mtm_prices VALUES (?,?,?,?,?,?)", [
        ("2026-12-01", SOY, 9269.0, 1.0, 1.0, "MAR27"), ("2026-12-01", SOY, 9040.0, 1.0, 1.0, "JUL27"),
    ])
    with pytest.raises(ValueError, match="one named contract"):
        SiteContext(conn=conn, today=TODAY).session_contracts(registry["south_africa"].price, SOY)
