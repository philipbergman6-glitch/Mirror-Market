"""The site's price block strikes a continuous futures leg's moves on ONE named contract (#737, invariant 8).

Dalian's `dce_futures` and CBOT's `prices` are the provider's front-month series: they name no contract,
and switch contracts on a roll. Subtracting two of their prints across a roll is a calendar spread shown
as a move. The block names the contract from the named-contract record (`dce_contract_bars`,
`contract_bars`) and, across a roll, measures on the newer contract's own prior close or withholds the
move with the reason. Values: Dalian soybean oil and CBOT soybean oil as stored in the 2 Dec edition DB.
"""

from __future__ import annotations

import sqlite3
from datetime import date

import pytest

from app.block_builders import SiteContext, price_block
from app.markets import load_markets
from pipeline import schema

OIL = "DCE Soybean Oil"
CNY_USD = 0.15  # one rate every day, so the USD move equals the CNY move
TODAY = date(2026, 12, 2)
# The continuous series printed Y2701 to 26 Nov and Y2705 from 27 Nov.
DCE_CONTINUOUS = [("2026-11-24", 8489.0), ("2026-11-25", 8414.0), ("2026-11-26", 8477.0),
                  ("2026-11-27", 8347.0), ("2026-11-30", 8347.0), ("2026-12-01", 8347.0)]
DCE_BARS = [  # (contract, delivery_month, Date, Close)
    ("Y2701", "2027-01", "2026-11-24", 8489.0), ("Y2705", "2027-05", "2026-11-24", 8194.0),
    ("Y2701", "2027-01", "2026-11-25", 8414.0), ("Y2705", "2027-05", "2026-11-25", 8142.0),
    ("Y2701", "2027-01", "2026-11-26", 8477.0), ("Y2705", "2027-05", "2026-11-26", 8219.0),
    ("Y2701", "2027-01", "2026-11-27", 8580.0), ("Y2705", "2027-05", "2026-11-27", 8347.0),
    ("Y2701", "2027-01", "2026-11-30", 8603.0), ("Y2705", "2027-05", "2026-11-30", 8347.0),
    ("Y2701", "2027-01", "2026-12-01", 8612.0), ("Y2705", "2027-05", "2026-12-01", 8347.0),
]


def _dalian(continuous=DCE_CONTINUOUS, bars=DCE_BARS, extra_keys=()) -> sqlite3.Connection:
    conn = sqlite3.connect(":memory:")
    for ddl in (schema._CREATE_DCE_FUTURES, schema._CREATE_DCE_CONTRACT_BARS, schema._CREATE_CURRENCIES):
        conn.execute(ddl)
    for day, close in continuous:
        conn.execute("INSERT INTO currencies (pair, Date, Close) VALUES ('CNY/USD', ?, ?)", (day, CNY_USD))
        conn.execute("INSERT INTO dce_futures (commodity, Date, Close) VALUES (?, ?, ?)", (OIL, day, close))
        for key, value in extra_keys:
            conn.execute("INSERT INTO dce_futures (commodity, Date, Close) VALUES (?, ?, ?)", (key, day, value))
    conn.executemany(
        "INSERT INTO dce_contract_bars (commodity, contract, delivery_month, Date, Close) VALUES (?,?,?,?,?)",
        [(OIL, *bar) for bar in bars],
    )
    conn.commit()
    return conn


@pytest.fixture(scope="module")
def registry():
    return load_markets()


def _legs(market, conn) -> dict[str, dict]:
    state, reason, data = price_block(market, SiteContext(conn=conn, today=TODAY))
    assert state == "ok", reason
    return {leg["key"]: leg for leg in data["legs"]}, data


def test_a_five_obs_move_across_the_roll_is_measured_on_the_new_contract(registry):
    legs, _ = _legs(registry["dalian"], _dalian())
    oil = legs[OIL]
    # 24 Nov printed Y2701 (8489); Y2705's own close that day was 8194. On Y2705: +1.867%,
    # where the cross-roll subtraction read -1.673%.
    assert oil["home_chg_5_pct"] == pytest.approx(1.8672199170124)
    assert oil["chg_5_pct"] == pytest.approx(1.8672199170124)
    assert "5-obs move: rolled from Jan 2027 to May 2027, measured on May 2027 both days" in oil["move_notes"]


def test_the_session_move_names_its_contract(registry):
    legs, data = _legs(registry["dalian"], _dalian())
    sm = legs[OIL]["session_move"]
    assert (sm["contract"], sm["contract_code"], sm["rolled"]) == ("May 2027", "Y2705", None)
    assert sm["prior_as_of"] == "2026-11-30" and sm["prior_home_value"] == 8347.0
    assert sm["usd_chg"] == pytest.approx(0.0)
    assert legs[OIL]["home_chg_1_pct"] == pytest.approx(0.0)


def test_a_one_session_move_across_the_roll_uses_the_new_contracts_prior_close(registry):
    legs, _ = _legs(registry["dalian"], _dalian(continuous=DCE_CONTINUOUS[:4]))
    oil = legs[OIL]
    # 26 Nov Y2701 8477 -> 27 Nov Y2705 8347 read -1.53%; Y2705 both days is +1.557%.
    assert oil["home_chg_1_pct"] == pytest.approx(1.5573670763)
    sm = oil["session_move"]
    assert sm["rolled"] == "rolled from Jan 2027 to May 2027" and sm["prior_home_value"] == 8219.0
    assert sm["usd_chg"] == pytest.approx((8347 - 8219) * CNY_USD)


def test_a_leg_whose_contract_cannot_be_named_withholds_its_moves(registry):
    no1 = "DCE Soybean No.1"
    legs, _ = _legs(registry["dalian"], _dalian(extra_keys=[(no1, 5056.0)]))
    leg = legs[no1]
    assert leg["chg_1_pct"] is None and leg["home_chg_1_pct"] is None and leg["chg_5_pct"] is None
    assert leg["session_move"]["reason"] == (
        "contract not identified (no named-contract bar stored), so a roll cannot be ruled out")
    assert "session move withheld: contract not identified (no named-contract bar stored), " \
           "so a roll cannot be ruled out" in leg["move_notes"]


def test_the_headline_carries_the_same_moves_as_its_leg(registry):
    legs, data = _legs(registry["dalian"], _dalian(extra_keys=[("DCE Soybean No.2", 4000.0)]))
    assert data["headline"]["key"] == "DCE Soybean No.2"
    assert data["headline"] is legs["DCE Soybean No.2"]


# CBOT soybean oil (contract_bars, Layer 11): the continuous series rolls ZLZ26 -> ZLF27 on 1 Dec, and
# ZLF27's 30 Nov bar is not stored.
CBOT_BARS = [("ZLZ26.CBT", "2026-12", "2026-11-30", 58.4500007629395),
             ("ZLF27.CBT", "2027-01", "2026-12-01", 59.6399993896484)]


def test_a_cbot_roll_without_the_new_contracts_prior_close_is_withheld(registry):
    conn = sqlite3.connect(":memory:")
    for ddl in (schema._CREATE_PRICES, schema._CREATE_CONTRACT_BARS):
        conn.execute(ddl)
    for day, close in (("2026-11-30", 58.4500007629395), ("2026-12-01", 59.6399993896484)):
        conn.execute("INSERT INTO prices (commodity, Date, Close, Volume) VALUES ('Soybean Oil', ?, ?, 1)", (day, close))
    conn.executemany(
        "INSERT INTO contract_bars (commodity, ticker, contract_month, Date, Close, fetched_date) "
        "VALUES ('Soybean Oil', ?, ?, ?, ?, '2026-12-02')", CBOT_BARS)
    legs, _ = _legs(registry["cbot"], conn)
    leg = legs["Soybean Oil"]
    assert leg["chg_1_pct"] is None and leg["home_chg_1_pct"] is None
    assert leg["move_notes"] == ["session move withheld: no like-for-like session move: rolled from Dec 2026 "
                                 "to Jan 2027 and no Jan 2027 close is stored for 2026-11-30"]


# ── the headline ledger's CBOT board leg (scan + market pages): its one-session move, same rule ──
# CBOT soybeans as stored: the provider's front printed 1243.0 on 13 Nov, a close no stored contract
# made (ZSX26 was expiring and has no bar that day; ZSF27 closed 1231.5), then ZSF27 from 16 Nov.
ZS_FRONT = [("2026-11-13", 1243.0), ("2026-11-16", 1229.0), ("2026-11-17", 1225.5)]
ZS_BARS = [("ZSF27.CBT", "2027-01", "2026-11-13", 1231.5), ("ZSF27.CBT", "2027-01", "2026-11-16", 1229.0),
           ("ZSF27.CBT", "2027-01", "2026-11-17", 1225.5)]


def _cbot_ledger(registry, front, today: date) -> dict:
    from app.block_builders import ledger_block
    conn = sqlite3.connect(":memory:")
    for ddl in (schema._CREATE_PRICES, schema._CREATE_CONTRACT_BARS):
        conn.execute(ddl)
    conn.executemany("INSERT INTO prices (commodity, Date, Close, Volume) VALUES ('Soybeans', ?, ?, 1000)", front)
    conn.executemany(
        "INSERT INTO contract_bars (commodity, ticker, contract_month, Date, Close, fetched_date) "
        "VALUES ('Soybeans', ?, ?, ?, ?, '2026-11-18')", ZS_BARS)
    state, reason, data = ledger_block(registry["cbot"], SiteContext(conn=conn, today=today), markets=registry)
    assert state == "ok", reason
    return next(r for r in data["rows"] if r["leg_id"] == "cbot:board")


def test_the_ledger_board_move_off_an_unnamed_print_is_withheld(registry):
    row = _cbot_ledger(registry, ZS_FRONT[:2], date(2026, 11, 17))
    # 1243.0 -> 1229.0 read -1.13%: the 13 Nov print is no stored contract's close.
    assert row["usd_chg_pct"] is None and row["home_chg_pct"] is None
    assert row["move_note"] == ("move withheld: contract not identified (no listed contract closed at the "
                                "same price), so a roll cannot be ruled out")


def test_the_ledger_board_move_on_one_contract_is_shown(registry):
    row = _cbot_ledger(registry, ZS_FRONT, date(2026, 11, 18))
    assert row["home_chg_pct"] == pytest.approx(-0.2847843775)  # ZSF27 1229.0 -> 1225.5
    assert row["move_note"] is None
