"""Block 01's signal chips are read on ONE contract, never across a roll (#738, A4 #301, invariant 11).

Dalian's `dce_futures` and CBOT's `prices` are the provider's front-month series: they switch contracts
on a roll, and an MA crossover or MACD turn read across that switch is a calendar-spread step called a
move. Dalian has no named continuous series, so the chips read the newest named contract's unbroken run
(`app.contract_roll.leg_contract`) and are withheld, with the reason, until that run holds the sessions
they need. CBOT reads the named ratio-adjusted series (`analysis.loaders.enrich_with_technicals`).
Values: the 2 Dec edition DB as stored (tests/fixtures/*_2026-12-01.csv).
"""

from __future__ import annotations

import csv
import sqlite3
from datetime import date
from pathlib import Path

import pytest

from app.block_builders import SiteContext, price_block
from app.markets import load_markets
from pipeline import schema

FIXTURES = Path(__file__).parent / "fixtures"
TODAY = date(2026, 12, 2)


def _csv(name: str) -> list[dict]:
    with open(FIXTURES / name, newline="") as fh:
        return list(csv.DictReader(fh))


def _dalian(slug: str) -> sqlite3.Connection:
    conn = sqlite3.connect(":memory:")
    for ddl in (schema._CREATE_DCE_FUTURES, schema._CREATE_DCE_CONTRACT_BARS, schema._CREATE_CURRENCIES):
        conn.execute(ddl)
    for row in _csv(f"{slug}_continuous_2026-12-01.csv"):
        conn.execute("INSERT INTO currencies (pair, Date, Close) VALUES ('CNY/USD', ?, 0.14)", (row["Date"],))
        conn.execute("INSERT INTO dce_futures (commodity, Date, Close) VALUES (?, ?, ?)",
                     (row["commodity"], row["Date"], float(row["Close"])))
    conn.executemany(
        "INSERT INTO dce_contract_bars (commodity, contract, delivery_month, Date, Close) VALUES (?,?,?,?,?)",
        [(r["commodity"], r["contract"], r["delivery_month"], r["Date"], float(r["Close"]))
         for r in _csv(f"{slug}_contract_bars_2026-12-01.csv")],
    )
    conn.commit()
    return conn


@pytest.fixture(scope="module")
def registry():
    return load_markets()


def _block(market, conn) -> dict:
    state, reason, data = price_block(market, SiteContext(conn=conn, today=TODAY))
    assert state == "ok", reason
    return data


def test_dalian_chips_are_withheld_on_a_contract_three_sessions_old(registry):
    # The main contract rolled Y2701 -> Y2705 on 27 Nov: Y2705 has 3 sessions of the 60 the chips need.
    data = _block(registry["dalian"], _dalian("dce_soybean_oil"))
    assert data["headline"]["key"] == "DCE Soybean Oil"
    assert data["signals"] == []
    assert data["signals_note"] == (
        "signals withheld — contract rolled Jan 2027 → May 2027 on 2026-11-27, and May 2027 has "
        "3 sessions of the 60 they need; read across the roll they would call a calendar-spread step a move"
    )


def test_dalian_chips_read_one_contracts_run_and_name_what_ended_it(registry):
    # M2701 every session since 4 Aug; the 3 Aug continuous close is no stored contract's close.
    data = _block(registry["dalian"], _dalian("dce_soybean_meal"))
    assert data["headline"]["key"] == "DCE Soybean Meal"
    assert data["signals_note"] == (
        "signals read on Jan 2027 alone — the 2026-08-03 print's contract not identified (no listed "
        "contract closed at the same price), so a roll cannot be ruled out"
    )


def _cbot_oil() -> sqlite3.Connection:
    conn = sqlite3.connect(":memory:")
    for ddl in (schema._CREATE_PRICES, schema._CREATE_CONTRACT_BARS):
        conn.execute(ddl)
    conn.executemany(
        "INSERT INTO prices (commodity, Date, Close, Volume) VALUES (?,?,?,?)",
        [(r["commodity"], r["Date"], float(r["Close"]), float(r["Volume"]))
         for r in _csv("cbot_soybean_oil_continuous_2026-11-04.csv")])
    conn.executemany(
        "INSERT INTO contract_bars (commodity, ticker, contract_month, Date, Close, fetched_date) "
        "VALUES (?,?,?,?,?,'2026-11-05')",
        [(r["commodity"], r["ticker"], r["contract_month"], r["Date"], float(r["Close"]))
         for r in _csv("cbot_soybean_oil_contract_bars_2026-11-04.csv")])
    conn.commit()
    return conn


def test_cbot_chips_read_the_named_ratio_adjusted_series(registry):
    # CBOT soy oil on 4 Nov: the provider front read no chip; the named series (ZLZ26 since the
    # 7 Oct roll, earlier contracts ratio-adjusted) is oversold at RSI 30.
    state, reason, data = price_block(registry["cbot"], SiteContext(conn=_cbot_oil(), today=date(2026, 11, 5)))
    assert state == "ok", reason
    assert data["headline"]["key"] == "Soybean Oil"
    assert [chip["message"] for chip in data["signals"]] == ["Soybean Oil RSI oversold (30)"]
    assert data["signals_note"].startswith("signals read on the named-contract series to 2026-11-04 (ZLZ26.CBT)")


def test_dalian_chips_withheld_after_an_unnamed_print_say_a_roll_is_possible(registry):
    # Keep only Y2705's own run plus one print no contract made: 26 Nov's continuous close moved off Y2701's.
    conn = _dalian("dce_soybean_oil")
    conn.execute("UPDATE dce_futures SET Close = Close + 1 WHERE Date = '2026-11-26'")
    data = _block(registry["dalian"], conn)
    assert data["signals"] == []
    assert data["signals_note"] == (
        "signals withheld — the 2026-11-26 print's contract not identified (no listed contract closed at the "
        "same price), so a roll cannot be ruled out, and May 2027 has 3 sessions of the 60 they need; "
        "read past a possible roll they could call a calendar-spread step a move"
    )


# ── the ledger's 30d/1y lines and range band (#738): labelled for the contracts they span ──
def _dalian_ledger() -> dict:
    from app.block_builders import ledger_block

    conn = _dalian("dce_soybean_oil")
    for row in _csv("dce_soybean_no.2_continuous_2026-12-01.csv"):
        conn.execute("INSERT INTO dce_futures (commodity, Date, Close) VALUES (?, ?, ?)",
                     (row["commodity"], row["Date"], float(row["Close"])))
    conn.executemany(
        "INSERT INTO dce_contract_bars (commodity, contract, delivery_month, Date, Close) VALUES (?,?,?,?,?)",
        [(r["commodity"], r["contract"], r["delivery_month"], r["Date"], float(r["Close"]))
         for r in _csv("dce_soybean_no.2_contract_bars_2026-12-01.csv")])
    registry = load_markets()
    state, reason, data = ledger_block(registry["dalian"], SiteContext(conn=conn, today=TODAY), markets=registry)
    assert state == "ok", reason
    return next(r for r in data["rows"] if r["leg_id"] == "dalian:board")


def test_the_dalian_board_line_says_where_a_roll_cannot_be_placed():
    row = _dalian_ledger()
    # No.2's 12 Nov close matched two contracts at once, so that print names none.
    by_label = {w["label"]: w for w in row["drill"]["windows"]}
    assert by_label["30d"]["roll_note"] == (
        "continuous series: 1 of 22 prints is no named contract's close, so a roll inside the line cannot be "
        "placed or ruled out; a roll is a calendar-spread step, not a market move"
    )
    assert "the named prints span 2 contracts (Dec 2026, Jan 2027)" in by_label["90d"]["roll_note"]
    assert row["band"]["window_note"] == by_label["90d"]["roll_note"]
