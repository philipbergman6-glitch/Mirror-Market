"""Layer 9's named-month roster (#746): every continuous Sina leg can be named.

Measured 2026-12-03 over 2024-12 → 2026-11: with only the next five crush
months of B/Y/M stored, A0 was never named (485/485 sessions withheld) and
Y0 81/485; with every listed month stored, 97–99% of sessions name exactly
one contract. These tests pin the roster that stores them, and the seam the
site reads them through (app.contract_roll.leg_contract).
"""
from __future__ import annotations

import sqlite3
from datetime import date

import pandas as pd
import pytest

import config
from fetchers import akshare
from fetchers.akshare import crush_delivery_months, named_month_roster

TODAY = date(2026, 12, 3)


def _symbols(roster, product, *, backfill):
    return [s for s, _, b in roster[product] if b is backfill]


def test_forward_roster_is_every_listed_month_from_the_delivery_month_on():
    roster = named_month_roster(TODAY)
    assert _symbols(roster, "DCE Soybean Oil", backfill=False) == [
        "Y2612", "Y2701", "Y2703", "Y2705", "Y2707", "Y2708"]
    assert _symbols(roster, "DCE Soybean No.1", backfill=False) == ["A2701", "A2703", "A2705", "A2707"]
    assert _symbols(roster, "DCE Soybean No.2", backfill=False)[0] == "B2612"
    assert _symbols(roster, "DCE Soybean No.2", backfill=False)[-1] == "B2708"
    assert _symbols(roster, "CZCE Rapeseed Meal", backfill=False) == [
        "RM2701", "RM2703", "RM2705", "RM2707", "RM2708"]


def test_back_roster_reaches_the_mains_the_store_lost():
    """#738's evidence: 'Y2609 is not stored' — and A0 had no named month at all."""
    back = named_month_roster(TODAY)
    assert {"Y2609", "Y2611", "Y2505", "Y2501"} <= set(_symbols(back, "DCE Soybean Oil", backfill=True))
    assert {"A2611", "A2609", "A2501"} <= set(_symbols(back, "DCE Soybean No.1", backfill=True))
    assert {"OI2609", "RM2608"} <= {s for p in ("CZCE Rapeseed Oil", "CZCE Rapeseed Meal")
                                    for s in _symbols(back, p, backfill=True)}
    # 24 months back from Dec 2026 is Dec 2024; Nov 2024 is outside the window.
    assert "Y2412" in _symbols(back, "DCE Soybean Oil", backfill=True)
    assert "Y2411" not in _symbols(back, "DCE Soybean Oil", backfill=True)


def test_unlisted_months_are_never_asked():
    """Sina answers an unlisted month with an AKShare ValueError, retried three times."""
    every = {s for rows in named_month_roster(TODAY).values() for s, _, _ in rows}
    assert every.isdisjoint({"A2602", "A2612", "Y2610", "M2702", "OI2608", "OI2612", "RM2610"})


def test_a_stored_expired_month_is_not_reasked_but_a_listed_one_always_is():
    stored = frozenset({"Y2609", "Y2701"})
    roster = named_month_roster(TODAY, stored)
    oil_back = _symbols(roster, "DCE Soybean Oil", backfill=True)
    assert "Y2609" not in oil_back and "Y2611" in oil_back
    assert "Y2701" in _symbols(roster, "DCE Soybean Oil", backfill=False)


@pytest.mark.parametrize("month", range(1, 13))
def test_forward_roster_covers_the_crush_window_all_year(month):
    """The crush strikes one of the next DCE_CRUSH_MONTHS_AHEAD crush months; every one is fetched."""
    today = date(2027, month, 10)
    roster = named_month_roster(today)
    for product in config.DCE_CRUSH_MONTH_ROOTS:
        forward = {m for _, m, b in roster[product] if not b}
        assert set(crush_delivery_months(today)) <= forward, product


def test_horizon_holds_the_measured_front_lead():
    """Measured front lead 1–6 months (#746); the forward roster reaches past it."""
    assert config.DCE_NAMED_MONTHS_AHEAD >= 6
    assert config.DCE_NAMED_MONTHS_BACK >= 24


def test_every_named_root_names_a_continuous_leg():
    assert set(config.DCE_NAMED_MONTH_ROOTS) <= set(config.DCE_CONTRACTS)
    assert set(config.DCE_NAMED_MONTH_KEYS.values()) == set(config.DCE_NAMED_MONTH_ROOTS)


def _bar(close):
    return pd.DataFrame({"date": ["2026-11-30"], "open": [close], "high": [close], "low": [close],
                         "close": [close], "volume": [100.0], "hold": [1000.0], "settle": [close]})


def test_back_probes_run_after_the_forward_roster(monkeypatch):
    asked: list[str] = []

    def fake(symbol, *, deadline=None):
        asked.append(symbol)
        return pd.DataFrame()

    monkeypatch.setattr(akshare, "fetch_one", fake)
    akshare.fetch_dce_named_months(TODAY)
    roster = named_month_roster(TODAY)
    forward = {s for rows in roster.values() for s, _, b in rows if not b}
    first_back = min(i for i, s in enumerate(asked) if s not in forward)
    assert set(asked[:first_back]) == forward


def test_a_spent_backfill_budget_names_what_it_left(monkeypatch, caplog):
    monkeypatch.setattr(akshare, "fetch_one", lambda s, *, deadline=None: pd.DataFrame())
    monkeypatch.setattr(akshare, "DCE_NAMED_BACKFILL_BUDGET_S", 0)
    with caplog.at_level("WARNING"):
        akshare.fetch_dce_named_months(TODAY)
    msg = next(r.getMessage() for r in caplog.records if "backfill budget" in r.getMessage())
    assert "Y2609" in msg and "probed again next run" in msg


def test_a0_and_oi0_are_named_once_their_months_are_stored(monkeypatch, patched_db):
    """The regression: A0 printed on A2705 but no A month was ever fetched, so its move was withheld."""
    from app.contract_roll import leg_contract
    from pipeline.clean import clean_dce_futures
    from pipeline.store import save_dce_contract_bars

    closes = {"A2705": 4400.0, "A2701": 4380.0, "OI2701": 9100.0, "OI2705": 9050.0}
    monkeypatch.setattr(akshare, "fetch_one",
                        lambda s, *, deadline=None: _bar(closes[s]) if s in closes else pd.DataFrame())
    frames = akshare.fetch_dce_named_months(TODAY)
    for key, frame in frames.items():
        save_dce_contract_bars(config.DCE_NAMED_MONTH_KEYS[key], clean_dce_futures(frame))

    c = sqlite3.connect(str(patched_db))
    a0 = leg_contract(c, "dce_futures", "DCE Soybean No.1", "2026-11-30", 4400.0)
    assert (a0["ticker"], a0["contract"]) == ("A2705", "May 2027")
    oi0 = leg_contract(c, "dce_futures", "CZCE Rapeseed Oil", "2026-11-30", 9100.0)
    assert (oi0["ticker"], oi0["contract"]) == ("OI2701", "Jan 2027")


def test_captured_dce_contracts_reads_the_store(patched_db):
    from pipeline.query import captured_dce_contracts

    assert captured_dce_contracts() == frozenset()
    c = sqlite3.connect(str(patched_db))
    c.execute("INSERT INTO dce_contract_bars (commodity, contract, delivery_month, Date, Close) "
              "VALUES ('DCE Soybean Oil', 'Y2609', '2026-09', '2026-09-01', 8000.0)")
    c.commit()
    assert captured_dce_contracts() == frozenset({"Y2609"})
