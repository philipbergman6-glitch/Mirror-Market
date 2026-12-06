"""Weekly % moves on a continuous futures leg are one contract's, or withheld (#738, invariant 8).

The relative-value panel and the briefing's market drivers read a weekly change on Dalian/Zhengzhou's
`dce_futures` main-contract series and on CME palm. Those series switch contracts on a roll; `iloc[-1]`
against `iloc[-6]` across one is a calendar spread read as a move. The weekly move is struck by
`analysis.loaders.named_lookback_move` (the #737 rule, `app.contract_roll.session_move`), and a leg with
no named-contract record (CZCE rapeseed oil, palm) is withheld with the reason. Values: the 2 Dec
edition DB as stored.
"""

from __future__ import annotations

import csv
import sqlite3
from pathlib import Path

import pandas as pd
import pytest

from analysis.loaders import named_lookback_move

FIXTURES = Path(__file__).parent / "fixtures"
# CZCE rapeseed oil's last six sessions as stored; no CZCE contract is in dce_contract_bars.
CZCE_RAPESEED = [("2026-11-24", 9981.0), ("2026-11-25", 9836.0), ("2026-11-26", 10007.0),
                 ("2026-11-27", 10056.0), ("2026-11-30", 10131.0), ("2026-12-01", 10226.0)]
NO_RECORD = "contract not identified (no named-contract bar stored), so a roll cannot be ruled out"


def _csv(name: str) -> list[dict]:
    with open(FIXTURES / name, newline="") as fh:
        return list(csv.DictReader(fh))


def _seed(db: Path, *, dalian_oil: bool = False, czce: bool = False) -> None:
    conn = sqlite3.connect(db)
    if dalian_oil:
        conn.executemany("INSERT INTO dce_futures (commodity, Date, Close) VALUES (?,?,?)",
                         [(r["commodity"], r["Date"], float(r["Close"]))
                          for r in _csv("dce_soybean_oil_continuous_2026-12-01.csv")])
        conn.executemany(
            "INSERT INTO dce_contract_bars (commodity, contract, delivery_month, Date, Close) VALUES (?,?,?,?,?)",
            [(r["commodity"], r["contract"], r["delivery_month"], r["Date"], float(r["Close"]))
             for r in _csv("dce_soybean_oil_contract_bars_2026-12-01.csv")])
    if czce:
        conn.executemany("INSERT INTO dce_futures (commodity, Date, Close) VALUES ('CZCE Rapeseed Oil',?,?)",
                         CZCE_RAPESEED)
    conn.commit()
    conn.close()


def test_a_weekly_move_across_the_dalian_roll_is_measured_on_the_new_contract(patched_db):
    # Y2701 printed the series on 24 Nov (8489); Y2705's own 24 Nov close was 8194 and it closed 8347
    # on 1 Dec: +1.867% on Y2705, where the series' subtraction read -1.673%.
    _seed(patched_db, dalian_oil=True)
    move = named_lookback_move("dce_futures", "DCE Soybean Oil", 5)
    assert move["pct"] == pytest.approx(1.8672199170124)
    assert (move["as_of"], move["prior_as_of"]) == ("2026-12-01", "2026-11-24")
    assert move["note"] == "rolled from Jan 2027 to May 2027, measured on May 2027 both days"


def test_a_leg_with_no_named_contract_record_withholds_its_weekly_move(patched_db):
    _seed(patched_db, czce=True)
    move = named_lookback_move("dce_futures", "CZCE Rapeseed Oil", 5)
    assert move["pct"] is None
    assert move["reason"] == f"5-session move withheld: {NO_RECORD}"


def test_a_missing_database_is_an_error_not_a_withheld_move(tmp_path, monkeypatch):
    """Both callers ask only after reading this leg's rows from the DB (invariant 1)."""
    from pipeline import query

    monkeypatch.setattr(query, "DB_PATH", str(tmp_path / "absent.db"))
    with pytest.raises(FileNotFoundError):
        named_lookback_move("dce_futures", "CZCE Rapeseed Oil", 5)
    assert not (tmp_path / "absent.db").exists()


# ── the relative-value panel (analysis.soy_analytics.relative_value_analysis) ──
PALM = [("2026-11-18", 1080.75), ("2026-11-19", 1075.0), ("2026-11-20", 1065.25), ("2026-11-23", 1059.25),
        ("2026-11-24", 1065.25), ("2026-11-25", 1065.0), ("2026-11-27", 1067.5), ("2026-11-30", 1066.75)]
PALM_WITHHELD = ("% change withheld: the provider front-month series does not publish its roll dates, so a "
                 "change on it may be a roll's calendar-spread step, not a move")


def _frame(points, **cols) -> pd.DataFrame:
    idx = pd.DatetimeIndex(pd.to_datetime([d for d, _ in points]), name="Date")
    return pd.DataFrame({"Close": [v for _, v in points], **cols}, index=idx)


def _soy_oil() -> pd.DataFrame:
    # The named ratio-adjusted soy oil frame as the loader hands it over: its own weekly % column.
    return _frame([(d, 50.0) for d, _ in CZCE_RAPESEED], weekly_pct_change=[None] * 5 + [0.75])


def _relative_value(monkeypatch, prices: dict) -> dict:
    from analysis import soy_analytics

    monkeypatch.setattr(soy_analytics, "_load_soy_prices", lambda: prices)
    monkeypatch.setattr(soy_analytics, "_load_currency_data",
                        lambda: {"CNY/USD": _frame([(d, 0.14) for d, _ in CZCE_RAPESEED])})
    return soy_analytics.relative_value_analysis()


def test_the_rapeseed_panel_withholds_czces_weekly_move(patched_db, monkeypatch):
    _seed(patched_db, czce=True)
    entry = _relative_value(monkeypatch, {"Soybean Oil": _soy_oil()})["oil_vs_rapeseed"]
    # The raw subtraction read +2.455% (9981 -> 10226) on a series that may have rolled.
    assert entry["rapeseed_oil_weekly_chg"] is None
    assert entry["rapeseed_oil_weekly_note"] == f"5-session move withheld: {NO_RECORD}"
    assert entry["soy_oil_weekly_chg"] == pytest.approx(0.75)


def test_the_palm_panel_withholds_palms_weekly_move(patched_db, monkeypatch):
    from analysis.loaders import enrich_with_technicals

    palm = enrich_with_technicals("Palm Oil (CME)", _frame(PALM), bars=pd.DataFrame())
    entry = _relative_value(monkeypatch, {"Soybean Oil": _soy_oil(), "Palm Oil (CME)": palm})["oil_vs_palm"]
    # The raw subtraction read +0.14% (1065.25 -> 1066.75); CME palm has no named-contract series.
    assert entry["palm_oil_weekly_chg"] is None
    assert entry["palm_oil_weekly_note"] == PALM_WITHHELD
    assert entry["soy_oil_weekly_chg"] == pytest.approx(0.75)


# ── the briefing's cross-oilseed driver (analysis.briefing.sections.market_drivers) ──
def test_the_rapeseed_driver_does_not_fire_on_a_withheld_czce_move(patched_db, monkeypatch):
    from analysis.briefing.sections import market_drivers

    _seed(patched_db, czce=True)
    for name in ("read_cot", "read_weather", "read_export_sales", "read_eia_data",
                 "read_brazil_estimates", "read_psd", "read_economic"):
        monkeypatch.setattr(market_drivers, name, lambda *a, **k: pd.DataFrame())
    monkeypatch.setattr(market_drivers, "read_stored_curves", lambda *a, **k: {})
    oil = _frame([(d, 50.0) for d, _ in CZCE_RAPESEED], weekly_pct_change=[-1.0] * 6)
    cny = {"CNY/USD": _frame([(d, 0.14) for d, _ in CZCE_RAPESEED])}
    # The raw subtraction read CZCE +2.455% against soy oil -1.0%: a 3.5-point "divergence" that fired.
    text = market_drivers.format({"Soybean Oil": oil}, {"Soybean Oil": oil}, cny)
    assert "rapeseed" not in text.lower()


# ── the briefing's price rows (analysis.briefing.sections.prices) ──
def test_a_briefing_row_on_the_provider_series_says_why_its_change_is_blank(patched_db):
    from analysis import loaders
    from analysis.briefing.sections import prices as prices_section

    loaders.clear_loader_cache()
    palm = _frame(PALM)
    text, _signals, _enriched = prices_section.format({"Palm Oil (CME)": palm})
    row = next(line for line in text.splitlines() if line.strip().startswith("Palm Oil (CME):"))
    # Before #738 it read "(-0.1%)": 1067.5 -> 1066.75 on a series whose rolls are unpublished.
    assert "%)" not in row
    assert "(% change withheld: provider rolls unpublished)" in row
