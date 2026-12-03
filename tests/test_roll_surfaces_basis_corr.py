"""Basis trend, correlations and range notes never compare across an unnamed roll (#738, invariant 8).

Values: the 2 Dec edition DB as stored.
"""

from __future__ import annotations

import sqlite3
from pathlib import Path

import pandas as pd

# CBOT soybeans' provider front, CEPEA Paraná and BRL/USD, 12-19 Nov 2026. The 12 Nov front close
# (1227.0) is no stored contract's: ZSF27 closed 1219.0 and ZSX26, then expiring, has no bar. From
# 16 Nov the front is ZSF27's own close.
ZS_FRONT = {"2026-11-12": 1227.0, "2026-11-13": 1243.0, "2026-11-16": 1229.0, "2026-11-17": 1225.5,
            "2026-11-18": 1216.75, "2026-11-19": 1207.5}
ZSF27 = {"2026-11-12": 1219.0, "2026-11-13": 1231.5, "2026-11-16": 1229.0, "2026-11-17": 1225.5,
         "2026-11-18": 1216.75, "2026-11-19": 1207.5}
CEPEA = {"2026-11-12": 2567.67, "2026-11-13": 2624.17, "2026-11-16": 2654.17, "2026-11-17": 2663.0,
         "2026-11-18": 2670.33, "2026-11-19": 2677.5}
BRL = {"2026-11-12": 0.178116595123168, "2026-11-13": 0.176934781839414, "2026-11-16": 0.174447003000488,
       "2026-11-17": 0.172857858982559, "2026-11-18": 0.172111114935803, "2026-11-19": 0.169811000356603}


def _frame(points: dict) -> pd.DataFrame:
    idx = pd.DatetimeIndex(pd.to_datetime(list(points)), name="Date")
    return pd.DataFrame({"Close": list(points.values())}, index=idx)


def _seed_brazil(db: Path) -> None:
    conn = sqlite3.connect(db)
    conn.executemany("INSERT INTO brazil_spot_prices (Date, commodity, price_brl, unit) "
                     "VALUES (?, 'Soybean (CEPEA)', ?, 'BRL/MT')", list(CEPEA.items()))
    conn.executemany("INSERT INTO prices (commodity, Date, Close) VALUES ('Soybeans', ?, ?)", list(ZS_FRONT.items()))
    conn.executemany("INSERT INTO contract_bars (commodity, ticker, contract_month, Date, Close, fetched_date) "
                     "VALUES ('Soybeans', 'ZSF27.CBT', '2027-01', ?, ?, '2026-11-20')", list(ZSF27.items()))
    conn.commit()
    conn.close()


def test_the_brazil_basis_trend_is_withheld_against_an_unnamed_cbot_print(patched_db):
    from analysis.briefing.sections import basis

    _seed_brazil(patched_db)
    text = basis.format({"Soybeans": _frame(ZS_FRONT)}, {"BRL/USD": _frame(BRL)})
    # Before #738: "(Brazilian discount, narrowing)" — 19 Nov ZSF27 against a 12 Nov close no contract made.
    assert "widening" not in text and "narrowing" not in text
    assert ("trend withheld: contract not identified (no listed contract closed at the same price), "
            "so a roll cannot be ruled out") in text


def test_across_a_named_roll_the_prior_basis_is_restruck_on_the_new_contract(patched_db):
    """Constructed from the case above: had ZSX26's 12 Nov bar (1227.0) been stored, the move is
    named — ZSX26 -> ZSF27 — and the prior basis is struck on ZSF27's own 12 Nov close (1219.0):
    CEPEA 457.35 - 447.91 = +9.44 USD/MT against 19 Nov's +10.99, so widening, on Jan 2027 both days."""
    from analysis.briefing.sections import basis

    _seed_brazil(patched_db)
    conn = sqlite3.connect(patched_db)
    conn.execute("INSERT INTO contract_bars (commodity, ticker, contract_month, Date, Close, fetched_date) "
                 "VALUES ('Soybeans', 'ZSX26.CBT', '2026-11', '2026-11-12', 1227.0, '2026-11-20')")
    conn.commit()
    conn.close()
    text = basis.format({"Soybeans": _frame(ZS_FRONT)}, {"BRL/USD": _frame(BRL)})
    assert "(Brazilian premium, widening, CBOT rolled from Nov 2026 to Jan 2027)" in text


# ── correlations (analysis.correlations): returns on the technicals seam's series ──
def _zl(bars: bool) -> pd.DataFrame:
    import csv

    from analysis.loaders import enrich_with_technicals

    fixtures = Path(__file__).parent / "fixtures"
    with open(fixtures / "cbot_soybean_oil_continuous_2026-11-04.csv") as fh:
        rows = list(csv.DictReader(fh))
    raw = pd.DataFrame({"Close": [float(r["Close"]) for r in rows]},
                       index=pd.DatetimeIndex(pd.to_datetime([r["Date"] for r in rows]), name="Date"))
    named = pd.DataFrame()
    if bars:
        with open(fixtures / "cbot_soybean_oil_contract_bars_2026-11-04.csv") as fh:
            named = pd.DataFrame(list(csv.DictReader(fh)))
        named["Close"] = named["Close"].astype(float)
    return enrich_with_technicals("Soybean Oil", raw, bars=named)


def test_a_correlation_on_the_provider_fallback_is_withheld():
    from analysis.correlations import commodity_correlation_matrix

    named, provider = _zl(bars=True), _zl(bars=False)
    matrix = commodity_correlation_matrix({"named": named, "provider": provider})
    # Before #738 the provider series' own pct_change went in, roll days and all (r = 0.996 against the named series).
    assert pd.isna(matrix.loc["named", "provider"])

