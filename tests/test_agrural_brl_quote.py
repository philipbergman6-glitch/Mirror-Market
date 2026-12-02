"""AgRural's raw BRL quote is published beside its USD basis (owner rule 2026-12-01).

Licensing never gates data. The Paranaguá port bid used to render in USD only,
with a comment that the raw BRL quote was "not redistributable". It is the
number a Brazilian buyer actually reads, so the card carries it as stored
(BRL/MT, `fetchers/agrural.py` converts the 60 kg saca once) with its own date,
which can sit later than the FX-aligned USD date.
"""

from __future__ import annotations

import pandas as pd
import pytest

import analysis.soy_analytics as soy_analytics
from app.sections import _brazil_groups

AGRURAL = "Soybean (AgRural Paranaguá FOB)"
DATES = ["2026-07-30", "2026-07-31"]


def _indexed(dates: list[str], closes: list[float]) -> pd.DataFrame:
    idx = pd.to_datetime(dates)
    idx.name = "Date"
    return pd.DataFrame({"Close": closes}, index=idx)


@pytest.fixture
def brazil(monkeypatch: pytest.MonkeyPatch) -> dict:
    spot = pd.DataFrame({
        "Date": [*DATES, "2026-08-03"],
        "commodity": [AGRURAL] * 3,
        "price_brl": [2200.0, 2250.0, 2316.67],
        "unit": ["BRL/MT"] * 3,
    })
    monkeypatch.setattr(soy_analytics, "load_prices", lambda: {"Soybeans": _indexed(DATES, [1000.0, 1010.0])})
    monkeypatch.setattr(soy_analytics, "load_currencies", lambda: {"BRL/USD": _indexed(DATES, [0.20, 0.20])})
    monkeypatch.setattr(soy_analytics, "read_psd", lambda: pd.DataFrame())
    monkeypatch.setattr(soy_analytics, "read_weather", lambda: pd.DataFrame())
    monkeypatch.setattr(soy_analytics, "read_brazil_spot", lambda *args: spot)
    monkeypatch.setattr(soy_analytics, "read_jse_mtm", lambda: pd.DataFrame())
    monkeypatch.setattr(soy_analytics, "read_india_domestic", lambda *args: pd.DataFrame())
    return soy_analytics.emerging_markets_analysis()["countries"]["Brazil"]


def test_the_raw_brl_quote_is_the_latest_stored_print(brazil):
    dom = brazil["brazil_domestic"]
    assert dom["agrural_soy_brl"] == 2316.67
    assert dom["agrural_soy_date"] == "2026-08-03"
    # The USD leg stays on the FX-aligned session.
    assert dom["agrural_basis_date"] == "2026-07-31"


def test_the_agrural_card_shows_brl_beside_usd(brazil):
    group = next(g for g in _brazil_groups(brazil) if g and g["title"].startswith("AgRural"))
    cards = {card["label"]: card for card in group["cards"]}
    brl = cards["AgRural soybean"]
    assert brl["value"] == 2316.67
    assert brl["prefix"] == "R$"
    assert brl["caption"] == "BRL/MT · 2026-08-03"
    assert "AgRural (USD)" in cards
