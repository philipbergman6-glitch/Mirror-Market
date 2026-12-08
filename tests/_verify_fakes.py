"""A DCE source for the verifier's synthetic edition (``fixtures/verify/dalian_edition.html``).

That page's block-01 legs are SYNTHETIC (3,800 / 8,600 / 3,000 CNY/MT, as of
2026-11-24), so the DCE answers that grade them are synthetic too: each leg's
value is one contract's close. Tests that census the synthetic edition serve
these in place of dce.com.cn, the way they serve a saved ECB document.
Real DCE answers, for the real edition fixture, are in ``fixtures/verify/dce/``.
"""

from __future__ import annotations

from datetime import date

from verify import dce

LAST_TRADE_DATE = date(2026, 11, 24)
_CLOSES = {"b": ("b2701", 3800.0), "y": ("y2701", 8600.0), "m": ("m2701", 3000.0)}


class SyntheticDce:
    def max_trade_date(self) -> date:
        return LAST_TRADE_DATE

    def day_quotes(self, variety: str, trade_date: date) -> dce.DayQuotes:
        if trade_date != LAST_TRADE_DATE or variety not in _CLOSES:
            raise dce.SourceUnavailable(f"no synthetic DCE answer for {variety} {trade_date}")
        contract, close = _CLOSES[variety]
        return dce.DayQuotes(variety, trade_date, (dce.Quote(contract, close, close + 4, 100_000, 50_000),))

    def url_for(self, variety: str, trade_date: date) -> str:
        return f"synthetic: {variety} {trade_date}"
