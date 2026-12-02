"""
Layer 7 — BRL/USD from the BCB PTAX closing rate (#701).

For a pair in ``config.FX_BCB_PTAX_PAIRS`` the publisher of record is the
Banco Central do Brasil, not Yahoo: Yahoo's ``BRLUSD=X`` daily "close" sits
near the London-day open, measured 1.9 % off PTAX on 2026-11-27 and of the
wrong sign over 27→30 Nov. PTAX is the official daily reference rate the
Brazilian physical market contracts at.

Source: the Olinda OData service ``CotacaoDolarPeriodo`` — keyless, one
request for the whole window. It carries only the **closing** bulletin
(``Fechamento``; the opening and intermediate ones are served only by
``CotacaoMoedaPeriodo`` with a ``tipoBoletim``), so a day is either published
and final or absent: there is no unfinished bar to guard, and a run before
the ~13:00 BRT publication simply holds D−1. A holiday has no row, and none is
invented. The rate stored is ``cotacaoVenda`` (PTAX venda, the contract
convention), inverted to the pair's USD-per-BRL orientation; ``cotacaoCompra``
is read only to check the quote is the right way round.

The frame is shaped like ``fetchers.yfinance.download_bars`` output — one
print per day, so Open = High = Low = Close, Volume 0.

Traps (probed live 2026-12-01; ``LAYERS.md`` → Layer 7):

- A date sent as ``YYYY-MM-DD`` (or a reversed range) answers **HTTP 200
  with an empty list**, indistinguishable from a quiet day. Dates go out as
  ``'MM-DD-YYYY'``, and an empty answer over the whole window is an error.
- 2025-04-23 is published twice, 27 ms apart, with identical rates: one
  observation. Two *different* rates for one day raise.
- Publication time is no finality signal: 10:00–11:22 on half days
  (24/31 Dec), ~15:40 on Ash Wednesday, up to 17:51 during the 2022 BCB
  strike. The date of ``dataHoraCotacao`` (BRT, no zone) is the bulletin's day.
"""

from __future__ import annotations

import json
import logging
import math
from datetime import date, datetime
from zoneinfo import ZoneInfo

import pandas as pd
import requests

from config import BCB_PTAX_URL, DEFAULT_HISTORY_PERIOD, MAX_RETRIES, REQUEST_TIMEOUT
from fetchers._backoff import retry_sleep
from fetchers.ecb_fx import period_start

logger = logging.getLogger(__name__)

BRAZIL_TZ = ZoneInfo("America/Sao_Paulo")

#: The real replaced the cruzeiro real on 1994-07-01: an earlier PTAX is
#: another currency's rate and is never asked for.
REAL_FIRST_DAY = date(1994, 7, 1)

#: Yahoo's ``BRLUSD=X`` daily history begins here (yfinance ``period="max"``,
#: read 2026-12-01). The window never starts later, whatever ``period`` asks:
#: the seeded daily run asks ``1mo``, and a shorter window would leave the
#: older Yahoo-era rows of the pair in the database as one mixed series.
#: One request either way (~2–3 s, ~0.5 MB for the full window).
YAHOO_ERA_FIRST_DAY = date(2003, 12, 1)

_TIMESTAMP_FORMATS = ("%Y-%m-%d %H:%M:%S.%f", "%Y-%m-%d %H:%M:%S")


#: After this hour (BRT) a business day with no bulletin is read as a
#: holiday. The latest closing bulletin since 2011 landed 17:51 (2022 strike).
PTAX_LATEST_PUBLICATION_HOUR = 18


def ptax_absence(now_brazil: datetime) -> str:
    """Why a weekday has no bulletin yet: not published, or no publication.

    Neither is a failure: the pair keeps its last bulletin, and
    ``pricing.fx_alignment`` labels (or, past its cap, withholds) a leg that
    converts at it. No calendar is held, so the hour decides.
    """
    day = now_brazil.date()
    if now_brazil.hour < PTAX_LATEST_PUBLICATION_HOUR:
        return f"PTAX for {day} not yet published (the closing bulletin lands ~13:00 BRT)"
    return (
        f"no_publication: no PTAX bulletin for {day} by {PTAX_LATEST_PUBLICATION_HOUR}:00 BRT "
        "— a Brazilian holiday; nothing is carried forward"
    )


class PtaxShapeError(ValueError):
    """BCB answered, but not with closing PTAX bulletins this pair can be built from."""


def ptax_window_start(period: str, today: date) -> date:
    """The first day asked for: ``period``'s start, never after the Yahoo era, never before the real."""
    asked = period_start(period, today) or REAL_FIRST_DAY
    return max(REAL_FIRST_DAY, min(asked, YAHOO_ERA_FIRST_DAY))


def download_ptax(
    period: str = DEFAULT_HISTORY_PERIOD,
    max_retries: int = MAX_RETRIES,
    today: date | None = None,
) -> pd.DataFrame:
    """USD per BRL from the closing PTAX (venda), one row per published day.

    ``today`` is the Brazilian calendar day (default: now in São Paulo).
    Returns an empty frame after ``max_retries`` transport failures (the
    caller logs the miss). Raises ``PtaxShapeError`` on any answer a correct
    rate cannot be read from.
    """
    today = today or datetime.now(BRAZIL_TZ).date()
    start = ptax_window_start(period, today)
    params = {
        "@dataInicial": f"'{start:%m-%d-%Y}'",
        "@dataFinalCotacao": f"'{today:%m-%d-%Y}'",
        "$format": "json",
    }
    for attempt in range(1, max_retries + 1):
        try:
            response = requests.get(BCB_PTAX_URL, params=params, timeout=REQUEST_TIMEOUT)
            response.raise_for_status()
            return _frame(response.text, start, today)
        except requests.RequestException as exc:
            logger.warning("BCB PTAX attempt %d/%d failed: %s", attempt, max_retries, exc)
            if attempt < max_retries:
                retry_sleep(attempt)

    logger.error("BCB PTAX: all %d attempts failed — returning empty DataFrame", max_retries)
    return pd.DataFrame()


def _frame(text: str, start: date, today: date) -> pd.DataFrame:
    try:
        body = json.loads(text)
    except ValueError as exc:
        raise PtaxShapeError(f"BCB PTAX: response is not JSON ({text[:80]!r})") from exc
    rows = body.get("value") if isinstance(body, dict) else None
    if not isinstance(rows, list):
        raise PtaxShapeError("BCB PTAX: response carries no 'value' list")
    if not rows:
        raise PtaxShapeError(
            f"BCB PTAX: no bulletin between {start} and {today} — no holiday is that long; "
            "the API answers a malformed request with HTTP 200 and an empty list"
        )

    rates: dict[date, float] = {}
    for row in rows:
        day, venda = _bulletin(row, today)
        if day in rates and rates[day] != venda:
            raise PtaxShapeError(f"BCB PTAX: two different closing rates for {day} ({rates[day]}, {venda})")
        rates[day] = venda

    index = pd.DatetimeIndex(pd.to_datetime(sorted(rates)), name="Date")
    close = [1.0 / rates[d] for d in sorted(rates)]
    return pd.DataFrame(
        {"Open": close, "High": close, "Low": close, "Close": close, "Volume": 0},
        index=index,
    )


def _bulletin(row: object, today: date) -> tuple[date, float]:
    if not isinstance(row, dict):
        raise PtaxShapeError(f"BCB PTAX: bulletin is not an object: {row!r}")
    for field in ("cotacaoCompra", "cotacaoVenda", "dataHoraCotacao"):
        if field not in row:
            raise PtaxShapeError(f"BCB PTAX: bulletin lacks {field}: {row!r}")
    stamp = row["dataHoraCotacao"]
    day = _day(stamp)
    compra, venda = row["cotacaoCompra"], row["cotacaoVenda"]
    for name, value in (("compra", compra), ("venda", venda)):
        if isinstance(value, bool) or not isinstance(value, (int, float)) or not math.isfinite(value) or value <= 0:
            raise PtaxShapeError(f"BCB PTAX {day}: {name} {value!r} — rates must be finite and positive")
    if compra > venda:
        # The bid above the offer is an inverted or swapped quote, not a rate.
        raise PtaxShapeError(f"BCB PTAX {day}: compra {compra} above venda {venda}")
    if day.weekday() >= 5:
        raise PtaxShapeError(f"BCB PTAX: bulletin dated {day}, a weekend — PTAX is struck on business days only")
    if day > today:
        raise PtaxShapeError(f"BCB PTAX: bulletin dated {day}, after today {today} in Brazil")
    return day, float(venda)


def _day(stamp: object) -> date:
    if isinstance(stamp, str):
        for fmt in _TIMESTAMP_FORMATS:
            try:
                return datetime.strptime(stamp, fmt).date()
            except ValueError:
                continue
    raise PtaxShapeError(f"BCB PTAX: unreadable dataHoraCotacao {stamp!r} (expected 'YYYY-MM-DD HH:MM:SS.f')")
