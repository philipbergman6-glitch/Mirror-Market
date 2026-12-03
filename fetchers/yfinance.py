"""
Layer 1 — Commodity futures prices via yfinance.

yfinance pulls delayed data that originates from CME/ICE/CBOT,
so the prices are the real exchange prices, just not real-time.

Key concepts for learning:
    - yfinance returns a pandas DataFrame with columns:
      Open, High, Low, Close, Volume (OHLCV)
    - The index of the DataFrame is a DatetimeIndex (the trading dates)
    - try/except lets us handle errors gracefully instead of crashing
    - Retry logic handles transient network glitches automatically
"""

import logging
from datetime import datetime, timezone

import pandas as pd
import requests
import yfinance as yf

from config import (
    COMMODITY_TICKERS,
    CURRENCY_TICKERS,
    DEFAULT_HISTORY_PERIOD,
    FX_BCB_PTAX_LABEL,
    FX_BCB_PTAX_PAIRS,
    FX_ECB_CROSS_PAIRS,
    FX_REFERENCE_PAIRS,
    MAX_RETRIES,
    REQUEST_TIMEOUT,
)
from fetchers._backoff import retry_sleep
from fetchers._settlement import (
    FUTURES_RULES,
    FX_SESSION,
    SessionRule,
    drop_unsettled_session,
    exchange_rule_for,
    withhold_unfinal_volume,
)
from fetchers.bcb_ptax import BRAZIL_TZ, PtaxShapeError, download_ptax, ptax_absence
from fetchers.ecb_fx import EcbShapeError, download_ecb_cross

logger = logging.getLogger(__name__)


def download_bars(
    ticker: str, period: str = DEFAULT_HISTORY_PERIOD, max_retries: int = MAX_RETRIES
) -> pd.DataFrame:
    """
    Download historical OHLCV data for a single ticker, with no session policy.

    The provider frame as it arrives: retried, flattened and stripped of empty
    rows, but *including* the session in progress. Nothing in the pipeline
    calls this directly — ``fetch_one`` is the choke point that applies the
    settlement guard, and every layer goes through it.

    It is separated out for the trusted path (``trust/fx_ingestion.py``,
    ``trust/cbot_benchmarks.py``), which must see the unfinished bar in order
    to apply — and record — its own policy on it. An adapter handed a frame
    v1's guard has already trimmed can never fire its own rule, and would pass
    while proving nothing.

    Parameters
    ----------
    ticker : str
        Yahoo Finance ticker symbol, e.g. "ZS=F"
    period : str
        How far back to look — "1y", "2y", "5y", "max", etc.
    max_retries : int
        Retry budget. Defaults to config.MAX_RETRIES; Layer 11b's expired-
        contract probes pass 1, because "empty" there usually means Yahoo
        has delisted the symbol — an expected daily answer, not a glitch
        worth three backoff sleeps per symbol.

    Returns
    -------
    pd.DataFrame
        Columns: Open, High, Low, Close, Volume
        Index: Date
    """
    for attempt in range(1, max_retries + 1):
        try:
            data = yf.download(ticker, period=period, progress=False, timeout=REQUEST_TIMEOUT)

            if data.empty:
                # An empty frame is usually Yahoo throttling, not a real
                # "no such ticker" — burn a retry instead of giving up.
                logger.warning(
                    "No data returned for %s (attempt %d/%d)", ticker, attempt, max_retries
                )
                if attempt < max_retries:
                    retry_sleep(attempt)
                    continue
                return data

            # yfinance sometimes returns multi-level columns when downloading
            # a single ticker — flatten them if that happens
            if isinstance(data.columns, pd.MultiIndex):
                data.columns = data.columns.get_level_values(0)

            # Drop any completely empty rows (holidays / missing days)
            data = data.dropna(how="all")

            return data

        except (requests.RequestException, ValueError, KeyError, AttributeError) as exc:
            # yfinance can raise transport errors, KeyError on schema drift,
            # and AttributeError when the upstream API returns an unexpected
            # response shape. Caught explicitly so unrelated bugs surface.
            logger.warning(
                "Attempt %d/%d failed for %s: %s",
                attempt, max_retries, ticker, exc,
            )
            if attempt < max_retries:
                retry_sleep(attempt)

    logger.error("All %d attempts failed for %s — returning empty DataFrame", max_retries, ticker)
    return pd.DataFrame()


def fetch_one(
    ticker: str,
    period: str = DEFAULT_HISTORY_PERIOD,
    rule: SessionRule | None = None,
    max_retries: int = MAX_RETRIES,
) -> pd.DataFrame:
    """
    Download historical OHLCV data for a single ticker, guarded.

    The single choke point every v1 yfinance frame flows through (Layer 1
    prices, Layer 7 currencies, Layer 11 forward curve contracts). Yahoo
    returns a row for the session in progress; before the venue closes that
    row is an unfinished bar, and storing it publishes a partial print as the
    day's close — see ``fetchers/_settlement.py``.

    Parameters
    ----------
    ticker : str
        Yahoo Finance ticker symbol, e.g. "ZS=F"
    period : str
        How far back to look — "1y", "2y", "5y", "max", etc.
    rule : SessionRule, optional
        Which venue clock decides whether the newest bar has finished.
        Defaults to the ticker's own futures venue rule
        (``fetchers._settlement.exchange_rule_for``): 00:00 New York on D+1
        (B47 #622), or for ICE US softs 00:00 New York ending the next
        weekday (B48 #626). FX pairs must pass
        ``fetchers._settlement.FX_SESSION`` — spot FX has no settlement and
        judging it by the exchange clock stores an open bar as a close.

    Returns
    -------
    pd.DataFrame
        Columns: Open, High, Low, Close, Volume. A futures Volume that is
        not yet final is NaN (``withhold_unfinal_volume``, #681).
        Index: Date
    """
    rule = rule or exchange_rule_for(ticker)
    frame = drop_unsettled_session(
        download_bars(ticker, period=period, max_retries=max_retries),
        label=ticker,
        rule=rule,
    )
    # A futures bar's volume is final later than its close (#681): Yahoo
    # serves the prior session's volume on the newest bar. Withheld, not
    # dropped — the close is final.
    if rule in FUTURES_RULES:
        frame = withhold_unfinal_volume(frame, label=ticker)
    return frame


def fetch_all(period: str = DEFAULT_HISTORY_PERIOD) -> dict[str, pd.DataFrame]:
    """
    Download data for every commodity in config.COMMODITY_TICKERS.

    Returns
    -------
    dict
        {commodity_name: DataFrame} — one entry per commodity.
    """
    results = {}

    for name, ticker in COMMODITY_TICKERS.items():
        logger.info("Fetching %s (%s) ...", name, ticker)
        df = fetch_one(ticker, period=period)
        results[name] = df
        if not df.empty:
            logger.info(
                "  Got %d rows, date range: %s → %s",
                len(df), df.index.min().date(), df.index.max().date(),
            )

    return results


def fetch_currencies(period: str = DEFAULT_HISTORY_PERIOD) -> dict[str, pd.DataFrame]:
    """
    Download currency pairs from config.CURRENCY_TICKERS.

    Reuses the existing fetch_one() function — same retry logic and error
    handling as commodity prices.  Currency pairs like BRL/USD tell us how
    export-competitive each country is (a weaker Real makes Brazil's
    soybeans cheaper in dollar terms).

    Pairs in ``config.FX_ECB_CROSS_PAIRS`` (CNY, B25 #495) are read from the
    ECB reference rates instead, under the same FX guard. Pairs in
    ``config.FX_BCB_PTAX_PAIRS`` (BRL, #701) are the BCB closing PTAX, which
    is final when published and so takes no London-day guard.

    The one thing it does NOT share with commodity prices is the session
    rule. Spot FX has no settlement; Yahoo's bar is a London calendar day
    and closes at London midnight (B20 #482). Judged by the exchange cutoff
    instead, a barely-opened FX bar was stored as that day's close from
    14:30 Chicago onwards — verified live
    on 2026-08-19 (see fetchers/_settlement.py). Every ``home_per_mt`` leg
    on the site converts at that row's own date, so this is a landed-cost
    error on every physical origin, not just a wrong FX cell.

    Returns
    -------
    dict
        {pair_name: DataFrame} — e.g. {"BRL/USD": DataFrame}
    """
    results = {}

    for name, ticker in CURRENCY_TICKERS.items():
        if name in FX_ECB_CROSS_PAIRS:
            df = _fetch_ecb_cross(name, period)
            results[name] = df
            continue
        if name in FX_BCB_PTAX_PAIRS:
            results[name] = _fetch_bcb_ptax(name, period)
            continue
        logger.info("Fetching %s (%s) ...", name, ticker)
        df = fetch_one(ticker, period=period, rule=FX_SESSION)
        results[name] = df
        if not df.empty:
            logger.info(
                "  Got %d rows, date range: %s → %s",
                len(df), df.index.min().date(), df.index.max().date(),
            )

    return results


def _utc_now() -> datetime:
    return datetime.now(timezone.utc)


def _fetch_ecb_cross(name: str, period: str) -> pd.DataFrame:
    """One ``FX_ECB_CROSS_PAIRS`` pair: the ECB cross under the same FX guard.

    No Yahoo fallback (B25 #495): Yahoo's print for these pairs is a day
    behind its label. A miss is logged and left empty, so the layer reports
    the key missing and ``pricing.fx_alignment`` withholds past its gap cap.
    """
    currency = FX_ECB_CROSS_PAIRS[name]
    logger.info("Fetching %s (%s) ...", name, FX_REFERENCE_PAIRS[name])
    now = _utc_now()
    try:
        raw = download_ecb_cross(currency, period=period, today=now.date())
    except EcbShapeError as exc:
        logger.error("%s withheld: %s", name, exc)
        return pd.DataFrame()
    if raw.empty:
        logger.error("%s withheld: the ECB returned no reference rates (no Yahoo fallback)", name)
        return raw
    df = drop_unsettled_session(raw, label=f"{name} ECB", now=now, rule=FX_SESSION)
    logger.info(
        "  Got %d rows, date range: %s → %s",
        len(df), df.index.min().date(), df.index.max().date(),
    )
    return df


def _fetch_bcb_ptax(name: str, period: str) -> pd.DataFrame:
    """One ``FX_BCB_PTAX_PAIRS`` pair: the closing PTAX, as published.

    No ``FX_SESSION`` guard: ``CotacaoDolarPeriodo`` serves only the closing
    bulletin, final at publication (~13:00 BRT); before that the day is
    absent, not partial, and the frame ends at D-1. No Yahoo fallback (#701):
    a miss is logged and left empty, so the layer reports the key missing and
    ``pricing.fx_alignment`` withholds past its gap cap.
    """
    logger.info("Fetching %s (%s) ...", name, FX_BCB_PTAX_LABEL)
    now_brazil = _utc_now().astimezone(BRAZIL_TZ)
    today = now_brazil.date()
    try:
        df = download_ptax(period=period, today=today)
    except PtaxShapeError as exc:
        logger.error("%s withheld: %s", name, exc)
        return pd.DataFrame()
    if df.empty:
        logger.error("%s withheld: BCB returned no PTAX (no Yahoo fallback)", name)
        return df
    if df.index.max().date() < today and today.weekday() < 5:
        logger.info("  %s: %s", name, ptax_absence(now_brazil))
    logger.info(
        "  Got %d rows, date range: %s → %s",
        len(df), df.index.min().date(), df.index.max().date(),
    )
    return df


# ── Quick self-test ─────────────────────────────────────────────────
if __name__ == "__main__":
    from config import setup_logging
    setup_logging()

    data = fetch_all()
    logger.info("=== Summary ===")
    for name, df in data.items():
        if df.empty:
            logger.info("%s: NO DATA", name)
        else:
            latest = df.iloc[-1]
            logger.info("%s: last close = %.2f, rows = %d", name, latest['Close'], len(df))
