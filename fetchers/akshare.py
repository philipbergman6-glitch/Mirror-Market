"""
Layer 9 — DCE (Dalian Commodity Exchange) futures via AKShare.

AKShare is an open-source financial data library focused on Chinese
markets.  We use it to pull daily OHLCV + settlement + open interest
for soybean, soybean meal, soybean oil, and palm oil contracts traded
on the Dalian Commodity Exchange (DCE).

Key concepts for learning:
    - AKShare wraps Sina Finance's free futures API
    - ak.futures_zh_daily_sina(symbol="A0") returns a DataFrame with
      columns: date, open, high, low, close, volume, hold, settle
    - "hold" = open interest, "settle" = settlement price
    - Prices are in CNY (Chinese Yuan), NOT USD
    - No API key needed
"""

import logging
import threading
import time
from collections.abc import Callable
from datetime import date

import akshare as ak
import pandas as pd
import requests

from config import (
    AKSHARE_CALL_TIMEOUT,
    DCE_CONTRACTS,
    DCE_CRUSH_MONTHS,
    DCE_CRUSH_MONTHS_AHEAD,
    DCE_FETCH_BUDGET_S,
    DCE_NAMED_BACKFILL_BUDGET_S,
    DCE_NAMED_MONTH_KEYS,
    DCE_NAMED_MONTH_ROOTS,
    DCE_NAMED_MONTHS_AHEAD,
    DCE_NAMED_MONTHS_BACK,
    MAX_RETRIES,
)
from fetchers._backoff import retry_sleep

logger = logging.getLogger(__name__)


class _CallTimedOut(TimeoutError):
    """An AKShare call gave no answer within its deadline."""


def _call_with_deadline(fn: Callable[[], pd.DataFrame], seconds: float) -> pd.DataFrame:
    """Run ``fn`` on a daemon thread; raise ``_CallTimedOut`` past ``seconds``.

    AKShare offers no timeout parameter, so the deadline is enforced from
    outside. A timed-out thread is abandoned, not killed: it is a daemon, so
    it can never hold the process open, and its late answer is discarded.
    """
    values: list[pd.DataFrame] = []
    errors: list[BaseException] = []

    def run() -> None:
        try:
            values.append(fn())
        except BaseException as exc:  # re-raised on the caller's thread below
            errors.append(exc)

    worker = threading.Thread(target=run, name="akshare-call", daemon=True)
    worker.start()
    worker.join(seconds)
    if worker.is_alive():
        raise _CallTimedOut(f"no answer within {seconds:g}s")
    if errors:
        raise errors[0]
    return values[0]


def fetch_one(symbol: str, *, deadline: float | None = None) -> pd.DataFrame:
    """
    Download daily futures data for a single DCE contract.

    Parameters
    ----------
    symbol : str
        AKShare symbol, e.g. "B0" for Soybean No.2 continuous (the
        imported/GMO bean Chinese crushers actually crush).
    deadline : float, optional
        A ``time.monotonic()`` instant past which no attempt starts and no
        attempt runs: the enclosing fetch's budget (#689).

    Returns
    -------
    pd.DataFrame
        Columns: date, open, high, low, close, volume, hold, settle
    """
    for attempt in range(1, MAX_RETRIES + 1):
        allowed: float = AKSHARE_CALL_TIMEOUT
        if deadline is not None:
            allowed = min(allowed, deadline - time.monotonic())
            if allowed <= 0:
                logger.error(
                    "DCE %s not attempted — the fetch's %ss budget is spent "
                    "(attempt %d/%d); returning empty DataFrame",
                    symbol, DCE_FETCH_BUDGET_S, attempt, MAX_RETRIES,
                )
                return pd.DataFrame()
        try:
            data = _call_with_deadline(
                lambda: ak.futures_zh_daily_sina(symbol=symbol), allowed
            )

            if data is None or data.empty:
                logger.warning("No data returned for DCE symbol %s", symbol)
                return pd.DataFrame()

            return data

        except (
            _CallTimedOut, requests.RequestException, ValueError, KeyError, AttributeError,
        ) as exc:
            # AKShare wraps the upstream Sina API; observed failure modes are
            # transport errors, schema drift (KeyError), intermittent
            # AttributeError when the response payload is malformed, and a
            # request that never answers (#689).
            logger.warning(
                "Attempt %d/%d failed for DCE %s: %s",
                attempt, MAX_RETRIES, symbol, exc,
            )
            if attempt < MAX_RETRIES:
                retry_sleep(attempt)

    logger.error(
        "All %d attempts failed for DCE %s — returning empty DataFrame",
        MAX_RETRIES, symbol,
    )
    return pd.DataFrame()


def fetch_dce_futures() -> dict[str, pd.DataFrame]:
    """
    Download daily data for every contract in config.DCE_CONTRACTS.

    Returns
    -------
    dict
        {contract_name: DataFrame} — e.g. {"DCE Soybean No.2": DataFrame}
    """
    results = {}
    deadline = time.monotonic() + DCE_FETCH_BUDGET_S

    for name, symbol in DCE_CONTRACTS.items():
        logger.info("Fetching %s (DCE %s) ...", name, symbol)
        df = fetch_one(symbol, deadline=deadline)
        results[name] = df
        if not df.empty:
            logger.info(
                "  Got %d rows, date range: %s → %s",
                len(df), df["date"].min(), df["date"].max(),
            )

    return results


def crush_delivery_months(today: date, count: int = DCE_CRUSH_MONTHS_AHEAD) -> list[str]:
    """The next ``count`` crush months (YYYY-MM) whose delivery has not begun.

    Strictly after today's month: the crush never strikes a month in delivery
    (analysis.futures.crush.strike_month_crush). Layer 9's named-month roster
    (``named_month_roster``) always covers this window (#746).
    """
    out: list[str] = []
    year, month = today.year, today.month
    while len(out) < count:
        month += 1
        if month > 12:
            year, month = year + 1, 1
        if month in DCE_CRUSH_MONTHS:
            out.append(f"{year:04d}-{month:02d}")
    return out


def _month_offset(today: date, offset: int) -> tuple[int, int]:
    """(year, month) ``offset`` calendar months from today's month."""
    index = today.year * 12 + today.month - 1 + offset
    return index // 12, index % 12 + 1


def named_month_roster(today: date, stored: frozenset[str] = frozenset()
                       ) -> dict[str, list[tuple[str, str, bool]]]:
    """``{product: [(sina_symbol, "YYYY-MM", is_backfill), ...]}`` for Layer 9's named months (#746).

    Forward: every listed month from the current delivery month through
    ``DCE_NAMED_MONTHS_AHEAD`` months ahead, fetched every run, because a listed
    contract's history grows daily and the continuous leg can sit on any of
    them. Back: listed months up to ``DCE_NAMED_MONTHS_BACK`` months back that
    the store holds no bar for (``stored`` = contract codes already in
    ``dce_contract_bars``); an expired month's history no longer changes.
    """
    roster: dict[str, list[tuple[str, str, bool]]] = {}
    for name, (root, listed) in DCE_NAMED_MONTH_ROOTS.items():
        rows: list[tuple[str, str, bool]] = []
        for offset in range(-DCE_NAMED_MONTHS_BACK, DCE_NAMED_MONTHS_AHEAD + 1):
            year, month = _month_offset(today, offset)
            if month not in listed:
                continue
            symbol = f"{root}{year % 100:02d}{month:02d}"
            backfill = offset < 0
            if backfill and symbol in stored:
                continue
            rows.append((symbol, f"{year:04d}-{month:02d}", backfill))
        roster[name] = rows
    return roster


def fetch_dce_named_months(today: date | None = None,
                           stored: frozenset[str] = frozenset()) -> dict[str, pd.DataFrame]:
    """Named delivery months behind each continuous Sina leg (B29 #503, #746).

    One frame per product, keyed by ``config.DCE_NAMED_MONTH_KEYS``, every
    row carrying its ``contract`` ("B2611") and ``delivery_month``
    ("2026-11"). These feed the crush (B/Y/M) and name the contract a
    continuous close printed on (``app.contract_roll.leg_contract``). A
    contract Sina does not answer is logged and left out — the crush then
    falls to a month that is present, or is withheld naming the gap; a move
    on that day is withheld; nothing is filled from the continuous series.

    The forward roster runs first under ``DCE_FETCH_BUDGET_S``; back-probes
    after it under their own ``DCE_NAMED_BACKFILL_BUDGET_S``. A back month the
    budget did not reach is named in a WARNING and probed by the next run.
    """
    today = today or date.today()
    roster = named_month_roster(today, stored)
    names = {name: key for key, name in DCE_NAMED_MONTH_KEYS.items()}
    frames: dict[str, list[pd.DataFrame]] = {name: [] for name in roster}

    def run(backfill: bool, budget_s: float) -> None:
        deadline = time.monotonic() + budget_s
        pending = [(name, symbol, month) for name, rows in roster.items()
                   for symbol, month, is_back in rows if is_back == backfill]
        for i, (name, symbol, month) in enumerate(pending):
            if backfill and time.monotonic() >= deadline:
                logger.warning(
                    "DCE named-month backfill budget (%ss) spent — %d month(s) not yet captured, "
                    "probed again next run: %s", budget_s, len(pending) - i,
                    ", ".join(s for _, s, _ in pending[i:]),
                )
                return
            logger.info("Fetching %s (DCE %s)%s ...", name, symbol, " [backfill]" if backfill else "")
            df = fetch_one(symbol, deadline=deadline)
            if df.empty:
                logger.warning("DCE %s returned no bars — %s %s is absent", symbol, name, month)
                continue
            frames[name].append(df.assign(contract=symbol, delivery_month=month))

    run(False, DCE_FETCH_BUDGET_S)
    run(True, DCE_NAMED_BACKFILL_BUDGET_S)
    return {names[name]: pd.concat(parts, ignore_index=True) if parts else pd.DataFrame()
            for name, parts in frames.items()}


# ── Quick self-test ─────────────────────────────────────────────────
if __name__ == "__main__":
    from config import setup_logging
    setup_logging()

    data = fetch_dce_futures()
    logger.info("=== DCE Summary ===")
    for name, df in data.items():
        if df.empty:
            logger.info("%s: NO DATA", name)
        else:
            latest = df.iloc[-1]
            logger.info(
                "%s: last close = %.2f, rows = %d",
                name, float(latest["close"]), len(df),
            )
