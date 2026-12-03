"""Backfill Layer 11b with expired contracts Yahoo still serves (#746).

The daily run probes expired months only `EXPIRED_LOOKBACK_MONTHS` (6) back,
because most expired symbols answer 404 within weeks. Not all of them:
probed 2026-12-03 across every soy-complex month 2024-11 → 2026-11, ZSN25,
ZSX25, ZLN25 and ZMN25 still served their whole life while every other
expired month was gone. Layer 11b started 2026-08-23, so those contracts
were never asked for; while the store holds no named bar for the
continuous close, `app.contract_roll.leg_contract` withholds that
session's move. This asks once, wider.

Each expired month inside `--months-back` that `contract_bars` holds no
row for is fetched once, through the same Layer 11b fetcher, cleaner and
store path the daily run uses (settlement guard included), so a backfilled
row and a daily row are the same row. A month that answers nothing is
reported as not served — the expected outcome for most — never filled.

History CSVs are written by CI, never by hand: run this through
.github/workflows/backfill-contract-bars.yml to persist the rows. A local
run only fills a local DB:

    python scripts/backfill_contract_bars.py [--months-back N] [--commodity NAME ...]
"""

from __future__ import annotations

import argparse
import logging
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from config import FORWARD_CURVE_CONTRACTS, setup_logging  # noqa: E402
from fetchers.contract_history import fetch_contract_bars  # noqa: E402
from pipeline.clean import clean_contract_bars  # noqa: E402
from pipeline.query import captured_contract_tickers  # noqa: E402
from pipeline.store import save_contract_bars  # noqa: E402

logger = logging.getLogger(__name__)

DEFAULT_MONTHS_BACK = 24


def backfill(commodities: list[str], months_back: int) -> dict[str, list[str]]:
    """{commodity: tickers stored}. Raises on an unknown commodity."""
    unknown = sorted(set(commodities) - set(FORWARD_CURVE_CONTRACTS))
    if unknown:
        raise SystemExit(f"not a Layer 11b commodity: {unknown} (known: {sorted(FORWARD_CURVE_CONTRACTS)})")
    if months_back < 1:
        raise SystemExit(f"--months-back must be at least 1, got {months_back}")
    captured = captured_contract_tickers()
    stored: dict[str, list[str]] = {}
    for commodity in commodities:
        raw = fetch_contract_bars(commodity, already_captured=captured,
                                  expired_lookback_months=months_back, include_listed=False)
        if raw.empty:
            logger.info("%s: no expired month inside %d months is served — nothing to store",
                        commodity, months_back)
            stored[commodity] = []
            continue
        clean = clean_contract_bars(raw)
        save_contract_bars(commodity, clean)
        tickers = sorted(clean["ticker"].unique())
        logger.info("%s: stored %d bars of %s", commodity, len(clean), ", ".join(tickers))
        stored[commodity] = tickers
    return stored


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--months-back", type=int, default=DEFAULT_MONTHS_BACK)
    parser.add_argument("--commodity", action="append",
                        help="Layer 11b commodity (repeatable); default: all of them")
    args = parser.parse_args(argv)
    setup_logging()
    result = backfill(args.commodity or list(FORWARD_CURVE_CONTRACTS), args.months_back)
    total = sum(len(t) for t in result.values())
    print(f"backfill: {total} expired contract(s) stored: "
          + "; ".join(f"{c}: {', '.join(t) or 'none served'}" for c, t in result.items()))
    return 0


if __name__ == "__main__":
    sys.exit(main())
