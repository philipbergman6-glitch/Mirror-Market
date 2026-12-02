"""Backfill Layer 18b from the JSE's dated MTM archive (#706).

The JSE keeps one ``AGR<MMDD>.xls`` per session back to 2009, listed on a
per-year page (config.JSE_MTM_ARCHIVE_LISTING_URL). Each listed file is read
through the Layer 18b parser (fetchers.jse_mtm) and saved through the same
store path the daily run uses, so a backfilled row and a daily row are the
same row.

Every file's own "DOMESTIC FUTURES PRICES <date>" header must name the day
its filename does — a file that does not is refused, never stored under
either date. A day the parser refuses (shape drift in an old vintage, a
missing file) is reported and skipped; the run exits 1 if any day failed,
so a partial backfill is never mistaken for a whole one. Sessions already
stored are skipped, so an interrupted run resumes.

History CSVs are written by CI, never by hand: run this through
.github/workflows/backfill-jse-mtm.yml to persist the rows. A local run only
fills a local DB:

    python scripts/backfill_jse_mtm.py [START [END]] [--db PATH] [--delay S]
"""

from __future__ import annotations

import argparse
import logging
import re
import sys
import time
from dataclasses import dataclass, field
from datetime import date
from pathlib import Path

import requests

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from config import JSE_MTM_ARCHIVE_LISTING_URL, REQUEST_TIMEOUT, setup_logging  # noqa: E402
from fetchers import jse_mtm  # noqa: E402
from pipeline import connection  # noqa: E402
from pipeline.results import ScraperShapeError  # noqa: E402

logger = logging.getLogger(__name__)

# The first year the archive lists.
ARCHIVE_FIRST_YEAR = 2009
_POLITE_DELAY_S = 0.5


@dataclass
class Report:
    stored: list[date] = field(default_factory=list)
    skipped: list[date] = field(default_factory=list)
    failed: dict[date, str] = field(default_factory=dict)


def archive_sessions(listing_html: str, year: int) -> list[date]:
    """Every session the year's listing page names, oldest first.

    The page also lists ``AMDFULL<MMDD>.xls`` (the full derivatives report)
    and repeats links; only ``AGR<MMDD>.xls`` is the MTM file. A listing
    with none at all is a block page or a moved archive, not an empty year.
    """
    pattern = re.compile(rf"agriculture\.stats/{year}/AGR(\d{{2}})(\d{{2}})\.xls", re.IGNORECASE)
    days = sorted({date(year, int(m), int(d)) for m, d in pattern.findall(listing_html)})
    if not days:
        raise SystemExit(f"JSE archive listing for {year} names no AGR<MMDD>.xls file — blocked or moved?")
    return days


def _listing(year: int) -> str:
    resp = requests.get(
        JSE_MTM_ARCHIVE_LISTING_URL.format(year=year),
        headers={"User-Agent": "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36"},
        timeout=REQUEST_TIMEOUT,
    )
    if resp.status_code != 200:
        raise SystemExit(f"JSE archive listing for {year}: HTTP {resp.status_code} at {resp.url}")
    return str(resp.text)


def _stored_sessions() -> set[date]:
    from pipeline.query import read_jse_mtm_curve

    curve = read_jse_mtm_curve()
    return set() if curve.empty else {ts.date() for ts in curve["Date"]}


def backfill(start: date, end: date, *, delay: float = _POLITE_DELAY_S) -> Report:
    """Store every archived session in [start, end] not already stored."""
    from pipeline.store import init_database, save_jse_mtm

    init_database()
    have = _stored_sessions()
    report = Report()
    for year in range(max(start.year, ARCHIVE_FIRST_YEAR), end.year + 1):
        sessions = [d for d in archive_sessions(_listing(year), year) if start <= d <= end]
        logger.info("JSE MTM archive %d: %d sessions in range", year, len(sessions))
        for session in sessions:
            if session in have:
                report.skipped.append(session)
                continue
            content = jse_mtm.download(jse_mtm.archive_file_url(session))
            try:
                if content is None:
                    raise ScraperShapeError("JSE MTM: archive download failed")
                parsed = jse_mtm.parse_mtm_workbook(content)
                if parsed.session != session:
                    raise ScraperShapeError(
                        f"JSE MTM: AGR{session:%m%d}.xls carries the header for {parsed.session}"
                    )
            except ScraperShapeError as exc:
                report.failed[session] = str(exc)
                logger.warning("%s skipped: %s", session, exc)
                continue
            for name, rows in parsed.rows.groupby("commodity"):
                save_jse_mtm(str(name), rows)
            report.stored.append(session)
            if delay:
                time.sleep(delay)
    return report


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("start", nargs="?", default=f"{ARCHIVE_FIRST_YEAR}-01-01", help="ISO date")
    parser.add_argument("end", nargs="?", default=None, help="ISO date; default today")
    parser.add_argument("--db", default=None, help="SQLite file to fill instead of config.DB_PATH")
    parser.add_argument("--delay", type=float, default=_POLITE_DELAY_S, help="seconds between files")
    args = parser.parse_args(argv)

    setup_logging()
    if args.db:
        # connection opens the file; store names it in its log and its exists check.
        from pipeline import store

        connection.DB_PATH = store.DB_PATH = args.db
    start = date.fromisoformat(args.start)
    end = date.fromisoformat(args.end) if args.end else date.today()
    if start > end:
        raise SystemExit(f"start {start} is after end {end}")

    report = backfill(start, end, delay=args.delay)
    logger.info(
        "JSE MTM backfill %s → %s: %d stored, %d already stored, %d failed",
        start, end, len(report.stored), len(report.skipped), len(report.failed),
    )
    for session, why in sorted(report.failed.items()):
        logger.error("FAILED %s: %s", session, why)
    return 1 if report.failed else 0


if __name__ == "__main__":
    sys.exit(main())
