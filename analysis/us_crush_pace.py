"""US crush pace (#708): NASS Fats & Oils beside NOPA, never mixed.

Two different measures of the same industry, kept apart on purpose:

* **NASS** (Layer 39, ``nass_fats_oils``) — every US crusher, fetched, about
  the 1st of the month after next. Stored as printed: short tons of beans,
  thousand pounds of oil. Bushels and oil yield are *derived* here through
  ``pipeline/units.py`` and carry that word on every surface.
* **NOPA** — its members only, about the 15th of the following month, and not
  public (research/2026-12-02-issue-708-nopa-crush-source.md). Typed in by the
  desk in ``data/reference/nopa/releases.csv``: bushels and pounds, one row
  per release, each with the URL it was read from.

Nothing here carries a number forward. A NOPA release that the calendar says
is out and the file does not hold is named as missing; a NASS "(D)" cell is
named as withheld, and a derived figure that would need it is withheld too.
"""

from __future__ import annotations

import csv
import logging
import re
import sqlite3
from dataclasses import dataclass
from datetime import date, datetime
from pathlib import Path
from typing import Any

import config
from analysis.futures.release_schedule import PUBLISHED_DATES
from pipeline.units import (
    short_tons_to_soybean_bushels,
    thousand_pounds_to_pounds,
    unit_key_label,
)

log = logging.getLogger(__name__)

#: NASS items in display order → (label shown, stored unit key), from the one map in config.
NASS_ITEMS: dict[str, tuple[str, str]] = {
    key: (shown, unit) for key, (_nass, _nass_unit, shown, unit) in config.NASS_FATS_OILS_ITEMS.items()
}

NASS_NOTE = (
    "USDA NASS Fats & Oils counts every US crusher; NOPA counts its members only. "
    "Different measures — never compare one month of each as a change. NASS oil "
    "stocks include refiners and offsite storage. Bushels and oil yield are derived "
    "here at 60 lb/bu; NASS publishes neither."
)


NASS_RELEASE_NOTE = (
    "Each NASS release repeats the prior month and the same month a year earlier, "
    "and may revise them. \"Released\" marks the newest release's own month; any "
    "other month shows the newest release that carried it (\"as of\") — its "
    "first-release date is not stored."
)


def nass_months(conn: sqlite3.Connection, *, as_of: date, limit: int = 3) -> tuple[dict[str, Any], ...]:
    """The newest ``limit`` NASS months released on or before ``as_of``, newest first."""
    try:
        rows = conn.execute(
            "SELECT month_end, item, value, withheld, unit, release_date FROM nass_fats_oils "
            "WHERE release_date <= ? ORDER BY month_end DESC",
            (as_of.isoformat(),),
        ).fetchall()
    except sqlite3.OperationalError as exc:
        # A database from before Layer 39 (pipeline/query.py's missing_ok
        # stance): nothing stored is what it holds, and the page says so.
        if "no such table" not in str(exc):
            raise
        log.warning("nass_fats_oils table missing — Layer 39 has never run against this database")
        return ()
    # Each release repeats the prior month and the year-ago month, and a re-read
    # overwrites their release_date (pipeline/schema.py): a row's date is the
    # newest release that carried it. Only the store's newest month, carrying
    # the store's newest release, is provably that release's own (first) month.
    # Read over the whole table, so an as_of cut cannot make an older repeat look first.
    newest_month, newest_release = conn.execute(
        "SELECT MAX(month_end), MAX(release_date) FROM nass_fats_oils"
    ).fetchone()
    by_month: dict[str, dict[str, tuple]] = {}
    for month_end, item, value, withheld, unit, release_date in rows:
        by_month.setdefault(month_end, {})[item] = (value, withheld, unit, release_date)

    out = []
    for month_end in sorted(by_month, reverse=True)[:limit]:
        stored = by_month[month_end]
        cells: dict[str, dict[str, Any]] = {}
        for item, (_label, unit) in NASS_ITEMS.items():
            if item not in stored:
                cells[item] = {"value": None, "unit_label": unit_key_label(unit), "state": "absent"}
                continue
            value, withheld, stored_unit, _release = stored[item]
            if stored_unit != unit:
                raise ValueError(f"nass_fats_oils {month_end} {item}: unit {stored_unit!r}, expected {unit!r}")
            cells[item] = {
                "value": None if withheld else float(value),
                "unit_label": unit_key_label(unit),
                "state": "withheld" if withheld else "published",
            }
        month = datetime.strptime(month_end, "%Y-%m-%d").date()
        releases = {v[3] for v in stored.values()}
        out.append({
            "month": f"{month:%Y-%m}",
            "month_label": f"{month:%B %Y}",
            # The newest release any of this month's figures came from.
            "release_date": max(releases),
            # True only when that release is provably the month's first; else the
            # date is "as of" a release that repeated (and may have revised) it.
            "release_is_first": month_end == newest_month and releases == {newest_release},
            "cells": cells,
            "derived": _derived(cells),
        })
    return tuple(out)


def _derived(cells: dict[str, dict[str, Any]]) -> dict[str, Any]:
    crush = cells["soybeans_crushed"]
    oil = cells["crude_oil_produced"]
    bushels = None if crush["value"] is None else short_tons_to_soybean_bushels(crush["value"])
    yield_lb = None
    reason = None
    if bushels is not None and bushels > 0 and oil["value"] is not None:
        yield_lb = thousand_pounds_to_pounds(oil["value"]) / bushels
    else:
        gaps = [
            f"{NASS_ITEMS[k][0].lower()} {cells[k]['state']}"
            for k in ("soybeans_crushed", "crude_oil_produced") if cells[k]["value"] is None
        ]
        if bushels == 0:
            gaps.insert(0, "soybeans crushed zero")
        reason = "oil yield not derived: " + "; ".join(gaps)
    return {
        "crush_bushels": bushels,
        "crush_bushels_unit": unit_key_label("bushels"),
        "oil_yield_lb_per_bu": yield_lb,
        "oil_yield_unit": unit_key_label("lb_per_bushel"),
        "withheld_reason": reason,
    }


# ---------------------------------------------------------------- NOPA


NOPA_COLUMNS = ("report_month", "release_date", "crush_bu", "oil_stocks_lb", "source_url")
_MONTH_RE = re.compile(r"^\d{4}-\d{2}$")
_DATE_RE = re.compile(r"^\d{4}-\d{2}-\d{2}$")
_INT_RE = re.compile(r"^[1-9]\d*$")


@dataclass(frozen=True)
class NopaRelease:
    """One NOPA monthly release as the desk entered it."""

    report_month: date   # first day of the month the report covers
    release_date: date
    crush_bu: int        # soybeans crushed by NOPA members, bushels
    oil_stocks_lb: int   # soybean oil stocks at NOPA members, end of month, pounds
    source_url: str


def _month_after(month: date) -> date:
    return date(month.year + month.month // 12, month.month % 12 + 1, 1)


def _scheduled_release(report_month: date) -> date | None:
    """NOPA's own date for this report: its scheduled release in the following month.

    None when NOPA's calendar for that month is not in release_schedule.py —
    then the date can only be bounded, not checked.
    """
    after = _month_after(report_month)
    same = [d for d in PUBLISHED_DATES["nopa"] if (d.year, d.month) == (after.year, after.month)]
    return same[0] if len(same) == 1 else None


def load_nopa_releases(path: str | Path | None = None) -> tuple[NopaRelease, ...]:
    """Every row of the hand-entered NOPA file, validated, oldest first.

    Raises ValueError on anything ambiguous: a wrong header, a blank or
    non-integer figure, a malformed month or date, a duplicate month, or a
    release date off NOPA's published calendar.
    """
    path = Path(path or config.NOPA_RELEASES_PATH)
    with path.open(newline="", encoding="utf-8") as handle:
        reader = csv.reader(handle)
        header = tuple(next(reader, ()))
        if header != NOPA_COLUMNS:
            raise ValueError(f"{path}: header {header} is not {NOPA_COLUMNS}")
        releases: list[NopaRelease] = []
        seen: set[date] = set()
        for line_no, row in enumerate(reader, start=2):
            if not any(cell.strip() for cell in row):
                continue
            if len(row) != len(NOPA_COLUMNS):
                raise ValueError(f"{path}:{line_no}: {len(row)} cells, expected {len(NOPA_COLUMNS)}")
            cells = dict(zip(NOPA_COLUMNS, (c.strip() for c in row), strict=True))
            where = f"{path}:{line_no}"
            if not _MONTH_RE.match(cells["report_month"]):
                raise ValueError(f"{where}: report_month {cells['report_month']!r} is not YYYY-MM")
            if not _DATE_RE.match(cells["release_date"]):
                raise ValueError(f"{where}: release_date {cells['release_date']!r} is not YYYY-MM-DD")
            for field in ("crush_bu", "oil_stocks_lb"):
                if not _INT_RE.match(cells[field]):
                    raise ValueError(f"{where}: {field} {cells[field]!r} is not a positive whole number")
            if not cells["source_url"].startswith("https://"):
                raise ValueError(f"{where}: source_url {cells['source_url']!r} is not an https URL")
            report_month = date.fromisoformat(cells["report_month"] + "-01")
            release_date = date.fromisoformat(cells["release_date"])
            if report_month in seen:
                raise ValueError(f"{where}: report_month {cells['report_month']} entered twice")
            seen.add(report_month)
            scheduled = _scheduled_release(report_month)
            if scheduled is not None and release_date != scheduled:
                raise ValueError(
                    f"{where}: release_date {release_date} is off NOPA's published schedule "
                    f"({scheduled} for {cells['report_month']})"
                )
            if release_date < _month_after(report_month):
                raise ValueError(f"{where}: release_date {release_date} is off schedule — before the month ended")
            releases.append(NopaRelease(
                report_month=report_month, release_date=release_date,
                crush_bu=int(cells["crush_bu"]), oil_stocks_lb=int(cells["oil_stocks_lb"]),
                source_url=cells["source_url"],
            ))
    return tuple(sorted(releases, key=lambda r: r.report_month))


def nopa_view(releases: tuple[NopaRelease, ...], *, as_of: date, limit: int = 3) -> dict[str, Any]:
    """Entered NOPA rows released by ``as_of`` (newest first), and every release not entered.

    The window is NOPA's last ``limit`` scheduled releases on or before
    ``as_of``; each one the file does not hold is named, newest first.
    """
    shown = [r for r in releases if r.release_date <= as_of]
    shown.sort(key=lambda r: r.report_month, reverse=True)
    rows = [{
        "report_month": f"{r.report_month:%Y-%m}",
        "month_label": f"{r.report_month:%B %Y}",
        "release_date": r.release_date.isoformat(),
        "crush_bu": r.crush_bu,
        "crush_unit": unit_key_label("bushels"),
        "oil_stocks_lb": r.oil_stocks_lb,
        "oil_stocks_unit": unit_key_label("lb"),
        "source_url": r.source_url,
    } for r in shown[:limit]]

    entered = {r.release_date for r in releases}
    window = sorted((d for d in PUBLISHED_DATES["nopa"] if d <= as_of), reverse=True)[:limit]
    missing = [d.isoformat() for d in window if d not in entered]
    return {
        "rows": rows,
        "missing_releases": missing,
        "missing_reason": (
            f"NOPA's {'releases' if len(missing) > 1 else 'release'} of {', '.join(missing)} "
            f"{'are' if len(missing) > 1 else 'is'} not entered in {config.NOPA_RELEASES_FILE}; "
            "nothing is shown in their place."
            if missing else None
        ),
    }


def nopa_stored_value_text(view: dict[str, Any]) -> str | None:
    """One line naming the newest entered NOPA crush, for the release calendar."""
    if not view["rows"]:
        return None
    newest = view["rows"][0]
    return f"{newest['month_label']}: {newest['crush_bu']:,} {newest['crush_unit']} crushed (entered)"


def stored_value_text(months: tuple[dict[str, Any], ...]) -> str | None:
    """One line naming the newest stored NASS crush, for the release calendar."""
    if not months:
        return None
    newest = months[0]
    crush = newest["cells"]["soybeans_crushed"]
    if crush["value"] is None:
        return f"{newest['month_label']}: soybeans crushed {crush['state']}"
    return f"{newest['month_label']}: {crush['value']:,.0f} {crush['unit_label']} crushed"


__all__ = [
    "NASS_ITEMS",
    "NASS_NOTE",
    "NASS_RELEASE_NOTE",
    "NOPA_COLUMNS",
    "NopaRelease",
    "load_nopa_releases",
    "nass_months",
    "nopa_stored_value_text",
    "nopa_view",
    "stored_value_text",
]
