"""
Layer 39 — USDA NASS "Fats and Oils: Oilseed Crushings, Production,
Consumption and Stocks" (cafo), the US soybean table (#708).

What it is: the government's monthly census of **every US crusher** — beans
crushed, crude oil and meal produced, crude oil stocks — published about the
1st of the month, two months after the data month, at 15:00 ET. It is *not*
NOPA: NOPA reports its members only, two weeks earlier, and is not public
(research/2026-12-02-issue-708-nopa-crush-source.md). The two never share a
row, a table or a label; NOPA is hand-entered under data/reference/nopa/.

How the file is chosen. NASS's own release calendar (a fixed-URL ICS, no key)
carries one "Fats & Oils" event per release. The newest event already past
names the zip — ``cafo{MM}{YY}.zip`` is the *release* month, so ``cafo1226``
is October 2026's data — and the "Released <Month D, YYYY>" line printed in
the file must equal that event's Eastern date. So:

* before 15:00 ET on release day the previous release is fetched, by design;
* a release the calendar says is out but the server 404s is a failed run;
* a file whose printed release date disagrees is a frozen or misnamed file,
  and a shape error — never stored under the calendar's date.

Traps (each pinned in tests/test_fetcher_nass_fats_oils.py):

* The CSVs are cp1252 (a 0x96 en dash in every title), not UTF-8.
* ``(D)`` is "withheld to avoid disclosing data for individual operations":
  a value that exists and is not published. Stored as value NULL with
  ``withheld = 1``, never 0, never dropped.
* "tons" means US short tons; oil is "1,000 pounds". Stored as printed, under
  the unit keys ``short_tons`` / ``thousand_lb`` (pipeline/units.py); bushels
  and oil yield are derived at read time and labelled derived.
* Each release repeats the prior month and the same month a year earlier; a
  re-read overwrites them with the newer release's figure and date, which is
  how a revision lands.
* Children rows are indented ("  Crusher"); labels match exactly, unstripped,
  so a child can never stand in for its parent.
"""

from __future__ import annotations

import csv
import io
import logging
import re
import zipfile
from datetime import UTC, date, datetime
from zoneinfo import ZoneInfo

import pandas as pd
import requests

from analysis.futures.release_schedule import PUBLISHED_DATES
from config import (
    NASS_FATS_OILS_CALENDAR_TITLE,
    NASS_FATS_OILS_CALENDAR_URL,
    NASS_FATS_OILS_ITEMS,
    NASS_FATS_OILS_RELEASE_TZ,
    NASS_FATS_OILS_ZIP_URL,
    REQUEST_TIMEOUT,
)
from pipeline.results import ScraperShapeError

logger = logging.getLogger(__name__)

_HEADERS = {"User-Agent": "Mozilla/5.0 (compatible; MirrorMarket/1.0)"}
_RELEASE_TZ = ZoneInfo(NASS_FATS_OILS_RELEASE_TZ)

_TABLE_TITLE = "Soybean Crushing, Production, Consumption and Stocks – United States: "
_ALL_TABLES = "cafo_all_tables.csv"

WITHHELD = "(D)"
_RELEASED_RE = re.compile(r"Released ([A-Z][a-z]+ \d{1,2}, \d{4})")
_INT_RE = re.compile(r"^\d+$")


# ---------------------------------------------------------------- calendar


def parse_release_calendar(ics_text: str) -> tuple[datetime, ...]:
    """Every "Fats & Oils" release instant on NASS's calendar, in Eastern time, sorted."""
    # RFC 5545 folds long lines: a line starting with a space continues the last.
    unfolded = re.sub(r"\r?\n[ \t]", "", ics_text)
    releases: list[datetime] = []
    for block in unfolded.split("BEGIN:VEVENT")[1:]:
        fields = dict(
            line.split(":", 1) for line in block.splitlines() if ":" in line
        )
        if fields.get("SUMMARY", "").strip() != NASS_FATS_OILS_CALENDAR_TITLE:
            continue
        stamp = fields.get("DTSTART", "").strip()
        try:
            instant = datetime.strptime(stamp, "%Y%m%dT%H%M%SZ").replace(tzinfo=UTC)
        except ValueError:
            raise ScraperShapeError(
                f"NASS calendar: {NASS_FATS_OILS_CALENDAR_TITLE} event with unreadable DTSTART {stamp!r}"
            ) from None
        releases.append(instant.astimezone(_RELEASE_TZ))
    if not releases:
        raise ScraperShapeError(
            f"NASS calendar carries no {NASS_FATS_OILS_CALENDAR_TITLE!r} event — renamed report or broken feed"
        )
    return tuple(sorted(releases))


def latest_release(releases: tuple[datetime, ...], *, now: datetime) -> datetime:
    """The newest release instant at or before ``now``. None out yet is a shape error."""
    out = [r for r in releases if r <= now]
    if not out:
        raise ScraperShapeError(
            f"no Fats & Oils release on the NASS calendar at or before {now.isoformat()}"
        )
    return out[-1]


def warn_unscheduled(releases: tuple[datetime, ...]) -> tuple[date, ...]:
    """Release dates on NASS's calendar that the release-calendar row does not carry.

    The calendar row (analysis/futures/release_schedule.py) is a transcription
    of this ICS; a date NASS has added or moved since is named in the log so
    the row is renewed, never left to fall back silently. The data fetch goes on.
    """
    missing = tuple(sorted({r.date() for r in releases} - set(PUBLISHED_DATES["nass_crush"])))
    if missing:
        logger.warning(
            "NASS calendar carries Fats & Oils releases %s that analysis/futures/release_schedule.py "
            "does not — renew PUBLISHED_DATES['nass_crush'] from %s",
            ", ".join(d.isoformat() for d in missing), NASS_FATS_OILS_CALENDAR_URL,
        )
    return missing


def cafo_url(released_on: date) -> str:
    """The zip NASS names after the release month (cafo1226 = released Dec 2026)."""
    return NASS_FATS_OILS_ZIP_URL.format(mm=released_on.month, yy=released_on.year % 100)


# ---------------------------------------------------------------- the zip


def _month_end(label: str) -> pd.Timestamp:
    try:
        start = datetime.strptime(label.strip(), "%B %Y")
    except ValueError:
        raise ScraperShapeError(f"NASS cafo: unreadable month header {label!r}") from None
    return pd.Timestamp(start) + pd.offsets.MonthEnd(0)


def _rows(zip_bytes: bytes) -> list[list[str]]:
    try:
        archive = zipfile.ZipFile(io.BytesIO(zip_bytes))
        raw = archive.read(_ALL_TABLES)
    except (zipfile.BadZipFile, KeyError) as exc:
        raise ScraperShapeError(f"NASS cafo: not a zip carrying {_ALL_TABLES} ({exc})") from None
    # cp1252, explicitly: the titles carry a 0x96 en dash that is invalid UTF-8.
    return list(csv.reader(io.StringIO(raw.decode("cp1252"))))


def parse_cafo(zip_bytes: bytes, *, released_on: date) -> dict[str, pd.DataFrame]:
    """The US soybean table, one frame per item in ``config.NASS_FATS_OILS_ITEMS``.

    Each frame: ``month_end``, ``value`` (float, NaN when withheld),
    ``withheld`` (bool), ``unit`` (stored unit key), ``release_date``.
    Raises ScraperShapeError on any layout change or a release date that is
    not ``released_on``.
    """
    rows = _rows(zip_bytes)
    titles = [r for r in rows if len(r) >= 3 and r[1] == "t" and r[2].startswith(_TABLE_TITLE)]
    if len(titles) != 1:
        raise ScraperShapeError(
            f"NASS cafo: expected one {_TABLE_TITLE.strip()!r} table, found {len(titles)}"
        )
    table_no = titles[0][0]
    table = [r for r in rows if r and r[0] == table_no]

    released = None
    for r in table:
        if len(r) >= 3 and r[1] == "t" and (m := _RELEASED_RE.search(r[2])):
            released = datetime.strptime(m.group(1), "%B %d, %Y").date()
            break
    if released is None:
        raise ScraperShapeError("NASS cafo: no 'Released <date>' line in the soybean table")
    if released != released_on:
        raise ScraperShapeError(
            f"NASS cafo: file says Released {released:%B} {released.day}, {released.year}; "
            f"the NASS calendar scheduled {released_on.isoformat()} — frozen or misnamed file"
        )

    title_month = _month_end(titles[0][2][len(_TABLE_TITLE):].split(" with ")[0])
    headers = [r for r in table if len(r) >= 3 and r[1] == "h" and r[2] == "Item"]
    if len(headers) != 1:
        raise ScraperShapeError("NASS cafo: soybean table has no single 'Item' header row")
    months = [_month_end(label) for label in headers[0][4:]]
    if len(months) != 3 or months[-1] != title_month:
        raise ScraperShapeError(
            f"NASS cafo: month header {headers[0][4:]} does not end at the title's month {title_month:%B %Y}"
        )

    frames: dict[str, pd.DataFrame] = {}
    for key, (label, nass_unit, _shown, unit_key) in NASS_FATS_OILS_ITEMS.items():
        matches = [r for r in table if len(r) >= 3 and r[1] == "d" and r[2] == label]
        if len(matches) != 1:
            raise ScraperShapeError(f"NASS cafo: expected one {label!r} row, found {len(matches)}")
        row = matches[0]
        if len(row) != 4 + len(months) or row[3] != nass_unit:
            raise ScraperShapeError(
                f"NASS cafo: {label!r} row is {row[3:]!r}, expected unit {nass_unit!r} and {len(months)} values"
            )
        records = []
        for month_end, cell in zip(months, row[4:], strict=True):
            cell = cell.strip()
            if cell == WITHHELD:
                value, withheld = float("nan"), True
            elif _INT_RE.match(cell):
                value, withheld = float(cell), False
            else:
                raise ScraperShapeError(f"NASS cafo: {label!r} {month_end:%B %Y} cell {cell!r} is not a number or (D)")
            records.append({
                "month_end": month_end, "value": value, "withheld": withheld,
                "unit": unit_key, "release_date": pd.Timestamp(released),
            })
        frames[key] = pd.DataFrame.from_records(records)
    return frames


# ---------------------------------------------------------------- the fetch


def _get(url: str) -> requests.Response:
    resp = requests.get(url, headers=_HEADERS, timeout=REQUEST_TIMEOUT)
    if resp.status_code != 200:
        raise RuntimeError(f"NASS {url}: HTTP {resp.status_code}")
    return resp


def fetch_nass_fats_oils(now: datetime | None = None) -> dict[str, pd.DataFrame]:
    """The release NASS's calendar says is newest at ``now``, parsed."""
    now = now or datetime.now(UTC)
    releases = parse_release_calendar(_get(NASS_FATS_OILS_CALENDAR_URL).content.decode("utf-8"))
    warn_unscheduled(releases)
    release = latest_release(releases, now=now)
    url = cafo_url(release.date())
    logger.info("NASS Fats & Oils: release of %s → %s", release.date(), url)
    frames = parse_cafo(_get(url).content, released_on=release.date())
    logger.info(
        "NASS Fats & Oils: %d items through %s",
        len(frames), max(f["month_end"].max() for f in frames.values()).date(),
    )
    return frames


__all__ = [
    "WITHHELD",
    "cafo_url",
    "fetch_nass_fats_oils",
    "latest_release",
    "parse_cafo",
    "parse_release_calendar",
    "warn_unscheduled",
]
