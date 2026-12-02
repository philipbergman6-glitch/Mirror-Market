"""
Layer 18b — the JSE's own daily mark-to-market (MTM) file for SAFEX (#706).

Source: config.JSE_MTM_URL ("NEW DAYAGR.xls", legacy .xls read with xlrd) and
the dated archive config.JSE_MTM_ARCHIVE_FILE_URL (AGR<MMDD>.xls, 2009 on).
Prices: ZAR/MT — the JSE's MTM for every listed month of domestic soybeans
(SOYB) and sunflower seed (SUNS), with volume and open interest.

    The MTM is the exchange's own mark — the arithmetic average of five
    randomised snapshots in the session's last five minutes, the price open
    positions are margined at. It is published by the JSE itself, which is
    more than Grain SA's last-traded print (Layer 18) and is still not a
    settlement this project can prove (pricing.semantics: no provider is in
    PROVEN_SETTLEMENT_SOURCES). Quote kind ``board_mtm``; every label says
    "JSE MTM", never "settlement" (invariant 3).

Traps (measured 2026-12-02 against the live file and the 2009-2026 archive):

1. **Fixed filename, newest file** — the rotating-URL trap from the other side
   (invariant 10). The file's own header, "DOMESTIC FUTURES PRICES
   01-Dec-2026", is the only proof of which session it is. It is checked
   against the expected session on every run; when it is older, the dated
   archive file for the expected session is asked for, and if *that* exists
   the fixed URL is frozen and the run fails. If the archive answers its
   own "no file" page, the JSE published nothing for that day (a holiday,
   or a late file): the run is empty, graded no_publication. Any other
   answer fails — without it a frozen URL and a holiday look alike.
2. **Missing days answer 200.** An archive day with no file serves an HTML
   page at HTTP 200; only the OLE magic bytes prove an .xls came back.
3. **"SOYBEAN CONTRACT" is not domestic soy.** It is the JSE's cash-settled
   CBOT soybean in rand (8,050 against the domestic bean's 9,269 on
   2026-12-01). The domestic bean's section has been renamed four times —
   SOYBEAN FUTURE (2009), MINI SOYA BEAN (25T) (2013), SOYA BEAN FUTURE (50T)
   (2013-14), SOYA FUTURE (2014-2025), SOYA BEANS FUTURE (2024 on) — so
   sections are matched by an exact alias list, never a substring. A file
   with none of them, or two that are not a known changeover
   (SECTION_SUCCESSORS), hard-fails.
4. **The month cell changes type between vintages.** In some files it is an
   Excel date serial for a day inside the delivery month (2009-01-05: 39892 =
   2009-03-20 = Mar-09; 2015); in others it is text ("Oct-2009" by
   2009-09-28, "Mar-2027" from 2025). Open interest went float → padded
   string → string. Late-2009 files also put a blank row after every title
   and month, so a blank row never ends a section. All parse; anything else
   is a shape error.
5. **0.00 is "no trade", not a price.** An untraded month prints High, Low,
   Bid and Offer as 0.00; those become NULL. Its MTM is still struck — the
   exchange marks every listed month every session — so the row is stored
   with Volume 0 and says so.

The headline month per commodity is the one with the largest open interest
(ties: nearest month) — the month the market actually holds, which a single
session's volume can misstate (#157).
"""

from __future__ import annotations

import io
import logging
import re
from dataclasses import dataclass
from datetime import date, datetime, timedelta, timezone
from typing import Any

import pandas as pd
import requests
import xlrd

from config import (
    JSE_MTM_ARCHIVE_FILE_URL,
    JSE_MTM_PUBLISHED_LOCAL,
    JSE_MTM_QUOTE_KIND,
    JSE_MTM_TIMEZONE,
    JSE_MTM_URL,
    MAX_RETRIES,
    REQUEST_TIMEOUT,
)
from fetchers._backoff import retry_sleep
from fetchers._settlement import SessionRule
from pipeline.results import FetchResult, ScraperShapeError

logger = logging.getLogger(__name__)

SOY = "Soybean (SAFEX)"
SUN = "Sunflower (SAFEX)"

# Exact section titles (whitespace-normalised, upper case) → stored commodity.
# Exact on purpose: "SOYBEAN CONTRACT", "SOYBEAN QUANTO", "SOYBEAN MEAL
# CONTRACT" and "SOYBEAN OIL CONTRACT" all share the prefix and none of them
# is the domestic bean.
SECTION_ALIASES: dict[str, str] = {
    "SOYA BEANS FUTURE": SOY,       # 2024-08-05 on (the successor spec)
    "SOYA FUTURE": SOY,             # 2014-04-14 - 2025-03-24
    "SOYA BEAN FUTURE (50T)": SOY,  # 2013-05-23 - 2014-04-11: the full-size lot again
    "MINI SOYA BEAN (25T)": SOY,    # 2013-04-08 - 2014-02-21 (alone until 2013-05-22)
    "SOYBEAN FUTURE": SOY,          # 2009 - 2013-04-05
    "SUNFLOWER SEEDS FUTURE": SUN,
}

# A contract-spec changeover lists the old and the new section side by side.
# Old title → its successor. Both are read; in a month both list, the
# successor's row is kept. Measured in the archive:
#   2013-05-23 - 2014-02-21: "MINI SOYA BEAN (25T)" runs off old-crop months
#     while "SOYA BEAN FUTURE (50T)" lists new-crop ones. Both listed Dec-13 on
#     22 sessions (2013-11-11 - 2013-12-10) at the same MTM and change every
#     day (6,660 / +80 on 2013-12-02): one price per ton, two lot sizes.
#   2024-08-05 - 2025-03-24: "SOYA FUTURE" running off, "SOYA BEANS FUTURE"
#     listing (on 2024-09-02 both marked May-25 at 7,635).
# Any other pair of sections for one commodity is shape drift and fails.
SECTION_SUCCESSORS: dict[str, str] = {
    "MINI SOYA BEAN (25T)": "SOYA BEAN FUTURE (50T)",
    "SOYA FUTURE": "SOYA BEANS FUTURE",
}

# The two header rows read together: "Closing" over "Bid" is the bid, "Open"
# over "Interest" the open interest. The JSE misspells the bid's top line as
# "Cloisng" from 2025 on.
_COLUMN_NAMES: dict[str, tuple[str, ...]] = {
    "contract": ("contract",),
    "change": ("change",),
    "bid": ("closing bid", "cloisng bid"),
    "offer": ("closing offer",),
    "mtm": ("mtm",),
    "high": ("high",),
    "low": ("low",),
    "volume": ("volume",),
    "open_interest": ("open interest",),
}

_DATE_HEADER = re.compile(r"DOMESTIC\s+FUTURES\s+PRICES\s+(\d{1,2}-[A-Za-z]{3}-\d{4})", re.IGNORECASE)
_TEXT_MONTH = re.compile(r"([A-Za-z]{3})-(\d{2}|\d{4})")
_MONTHS = ("JAN", "FEB", "MAR", "APR", "MAY", "JUN", "JUL", "AUG", "SEP", "OCT", "NOV", "DEC")
_OLE_MAGIC = b"\xd0\xcf\x11\xe0\xa1\xb1\x1a\xe1"

COLUMNS = (
    "Date", "commodity", "contract", "contract_month", "mtm", "change", "bid", "offer",
    "high", "low", "volume", "open_interest", "headline", "unit", "quote_kind", "section",
)

# Which session's file is out at a given instant: the newest weekday whose
# file time (JSE_MTM_PUBLISHED_LOCAL, Johannesburg) has passed.
JSE_MTM_FILE = SessionRule(
    name="JSE MTM file out",
    timezone=JSE_MTM_TIMEZONE,
    close_local=JSE_MTM_PUBLISHED_LOCAL,
    session_weekdays=frozenset(range(5)),
)


@dataclass(frozen=True)
class MtmFile:
    """One parsed MTM file: the session its header names, and its rows."""

    session: date
    rows: pd.DataFrame


# ── parsing ─────────────────────────────────────────────────────────────────
def is_xls(content: bytes | None) -> bool:
    """Whether the bytes are a legacy .xls (OLE compound file) at all."""
    return content is not None and content[: len(_OLE_MAGIC)] == _OLE_MAGIC


_ARCHIVE_NO_FILE = re.compile(rb"<title>\s*Downloadable Files\s*</title>")


def is_archive_no_file(content: bytes) -> bool:
    """Whether the archive answered its 'no file for that day' page (HTTP 200 HTML)."""
    return bool(_ARCHIVE_NO_FILE.search(content[:4096]))


def _text(value: Any) -> str:
    return " ".join(str(value).split()) if isinstance(value, str) else ""


def _session_date(rows: list[list[Any]], header_idx: int) -> date:
    found = []
    for row in rows[:header_idx]:
        for cell in row:
            match = _DATE_HEADER.search(_text(cell))
            if match:
                found.append(match.group(1))
    if len(found) != 1:
        raise ScraperShapeError(
            f"JSE MTM: expected one 'DOMESTIC FUTURES PRICES <date>' header above the table, found {found}"
        )
    try:
        return datetime.strptime(found[0].title(), "%d-%b-%Y").date()
    except ValueError as exc:
        raise ScraperShapeError(f"JSE MTM: unreadable session date {found[0]!r}") from exc


def _header(rows: list[list[Any]]) -> tuple[int, dict[str, int]]:
    """The two-row column header: its first row's index and {field: column}."""
    for i, row in enumerate(rows[:-1]):
        if _text(row[0]).lower() != "contract":
            continue
        below = rows[i + 1]
        names = [
            f"{_text(top)} {_text(bottom)}".strip().lower()
            for top, bottom in zip(row, below, strict=False)
        ]
        columns: dict[str, int] = {}
        missing = []
        for field, spellings in _COLUMN_NAMES.items():
            hits = [j for j, name in enumerate(names) if name in spellings]
            if len(hits) != 1:
                missing.append(field)
            else:
                columns[field] = hits[0]
        if missing:
            raise ScraperShapeError(f"JSE MTM: header lacks column(s) {missing} — got {names}")
        return i, columns
    raise ScraperShapeError("JSE MTM: no 'Contract … MTM … Volume … Open Interest' header row")


def _contract_month(value: Any, datemode: int) -> tuple[int, int] | None:
    """(year, month) from a month cell, or None when the cell is not one."""
    if isinstance(value, float) and value > 0:
        # Pre-2025 files: an Excel date serial inside the delivery month.
        moment = xlrd.xldate_as_datetime(value, datemode)
        return moment.year, moment.month
    text = _text(value)
    match = _TEXT_MONTH.fullmatch(text)
    if not match or match.group(1).upper() not in _MONTHS:
        return None
    year = int(match.group(2))
    return (2000 + year if year < 100 else year), _MONTHS.index(match.group(1).upper()) + 1


def _number(value: Any, what: str) -> float | None:
    """A numeric cell. Blank → None; anything else non-numeric is a shape error."""
    if isinstance(value, float):
        return value
    text = _text(value).replace(",", "")
    if not text:
        return None
    try:
        return float(text)
    except ValueError as exc:
        raise ScraperShapeError(f"JSE MTM: non-numeric {what} {value!r}") from exc


def _price_or_none(value: Any, what: str) -> float | None:
    """A price cell where 0.00 means "nothing printed" (trap 5)."""
    number = _number(value, what)
    return None if number is None or number == 0 else number


def parse_mtm_rows(rows: list[list[Any]], datemode: int = 0) -> MtmFile:
    """Parse one MTM sheet given as a list of row-value lists.

    Raises ScraperShapeError on any drift: no date header, a missing column,
    no domestic soy or sunflower section, two sections for one commodity, an
    unreadable month, a missing MTM, or non-numeric open interest.
    """
    header_idx, col = _header(rows)
    session = _session_date(rows, header_idx)

    records: list[dict[str, Any]] = []
    seen: dict[str, str] = {}
    commodity: str | None = None
    section = ""
    for row in rows[header_idx + 2:]:
        first = row[0]
        month = _contract_month(first, datemode)
        if month is None:
            title = _text(first).upper()
            rest_blank = all(_text(c) == "" and not isinstance(c, float) for c in row[1:])
            if not title and rest_blank:
                continue  # 2009 vintages put a blank row after every title and month
            if title and rest_blank:
                commodity = SECTION_ALIASES.get(title)
                section = title
                if commodity is not None:
                    if commodity in seen and not _succession(seen[commodity], title):
                        raise ScraperShapeError(
                            f"JSE MTM: two sections for {commodity} ({seen[commodity]!r}, {title!r})"
                        )
                    seen[commodity] = f"{seen[commodity]} + {title}" if commodity in seen else title
            elif commodity is not None and (title or isinstance(row[col["mtm"]], float)):
                # Inside a tracked section, a row carrying values is a month
                # row whose month cell did not read — dropping it (and every
                # month after it) would be a silent hole in the curve.
                raise ScraperShapeError(f"JSE MTM: unreadable month cell {first!r} in the {commodity} section")
            else:
                commodity = None  # a footer row ends the section
            continue
        if commodity is None:
            continue
        year, month_number = month
        label = f"{_MONTHS[month_number - 1]}{year % 100:02d}"
        mtm = _price_or_none(row[col["mtm"]], f"MTM for {commodity} {label}")
        if mtm is None or mtm < 0:
            raise ScraperShapeError(f"JSE MTM: {commodity} {label} has no MTM ({row[col['mtm']]!r})")
        open_interest = _number(row[col["open_interest"]], f"open interest for {commodity} {label}")
        if open_interest is None:
            raise ScraperShapeError(f"JSE MTM: {commodity} {label} has no open interest")
        # The file prints 0 for an untraded month; a blank is not a zero.
        volume = _number(row[col["volume"]], f"volume for {commodity} {label}")
        if volume is None:
            raise ScraperShapeError(f"JSE MTM: {commodity} {label} has no volume")
        records.append({
            "Date": session.isoformat(),
            "commodity": commodity,
            "contract": label,
            "contract_month": f"{year}-{month_number:02d}",
            "mtm": mtm,
            "change": _number(row[col["change"]], f"change for {commodity} {label}"),
            "bid": _price_or_none(row[col["bid"]], "bid"),
            "offer": _price_or_none(row[col["offer"]], "offer"),
            "high": _price_or_none(row[col["high"]], "high"),
            "low": _price_or_none(row[col["low"]], "low"),
            "volume": volume,
            "open_interest": open_interest,
            "section": section,
        })

    missing = [c for c in (SOY, SUN) if c not in seen]
    if missing:
        raise ScraperShapeError(
            f"JSE MTM: no section for {missing} — known titles {sorted(SECTION_ALIASES)}; "
            "a renamed section must be added there by hand, never matched loosely"
        )
    frame = pd.DataFrame.from_records(records, columns=[*COLUMNS[:12], "section"])
    for commodity_name in (SOY, SUN):
        if not (frame["commodity"] == commodity_name).any():
            raise ScraperShapeError(f"JSE MTM: section for {commodity_name} has no contract rows")
    frame = _prefer_successor(frame)
    dupes = frame.duplicated(["commodity", "contract"])
    if dupes.any():
        raise ScraperShapeError(
            f"JSE MTM: a contract month listed twice: {frame.loc[dupes, ['commodity', 'contract']].values.tolist()}"
        )
    frame["headline"] = _headline_flags(frame)
    frame["unit"] = "ZAR/MT"
    frame["quote_kind"] = JSE_MTM_QUOTE_KIND
    return MtmFile(session=session, rows=frame[list(COLUMNS)].reset_index(drop=True))


def _succession(first: str, second: str) -> bool:
    """Whether two section titles for one commodity are a known spec changeover."""
    return SECTION_SUCCESSORS.get(first) == second or SECTION_SUCCESSORS.get(second) == first


def _prefer_successor(frame: pd.DataFrame) -> pd.DataFrame:
    """Drop the old spec's row in a month the successor section also lists."""
    predecessors = set(SECTION_SUCCESSORS)
    shared = frame.duplicated(["commodity", "contract"], keep=False)
    drop = shared & frame["section"].isin(predecessors)
    if drop.any():
        logger.info(
            "JSE MTM: %s listed by both the old and the successor spec — successor kept",
            ", ".join(frame.loc[drop, "contract"]),
        )
    return frame.loc[~drop].reset_index(drop=True)


def _headline_flags(frame: pd.DataFrame) -> pd.Series:
    """1 on each commodity's largest-open-interest month (ties: nearest month).

    A commodity whose every month has zero open interest gets no headline —
    there is no month the market holds, and naming one would be a guess.
    """
    flags = pd.Series(0, index=frame.index, dtype=int)
    for _, group in frame.groupby("commodity"):
        held = group[group["open_interest"] > 0]
        if held.empty:
            logger.warning("JSE MTM: %s has no open interest in any month — no headline month",
                           group["commodity"].iloc[0])
            continue
        best = held.sort_values(["open_interest", "contract_month"], ascending=[False, True]).index[0]
        flags.loc[best] = 1
    return flags


def parse_mtm_workbook(content: bytes) -> MtmFile:
    """Parse the bytes of one MTM .xls (the daily file or an archive day)."""
    if not is_xls(content):
        raise ScraperShapeError("JSE MTM: response is not an .xls file (an HTML page answers a missing day)")
    try:
        # xlrd prints container warnings (most archive files are not a whole
        # number of 512-byte sectors) to stdout; keep them in the debug log.
        notes = io.StringIO()
        book = xlrd.open_workbook(file_contents=content, logfile=notes)
    except xlrd.XLRDError as exc:
        raise ScraperShapeError(f"JSE MTM: unreadable workbook: {exc}") from exc
    if notes.getvalue().strip():
        logger.debug("JSE MTM: xlrd: %s", notes.getvalue().strip())
    if book.nsheets != 1:
        raise ScraperShapeError(f"JSE MTM: expected one sheet, found {book.sheet_names()}")
    sheet = book.sheet_by_index(0)
    rows = [sheet.row_values(r) for r in range(sheet.nrows)]
    return parse_mtm_rows(rows, book.datemode)


# ── fetching ────────────────────────────────────────────────────────────────
def expected_session(now: datetime) -> date:
    """The newest weekday session whose MTM file should be out at ``now``.

    Weekdays, not JSE trading days: there is no South African holiday
    calendar here, and a holiday is told apart from a frozen file by asking
    the dated archive (see ``fetch_jse_mtm``), not by owning a calendar.
    """
    label = JSE_MTM_FILE.last_settled_session(now)
    while not JSE_MTM_FILE.is_session_day(label):
        label -= timedelta(days=1)
    return label


def archive_file_url(session: date) -> str:
    return JSE_MTM_ARCHIVE_FILE_URL.format(year=session.year, month=session.month, day=session.day)


def download(url: str) -> bytes | None:
    """GET ``url`` with retries. The body on HTTP 200, None on transport failure."""
    headers = {
        "User-Agent": (
            "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 "
            "(KHTML, like Gecko) Chrome/131.0 Safari/537.36"
        ),
    }
    for attempt in range(1, MAX_RETRIES + 1):
        try:
            resp = requests.get(url, headers=headers, timeout=REQUEST_TIMEOUT)
            if resp.status_code == 200:
                return resp.content
            logger.warning("JSE MTM: HTTP %d at %s (attempt %d)", resp.status_code, resp.url, attempt)
        except requests.RequestException as exc:
            logger.warning("JSE MTM: request failed (attempt %d): %s", attempt, exc)
        if attempt < MAX_RETRIES:
            retry_sleep(attempt)
    return None


def _by_commodity(parsed: MtmFile) -> dict[str, pd.DataFrame]:
    return {
        str(name): group.reset_index(drop=True)
        for name, group in parsed.rows.groupby("commodity", sort=False)
    }


def fetch_jse_mtm(now: datetime | None = None) -> FetchResult:
    """Fetch the newest JSE MTM file and prove which session it is.

    ``ok`` with ``{commodity: every month's row}`` when the header names the
    expected session (or a newer one, out early). ``empty`` when the header
    is older and the archive answers its "no file" page for the expected
    session (a JSE holiday or a late file → no_publication). ``failed`` on a
    transport failure, a non-.xls answer, shape drift, a header dated after
    today or on a weekend, a fixed URL frozen behind a session the archive
    already has, or an archive that cannot say which.
    """
    now = now or datetime.now(timezone.utc)
    expected = expected_session(now)
    content = download(JSE_MTM_URL)
    if content is None:
        return FetchResult.failed("JSE MTM: daily file download failed")
    try:
        parsed = parse_mtm_workbook(content)
    except ScraperShapeError as exc:
        logger.error("JSE MTM: %s", exc)
        return FetchResult.failed(str(exc))

    local_today = JSE_MTM_FILE.local_now(now).date()
    if parsed.session > local_today or not JSE_MTM_FILE.is_session_day(parsed.session):
        return FetchResult.failed(
            f"JSE MTM: file header names {parsed.session} — not a weekday session on or "
            f"before {local_today} (Johannesburg)"
        )
    if parsed.session > expected:
        # Out earlier than JSE_MTM_PUBLISHED_LOCAL: a real, newer session.
        logger.info("JSE MTM: file for %s is out before the expected time", parsed.session)
    elif parsed.session < expected:
        archived = download(archive_file_url(expected))
        if archived is None:
            return FetchResult.failed(
                f"JSE MTM: the daily file is {parsed.session} and the archive did not answer for "
                f"{expected} — a frozen daily file and a holiday cannot be told apart"
            )
        if is_xls(archived):
            return FetchResult.failed(
                f"JSE MTM: the fixed URL serves {parsed.session} while the archive already holds "
                f"{expected} — the daily file is frozen (invariant 10); "
                "run scripts/backfill_jse_mtm.py for the missing sessions"
            )
        if not is_archive_no_file(archived):
            return FetchResult.failed(
                f"JSE MTM: the archive answered neither a file nor its 'no file' page for {expected} "
                "(blocked or moved?)"
            )
        # Nothing published for the expected session: a JSE holiday, or the
        # file is late. The newest file's rows were stored by the run that saw
        # them current; a quiet day is no_publication, not a success.
        return FetchResult.empty(
            f"JSE MTM: nothing published for {expected} (a JSE holiday, or not yet out) — "
            f"the newest file is still {parsed.session}"
        )
    logger.info(
        "JSE MTM %s: %d months (%s)",
        parsed.session, len(parsed.rows),
        ", ".join(
            f"{r.commodity} {r.contract} {r.mtm:,.0f}" for r in parsed.rows[parsed.rows["headline"] == 1].itertuples()
        ),
    )
    return FetchResult.ok(_by_commodity(parsed))


__all__ = (
    "COLUMNS",
    "MtmFile",
    "archive_file_url",
    "download",
    "expected_session",
    "fetch_jse_mtm",
    "is_archive_no_file",
    "is_xls",
    "parse_mtm_rows",
    "parse_mtm_workbook",
)


if __name__ == "__main__":
    from config import setup_logging

    setup_logging()
    result = fetch_jse_mtm()
    logger.info("JSE MTM: %s %s", result.status, result.error or "")
