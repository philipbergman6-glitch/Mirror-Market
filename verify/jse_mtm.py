"""Stratum 10: the displayed SAFEX soybean JSE MTM vs the JSE's dated MTM file (AL10 #650).

Re-scoped by the owner on 2026-12-08. The ticket was written for Grain SA's
last-traded table, but since #706 the South Africa price block shows the JSE's
own mark-to-market (Layer 18b). Measured over 59 sessions, a last trade and
the JSE MTM of the same contract were equal on 9 (median |Δ| 7 ZAR/MT, max
270), so grading the MTM against Grain SA would report a definition difference
as a discrepancy. The verifying document is the JSE's dated archive file,
``AGR<MMDD>.xls``, for the displayed session. The product's fetcher reads the
live ``NEW DAYAGR.xls``, so this is the same publisher but a different
document, read by this module's own parser. Grain SA is out of stratum 10.

Tier 1, exact, in ZAR/MT. The tolerance is 0 ZAR plus our display rounding:
the JSE prints whole rand, and the page prints 2 dp. Identity checks
(spec #639, owner 2026-12-08):

* **contract**: the card's visible "contract MMMYY" must be the session's
  headline month, the one with the largest open interest (ties go to the
  nearest month), in the file's domestic soy section. Any other month is a
  metadata fail (contract mismatch), and so is a value that matches another
  month's MTM.
* **session date**: the file's own header must name the displayed date. A
  value that misses that session but matches the previous session's mark of
  the same contract is a metadata fail (wrong date): a carried-forward mark
  re-stamped with a later date. A date the JSE posted no file for is
  ``not yet published`` until the file is overdue (17:00 Johannesburg, the
  file time, plus 24 h). Past that it is the same wrong-date metadata fail
  when the previous session's mark matches, and ``not checked`` (source stale,
  or no session) when it does not, never pending forever.
* **label**: the block must call its number "JSE MTM", the exchange's own
  mark, and never a settlement (invariant 3).

The USD/MT size of a delta uses the verifier's own ECB cross (USD per EUR ÷
ZAR per EUR) of the displayed date, or the latest prior fix at most 3 days
old (A1). It only sizes a delta against the economic threshold. The ZAR rate
itself belongs to stratum 6 (AL8 #647), not yet built: until it is, the
displayed ZAR rate is not graded anywhere.

Only the soybean card is stratum 10. The sunflower card in the same block is
read and left without a record: it is not a basket number.

Attribution: the committed ``source_value`` is credited "JSE (SAFEX MTM file)"
(``verify.publishers``). Licensing never gates data (owner rule 2026-12-01).

Run it::

    python -m verify jse-mtm --edition docs
"""

from __future__ import annotations

import argparse
import hashlib
import re
import sys
import urllib.error
import urllib.request
from collections.abc import Sequence
from dataclasses import dataclass, field
from datetime import date, datetime, time, timedelta, timezone
from pathlib import Path
from typing import Any
from zoneinfo import ZoneInfo

import xlrd
from bs4 import BeautifulSoup, Tag

from verify import ecb, identity, page, record, tolerances
from verify.grade import Impact, grade_exact, within

SCRIPT = "verify/jse_mtm.py"
STRATUM = "10"
SERIES = "SAFEX soybean (JSE MTM)"
PUBLISHER = "jse_mtm"
DEFAULT_PAGE = "markets/south_africa.html"
BLOCK = "price"  # the located block the card renders in
DEFAULT_OUT = Path("verification/records")
UNIT = "ZAR/MT"
TRANSPORT = "independent document"
PRODUCT = "bean"
# The JSE's dated archive of its daily agricultural MTM file, one per session
# (clientportal.jse.co.za "Downloadable Files", Safex/agriculture.stats).
ARCHIVE_URL = ("https://clientportal.jse.co.za/Reports/Downloadable-Files/Download"
               "?filepath=Safex/agriculture.stats/{year}/AGR{month:02d}{day:02d}.xls")
SOURCE_IDENTITY = (
    "JSE daily agricultural MTM file, dated archive AGR<MMDD>.xls (Commodity Derivatives Market, domestic "
    "futures prices), domestic soy section, column MTM; the product's fetcher reads the live NEW DAYAGR.xls, "
    "a different document"
)
# The JSE states no publication time inside the file. The product's fetcher
# waits for 17:00 Johannesburg before it reads a session's file; a file still
# absent 24 h after that is overdue (owner 2026-12-08, as CEPEA).
PUBLISHED_AFTER = time(17, 0)
PUBLICATION_TZ = ZoneInfo("Africa/Johannesburg")
OVERDUE_AFTER = timedelta(hours=24)
VINTAGE_NOTE = "publication time unknown (the file carries its session date, not a time)"
# How far back the previous session is looked for: a week covers a weekend
# and South Africa's back-to-back public holidays.
PREVIOUS_SESSION_DAYS = 7
# A1: an FX fix older than the price date by more than this is not used.
FX_PRIOR_CAP_DAYS = 3
# The domestic soybean section, as the file titles it: "SOYA BEANS FUTURE"
# since 2024-08-05, "SOYA FUTURE" before (the two overlap until 2025-03-24).
# "SOYBEAN CONTRACT", "SOYBEAN QUANTO" and the meal/oil contracts are the
# JSE's CBOT-referenced contracts in rand, never domestic soy.
DOMESTIC_SOY_SECTIONS = ("SOYA BEANS FUTURE", "SOYA FUTURE")

# A generic client name: the verifier sends nothing that identifies the project's people.
_USER_AGENT = "soy-verifier/1 (+python-urllib)"
_TIMEOUT_S = 60
_OLE_MAGIC = b"\xd0\xcf\x11\xe0\xa1\xb1\x1a\xe1"
_NO_FILE = re.compile(rb"<title>\s*Downloadable Files\s*</title>")
_SESSION = re.compile(r"^DOMESTIC FUTURES PRICES (\d{2})-([A-Z][a-z]{2})-(\d{4})$")
_MONTH = re.compile(r"^([A-Z][a-z]{2})-(\d{4})$")
_MONTHS = ("Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec")
_TITLE = re.compile(r"^[A-Z][A-Z0-9 ()/.-]*[A-Z)]$")
_CONTRACT = re.compile(r"\bcontract ([A-Z]{3}\d{2})\b")
_ZAR_PRINT = re.compile(r"(-?\d[\d,]*(?:\.\d+)?) ZAR/MT\b")
_AS_OF = re.compile(r"\bas of (\d{4}-\d{2}-\d{2})\b")
_ROLL = re.compile(r"\bcontract rolled (\S+) → (\S+) on (\d{4}-\d{2}-\d{2})\b")
_LABEL = "JSE MTM"


class SetupError(RuntimeError):
    """Nothing can be graded: the run itself is misconfigured (exit 2, no record)."""


class SourceUnavailable(RuntimeError):
    """The JSE archive could not be fetched."""


class XlsDocumentError(ValueError):
    """The JSE answered, but not with an MTM file this parser can trust."""


def _utc(moment: datetime) -> str:
    return moment.astimezone(timezone.utc).isoformat(timespec="minutes").replace("+00:00", "Z")


def archive_url(day: date) -> str:
    return ARCHIVE_URL.format(year=day.year, month=day.month, day=day.day)


def due_by(day: date) -> datetime:
    """When ``day``'s file is overdue in the archive, in UTC."""
    local = datetime.combine(day, PUBLISHED_AFTER, tzinfo=PUBLICATION_TZ) + OVERDUE_AFTER
    return local.astimezone(timezone.utc)


def fetch(url: str) -> bytes:
    request = urllib.request.Request(url, headers={"User-Agent": _USER_AGENT})
    try:
        with urllib.request.urlopen(request, timeout=_TIMEOUT_S) as response:  # noqa: S310 — https or a test file: URI
            return bytes(response.read())
    except (urllib.error.URLError, TimeoutError, OSError) as exc:
        raise SourceUnavailable(f"{url}: {exc}") from exc


# ---------------------------------------------------------------------------
# The publisher's document
# ---------------------------------------------------------------------------
@dataclass(frozen=True)
class Month:
    """One listed month of domestic soybeans on one session."""

    code: str           # the page's spelling, e.g. "MAR27"
    delivery: date      # first of the delivery month
    mtm: float
    open_interest: int | None  # None where the file prints no figure


@dataclass(frozen=True)
class MtmFile:
    session: date
    section: str
    months: dict[str, Month]

    @property
    def headline(self) -> Month | None:
        """The month with the largest open interest, ties to the nearest; None when no month states one."""
        stated = [m for m in self.months.values() if m.open_interest is not None]
        if not stated:
            return None
        return min(stated, key=lambda m: (-(m.open_interest or 0), m.delivery))


@dataclass(frozen=True)
class NoFile:
    """The archive's own "no file for that day" page (HTTP 200 HTML)."""


def _cell_text(sheet: Any, r: int, c: int) -> str:
    value = sheet.cell_value(r, c)
    return " ".join(value.split()) if isinstance(value, str) else ""


def _open_interest(cell: Any, where: str) -> int | None:
    if cell.ctype == xlrd.XL_CELL_NUMBER:
        return int(cell.value)
    text = str(cell.value).strip()
    if text in ("", "*"):
        return None
    if not text.isdigit():
        raise XlsDocumentError(f"{where}: open interest {cell.value!r} is not a whole number")
    return int(text)


def parse(content: bytes) -> MtmFile | NoFile:
    """The JSE's MTM xls: a session header, a two-row column header, then titled sections of month rows."""
    if _NO_FILE.search(content[:4096]):
        return NoFile()
    if not content.startswith(_OLE_MAGIC):
        head = content[:80].decode("latin-1", "replace")
        raise XlsDocumentError(f"not an XLS (no OLE2 signature) and not the archive's no-file page; begins {head!r}")
    try:
        # The archive's files trip xlrd's strict sector check, as CEPEA's do:
        # relax it, then hold every cell read below to the layout.
        book = xlrd.open_workbook(file_contents=content, ignore_workbook_corruption=True, logfile=_Quiet())
    except xlrd.XLRDError as exc:
        raise XlsDocumentError(f"xlrd could not open the workbook: {exc}") from exc
    sheet = book.sheet_by_index(0)
    column_a = [_cell_text(sheet, r, 0) for r in range(sheet.nrows)]

    sessions = [(r, m) for r, text in enumerate(column_a) if (m := _SESSION.match(text))]
    if len(sessions) != 1:
        raise XlsDocumentError(f"{len(sessions)} 'DOMESTIC FUTURES PRICES dd-Mon-yyyy' headers, expected one")
    _, m = sessions[0]
    if m[2] not in _MONTHS:
        raise XlsDocumentError(f"session header month {m[2]!r} is not a calendar month")
    session = date(int(m[3]), _MONTHS.index(m[2]) + 1, int(m[1]))

    try:
        header = column_a.index("Contract")
    except ValueError as exc:
        raise XlsDocumentError("no 'Contract' column header") from exc
    top = [_cell_text(sheet, header, c) for c in range(sheet.ncols)]
    below = [_cell_text(sheet, header + 1, c) for c in range(sheet.ncols)] if header + 1 < sheet.nrows else []
    if top.count("MTM") != 1:
        raise XlsDocumentError(f"the column header names 'MTM' {top.count('MTM')} times, expected once: {top}")
    mtm_col = top.index("MTM")
    oi_cols = [c for c in range(sheet.ncols) if top[c] == "Open" and c < len(below) and below[c] == "Interest"]
    if len(oi_cols) != 1:
        raise XlsDocumentError(f"no single 'Open / Interest' column in the header: {top} / {below}")
    oi_col = oi_cols[0]

    found = [r for r, text in enumerate(column_a) if text in DOMESTIC_SOY_SECTIONS]
    if len(found) != 1:
        titles = [column_a[r] for r in found]
        raise XlsDocumentError(f"{len(found)} domestic soy sections {titles} (titles {DOMESTIC_SOY_SECTIONS}), "
                               "expected exactly one")
    start = found[0]
    months: dict[str, Month] = {}
    for r in range(start + 1, sheet.nrows):
        first = sheet.cell(r, 0)
        if first.ctype in (xlrd.XL_CELL_EMPTY, xlrd.XL_CELL_BLANK):
            if all(sheet.cell(r, c).ctype in (xlrd.XL_CELL_EMPTY, xlrd.XL_CELL_BLANK) for c in range(sheet.ncols)):
                continue  # a blank row never ends a section (late-2009 files put one after every month)
            break  # a footer row (margin interest, the international prices table)
        if first.ctype != xlrd.XL_CELL_TEXT:
            # Older vintages store the month as an Excel date serial; this parser reads text months only.
            raise XlsDocumentError(f"row {r + 1} under {column_a[start]!r}: month cell {first.value!r} is not text")
        text = column_a[r]
        month = _MONTH.match(text)
        if month is None:
            if _TITLE.match(text):
                break  # the next section
            raise XlsDocumentError(f"row {r + 1} under {column_a[start]!r}: {text!r} is neither a month nor a title")
        if month[1] not in _MONTHS:
            raise XlsDocumentError(f"row {r + 1}: {text!r} names no calendar month")
        where = f"row {r + 1} ({text})"
        mtm = sheet.cell(r, mtm_col)
        if mtm.ctype != xlrd.XL_CELL_NUMBER or not mtm.value > 0:
            raise XlsDocumentError(f"{where}: MTM {mtm.value!r} is not a positive number")
        code = f"{month[1].upper()}{month[2][2:]}"
        if code in months:
            raise XlsDocumentError(f"{where}: {code} listed twice")
        months[code] = Month(code=code, delivery=date(int(month[2]), _MONTHS.index(month[1]) + 1, 1),
                             mtm=float(mtm.value), open_interest=_open_interest(sheet.cell(r, oi_col), where))
    if not months:
        raise XlsDocumentError(f"no month rows under {column_a[start]!r}")
    return MtmFile(session=session, section=column_a[start], months=months)


class _Quiet:
    """xlrd writes its sector-size warning to a log file: keep it out of the run's output."""

    def write(self, _text: str) -> int:
        return 0


# ---------------------------------------------------------------------------
# The rendered page
# ---------------------------------------------------------------------------
@dataclass(frozen=True)
class Card:
    """The soybean card, read from its visible text."""

    label: str
    text: str
    value: float
    decimals: int
    contract: str | None
    as_of: str
    event_class: str
    says_settlement: bool  # the card's visible text calls something a settlement


@dataclass(frozen=True)
class Unreadable:
    label: str | None
    reason: str


@dataclass(frozen=True)
class Reading:
    site_edition: str
    kind: str
    cards: tuple[Card | Unreadable, ...]


def _read_card(card: Tag, label: str) -> Card:
    text = page.visible_text(card)
    prints = _ZAR_PRINT.findall(text)
    if len(prints) != 1:
        raise page.PageReadError(f"card {label!r} shows {len(prints)} ZAR/MT prints, expected one")
    value, decimals = page.parse_number(prints[0])
    dates = sorted(set(_AS_OF.findall(text)))
    if len(dates) != 1:
        raise page.PageReadError(f"card {label!r} shows {len(dates)} 'as of' dates {dates}, expected exactly one")
    contracts = sorted(set(_CONTRACT.findall(text)))
    if len(contracts) > 1:
        raise page.PageReadError(f"card {label!r} names {len(contracts)} contracts {contracts}, expected one")
    rolled = any(m[3] == dates[0] for m in _ROLL.finditer(text))
    return Card(label=label, text=prints[0], value=value, decimals=decimals,
                contract=contracts[0] if contracts else None, as_of=dates[0],
                event_class="contract_roll" if rolled else "ordinary",
                says_settlement="settlement" in text.casefold())


def read_block(html: str) -> Reading:
    """The page's edition stamp, the block's kind label, and its soybean card(s)."""
    soup = BeautifulSoup(html, "html.parser")
    edition = page.site_edition(soup)
    sections = soup.select(f'[data-verify-stratum="{STRATUM}"]')
    if len(sections) != 1:
        raise page.PageReadError(f"the page carries {len(sections)} stratum-{STRATUM} blocks, expected one")
    kinds = sections[0].select(".block-head .kind")
    kind = page.visible_text(kinds[0]) if len(kinds) == 1 else ""
    cards: list[Card | Unreadable] = []
    for node in sections[0].select("[data-verify-leg]"):
        labels = node.select(".mc-label")
        if len(labels) != 1:
            cards.append(Unreadable(None, f"a located card shows {len(labels)} labels, expected one"))
            continue
        label = page.visible_text(labels[0]).split(" · ")[0].strip()
        if label.casefold().startswith("sunflower"):
            continue  # same block, not stratum 10: no record
        if not label.casefold().startswith("soybean"):
            cards.append(Unreadable(label, f"card {label!r} names neither soybean nor sunflower"))
            continue
        try:
            cards.append(_read_card(node, label))
        except page.PageReadError as exc:
            cards.append(Unreadable(label, str(exc)))
    if not cards:
        raise page.PageReadError(f"the stratum-{STRATUM} block locates no soybean card (data-verify-leg)")
    return Reading(site_edition=edition, kind=kind, cards=tuple(cards))


# ---------------------------------------------------------------------------
# Grading
# ---------------------------------------------------------------------------
@dataclass(frozen=True)
class _Fx:
    usd_per_zar: float
    day: date


@dataclass(frozen=True)
class _Unread:
    """A source document that could not be had: why, and its typed cause (``record.CAUSES``, #807)."""

    cause: str
    why: str


@dataclass
class _Context:
    page: str
    page_sha256: str
    site_edition: str | None
    tolerances: tolerances.Tolerances
    block: dict[str, Any]
    verifier: str
    verified_at: str
    ledger_edition: str | None
    checked_at: datetime
    files: dict[date, MtmFile | NoFile | _Unread] = field(default_factory=dict)
    rates: ecb.ReferenceRates | _Unread | None = None

    def file(self, day: date) -> MtmFile | NoFile | _Unread:
        if day not in self.files:
            try:
                self.files[day] = parse(fetch(archive_url(day)))
            except SourceUnavailable as exc:
                self.files[day] = _Unread("source down", f"source down: {exc}")
            except XlsDocumentError as exc:
                self.files[day] = _Unread("source unreadable", f"source unreadable: {archive_url(day)}: {exc}")
        return self.files[day]

    def previous_session(self, day: date) -> MtmFile | str | None:
        """The JSE's newest file before ``day`` within a week; a reason when one could not be read."""
        for back in range(1, PREVIOUS_SESSION_DAYS + 1):
            earlier = day - timedelta(days=back)
            if earlier.weekday() >= 5:
                continue  # SAFEX does not trade weekends
            got = self.file(earlier)
            if isinstance(got, _Unread):
                return f"{earlier}: {got.why}"
            if isinstance(got, MtmFile):
                return got if got.session == earlier else f"{earlier}: the file names session {got.session}"
        return None

    def fx(self, day: date) -> _Fx | _Unread:
        if self.rates is None:
            try:
                self.rates = ecb.parse(ecb.fetch(ecb.HIST_90D_URL))
            except ecb.SourceUnavailable as exc:
                self.rates = _Unread("source down", f"ECB rates unavailable: {exc}")
            except ecb.EcbDocumentError as exc:
                self.rates = _Unread("source unreadable", f"ECB rates unavailable: {exc}")
        if isinstance(self.rates, _Unread):
            return self.rates
        for back in range(FX_PRIOR_CAP_DAYS + 1):
            fix = self.rates.by_date.get(day - timedelta(days=back))
            if fix and "USD" in fix and "ZAR" in fix:
                return _Fx(usd_per_zar=fix["USD"] / fix["ZAR"], day=day - timedelta(days=back))
        return _Unread("source unreadable",
                       f"no ECB USD and ZAR fix from {day - timedelta(days=FX_PRIOR_CAP_DAYS)} to {day} "
                       f"(document covers {self.rates.first}..{self.rates.last})")


def verifier_identity() -> str:
    try:
        return identity.verifier_identity(SCRIPT)
    except identity.IdentityError as exc:
        raise SetupError(str(exc)) from exc


def _contract_text(card: Card | None) -> str | None:
    if card is None:
        return None
    if card.contract is None:
        return "none displayed"
    return f"{card.contract} as displayed (graded against the session's headline: largest open interest)"


def _base(ctx: _Context, card: Card | None, **fields: Any) -> record.Record:
    native = ctx.block["native_tolerance"]
    decimals = card.decimals if card else 0
    allowance = ctx.tolerances.native_allowance(ctx.block, decimals)
    defaults: dict[str, Any] = {
        "ledger_edition": ctx.ledger_edition,
        "site_edition": ctx.site_edition,
        "page": ctx.page,
        "page_sha256": ctx.page_sha256,
        "stratum": STRATUM,
        "series": SERIES,
        "displayed_value": card.text if card else None,
        "displayed_unit": UNIT if card else None,
        "observation_date": card.as_of if card else None,
        "contract_or_window": _contract_text(card),
        "fx_date": None,
        "event_class": card.event_class if card else "ordinary",
        "tier": ctx.block["tier"],
        "kind": ctx.block["kind"],
        "source_identity": SOURCE_IDENTITY,
        "source_url": archive_url(date.fromisoformat(card.as_of)) if card else None,
        "source_vintage": None,
        "transport": TRANSPORT,
        "source_value": None,
        "source_unit": UNIT,
        "conversion": None,
        "delta_native": None,
        "delta_usd_mt": None,
        "tolerance": (f"±{allowance:g} {UNIT} (native {native['value']:g}, plus display rounding of a "
                      f"{decimals} dp print)") if card else None,
        "threshold": None,
        "band": None,
        "tolerance_version": ctx.tolerances.stamp,
        "result": "not checked",
        "material": None,
        "disposition": None,
        "explanation": None,
        "owner": None,
        "issue": None,
        "verifier": ctx.verifier,
        "verified_at": ctx.verified_at,
        "publisher": PUBLISHER,
        "cause": None,
    }
    defaults.update(fields)
    return record.Record(**defaults)


def _metadata_fail(ctx: _Context, card: Card, why: str, **fields: Any) -> record.Record:
    return _base(ctx, card, **fields, result="metadata fail", material=True, disposition="unexplained",
                 explanation=why)


def _vintage(file: MtmFile) -> str:
    return (f"file AGR{file.session:%m%d}.xls, header session {file.session}, section '{file.section}'; "
            f"{VINTAGE_NOTE}")


def _sized(ctx: _Context, card: Card, delta: float) -> dict[str, Any] | _Unread:
    """The USD/MT fields of a delta, or why it cannot be sized."""
    fx = ctx.fx(date.fromisoformat(card.as_of))
    if isinstance(fx, _Unread):
        return fx
    prior = "" if fx.day.isoformat() == card.as_of else f", a prior fix {fx.day} (A1, at most {FX_PRIOR_CAP_DAYS} days)"
    return {
        "fx_date": fx.day.isoformat(),
        "delta_usd_mt": round(delta * fx.usd_per_zar, 4),
        "conversion": (f"none in ZAR/MT: compared as printed; USD/MT effect = Δ ZAR/MT × the verifier's own ECB "
                       f"cross {fx.usd_per_zar:.6f} USD per ZAR (USD per EUR ÷ ZAR per EUR) of {fx.day}{prior}"),
    }


def _sized_or_none(ctx: _Context, card: Card, delta: float) -> dict[str, Any]:
    sized = _sized(ctx, card, delta)
    if isinstance(sized, _Unread):
        return {"conversion": f"none in ZAR/MT: compared as printed; USD/MT effect not struck: {sized.why}"}
    return sized


def _carried(ctx: _Context, card: Card, shown: date) -> tuple[MtmFile | None, str | None]:
    """The previous session's file when the card's value equals its mark of the card's contract."""
    previous = ctx.previous_session(shown)
    if isinstance(previous, str):
        return None, f"the previous session could not be read ({previous})"
    if previous is None:
        return None, f"no JSE file in the {PREVIOUS_SESSION_DAYS} days before {shown}"
    month = previous.months.get(card.contract or "")
    if month is not None and within(card.value - month.mtm, ctx.tolerances.native_allowance(ctx.block, card.decimals)):
        return previous, None
    return None, None


def _grade(ctx: _Context, card: Card, kind: str) -> record.Record:
    if _LABEL not in kind or "settlement" in kind.casefold():
        return _metadata_fail(ctx, card, f"label: the block calls its number {kind or 'nothing'!r}, not "
                                         f"{_LABEL!r}; the JSE file holds the exchange's MTM, so a number "
                                         "under another label is not the one this stratum verifies")
    if card.says_settlement:
        return _metadata_fail(ctx, card, "label: the card calls the JSE's mark a settlement; it is the exchange's "
                                         "MTM, and nothing proves it the official settlement (invariant 3)")
    if card.contract is None:
        return _metadata_fail(ctx, card, "contract not identified: the card names no contract, so the session's "
                                         "headline month cannot be checked")
    shown = date.fromisoformat(card.as_of)
    got = ctx.file(shown)
    if isinstance(got, _Unread):
        return _base(ctx, card, explanation=got.why, cause=got.cause)
    if isinstance(got, NoFile):
        due = due_by(shown)
        if ctx.checked_at < due:
            return _base(ctx, card, result="not yet published", explanation=(
                f"the JSE has not posted AGR{shown:%m%d}.xls for {shown}; it is overdue at "
                f"{_utc(due)}. Publication lag is an availability "
                "fact, never a discrepancy"))
        previous, unread = _carried(ctx, card, shown)
        if previous is not None:
            month = previous.months[card.contract]
            return _metadata_fail(
                ctx, card, f"wrong date: the JSE posted no file for {shown}, and the displayed value is its "
                           f"{previous.session} MTM of {card.contract} ({month.mtm:g}), a carried-forward mark "
                           f"re-stamped {shown}",
                source_url=archive_url(previous.session), source_vintage=_vintage(previous),
                source_value=month.mtm, delta_native=round(card.value - month.mtm, 6),
                **_sized_or_none(ctx, card, card.value - month.mtm))
        return _base(ctx, card, explanation=(
            f"source stale, or no session: the JSE archive holds no file for {shown} past its due time "
            f"({_utc(due)}), and the displayed value is not the "
            f"previous session's mark" + (f"; {unread}" if unread else "")), cause="source stale")
    if got.session != shown:
        return _base(ctx, card, explanation=(
            f"source identity: the archive's file for {shown} names session {got.session} in its own header"),
            cause="source unreadable")

    threshold = ctx.tolerances.threshold_usd_mt(ctx.block, PRODUCT)
    allowance = ctx.tolerances.native_allowance(ctx.block, card.decimals)
    headline = got.headline
    found = {"source_vintage": _vintage(got), "threshold": threshold}
    if headline is None:
        return _base(ctx, card, **found, explanation=(
            f"the {shown} file states no open interest for any month, so the headline month cannot be named"),
            cause="source has no figure")
    delta = card.value - headline.mtm
    graded = {**found, "source_value": headline.mtm, "delta_native": round(delta, 6)}
    others = [m for m in got.months.values() if m.code != headline.code and within(card.value - m.mtm, allowance)]
    equal = ", ".join(f"{m.code} MTM {m.mtm:g}" for m in others)
    matches = f"; the displayed value equals the {equal}" if others else ""

    if card.contract != headline.code:
        listed = got.months.get(card.contract)
        shown_month = (f"{card.contract} (open interest {listed.open_interest}, MTM {listed.mtm:g})" if listed
                       else f"{card.contract}, a month the file does not list")
        # A value that is not the shown month's mark on D may be its mark on D-1, re-stamped: say so too.
        previous = None
        if listed is None or not within(card.value - listed.mtm, allowance):
            previous, _ = _carried(ctx, card, shown)
        carried = (f"; the displayed value is also the {previous.session} MTM of {card.contract}, a carried-forward "
                   f"mark re-stamped {shown}") if previous is not None else ""
        return _metadata_fail(
            ctx, card, f"contract mismatch: the headline month on {shown} (largest open interest) is "
                       f"{headline.code} (open interest {headline.open_interest}, MTM {headline.mtm:g}); the page "
                       f"shows {shown_month}{matches}{carried}",
            **graded, **_sized_or_none(ctx, card, delta))

    if within(delta, allowance):
        return _base(ctx, card, **graded, **_sized_or_none(ctx, card, delta), result="pass", material=False)
    sized = _sized(ctx, card, delta)
    if not isinstance(sized, _Unread):
        graded.update(sized)
    if others:
        return _metadata_fail(ctx, card, f"wrong contract: the displayed value misses the {headline.code} MTM "
                                         f"{headline.mtm:g}{matches}", **graded)
    previous, unread = _carried(ctx, card, shown)
    if previous is not None:
        return _metadata_fail(
            ctx, card, f"wrong date: the displayed value misses the {shown} MTM of {headline.code} "
                       f"({headline.mtm:g}) and equals its {previous.session} MTM "
                       f"({previous.months[headline.code].mtm:g}), a carried-forward mark re-stamped {shown}",
            **graded)
    if isinstance(sized, _Unread):
        return _base(ctx, card, **graded, cause=sized.cause, explanation=(
            f"a {delta:+g} ZAR/MT difference from the {headline.code} MTM was found, but its USD/MT size cannot "
            f"be struck to judge materiality: {sized.why}"))
    grade = grade_exact(delta, allowance, [Impact(leg=SERIES, delta_usd_mt=sized["delta_usd_mt"],
                                                  threshold_usd_mt=threshold)])
    where = "above" if grade.material else "within"
    note = f"; wrong date not ruled out: {unread}" if unread else ""
    return _base(ctx, card, **graded, result="discrepancy", material=grade.material, disposition="unexplained",
                 explanation=f"outside the native tolerance; {where} the economic threshold{note}")


def check(
    edition: Path,
    page_name: str = DEFAULT_PAGE,
    *,
    tolerances_path: Path = tolerances.DEFAULT_PATH,
    now: datetime,
    ledger_edition: str | None = None,
) -> list[record.Record]:
    """Grade the located SAFEX soybean card on one page of a built edition."""
    page_path = edition / page_name
    if not page_path.is_file():
        raise SetupError(f"{page_path} is not a file: point --edition at a built site")
    try:
        tol = tolerances.load(tolerances_path)
        block = tol.stratum(STRATUM)
        tol.native_allowance(block, 0)
        tol.threshold_usd_mt(block, PRODUCT)
    except (OSError, KeyError, tolerances.ToleranceFileError) as exc:
        raise SetupError(f"tolerance file: {exc}") from exc
    if block["kind"] != "exact" or block["native_tolerance"].get("unit") != UNIT:
        raise SetupError(f"tolerance file grades stratum {STRATUM} as {block['kind']!r} in "
                         f"{block['native_tolerance'].get('unit')!r}; this check implements exact in {UNIT} only")
    html = page_path.read_bytes()
    ctx = _Context(
        page=page_name, page_sha256=hashlib.sha256(html).hexdigest(), site_edition=None, tolerances=tol,
        block=block, verifier=verifier_identity(),
        verified_at=now.astimezone(timezone.utc).isoformat(timespec="seconds").replace("+00:00", "Z"),
        ledger_edition=ledger_edition, checked_at=now.astimezone(timezone.utc),
    )
    try:
        text = html.decode("utf-8")
        # The price block, withheld (#653) or empty, shows no card: nothing to verify (#792).
        if (empty := page.empty_block(text, BLOCK)) is not None:
            ctx.site_edition = empty[0]
            return [_base(ctx, None, result="nothing to verify", explanation=empty[1].explanation)]
        reading = read_block(text)
    except (page.PageReadError, UnicodeDecodeError) as exc:
        return [_base(ctx, None, explanation=f"page could not be read: {exc}", cause="page unreadable")]
    ctx.site_edition = reading.site_edition
    return [
        _base(ctx, None, explanation=f"page could not be read: {card.reason}", cause="page unreadable")
        if isinstance(card, Unreadable)
        else _grade(ctx, card, reading.kind)
        for card in reading.cards
    ]


def main(argv: Sequence[str] | None = None, *, now: datetime | None = None) -> int:
    parser = argparse.ArgumentParser(prog="python -m verify jse-mtm", description=__doc__.splitlines()[0])
    parser.add_argument("--edition", type=Path, required=True, help="root of a built site (e.g. docs/)")
    parser.add_argument("--page", default=DEFAULT_PAGE, help=f"page under the edition (default {DEFAULT_PAGE})")
    parser.add_argument("--out", type=Path, default=DEFAULT_OUT, help=f"records directory (default {DEFAULT_OUT})")
    parser.add_argument("--tolerances", type=Path, default=tolerances.DEFAULT_PATH)
    parser.add_argument("--ledger-edition", default=None, help="L-YYYY-MM-DD-n, when run inside a ledger pass")
    args = parser.parse_args(argv)

    now = now or datetime.now(timezone.utc)
    try:
        records = check(args.edition, args.page, tolerances_path=args.tolerances, now=now,
                        ledger_edition=args.ledger_edition)
    except (SetupError, OSError) as exc:
        print(f"verify jse-mtm: {exc}", file=sys.stderr)
        return 2
    stamp = now.astimezone(timezone.utc)
    path = record.write(records, args.out / stamp.strftime("%Y-%m-%d"), f"{stamp:%Y%m%dT%H%M%S%fZ}-jse-mtm")
    for row in record.read(path):
        print(f"{row['result']:<17} {row['series']:<24} {row['displayed_value'] or '—':>9} ZAR/MT "
              f"({row['observation_date']}, {row['contract_or_window']}) vs JSE "
              f"{row['source_value'] if row['source_value'] is not None else '—'} Δ {row['delta_native']} · "
              f"{row['delta_usd_mt']} USD/MT{' · ' + row['explanation'] if row['explanation'] else ''}")
    print(f"wrote {path}")
    return 1 if any(r.result == "not checked" for r in records) else 0
