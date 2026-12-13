"""Strata 1b, 5 and 9: the CBOT page's USDA AMS numbers vs the AMS reports (AL7 #646).

Three checks, one page (``markets/cbot.html``), one publisher (USDA AMS):

``ams-gulf`` (stratum 5, tier 1, exact)
    Block 04's US Gulf local leg as printed (USD/bu) against the mean of AMS
    report 3147's Average column for the same delivery slot, ±0.00005 USD/bu;
    and the displayed basis (USD/MT) recomputed from AMS's own numbers — that
    Average less AMS's futures price for the named contract the slot is quoted
    over — ±0.05 USD/MT. The slot, the named contract and the report date are
    identity checks: a miss is a metadata fail at any delta. The fetcher reads
    the same PDF, so the transport says "same document, independent parser".

``ams-zs`` (stratum 1b, tier 2, exact)
    Each displayed named ZS close — block 04's board leg and the crush's bean
    leg — against the "AMS report 3147 futures price" for that contract and
    session (owner, #478: never called a settlement, never attributed to the
    exchange, never used for ZL or ZM). The product reads those closes from
    another publisher, so the AMS PDF is an independent document.

``ams-cash`` (stratum 9, tier 1, exact)
    Each AMS report 3511 cash row in block 03 — ask average, low and high,
    and the premium over the board — against the 3511 PDF row of the same
    product, location and freight terms, converted with the verifier's own
    constants. The week and the board contracts are identity checks. The
    board closes beside each row are not AMS's numbers and are not graded
    here. The fetcher reads MARS; the PDF is an independent document.

Each AMS report sits at one fixed URL serving only the newest issue. A
document older than the page is "not yet published" until it was due, then a
stale source (not checked). A document newer than the page means the issue the
page shows can no longer be had from that URL, so each fetched issue is kept as
a transcript (``verify/ams_archive.py``) and a later census grades from it;
with no transcript of the issue shown: not checked, with that reason.
"""

from __future__ import annotations

import argparse
import hashlib
import sys
from collections.abc import Callable, Sequence
from dataclasses import dataclass
from datetime import date, datetime, time, timedelta, timezone
from pathlib import Path
from statistics import fmean
from typing import Any, Generic, TypeVar
from zoneinfo import ZoneInfo

from bs4 import BeautifulSoup

from verify import ams_archive, ams_page, ams_pdf, identity, record, tolerances
from verify.grade import Impact, grade_exact
from verify.page import PageReadError, site_edition
from verify.units import BU_PER_MT_SOYBEANS, LB_PER_MT, MT_PER_SHORT_TON

SCRIPT = "verify/ams.py"
PUBLISHER = "usda_ams"
DEFAULT_PAGE = ams_page.DEFAULT_PAGE
DEFAULT_OUT = Path("verification/records")
SAME_DOCUMENT = "same document, independent parser"
INDEPENDENT = "independent document"

# The relative residue a conversion through this package's exact constants can
# leave against the product's rounded ones (tests/test_verify_units_tripwire.py
# pins the two within it).
CONVERSION_RESIDUE = 2e-6

CHICAGO = ZoneInfo("America/Chicago")
# AMS posts 3147 each trading day around 13:45–14:30 CT, and 3511 on Fridays
# around 14:30–15:10 CT (LAYERS.md Layers 20 and 30). A document that has not
# moved two hours after the latest of those is stale, never "not yet published".
POSTED_3147 = time(14, 30)
POSTED_3511 = time(15, 10)
OVERDUE_AFTER = timedelta(hours=2)
# The PDFs print a date and no time of day: the record says so (spec #639).
VINTAGE_NOTE = "publication time unknown (the PDF prints its date only)"

STRATUM_GULF, STRATUM_ZS, STRATUM_CASH = "5", "1b", "9"
STRATUM_CRUSH = "7"  # the section the cash rows sit in: block 03, the crush
SERIES_GULF_LEG = "US Gulf soybeans · local leg"
SERIES_GULF_BASIS = "US Gulf soybeans · basis over the board"
SERIES_ZS_BOARD = "ZS · basis block board leg"
SERIES_ZS_BEAN = "ZS · crush bean leg"
SERIES_CASH = "AMS 3511 processor cash"   # the census's label; each row's record names its own

IDENTITY_3147 = "USDA AMS report 3147 (Louisiana and Texas Export Bids), PDF"
IDENTITY_3511 = "USDA AMS report 3511 (National Grain and Oilseed Processor Feedstuff Report), PDF"
SOURCE_IDENTITY_GULF = (
    f"{IDENTITY_3147}: US #2 Soybeans (Bulk), Average column ($/bu) of the slot's rows, and the "
    "AMS report 3147 futures price table (¢/bu) for the contract the slot is quoted over "
    "(the product's fetcher reads the same PDF with its own parser)"
)
SOURCE_IDENTITY_ZS = (
    f"{IDENTITY_3147}: AMS report 3147 futures price table, soybeans row (¢/bu) "
    "(the product reads its closes from another publisher)"
)
SOURCE_IDENTITY_CASH = (
    f"{IDENTITY_3511}: Soybean Meal 46.5-48% ($/short ton) and Soybean Oil (¢/lb; basis in points) "
    "rows (the product's fetcher reads the MARS API, a different document)"
)


class SetupError(RuntimeError):
    """Nothing can be graded: the run itself is misconfigured (exit 2, no record)."""


def verifier_identity() -> str:
    try:
        return identity.verifier_identity(SCRIPT)
    except identity.IdentityError as exc:
        raise SetupError(str(exc)) from exc


def due_3147(day: date) -> datetime:
    """When report 3147 of ``day`` is overdue (UTC)."""
    return (datetime.combine(day, POSTED_3147, CHICAGO) + OVERDUE_AFTER).astimezone(timezone.utc)


def due_3511(week_end: date, published_at: datetime | None) -> datetime:
    """When report 3511 of the week ending ``week_end`` is overdue (UTC).

    The page's own "published … UTC" stamp when it shows one (the issue was
    out then), else the Friday of the week at AMS's usual posting time.
    """
    if published_at is not None:
        return published_at.astimezone(timezone.utc) + OVERDUE_AFTER
    return (datetime.combine(week_end, POSTED_3511, CHICAGO) + OVERDUE_AFTER).astimezone(timezone.utc)


def _utc(moment: datetime) -> str:
    return moment.astimezone(timezone.utc).isoformat(timespec="minutes").replace("+00:00", "Z")


@dataclass(frozen=True)
class _Context:
    stratum: str
    series: str
    page: str
    page_sha256: str
    site_edition: str | None
    source_identity: str
    source_url: str
    transport: str
    tolerances: tolerances.Tolerances
    block: dict[str, Any]
    verifier: str
    verified_at: str
    ledger_edition: str | None
    checked_at: datetime

    def record(self, **fields: Any) -> record.Record:
        defaults: dict[str, Any] = {
            "ledger_edition": self.ledger_edition,
            "site_edition": self.site_edition,
            "page": self.page,
            "page_sha256": self.page_sha256,
            "stratum": self.stratum,
            "series": self.series,
            "displayed_value": None,
            "displayed_unit": None,
            "observation_date": None,
            "contract_or_window": None,
            "fx_date": None,
            "event_class": "ordinary",
            "tier": self.block["tier"],
            "kind": self.block["kind"],
            "source_identity": self.source_identity,
            "source_url": self.source_url,
            "source_vintage": None,
            "transport": self.transport,
            "source_value": None,
            "source_unit": None,
            "conversion": None,
            "delta_native": None,
            "delta_usd_mt": None,
            "tolerance": None,
            "threshold": None,
            "band": None,
            "tolerance_version": self.tolerances.stamp,
            "result": "not checked",
            "material": None,
            "disposition": None,
            "explanation": None,
            "owner": None,
            "issue": None,
            "verifier": self.verifier,
            "verified_at": self.verified_at,
            "publisher": PUBLISHER,
            "cause": None,
        }
        defaults.update(fields)
        return record.Record(**defaults)


@dataclass(frozen=True)
class _Figure:
    """One displayed number and what the record says it is."""

    series: str
    shown: ams_page.Shown
    observation_date: str | None
    contract_or_window: str | None

    def fields(self) -> dict[str, Any]:
        return {"series": self.series, "displayed_value": self.shown.text, "displayed_unit": self.shown.unit,
                "observation_date": self.observation_date, "contract_or_window": self.contract_or_window}


def _validate(tol: tolerances.Tolerances, stratum: str, block: dict[str, Any]) -> None:
    """Read every tolerance value a grade will read, so a malformed file fails before any record."""
    if stratum == STRATUM_GULF:
        native = block["native_tolerance"]
        for part, unit in (("leg", "USD/bu"), ("basis_recompute", "USD/MT")):
            if native[part]["unit"] != unit or not isinstance(native[part]["value"], (int, float)):
                raise ValueError(f"native_tolerance {part} must be a number in {unit}, got {native[part]!r}")
        tol.threshold_usd_mt(block, "bean")
        return
    tol.native_allowance(block, 1, conversion=0.0)
    products = ("bean",) if stratum == STRATUM_ZS else ("meal", "oil")
    for product in products:
        tol.threshold_usd_mt(block, product)


def _context(edition: Path, page_name: str, stratum: str, series: str, *, source_identity: str,
             source_url: str, transport: str, tolerances_path: Path, now: datetime,
             ledger_edition: str | None) -> tuple[_Context, str]:
    page_path = edition / page_name
    if not page_path.is_file():
        raise SetupError(f"{page_path} is not a file: point --edition at a built site")
    try:
        tol = tolerances.load(tolerances_path)
        block = tol.for_series(stratum, series)
    except (OSError, tolerances.ToleranceFileError) as exc:
        raise SetupError(f"tolerance file: {exc}") from exc
    if block["kind"] != "exact":
        raise SetupError(f"tolerance file grades stratum {stratum} as {block['kind']!r}; this check is exact only")
    try:
        _validate(tol, stratum, block)
    except (KeyError, TypeError, ValueError, tolerances.ToleranceFileError) as exc:
        raise SetupError(f"tolerance file: stratum {stratum}: {exc!r}") from exc
    raw = page_path.read_bytes()
    try:
        html = raw.decode("utf-8")
    except UnicodeDecodeError as exc:
        raise SetupError(f"{page_path} is not UTF-8: {exc}") from exc
    try:
        stamp: str | None = site_edition(BeautifulSoup(html, "html.parser"))
    except PageReadError:
        stamp = None
    ctx = _Context(
        stratum=stratum, series=series, page=page_name, page_sha256=hashlib.sha256(raw).hexdigest(),
        site_edition=stamp, source_identity=source_identity, source_url=source_url, transport=transport,
        tolerances=tol, block=block, verifier=verifier_identity(),
        verified_at=now.astimezone(timezone.utc).isoformat(timespec="seconds").replace("+00:00", "Z"),
        ledger_edition=ledger_edition, checked_at=now.astimezone(timezone.utc),
    )
    return ctx, html


def _withheld(ctx: _Context, figures: Sequence[_Figure], result: str, explanation: str, cause: str | None = None,
              **fields: Any) -> list[record.Record]:
    """One ungraded record per figure (or one for the check when no figure was read).

    ``cause``: the typed cause of a ``not checked`` result (``record.CAUSES``, #807), else None.
    """
    extra = {"material": True, "disposition": "unexplained"} if result == "metadata fail" else {}
    if not figures:
        return [ctx.record(result=result, explanation=explanation, cause=cause, **extra, **fields)]
    return [ctx.record(**figure.fields(), result=result, explanation=explanation, cause=cause, **extra, **fields)
            for figure in figures]


def _availability(shown: date, document: date, due: datetime, now: datetime,
                  report: str) -> tuple[str, str, str | None] | None:
    """None when the document is the issue the page shows; else the result, why, and a not-checked's cause."""
    if document == shown:
        return None
    if document > shown:
        return ("not checked",
                f"source moved on: the fixed AMS URL now serves report {report} of {document}, but the page "
                f"shows the issue of {shown}; AMS serves only its newest issue there, and the verifier holds no "
                "transcript of the issue shown (no census fetched it while it was current)", "source moved on")
    if now >= due:
        return ("not checked",
                f"source stale: the fixed AMS URL serves report {report} of {document}, but the issue of {shown} "
                f"that the page shows was due by {_utc(due)}; a stale or cached copy", "source stale")
    return ("not yet published",
            f"the fixed AMS URL serves report {report} of {document}; the page shows the issue of {shown}, "
            f"not yet posted (due by {_utc(due)})", None)


_Report = TypeVar("_Report", ams_pdf.Report3147, ams_pdf.Report3511)


@dataclass(frozen=True)
class _Issue(Generic[_Report]):
    """One AMS issue a check grades against: the live fetch, or a transcript of an earlier one."""

    report: _Report
    transcript: ams_archive.Transcript | None

    def cited(self) -> str:
        return f"; {self.transcript.cite()}" if self.transcript is not None else ""


class _Reports(Generic[_Report]):
    """The issues of one AMS report a check can read: the fixed URL's newest, and the transcripts.

    The live fetch is transcribed as it is read (``verify.ams_archive``), so a
    later census can grade the issue after the fixed URL has moved on.
    """

    def __init__(self, report: str, parse: Callable[[list[str]], _Report], key: Callable[[_Report], date], *,
                 document: bytes | None, url: str, sources: ams_archive.Sources | None, now: datetime) -> None:
        self._name: str = report
        self._parse: Callable[[list[str]], _Report] = parse
        self._key: Callable[[_Report], date] = key
        self._sources = sources
        self.live: _Issue[_Report] | None = None
        self.live_error: str | None = None
        self.live_cause: str | None = None  # "source down" | "source unreadable" with live_error (#807)
        self._live_sha: str | None = None
        try:
            body = document if document is not None else ams_pdf.fetch(url)
            lines = ams_pdf.lines_of(body)
            live = parse(lines)
        except ams_pdf.SourceUnavailable as exc:
            self.live_error, self.live_cause = f"source down: {exc}", "source down"
            return
        except ams_pdf.AmsDocumentError as exc:
            self.live_error, self.live_cause = f"source unreadable: {exc}", "source unreadable"
            return
        self.live = _Issue(live, None)
        self._live_sha = hashlib.sha256(body).hexdigest()
        ams_archive.save(sources, report, key(live).isoformat(), document=body, lines=lines, url=url,
                         fetched_at=now)

    def find(self, day: date) -> _Issue[_Report] | None:
        """The issue of ``day``: a Final before a preliminary one, then the latest fetched; None if never seen.

        Raises ``ams_archive.TranscriptError`` on a transcript that cannot be read as that issue.
        """
        candidates: list[_Issue[_Report]] = []
        for transcript in ams_archive.issue(self._sources, self._name, day.isoformat()):
            if transcript.pdf_sha256 == self._live_sha:
                continue
            try:
                report = self._parse(list(transcript.lines))
            except ams_pdf.AmsDocumentError as exc:
                raise ams_archive.TranscriptError(f"transcript sources/{transcript.path}: {exc}") from exc
            if self._key(report) != day:
                raise ams_archive.TranscriptError(f"transcript sources/{transcript.path} reads as the issue of "
                                                  f"{self._key(report)}, not {day}")
            candidates.append(_Issue(report, transcript))
        if self.live is not None and self._key(self.live.report) == day:
            candidates.append(self.live)  # the newest fetch of all
        if not candidates:
            return None
        return max(enumerate(candidates), key=lambda pair: (_is_final(pair[1].report), pair[0]))[1]

    def missing(self, day: date, due: datetime, now: datetime) -> tuple[str, str, str | None]:
        """Why no issue of ``day`` can be graded: the result, why, and a not-checked's cause (#807)."""
        if self.live is None:
            assert self.live_error is not None and self.live_cause is not None
            # The fetch failed: that is the gap; a transcript would only have bridged it.
            return ("not checked", f"{self.live_error}; and the verifier holds no transcript of the issue of {day}",
                    self.live_cause)
        late = _availability(day, self._key(self.live.report), due, now, self._name)
        assert late is not None, "a live issue of the day would have been found"
        return late


def _is_final(report: ams_pdf.Report3147 | ams_pdf.Report3511) -> bool:
    return getattr(report, "vintage", "Final") == "Final"


def _reports_3147(document: bytes | None, url: str, sources: ams_archive.Sources | None,
                  now: datetime) -> _Reports[ams_pdf.Report3147]:
    return _Reports("3147", ams_pdf.parse_3147_lines, lambda r: r.report_date, document=document, url=url,
                    sources=sources, now=now)


def _graded(ctx: _Context, figure: _Figure, *, source_value: float, source_unit: str, source_usd: float,
            delta_native: float, allowance: float, tolerance_text: str, delta_usd_mt: float, threshold: float,
            conversion: str, vintage: str, leg: str) -> record.Record:
    grade = grade_exact(delta_native, allowance,
                        [Impact(leg=leg, delta_usd_mt=delta_usd_mt, threshold_usd_mt=threshold)])
    fields: dict[str, Any] = {
        **figure.fields(),
        "source_value": round(source_value, 6),
        "source_unit": source_unit,
        "source_vintage": vintage,
        "conversion": conversion,
        "delta_native": round(delta_native, 8),
        "delta_usd_mt": round(delta_usd_mt, 4),
        "tolerance": tolerance_text,
        "threshold": threshold,
    }
    if grade.result == "pass":
        return ctx.record(**fields, result="pass", material=False)
    where = "above" if grade.material else "within"
    return ctx.record(**fields, result="discrepancy", material=grade.material, disposition="unexplained",
                      explanation=f"outside the native tolerance ({source_usd:.4f} USD/MT from AMS); "
                                  f"{where} the economic threshold")


def _usd_tolerance(ctx: _Context, shown: ams_page.Shown, source_usd: float) -> tuple[float, str]:
    residue = abs(source_usd) * CONVERSION_RESIDUE
    allowance = ctx.tolerances.native_allowance(ctx.block, shown.decimals, conversion=residue)
    native = ctx.block["native_tolerance"]
    return allowance, (f"±{allowance:.6g} USD/MT (native {native['value']:g} {native['unit']}, plus {native['plus']}: "
                       f"{shown.decimals} dp display, conversion residue {residue:.2g})")


# ---------------------------------------------------------------------------
# Report 3147 slots, read with the verifier's own rule
# ---------------------------------------------------------------------------
_HALVES = {"¹": "1st half", "²": "2nd half"}


def slot_label(slot: str, report_date: date) -> str:
    """The page's label for an AMS 3147 slot: "Current" → "Current (prompt)",
    "Jan" → "Jan 2027", "Dec²" → "Dec 2026 2nd half" (a slot month is the next
    one at or after the report's month)."""
    if slot == "Current":
        return "Current (prompt)"
    half = _HALVES.get(slot[-1]) if slot else None
    month_text = slot[:-1] if half else slot
    if month_text not in ams_pdf.MONTH_ABBR:
        raise ams_pdf.AmsDocumentError(f"3147 slot {slot!r} is neither 'Current' nor a month")
    month = ams_pdf.MONTH_ABBR.index(month_text) + 1
    label = f"{month_text} {ams_pdf.contract_year(month, report_date)}"
    return f"{label} {half}" if half else label


def _zs_symbol(code: str, as_of: date) -> str:
    return f"ZS{code}{ams_pdf.contract_year(ams_pdf.MONTH_CODES[code], as_of) % 100:02d}"


# ---------------------------------------------------------------------------
# ams-gulf — stratum 5
# ---------------------------------------------------------------------------
def check_gulf(edition: Path, page_name: str = DEFAULT_PAGE, *, document: bytes | None, url: str,
               tolerances_path: Path, now: datetime, ledger_edition: str | None = None,
               sources: ams_archive.Sources | None = None) -> list[record.Record]:
    """Grade block 04's US Gulf local leg and basis against AMS report 3147."""
    ctx, html = _context(edition, page_name, STRATUM_GULF, SERIES_GULF_LEG, source_identity=SOURCE_IDENTITY_GULF,
                         source_url=url, transport=SAME_DOCUMENT, tolerances_path=tolerances_path, now=now,
                         ledger_edition=ledger_edition)
    try:
        reading = ams_page.read_basis(html)
    except PageReadError as exc:
        return _withheld(ctx, [], "not checked", f"page could not be read: {exc}", "page unreadable")
    if isinstance(reading, ams_page.BasisWithheld):
        # The product struck no basis (e.g. no same-session board, invariant 8):
        # no number is shown, so none is graded and none is retried (#791).
        return _withheld(ctx, [], "nothing to verify", reading.empty.explanation)
    slot = f"{reading.window} · over {reading.board_contract}" if reading.board_contract else reading.window
    figures = [
        _Figure(SERIES_GULF_LEG, reading.local_native, reading.observation_date, slot),
        _Figure(SERIES_GULF_BASIS, reading.basis, reading.observation_date, slot),
    ]
    if reading.stratum != STRATUM_GULF:
        return _withheld(ctx, figures, "not checked",
                         f"the page locates the basis block under stratum {reading.stratum}, not {STRATUM_GULF}",
                         "page unreadable")
    if reading.local_native.unit != "USD/bu":
        return _withheld(ctx, figures, "not checked",
                         f"the local leg is printed in {reading.local_native.unit}, not USD/bu", "page unreadable")
    if reading.board_contract is None:
        return _withheld(ctx, figures, "not checked",
                         "the basis names no board contract, so its slot's contract cannot be checked",
                         "page unreadable")
    reports = _reports_3147(document, url, sources, ctx.checked_at)
    shown = date.fromisoformat(reading.observation_date)
    try:
        found = reports.find(shown)
    except ams_archive.TranscriptError as exc:
        # The transcript is the verifier's own archive (verification/sources): its failure is ours (#807).
        return _withheld(ctx, figures, "not checked", f"verifier cannot grade: {exc}", "verifier cannot grade")
    if found is None:
        live_vintage = (f"the fixed URL serves report 3147 of {reports.live.report.report_date} "
                        f"({reports.live.report.vintage}); {VINTAGE_NOTE}") if reports.live else None
        return _withheld(ctx, figures, *reports.missing(shown, due_3147(shown), ctx.checked_at),
                         source_vintage=live_vintage)
    report = found.report
    vintage = f"report 3147 of {report.report_date} ({report.vintage}); {VINTAGE_NOTE}{found.cited()}"

    try:
        quotes = [q for q in report.soybeans if slot_label(q.slot, report.report_date) == reading.window]
    except ams_pdf.AmsDocumentError as exc:
        return _withheld(ctx, figures, "not checked", f"source unreadable: {exc}", "source unreadable",
                         source_vintage=vintage)
    if not quotes:
        listed = " (listed with every quote cell blank)" if any(
            slot_label(s, report.report_date) == reading.window for s in report.unquoted_slots) else ""
        return _withheld(ctx, figures, "metadata fail",
                         f"wrong delivery slot: the page prints a {reading.window} local leg, but AMS report 3147 "
                         f"of {report.report_date} quotes no soybean row for that slot{listed}",
                         source_vintage=vintage)
    if len(quotes) != reading.local_quotes:
        return _withheld(ctx, figures, "metadata fail",
                         f"the page's {reading.window} leg is a mean of {reading.local_quotes} quote(s), but AMS "
                         f"report 3147 of {report.report_date} prints {len(quotes)} soybean row(s) for that slot",
                         source_vintage=vintage)
    contracts = sorted({_zs_symbol(leg.code, report.report_date) for q in quotes for leg in q.basis})
    if contracts != [reading.board_contract]:
        return _withheld(ctx, figures, "metadata fail",
                         f"wrong contract: the page strikes the {reading.window} basis over "
                         f"{reading.board_contract}, but AMS report 3147 quotes that slot over "
                         f"{' and '.join(contracts)}", source_vintage=vintage)
    futures = report.zs_by_symbol().get(reading.board_contract)
    average = fmean(q.average for q in quotes)
    averages = " and ".join(f"{q.average:.4f}" for q in quotes)
    threshold = ctx.tolerances.threshold_usd_mt(ctx.block, "bean")
    native = ctx.block["native_tolerance"]

    leg_tol = float(native["leg"]["value"])
    leg_delta = reading.local_native.value - average
    records = [_graded(
        ctx, figures[0], source_value=average, source_unit="USD/bu", source_usd=average * BU_PER_MT_SOYBEANS,
        delta_native=leg_delta, allowance=leg_tol,
        tolerance_text=f"±{leg_tol:g} USD/bu (stratum 5 leg tolerance: the leg's 4 dp display rounding)",
        delta_usd_mt=leg_delta * BU_PER_MT_SOYBEANS, threshold=threshold,
        conversion=(f"mean of AMS Average {averages} $/bu over the slot's {len(quotes)} row(s); USD/MT effect "
                    f"= Δ USD/bu × {BU_PER_MT_SOYBEANS:.5f} bu/MT"),
        vintage=vintage, leg="US Gulf soybeans local leg",
    )]
    if futures is None:
        records.append(ctx.record(
            **figures[1].fields(), result="unverifiable", source_vintage=vintage,
            explanation=f"the AMS report 3147 futures price table of {report.report_date} lists "
                        f"{', '.join(z.symbol for z in report.zs)}, not {reading.board_contract}: the basis cannot "
                        "be recomputed from AMS's numbers"))
        return records
    basis_tol = float(native["basis_recompute"]["value"])
    source_basis = (average - futures.cents_per_bu / 100.0) * BU_PER_MT_SOYBEANS
    basis_delta = reading.basis.value - source_basis
    records.append(_graded(
        ctx, figures[1], source_value=source_basis, source_unit="USD/MT", source_usd=source_basis,
        delta_native=basis_delta, allowance=basis_tol,
        tolerance_text=f"±{basis_tol:g} USD/MT (stratum 5 basis recompute)",
        delta_usd_mt=basis_delta, threshold=threshold,
        conversion=(f"(mean AMS Average {average:.5f} $/bu − AMS report 3147 futures price "
                    f"{reading.board_contract} {futures.cents_per_bu:.2f} ¢/bu ÷ 100) × "
                    f"{BU_PER_MT_SOYBEANS:.5f} bu/MT"),
        vintage=vintage, leg="US Gulf soybeans basis",
    ))
    return records


# ---------------------------------------------------------------------------
# ams-zs — stratum 1b
# ---------------------------------------------------------------------------
def _zs_figures(html: str) -> tuple[list[tuple[_Figure, str]], list[tuple[str, str]], list[str]]:
    """Every named ZS close on the page with its contract, (series, why) for each block unread, and each
    block's own empty state (its explanation)."""
    figures: list[tuple[_Figure, str]] = []
    unread: list[tuple[str, str]] = []
    empty: list[str] = []
    try:
        basis = ams_page.read_basis(html)
        # A withheld basis block shows no board leg (#791): nothing of it to grade.
        if isinstance(basis, ams_page.BasisWithheld):
            empty.append(basis.empty.explanation)
        elif basis.board_contract is not None and basis.board_contract.startswith("ZS"):
            figures.append((_Figure(SERIES_ZS_BOARD, basis.board, basis.observation_date, basis.board_contract),
                            basis.board_contract))
    except PageReadError as exc:
        unread.append((SERIES_ZS_BOARD, f"basis block: {exc}"))
    try:
        crush = ams_page.read_crush(html)
        if crush.empty is not None:
            empty.append(crush.empty.explanation)
        for leg in crush.legs:
            # Owner, #478: AMS's table is never used for ZL or ZM.
            if leg.contract.startswith("ZS"):
                figures.append((_Figure(SERIES_ZS_BEAN, leg.shown, crush.observation_date, leg.contract),
                                leg.contract))
    except PageReadError as exc:
        unread.append((SERIES_ZS_BEAN, f"crush block: {exc}"))
    return figures, unread, empty


def check_zs(edition: Path, page_name: str = DEFAULT_PAGE, *, document: bytes | None, url: str,
             tolerances_path: Path, now: datetime, ledger_edition: str | None = None,
             sources: ams_archive.Sources | None = None) -> list[record.Record]:
    """Grade each named ZS close on the page against the AMS report 3147 futures price."""
    ctx, html = _context(edition, page_name, STRATUM_ZS, SERIES_ZS_BOARD, source_identity=SOURCE_IDENTITY_ZS,
                         source_url=url, transport=INDEPENDENT, tolerances_path=tolerances_path, now=now,
                         ledger_edition=ledger_edition)
    figures, unread, empty = _zs_figures(html)
    records = [ctx.record(series=series, result="not checked", explanation=f"page could not be read: {why}",
                          cause="page unreadable") for series, why in unread]
    if not figures:
        if not records:
            records.append(ctx.record(result="nothing to verify",
                                      explanation="; ".join(["the page shows no named ZS close", *empty])))
        return records
    reports = _reports_3147(document, url, sources, ctx.checked_at)
    threshold = ctx.tolerances.threshold_usd_mt(ctx.block, "bean")
    for figure, contract in figures:
        if figure.observation_date is None:
            records += _withheld(ctx, [figure], "not checked", "the page states no session for this close",
                                 "page unreadable")
            continue
        session = date.fromisoformat(figure.observation_date)
        try:
            found = reports.find(session)
        except ams_archive.TranscriptError as exc:
            # The transcript is the verifier's own archive (verification/sources): its failure is ours (#807).
            records += _withheld(ctx, [figure], "not checked", f"verifier cannot grade: {exc}", "verifier cannot grade")
            continue
        if found is None:
            records += _withheld(ctx, [figure], *reports.missing(session, due_3147(session), ctx.checked_at))
            continue
        report = found.report
        vintage = (f"report 3147 of {report.report_date} ({report.vintage}), futures price table as of "
                   f"{report.futures_as_of}; {VINTAGE_NOTE}{found.cited()}")
        table = report.zs_by_symbol()
        if report.vintage != "Final":
            # A preliminary issue's futures table can be an earlier snapshot
            # than the close (LAYERS.md Layer 20, 2026-07-30): only a Final grades.
            overdue = ctx.checked_at >= due_3147(session)
            records += _withheld(
                ctx, [figure], "not checked" if overdue else "not yet published",
                (f"source stale: report 3147 of {session} is still a {report.vintage} issue past "
                 f"{_utc(due_3147(session))}" if overdue else
                 f"report 3147 of {session} is a {report.vintage} issue; its futures price table is graded "
                 "only once AMS posts the Final"), "source stale" if overdue else None, source_vintage=vintage)
            continue
        price = table.get(contract)
        if price is None:
            records += _withheld(ctx, [figure], "unverifiable",
                                 f"the AMS report 3147 futures price table lists "
                                 f"{', '.join(table)}, not {contract}", source_vintage=vintage)
            continue
        source_usd = price.cents_per_bu / 100.0 * BU_PER_MT_SOYBEANS
        allowance, tolerance_text = _usd_tolerance(ctx, figure.shown, source_usd)
        delta = figure.shown.value - source_usd
        records.append(_graded(
            ctx, figure, source_value=price.cents_per_bu, source_unit="¢/bu", source_usd=source_usd,
            delta_native=delta, allowance=allowance, tolerance_text=tolerance_text, delta_usd_mt=delta,
            threshold=threshold, vintage=vintage, leg=f"{contract} close",
            conversion=(f"AMS report 3147 futures price {contract} ({price.label}) {price.cents_per_bu:.2f} ¢/bu "
                        f"÷ 100 × {BU_PER_MT_SOYBEANS:.5f} bu/MT = {source_usd:.4f} USD/MT"),
        ))
    return records


# ---------------------------------------------------------------------------
# ams-cash — stratum 9
# ---------------------------------------------------------------------------
_SECTION_OF = {"meal": ams_pdf.SECTION_MEAL, "oil": ams_pdf.SECTION_OIL}
_BOARD_OF = {"meal": "ZM", "oil": "ZL"}
_TERMS_WORDS = {"FOB": "fob", "delivered": "delivered"}


def _page_terms(text: str) -> frozenset[str]:
    """The page's "FOB · truck/rail" as words; anything else is not a terms cell."""
    terms, sep, modes = text.partition(" · ")
    if not sep or terms not in _TERMS_WORDS or not modes:
        raise PageReadError(f"cash terms {text!r} are not 'FOB · …' or 'delivered · …'")
    return frozenset({_TERMS_WORDS[terms], *modes.split("/")})


def _to_usd_mt(product: str, value: float, *, basis: bool) -> tuple[float, str]:
    """AMS's printed number in USD/MT, and how: oil ¢/lb (basis in points), meal $/short ton."""
    if product == "oil":
        cents = value / 100.0 if basis else value
        what = f"{value:g} points = {cents:g} ¢/lb" if basis else f"{value:g} ¢/lb"
        return cents / 100.0 * LB_PER_MT, f"{what} ÷ 100 × {LB_PER_MT:.5f} lb/MT"
    return value / MT_PER_SHORT_TON, f"{value:g} $/short ton ÷ {MT_PER_SHORT_TON:.8f} MT/short ton"


def check_cash(edition: Path, page_name: str = DEFAULT_PAGE, *, document: bytes | None, url: str,
               tolerances_path: Path, now: datetime, ledger_edition: str | None = None,
               sources: ams_archive.Sources | None = None) -> list[record.Record]:
    """Grade each AMS 3511 cash row of block 03 against the 3511 PDF."""
    ctx, html = _context(edition, page_name, STRATUM_CASH, SERIES_CASH, source_identity=SOURCE_IDENTITY_CASH,
                         source_url=url, transport=INDEPENDENT, tolerances_path=tolerances_path, now=now,
                         ledger_edition=ledger_edition)
    try:
        crush = ams_page.read_crush(html)
    except PageReadError as exc:
        return _withheld(ctx, [], "not checked", f"page could not be read: {exc}", "page unreadable")
    if crush.empty is not None:
        return _withheld(ctx, [], "nothing to verify", crush.empty.explanation)
    panel = crush.cash
    if panel is None:
        return _withheld(ctx, [], "nothing to verify", "the page shows no AMS report 3511 cash rows")
    week = f"{panel.week_start} – {panel.week_end}"
    rows: list[tuple[ams_page.CashRow, str, list[tuple[_Figure, str]]]] = []
    for row in panel.rows:
        name = f"{row.product} · {row.location} · {row.terms}"
        try:
            product = ctx.tolerances.product_of(row.product)
        except tolerances.UnknownProductError as exc:
            return _withheld(ctx, [], "not checked", f"no economic threshold applies: {exc}",
                             "verifier cannot grade")
        cells = [("ask avg", row.ask_avg), ("ask low", row.ask_low), ("ask high", row.ask_high),
                 ("premium low", row.premium_low), ("premium high", row.premium_high)]
        rows.append((row, product, [(_Figure(f"{name} · {what}", shown, panel.week_end, f"week {week}"), what)
                                    for what, shown in cells if shown is not None]))
    every = [figure for _, _, figures in rows for figure, _ in figures]
    if crush.stratum != STRATUM_CRUSH:
        return _withheld(ctx, every, "not checked",
                         f"the page locates the crush under stratum {crush.stratum}, not {STRATUM_CRUSH}",
                         "page unreadable")
    reports: _Reports[ams_pdf.Report3511] = _Reports(
        "3511", ams_pdf.parse_3511_lines, lambda r: r.week_end, document=document, url=url, sources=sources,
        now=ctx.checked_at)
    start, end = date.fromisoformat(panel.week_start), date.fromisoformat(panel.week_end)
    try:
        found = reports.find(end)
    except ams_archive.TranscriptError as exc:
        # The transcript is the verifier's own archive (verification/sources): its failure is ours (#807).
        return _withheld(ctx, every, "not checked", f"verifier cannot grade: {exc}", "verifier cannot grade")
    if found is None:
        return _withheld(ctx, every, *reports.missing(end, due_3511(end, panel.published_at), ctx.checked_at))
    report = found.report
    notes = f"; notes: {' / '.join(report.notes)}" if report.notes else ""
    vintage = (f"report 3511 for {report.week_start} – {report.week_end}, issued {report.issued}{notes}; "
               f"{VINTAGE_NOTE}{found.cited()}")
    if report.week_start != start:
        return _withheld(ctx, every, "metadata fail",
                         f"wrong week: the page's week {week} ends with AMS report 3511's, which starts "
                         f"{report.week_start}", source_vintage=vintage)

    records: list[record.Record] = []
    for row, product, figures in rows:
        try:
            terms = _page_terms(row.terms)
        except PageReadError as exc:
            records += _withheld(ctx, [f for f, _ in figures], "not checked", f"page could not be read: {exc}",
                                 "page unreadable")
            continue
        matches = [q for q in report.quotes if q.section == _SECTION_OF[product] and q.region == row.location
                   and q.terms == terms and q.price is not None]
        if len(matches) != 1:
            why = ("prints no" if not matches else f"prints {len(matches)}")
            records += _withheld(ctx, [f for f, _ in figures], "metadata fail" if not matches else "not checked",
                                 f"AMS report 3511 for {week} {why} {_SECTION_OF[product]} row for "
                                 f"{row.location}, {row.terms}", None if not matches else "verifier cannot grade",
                                 source_vintage=vintage)
            continue
        (quote,) = matches
        board = sorted({f"{_BOARD_OF[product]}{leg.code}"
                        f"{ams_pdf.contract_year(leg.month, report.week_start) % 100:02d}"
                        for leg in (quote.basis or ())})
        threshold = ctx.tolerances.threshold_usd_mt(ctx.block, product)
        assert quote.price is not None
        printed: dict[str, float | None] = {
            "ask avg": quote.average, "ask low": quote.price[0], "ask high": quote.price[1],
            "premium low": quote.basis[0].value if quote.basis else None,
            "premium high": quote.basis[1].value if quote.basis else None,
        }
        for figure, what in figures:
            source = printed[what]
            premium = what.startswith("premium")
            if source is None:
                records += _withheld(ctx, [figure], "metadata fail",
                                     f"the page shows a {what}, but AMS report 3511's {row.location} "
                                     f"{quote.freight} row prints none", source_vintage=vintage)
                continue
            if premium and board != sorted(row.board_contracts):
                records += _withheld(ctx, [figure], "metadata fail",
                                     f"wrong board contract: the page strikes the premium over "
                                     f"{' and '.join(row.board_contracts) or 'no contract'}, but AMS report 3511 "
                                     f"quotes the row's basis over {' and '.join(board) or 'none'}",
                                     source_vintage=vintage)
                continue
            source_usd, how = _to_usd_mt(product, source, basis=premium)
            allowance, tolerance_text = _usd_tolerance(ctx, figure.shown, source_usd)
            delta = figure.shown.value - source_usd
            unit = ("points" if premium else "¢/lb") if product == "oil" else "$/short ton"
            records.append(_graded(
                ctx, figure, source_value=source, source_unit=unit, source_usd=source_usd,
                delta_native=delta, allowance=allowance, tolerance_text=tolerance_text, delta_usd_mt=delta,
                threshold=threshold, vintage=vintage, leg=f"{row.product} {row.location}",
                conversion=f"AMS report 3511 {quote.freight} {what.replace('premium', 'basis')} {how} = "
                           f"{source_usd:.4f} USD/MT",
            ))
    return records


# ---------------------------------------------------------------------------
# CLI
# ---------------------------------------------------------------------------
CHECKS: dict[str, tuple[Callable[..., list[record.Record]], str]] = {
    "gulf": (check_gulf, ams_pdf.URL_3147),
    "zs": (check_zs, ams_pdf.URL_3147),
    "cash": (check_cash, ams_pdf.URL_3511),
}


def main(argv: Sequence[str] | None = None, *, now: datetime | None = None) -> int:
    parser = argparse.ArgumentParser(prog="python -m verify ams", description=__doc__.splitlines()[0])
    parser.add_argument("which", choices=sorted(CHECKS), help="gulf (stratum 5), zs (1b) or cash (9)")
    parser.add_argument("--edition", type=Path, required=True, help="root of a built site (e.g. docs/)")
    parser.add_argument("--page", default=DEFAULT_PAGE, help=f"page under the edition (default {DEFAULT_PAGE})")
    parser.add_argument("--pdf", type=Path, help="a saved AMS PDF instead of the live document")
    parser.add_argument("--sources", type=Path, default=None,
                        help="a transcripts root (verification/sources): read, and new issues written there")
    parser.add_argument("--out", type=Path, default=DEFAULT_OUT, help=f"records directory (default {DEFAULT_OUT})")
    parser.add_argument("--tolerances", type=Path, default=tolerances.DEFAULT_PATH)
    parser.add_argument("--ledger-edition", default=None, help="L-YYYY-MM-DD-n, when run inside a ledger pass")
    args = parser.parse_args(argv)

    now = now or datetime.now(timezone.utc)
    run, live_url = CHECKS[args.which]
    try:
        document = args.pdf.read_bytes() if args.pdf else None
        url = f"saved copy: {args.pdf.name}" if args.pdf else live_url
        sources = ams_archive.Sources(read=(args.sources,), write=args.sources) if args.sources else None
        records = run(args.edition, args.page, document=document, url=url, tolerances_path=args.tolerances,
                      now=now, ledger_edition=args.ledger_edition, sources=sources)
    except (SetupError, OSError) as exc:
        print(f"verify ams {args.which}: {exc}", file=sys.stderr)
        return 2
    stamp = now.astimezone(timezone.utc)
    path = record.write(records, args.out / stamp.strftime("%Y-%m-%d"), f"{stamp:%Y%m%dT%H%M%S%fZ}-ams-{args.which}")
    for row in record.read(path):
        print(f"{row['result']:<17} {row['series']} {row['displayed_value'] or '—'} {row['displayed_unit'] or ''} "
              f"vs AMS {row['source_value'] if row['source_value'] is not None else '—'} {row['source_unit'] or ''} "
              f"Δ {row['delta_usd_mt']} USD/MT{' · ' + row['explanation'] if row['explanation'] else ''}")
    print(f"wrote {path}")
    return 1 if any(r.result == "not checked" for r in records) else 0
