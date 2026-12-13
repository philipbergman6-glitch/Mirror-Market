"""Stratum 3: the CEPEA Paraná and Paranaguá indicators vs CEPEA's own XLS series (AL5 #644).

Tier 1, exact, in BRL. CEPEA/ESALQ is the publisher of record for both
indicators. The product's fetcher reads CEPEA's indicator HTML page
(``soja.aspx``); this reads a different document of the same publisher, the
full series XLS (``series/soja.aspx?id=12`` Paraná, ``?id=92`` Paranaguá),
with its own parser and its own sack constant (``verify.units``).

Each card's indicator is read from its **visible** text: a card naming Paraná
is graded against the Paraná series, one naming Paranaguá against Paranaguá,
and a card naming neither or both is not checked. The two indicators sit ~4 %
apart, so a positional mix-up looks plausible; a card that misses its own
indicator but matches the other one's print for the same date is a
**metadata fail** (indicator swap), material at any delta. A date CEPEA
printed nothing for is a metadata fail too (wrong date).

The tolerance is CEPEA's own rounding, ±0.005 R$/sc (it prints 2 dp), plus our
display rounding of the BRL/MT home print carried back into sacks. The USD
leg is graded under stratum 6; here USD only sizes a delta against the
economic threshold, at the rate the card itself struck (its USD/MT print over
its BRL/MT print).

Attribution: the committed ``source_value`` is credited "CEPEA (CC BY-NC 4.0)"
(``verify.publishers``). Licensing never gates data (owner rule 2026-12-01):
nothing here withholds a value.
"""

from __future__ import annotations

import argparse
import hashlib
import re
import sys
import time as time_module
import unicodedata
import urllib.error
import urllib.request
from collections.abc import Sequence
from dataclasses import dataclass, replace
from datetime import date, datetime, time, timedelta, timezone
from pathlib import Path
from typing import Any
from zoneinfo import ZoneInfo

import xlrd
from bs4 import BeautifulSoup, Tag

from verify import identity, page, record, tolerances, units
from verify.grade import Impact, grade_exact, within

SCRIPT = "verify/cepea.py"
STRATUM = "3"
PUBLISHER = "cepea"
DEFAULT_PAGE = "markets/brazil.html"
BLOCK = "price"  # the located block the indicators render in
DEFAULT_OUT = Path("verification/records")
TRANSPORT = "independent document"
SERIES_URL = "https://www.cepea.org.br/br/indicador/series/soja.aspx?id={id}"
# CEPEA prints neither a publication time in the XLS nor one for Paraná
# anywhere found; its 2015 Paranaguá methodology says "após as 18h01"
# Brasília, never restated since (V2 #475). So the record says unknown.
VINTAGE_NOTE = "publication time unknown"
# A displayed date the XLS lacks is "not yet published" until a day after
# that print was due (18:01 Brasília, the only time CEPEA states); past that
# the copy is stale or frozen (CLAUDE.md invariant 10), never pending forever.
PUBLISHED_AFTER = time(18, 1)
PUBLICATION_TZ = ZoneInfo("America/Sao_Paulo")
OVERDUE_AFTER = timedelta(hours=24)
# How far either side of the displayed date a matching print is looked for
# when naming a wrong date: a week covers a weekend and a holiday.
MATCH_WINDOW_DAYS = 7
# The leg the delta moves is a soybean price.
PRODUCT = "bean"

# A generic client name: the verifier sends nothing that identifies the project's people.
# It never names an HTTP library, because cepea.org.br's origin answers 403 to any User-Agent
# carrying "python-urllib" (also python-requests, curl/, bare "Mozilla/5.0" or
# none), on every path, while "soy-verifier/1" is served (probed cache-busted
# 2026-12-13, #811). The old "soy-verifier/1 (+python-urllib)" was refused
# every time and passed only when Cloudflare's cache (s-maxage=300) held a copy
# someone else had fetched: the "random" runner 403s of 2026-12-08..12.
_USER_AGENT = "soy-verifier/1"
_TIMEOUT_S = 60
# Rate limits and server errors are asked again after a wait; anything else is
# final at once. A 403 included: the origin refuses the request itself, the same
# every time (#811 — the runner 403s first read as random were a refused
# User-Agent masked by Cloudflare's cache), so asking again could only pass on a
# copy cached for someone else.
_RETRY_STATUSES = frozenset({429, 500, 502, 503, 504})
_RETRY_DELAYS_S = (15.0, 45.0)
_sleep = time_module.sleep
_OLE_MAGIC = b"\xd0\xcf\x11\xe0\xa1\xb1\x1a\xe1"
_TITLE_PREFIX = "INDICADOR DA SOJA CEPEA/ESALQ - "
_HEADER = ("Data", "À vista R$")
_DAY = re.compile(r"^(\d{2})/(\d{2})/(\d{4})$")
_AS_OF = re.compile(r"\bas of (\d{4}-\d{2}-\d{2})\b")
_BRL_PRINT = re.compile(r"(-?\d[\d,]*(?:\.\d+)?) BRL/MT\b")
_USD_PRINT = re.compile(r"^(-?\d[\d,]*(?:\.\d+)?) USD/MT$")


@dataclass(frozen=True)
class Indicator:
    """One CEPEA soy indicator, as CEPEA names it."""

    name: str        # the word a card must show, e.g. "Paraná"
    series_id: int   # CEPEA's series id

    @property
    def series(self) -> str:
        return f"CEPEA/ESALQ {self.name}"

    @property
    def xls_title(self) -> str:
        return _TITLE_PREFIX + self.name.upper()

    @property
    def url(self) -> str:
        return SERIES_URL.format(id=self.series_id)

    def named_in(self, text: str) -> bool:
        """The indicator's name as a whole word, accents and case aside.

        "Paraná" is not a prefix of "Paranaguá" once accents go ("parana" is
        followed by "g", a word character, so no word boundary)."""
        return re.search(rf"\b{_fold(self.name)}\b", _fold(text)) is not None


PARANA = Indicator("Paraná", 12)
PARANAGUA = Indicator("Paranaguá", 92)
INDICATORS = (PARANA, PARANAGUA)


def due_by(day: date) -> datetime:
    """When ``day``'s print is overdue in the series XLS, in UTC."""
    local = datetime.combine(day, PUBLISHED_AFTER, tzinfo=PUBLICATION_TZ) + OVERDUE_AFTER
    return local.astimezone(timezone.utc)


def _fold(text: str) -> str:
    decomposed = unicodedata.normalize("NFKD", text)
    return "".join(ch for ch in decomposed if not unicodedata.combining(ch)).casefold()


class SetupError(RuntimeError):
    """Nothing can be graded: the run itself is misconfigured (exit 2, no record)."""


class SourceUnavailable(RuntimeError):
    """A CEPEA series document could not be fetched."""


class XlsDocumentError(ValueError):
    """CEPEA answered, but not with a series XLS this parser can trust."""


# ---------------------------------------------------------------------------
# The publisher's document
# ---------------------------------------------------------------------------
@dataclass(frozen=True)
class Series:
    """One indicator's daily prints, R$ per 60 kg sack, by date."""

    title: str
    by_date: dict[date, float]

    @property
    def first(self) -> date:
        return min(self.by_date)

    @property
    def last(self) -> date:
        return max(self.by_date)


def fetch(url: str) -> bytes:
    """The document at ``url``, asking again after a refusal that can clear (``_RETRY_STATUSES``).

    Bounded: after ``len(_RETRY_DELAYS_S) + 1`` refusals the last one stands, with the
    attempt count, so a persistent outage is still "not checked" (invariant 1)."""
    request = urllib.request.Request(url, headers={"User-Agent": _USER_AGENT})
    attempts = len(_RETRY_DELAYS_S) + 1
    for attempt in range(1, attempts + 1):
        try:
            with urllib.request.urlopen(request, timeout=_TIMEOUT_S) as response:  # noqa: S310 — https or a test file: URI
                return bytes(response.read())
        except urllib.error.HTTPError as exc:
            if exc.code not in _RETRY_STATUSES:
                raise SourceUnavailable(f"{url}: {exc}") from exc
            if attempt == attempts:
                raise SourceUnavailable(f"{url}: {exc} ({attempts} attempts)") from exc
            _sleep(_RETRY_DELAYS_S[attempt - 1])
        except (urllib.error.URLError, TimeoutError, OSError) as exc:
            raise SourceUnavailable(f"{url}: {exc}") from exc
    raise AssertionError("unreachable: the last attempt returns or raises")


def parse(content: bytes) -> Series:
    """CEPEA's series XLS: a title row, "Fonte: Cepea", a header, then one dated row per session.

    The live file's compound-document sector table trips xlrd's strict
    corruption check ("Workbook corruption: seen[2] == 4", observed on both
    series 2026-12-08), so the check is relaxed. Every cell this reads is then
    held to the layout below, and anything else is refused.
    """
    if not content.startswith(_OLE_MAGIC):
        head = content[:80].decode("latin-1", "replace")
        raise XlsDocumentError(f"not an XLS (no OLE2 signature); the response begins {head!r}")
    try:
        book = xlrd.open_workbook(file_contents=content, ignore_workbook_corruption=True)
    except xlrd.XLRDError as exc:
        raise XlsDocumentError(f"xlrd could not open the workbook: {exc}") from exc
    sheet = book.sheet_by_index(0)
    if sheet.nrows < 5 or sheet.ncols < 2:
        raise XlsDocumentError(f"first sheet is {sheet.nrows}x{sheet.ncols}, too small for a series")
    title = str(sheet.cell_value(0, 0)).strip()
    if not title.startswith(_TITLE_PREFIX):
        raise XlsDocumentError(f"first cell {title!r} does not start {_TITLE_PREFIX!r}")
    column_a = [str(sheet.cell_value(r, 0)).strip() for r in range(sheet.nrows)]
    try:
        header = column_a.index(_HEADER[0])
    except ValueError as exc:
        raise XlsDocumentError(f"no {_HEADER[0]!r} header row in column A") from exc
    if "Fonte: Cepea" not in column_a[:header]:
        raise XlsDocumentError("no 'Fonte: Cepea' line above the header")
    if str(sheet.cell_value(header, 1)).strip() != _HEADER[1]:
        raise XlsDocumentError(f"column B is headed {sheet.cell_value(header, 1)!r}, not {_HEADER[1]!r}")

    by_date: dict[date, float] = {}
    previous: date | None = None
    for r in range(header + 1, sheet.nrows):
        raw_day, raw_value = column_a[r], sheet.cell(r, 1)
        if not raw_day and raw_value.ctype in (xlrd.XL_CELL_EMPTY, xlrd.XL_CELL_BLANK):
            continue
        match = _DAY.match(raw_day)
        if match is None:
            raise XlsDocumentError(f"row {r + 1}: date {raw_day!r} is not dd/mm/yyyy")
        day = date(int(match[3]), int(match[2]), int(match[1]))
        if raw_value.ctype != xlrd.XL_CELL_NUMBER:
            raise XlsDocumentError(f"row {r + 1} ({day}): value {raw_value.value!r} is not a number")
        if previous is not None and day <= previous:
            raise XlsDocumentError(f"row {r + 1}: {day} does not follow {previous}")
        by_date[day] = float(raw_value.value)
        previous = day
    if not by_date:
        raise XlsDocumentError("no dated rows under the header")
    return Series(title=title, by_date=by_date)


# ---------------------------------------------------------------------------
# The rendered page
# ---------------------------------------------------------------------------
@dataclass(frozen=True)
class Card:
    """One located price card, read from its visible text."""

    text: str
    label: str
    home_text: str
    home_value: float
    home_decimals: int
    usd_mt: float | None
    as_of: str


@dataclass(frozen=True)
class Reading:
    site_edition: str
    stratum: str
    cards: tuple[Card, ...]


def read_cards(html: str) -> Reading:
    """The located price cards of the page's one price block."""
    soup = BeautifulSoup(html, "html.parser")
    edition = page.site_edition(soup)
    cards = soup.select("[data-verify-leg]")
    if not cards:
        raise page.PageReadError("no located price card on the page (data-verify-leg)")
    sections = [card.find_parent(attrs={"data-verify-stratum": True}) for card in cards]
    section = sections[0]
    if section is None or any(s is not section for s in sections):
        raise page.PageReadError("the located price cards do not sit in one block carrying data-verify-stratum")
    return Reading(site_edition=edition, stratum=str(section["data-verify-stratum"]),
                   cards=tuple(_read_card(card) for card in cards))


def _read_card(card: Tag) -> Card:
    text = page.visible_text(card)
    labels = card.select(".mc-label")
    if len(labels) != 1:
        raise page.PageReadError(f"a located price card shows {len(labels)} labels, expected one")
    label = page.visible_text(labels[0])
    prints = _BRL_PRINT.findall(text)
    if len(prints) != 1:
        raise page.PageReadError(f"card {label!r} shows {len(prints)} BRL/MT prints, expected one")
    home_value, home_decimals = page.parse_number(prints[0])
    dates = sorted(set(_AS_OF.findall(text)))
    if len(dates) != 1:
        raise page.PageReadError(f"card {label!r} shows {len(dates)} 'as of' dates {dates}, expected one")
    values = card.select(".mc-val")
    usd = _USD_PRINT.match(page.visible_text(values[0])) if len(values) == 1 else None
    return Card(text=text, label=label, home_text=prints[0], home_value=home_value,
                home_decimals=home_decimals, usd_mt=page.parse_number(usd[1])[0] if usd else None,
                as_of=dates[0])


# ---------------------------------------------------------------------------
# Grading
# ---------------------------------------------------------------------------
@dataclass(frozen=True)
class _Context:
    page: str
    page_sha256: str
    site_edition: str | None
    tolerances: tolerances.Tolerances
    block: dict[str, Any]
    sources: dict[str, str]  # indicator name -> source_url as recorded
    verifier: str
    verified_at: str
    ledger_edition: str | None
    checked_at: datetime


def verifier_identity() -> str:
    try:
        return identity.verifier_identity(SCRIPT)
    except identity.IdentityError as exc:
        raise SetupError(str(exc)) from exc


def _source_identity(indicator: Indicator | None) -> str:
    named = f"'{indicator.xls_title}'" if indicator else "the indicator the card names"
    return (f"CEPEA/ESALQ series XLS {named}, column 'À vista R$' (R$ per 60 kg sack); the product's "
            "fetcher reads CEPEA's indicator HTML page, a different document")


def _base(ctx: _Context, card: Card | None, indicator: Indicator | None, **fields: Any) -> record.Record:
    defaults: dict[str, Any] = {
        "ledger_edition": ctx.ledger_edition,
        "site_edition": ctx.site_edition,
        "page": ctx.page,
        "page_sha256": ctx.page_sha256,
        "stratum": STRATUM,
        "series": indicator.series if indicator else (card.label if card else "CEPEA indicators"),
        "displayed_value": card.home_text if card else None,
        "displayed_unit": "BRL/MT" if card else None,
        "observation_date": card.as_of if card else None,
        "contract_or_window": None,
        "fx_date": None,
        "event_class": "ordinary",
        "tier": ctx.block["tier"],
        "kind": ctx.block["kind"],
        "source_identity": _source_identity(indicator),
        "source_url": ctx.sources[indicator.name] if indicator else None,
        "source_vintage": None,
        "transport": TRANSPORT,
        "source_value": None,
        "source_unit": "BRL/sc",
        "conversion": None,
        "delta_native": None,
        "delta_usd_mt": None,
        "tolerance": None,
        "threshold": None,
        "band": None,
        "tolerance_version": ctx.tolerances.stamp,
        "result": "not checked",
        "material": None,
        "disposition": None,
        "explanation": None,
        "cause": None,
        "owner": None,
        "issue": None,
        "verifier": ctx.verifier,
        "verified_at": ctx.verified_at,
        "publisher": PUBLISHER,
    }
    defaults.update(fields)
    return record.Record(**defaults)


def _per_sack(brl_per_mt: float) -> float:
    return brl_per_mt / units.SACKS_PER_MT


def _matches(series: Series, day: date, displayed_sc: float, allowance: float) -> bool:
    value = series.by_date.get(day)
    return value is not None and within(displayed_sc - value, allowance)


def _matching_days(series: Series, displayed_sc: float, around: date, allowance: float) -> list[str]:
    days = (around + timedelta(days=offset) for offset in range(-MATCH_WINDOW_DAYS, MATCH_WINDOW_DAYS + 1))
    return [day.isoformat() for day in days if day != around and _matches(series, day, displayed_sc, allowance)]


@dataclass(frozen=True)
class _Unloaded:
    """Why an indicator's series cannot be had: a typed cause (#807) and the not-checked explanation."""

    cause: str
    explanation: str


def _grade_card(ctx: _Context, card: Card, documents: dict[str, Series | _Unloaded]) -> record.Record:
    named = [indicator for indicator in INDICATORS if indicator.named_in(card.text)]
    if len(named) != 1:
        which = "neither" if not named else "both"
        return _base(ctx, card, None, cause="page unreadable", explanation=(
            f"identity unreadable: card {card.label!r} names {which} of "
            f"{' / '.join(i.name for i in INDICATORS)} in its visible text"))
    indicator = named[0]
    other = next(i for i in INDICATORS if i is not indicator)
    own = documents[indicator.name]
    if isinstance(own, _Unloaded):
        return _base(ctx, card, indicator, cause=own.cause, explanation=own.explanation)

    native = ctx.block["native_tolerance"]
    display_sc = _per_sack(0.5 * 10 ** -card.home_decimals)
    allowance = ctx.tolerances.native_allowance(ctx.block, card.home_decimals, display_scale=1 / units.SACKS_PER_MT)
    displayed_sc = _per_sack(card.home_value)
    graded: dict[str, Any] = {
        "tolerance": (f"±{allowance:.4f} BRL/sc (native {native['value']:g} BRL/sc, plus display rounding: half "
                      f"of the last place of a {card.home_decimals} dp BRL/MT print = {display_sc:.4f} BRL/sc)"),
        "source_vintage": f"XLS series {own.first}..{own.last}; {VINTAGE_NOTE}",
    }
    shown = date.fromisoformat(card.as_of)
    if shown > own.last and ctx.checked_at >= due_by(shown):
        due = due_by(shown).isoformat(timespec="minutes").replace("+00:00", "Z")
        return _base(ctx, card, indicator, **graded, cause="source stale",
                     explanation=f"source stale: the {indicator.series} XLS ends at {own.last}, but the print for "
                                 f"{shown} was overdue by {due}; a stale or frozen copy")
    if shown > own.last:
        return _base(ctx, card, indicator, **graded, result="not yet published",
                     explanation=f"the {indicator.series} XLS ends at {own.last}; the page shows a print dated {shown}")
    if shown < own.first:
        return _base(ctx, card, indicator, **graded, cause="source has no figure",
                     explanation=f"the {indicator.series} XLS covers {own.first}..{own.last}, not {shown}")

    source = own.by_date.get(shown)
    if source is None:
        elsewhere = _matching_days(own, displayed_sc, shown, allowance)
        found = f"; the displayed value matches CEPEA's print of {', '.join(elsewhere)}" if elsewhere else ""
        return _base(ctx, card, indicator, **graded, result="metadata fail", material=True,
                     disposition="unexplained",
                     explanation=f"wrong date: the page dates the {indicator.name} print {shown}, but CEPEA's "
                                 f"series has no print for that date{found}")
    if card.usd_mt is None:
        return _base(ctx, card, indicator, **graded, source_value=source, cause="page unreadable",
                     explanation="the card shows no USD/MT print, so the USD/MT size of a delta cannot be struck")

    delta = displayed_sc - source
    usd_per_brl = card.usd_mt / card.home_value
    delta_usd = delta * units.SACKS_PER_MT * usd_per_brl
    impact = Impact(leg=indicator.series, delta_usd_mt=delta_usd,
                    threshold_usd_mt=ctx.tolerances.threshold_usd_mt(ctx.block, PRODUCT))
    grade = grade_exact(delta, allowance, [impact])
    graded.update(
        source_value=source,
        conversion=(f"displayed {card.home_text} BRL/MT × 60/1000 = {displayed_sc:.4f} BRL/sc (CEPEA's 60 kg "
                    f"sack); USD/MT effect = Δ BRL/sc × 1000/60 × the card's own rate, {card.usd_mt:g} USD/MT ÷ "
                    f"{card.home_text} BRL/MT"),
        delta_native=round(delta, 6),
        delta_usd_mt=round(delta_usd, 4),
        threshold=impact.threshold_usd_mt,
    )
    if grade.result == "pass":
        return _base(ctx, card, indicator, **graded, result="pass", material=False)

    swapped = documents[other.name]
    if isinstance(swapped, Series) and _matches(swapped, shown, displayed_sc, allowance):
        return _base(ctx, card, indicator, **graded, result="metadata fail", material=True,
                     disposition="unexplained",
                     explanation=f"indicator swap: the card names {indicator.name} but shows CEPEA's {other.name} "
                                 f"print of {shown} ({swapped.by_date[shown]:g} BRL/sc); {indicator.name} printed "
                                 f"{source:g}")
    elsewhere = _matching_days(own, displayed_sc, shown, allowance)
    if elsewhere:
        return _base(ctx, card, indicator, **graded, result="metadata fail", material=True,
                     disposition="unexplained",
                     explanation=f"wrong date: the displayed value misses CEPEA's {indicator.name} print of {shown}, "
                                 f"the date the page shows, and matches its print of {', '.join(elsewhere)}")
    where = "above" if grade.material else "within"
    return _base(ctx, card, indicator, **graded, result="discrepancy", material=grade.material,
                 disposition="unexplained",
                 explanation=f"outside the native tolerance; {where} the economic threshold")


def _load(indicator: Indicator, document: bytes | None, url: str) -> Series | _Unloaded:
    """The indicator's series, or why it cannot be had (a not-checked cause and explanation)."""
    try:
        series = parse(document if document is not None else fetch(url))
    except SourceUnavailable as exc:
        return _Unloaded("source down", f"source down: {exc}")
    except XlsDocumentError as exc:
        return _Unloaded("source unreadable", f"source unreadable: {indicator.series} XLS: {exc}")
    if series.title != indicator.xls_title:
        return _Unloaded("source unreadable",
                         f"source identity: the document read for {indicator.name} is titled {series.title!r}, "
                         f"not {indicator.xls_title!r}")
    return series


def check(
    edition: Path,
    page_name: str,
    *,
    documents: dict[str, bytes | None],
    urls: dict[str, str],
    tolerances_path: Path,
    now: datetime,
    ledger_edition: str | None = None,
) -> list[record.Record]:
    """Grade every displayed CEPEA indicator on one page of a built edition.

    ``documents`` and ``urls`` are keyed by indicator name; a ``None``
    document is fetched from its url."""
    page_path = edition / page_name
    if not page_path.is_file():
        raise SetupError(f"{page_path} is not a file: point --edition at a built site")
    try:
        tol = tolerances.load(tolerances_path)
        block = tol.stratum(STRATUM)
        tol.native_allowance(block, 0, display_scale=1.0)
        tol.threshold_usd_mt(block, PRODUCT)
    except (OSError, KeyError, tolerances.ToleranceFileError) as exc:
        raise SetupError(f"tolerance file: {exc}") from exc
    if block["kind"] != "exact" or block["native_tolerance"].get("unit") != "BRL/sc":
        raise SetupError(f"tolerance file grades stratum {STRATUM} as {block['kind']!r} in "
                         f"{block['native_tolerance'].get('unit')!r}; this check implements exact in BRL/sc only")
    html = page_path.read_bytes()
    ctx = _Context(
        page=page_name, page_sha256=hashlib.sha256(html).hexdigest(), site_edition=None, tolerances=tol,
        block=block, sources=dict(urls), verifier=verifier_identity(),
        verified_at=now.astimezone(timezone.utc).isoformat(timespec="seconds").replace("+00:00", "Z"),
        ledger_edition=ledger_edition, checked_at=now.astimezone(timezone.utc),
    )
    try:
        text = html.decode("utf-8")
        # The price block, withheld (#653) or empty, shows no indicator: nothing to verify (#792).
        if (empty := page.empty_block(text, BLOCK)) is not None:
            return [_base(replace(ctx, site_edition=empty[0]), None, None, result="nothing to verify",
                          explanation=empty[1].explanation)]
        reading = read_cards(text)
    except (page.PageReadError, UnicodeDecodeError) as exc:
        return [_base(ctx, None, None, cause="page unreadable", explanation=f"page could not be read: {exc}")]
    ctx = replace(ctx, site_edition=reading.site_edition)
    if reading.stratum != STRATUM:
        return [_base(ctx, card, None, cause="page unreadable",
                      explanation=f"the page locates its price cards under stratum {reading.stratum}, not {STRATUM}")
                for card in reading.cards]
    loaded = {i.name: _load(i, documents.get(i.name), urls[i.name]) for i in INDICATORS}
    return [_grade_card(ctx, card, loaded) for card in reading.cards]


def main(argv: Sequence[str] | None = None, *, now: datetime | None = None) -> int:
    parser = argparse.ArgumentParser(prog="python -m verify cepea", description=__doc__.splitlines()[0])
    parser.add_argument("--edition", type=Path, required=True, help="root of a built site (e.g. docs/)")
    parser.add_argument("--page", default=DEFAULT_PAGE, help=f"page under the edition (default {DEFAULT_PAGE})")
    for indicator, flag in ((PARANA, "parana"), (PARANAGUA, "paranagua")):
        group = parser.add_mutually_exclusive_group()
        group.add_argument(f"--{flag}-xls", type=Path, help=f"a saved {indicator.series} XLS instead of the live one")
        group.add_argument(f"--{flag}-url", default=indicator.url, help=f"the {indicator.series} XLS to fetch")
    parser.add_argument("--out", type=Path, default=DEFAULT_OUT, help=f"records directory (default {DEFAULT_OUT})")
    parser.add_argument("--tolerances", type=Path, default=tolerances.DEFAULT_PATH)
    parser.add_argument("--ledger-edition", default=None, help="L-YYYY-MM-DD-n, when run inside a ledger pass")
    args = parser.parse_args(argv)

    now = now or datetime.now(timezone.utc)
    documents: dict[str, bytes | None] = {}
    urls: dict[str, str] = {}
    try:
        for indicator, flag in ((PARANA, "parana"), (PARANAGUA, "paranagua")):
            saved: Path | None = getattr(args, f"{flag}_xls")
            documents[indicator.name] = saved.read_bytes() if saved else None
            urls[indicator.name] = f"saved copy: {saved.name}" if saved else getattr(args, f"{flag}_url")
        records = check(args.edition, args.page, documents=documents, urls=urls,
                        tolerances_path=args.tolerances, now=now, ledger_edition=args.ledger_edition)
    except (SetupError, OSError) as exc:
        print(f"verify cepea: {exc}", file=sys.stderr)
        return 2
    stamp = now.astimezone(timezone.utc)
    path = record.write(records, args.out / stamp.strftime("%Y-%m-%d"), f"{stamp:%Y%m%dT%H%M%S%fZ}-cepea")
    for row in record.read(path):
        shown = f"{row['displayed_value'] or '—':>9} {row['displayed_unit'] or ''}"
        print(f"{row['result']:<17} {row['series']:<22} {shown}"
              f" ({row['observation_date']}) vs CEPEA {row['source_value'] if row['source_value'] is not None else '—'}"
              f" BRL/sc Δ {row['delta_native']} · {row['delta_usd_mt']} USD/MT"
              f"{' · ' + row['explanation'] if row['explanation'] else ''}")
    print(f"wrote {path}")
    return 1 if any(r.result == "not checked" for r in records) else 0
