"""USDA AMS reports 3147 and 3511, read from their PDFs with the verifier's own parser.

The product's Layer 20 fetcher reads the 3147 PDF with ``pypdf``'s layout
text and splits it on column gutters; Layer 30 reads 3511 over the MARS API.
This module reads both PDFs with a different library (``pdfplumber``, which
extracts single-spaced text lines) and its own row grammar, so a defect in the
fetcher's parse cannot reappear here by construction. It imports nothing from
the product.

Each report sits at one fixed URL that serves only the newest issue: AMS
publishes no archive path this verifier has verified (V2 #475). A document is
therefore checked for the date it carries, never assumed to be the one asked
for.

Wording (owner, #478): 3147 prints a CBOT futures table on its first page.
Everywhere in the verifier it is "AMS report 3147 futures price", under AMS's
name. Nothing here names it a settlement or attributes it to the exchange,
including in error messages, which become record explanations.
"""

from __future__ import annotations

import io
import re
import urllib.error
import urllib.request
from dataclasses import dataclass
from datetime import date, datetime

import pdfplumber

URL_3147 = "https://www.ams.usda.gov/mnreports/ams_3147.pdf"
URL_3511 = "https://www.ams.usda.gov/mnreports/ams_3511.pdf"
# A generic client name: the verifier sends nothing that identifies the project's people.
_USER_AGENT = "soy-verifier/1 (+python-urllib)"
_TIMEOUT_S = 60

# CBOT month codes, as AMS's own explanatory note prints them ("F January; G
# February; ... Z December"): the verifier's copy, not the product's.
MONTH_CODES = {"F": 1, "G": 2, "H": 3, "J": 4, "K": 5, "M": 6, "N": 7, "Q": 8, "U": 9, "V": 10, "X": 11, "Z": 12}
CODE_OF_MONTH = {month: code for code, month in MONTH_CODES.items()}
MONTH_ABBR = ("Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec")
_MONTH_NAMES = ("January", "February", "March", "April", "May", "June", "July", "August", "September",
                "October", "November", "December")

# A change column: "UNCH", "No Comp", "DN 0.0325", "UP 1.00-DN 4.00", "UNCH-DN 2.00".
_CHG = r"(?:UNCH|No Comp|(?:UP|DN) \d+\.\d+)(?:-(?:UNCH|No Comp|(?:UP|DN) \d+\.\d+))?"
# A basis: "113.00F", "-175.00Z to 600.00Z", "95.00Q to 100.00X".
_BASIS = r"-?\d+\.\d{2}[FGHJKMNQUVXZ](?: to -?\d+\.\d{2}[FGHJKMNQUVXZ])?"
_BASIS_LEG = re.compile(r"(-?\d+\.\d{2})([FGHJKMNQUVXZ])")


class SourceUnavailable(RuntimeError):
    """The AMS document could not be fetched."""


class AmsDocumentError(ValueError):
    """AMS answered, but not with a report this parser can read unambiguously."""


def fetch(url: str) -> bytes:
    request = urllib.request.Request(url, headers={"User-Agent": _USER_AGENT})
    try:
        with urllib.request.urlopen(request, timeout=_TIMEOUT_S) as response:  # noqa: S310 — https only
            body: bytes = response.read()
    except (urllib.error.URLError, TimeoutError, OSError) as exc:
        raise SourceUnavailable(f"AMS document {url} could not be fetched: {exc}") from exc
    return body


def lines_of(document: bytes) -> list[str]:
    """The PDF's text as whitespace-normalised lines: what a transcript keeps."""
    if not document.startswith(b"%PDF"):
        raise AmsDocumentError("the AMS document is not a PDF")
    try:
        with pdfplumber.open(io.BytesIO(document)) as pdf:
            text = "\n".join(page.extract_text() or "" for page in pdf.pages)
    except Exception as exc:  # noqa: BLE001 — pdfminer raises many types on a broken file
        raise AmsDocumentError(f"the AMS PDF could not be read: {type(exc).__name__}: {exc}") from exc
    return [" ".join(line.split()) for line in text.splitlines() if line.strip()]


def _us_date(text: str, where: str) -> date:
    try:
        return datetime.strptime(text, "%m/%d/%Y").date()
    except ValueError as exc:
        raise AmsDocumentError(f"{where}: {text!r} is not an M/D/YYYY date") from exc


def _one(pattern: str, lines: list[str], what: str) -> re.Match[str]:
    regex = re.compile(pattern)
    found = [m for line in lines if (m := regex.search(line))]
    if len(found) != 1:
        raise AmsDocumentError(f"the AMS PDF shows {len(found)} {what}, expected exactly one")
    return found[0]


@dataclass(frozen=True)
class BasisLeg:
    value: float      # as printed: ¢/bu (3147), points or $/short ton (3511)
    code: str         # the CBOT month letter it is quoted over

    @property
    def month(self) -> int:
        return MONTH_CODES[self.code]


def _basis(text: str | None) -> tuple[BasisLeg, BasisLeg] | None:
    if text is None:
        return None
    legs = [BasisLeg(float(value), code) for value, code in _BASIS_LEG.findall(text)]
    if len(legs) == 1:
        return legs[0], legs[0]
    if len(legs) != 2:
        raise AmsDocumentError(f"basis {text!r} is neither one leg nor a 'low to high' pair")
    return legs[0], legs[1]


def _range(text: str | None) -> tuple[float, float] | None:
    if text is None:
        return None
    parts = text.split("-")
    low, high = float(parts[0]), float(parts[-1])
    if len(parts) > 2 or low > high:
        raise AmsDocumentError(f"price {text!r} is not a 'low-high' range")
    return low, high


def contract_year(month: int, as_of: date) -> int:
    """AMS prints a contract month with no year: the next one at or after ``as_of``'s month."""
    return as_of.year if month >= as_of.month else as_of.year + 1


# ---------------------------------------------------------------------------
# Report 3147 — Louisiana and Texas Export Bids (daily)
# ---------------------------------------------------------------------------
_SOY_SECTION = re.compile(r"^US #\d Soybeans \(Bulk\)$")
_ANY_SECTION = re.compile(r"^US #\d .+\(Bulk\)$")
_3147_ROW_HEAD = re.compile(r"^(?P<location>.+?) - (?P<sale>Bid|Ask|Trade) ")
_3147_ROW = re.compile(
    r"^(?P<location>.+?) - (?P<sale>Bid|Ask|Trade) "
    rf"(?:(?P<basis>{_BASIS}) (?:{_CHG} )?(?P<price>\d+\.\d{{4}}(?:-\d+\.\d{{4}})?) (?:{_CHG} )?"
    r"(?P<average>\d+\.\d{4})(?: \d+\.\d{4})? )?"
    r"(?P<freight>(?:CIF|FOB|DLVD)-[A-Z/]+) (?P<slot>\S+)$"
)
# The futures table row: "CBOT Soybeans 1254.75 (Jan 27) 1252.50 (Mar 27) ...".
_ZS_ROW = re.compile(r"^CBOT Soybeans ((?:\d+\.\d{2} \([A-Z][a-z]{2} \d{2}\) ?)+)$")
_ZS_CELL = re.compile(r"(\d+\.\d{2}) \(([A-Z][a-z]{2}) (\d{2})\)")


@dataclass(frozen=True)
class GulfQuote:
    """One quoted soybean row: a location's bid for one delivery slot."""

    location: str
    slot: str                         # as AMS prints it: "Current", "Jan", "Dec²"
    basis: tuple[BasisLeg, BasisLeg]  # ¢/bu, low and high legs
    price: tuple[float, float]        # $/bu, low and high
    average: float                    # $/bu, AMS's own Average column
    freight: str


@dataclass(frozen=True)
class ZsPrice:
    """One cell of the AMS report 3147 futures price table, CBOT soybeans."""

    cents_per_bu: float
    month: int
    year: int

    @property
    def symbol(self) -> str:
        return f"ZS{CODE_OF_MONTH[self.month]}{self.year % 100:02d}"

    @property
    def label(self) -> str:
        return f"{MONTH_ABBR[self.month - 1]} {self.year % 100:02d}"


@dataclass(frozen=True)
class Report3147:
    report_date: date
    vintage: str                      # "Final", "Prelim", … as the title prints it
    futures_as_of: date
    zs: tuple[ZsPrice, ...]
    soybeans: tuple[GulfQuote, ...]
    unquoted_slots: tuple[str, ...]   # listed with every quote cell blank (LAYERS.md Layer 20)

    def zs_by_symbol(self) -> dict[str, ZsPrice]:
        return {price.symbol: price for price in self.zs}


def parse_3147(document: bytes) -> Report3147:
    return parse_3147_lines(lines_of(document))


def parse_3147_lines(lines: list[str]) -> Report3147:
    title = _one(r"^Grain Report for (\d{1,2}/\d{1,2}/\d{4}) - (\w+)$", lines, "'Grain Report for' titles")
    report_date = _us_date(title.group(1), "report title")
    as_of = _one(r"\(¢/bu\) as of (\d{1,2}/\d{1,2}/\d{4})$", lines, "futures price table headers")
    futures_as_of = _us_date(as_of.group(1), "futures price table")
    if futures_as_of != report_date:
        raise AmsDocumentError(f"the futures price table is as of {futures_as_of}, the report is for {report_date}")

    zs_row = _one(_ZS_ROW.pattern, lines, "CBOT soybean futures price rows")
    zs = []
    for cents, month, yy in _ZS_CELL.findall(zs_row.group(1)):
        if month not in MONTH_ABBR:
            raise AmsDocumentError(f"futures price cell month {month!r} is not a month")
        zs.append(ZsPrice(float(cents), MONTH_ABBR.index(month) + 1, 2000 + int(yy)))
    if len({p.symbol for p in zs}) != len(zs):
        raise AmsDocumentError("the futures price table names one soybean contract twice")

    starts = [i for i, line in enumerate(lines) if _SOY_SECTION.match(line)]
    if len(starts) != 1:
        raise AmsDocumentError(f"the AMS PDF shows {len(starts)} soybean sections, expected exactly one")
    quotes: list[GulfQuote] = []
    unquoted: list[str] = []
    for line in lines[starts[0] + 1:]:
        if _ANY_SECTION.match(line) or line.startswith("Explanatory Notes"):
            break
        if not _3147_ROW_HEAD.match(line):
            continue  # column headers, the state continuation line, page furniture
        row = _3147_ROW.match(line)
        if row is None:
            raise AmsDocumentError(f"a soybean row does not read as one bid: {line!r}")
        if row.group("basis") is None:
            unquoted.append(row.group("slot"))
            continue
        basis, price = _basis(row.group("basis")), _range(row.group("price"))
        assert basis is not None and price is not None  # the row grammar requires both
        quotes.append(GulfQuote(
            location=row.group("location"), slot=row.group("slot"), basis=basis, price=price,
            average=float(row.group("average")), freight=row.group("freight"),
        ))
    if not quotes and not unquoted:
        raise AmsDocumentError("the soybean section lists no delivery slot")
    return Report3147(report_date=report_date, vintage=title.group(2), futures_as_of=futures_as_of,
                      zs=tuple(zs), soybeans=tuple(quotes), unquoted_slots=tuple(unquoted))


# ---------------------------------------------------------------------------
# Report 3511 — National Grain and Oilseed Processor Feedstuff Report (weekly)
# ---------------------------------------------------------------------------
SECTION_MEAL = "Soybean Meal 46.5-48%"
SECTION_OIL = "Soybean Oil"
# Each section's column heads, as printed. A unit that moves is a different
# number under the same name, so the read refuses it rather than guess. The
# oil basis column says ¢/Lb but is in points (LAYERS.md Layer 30, measured):
# the check reads it so, and states it.
_EXPECTED_HEADER = {
    SECTION_MEAL: "Region Sale Type Basis ($/Ton) Basis Change Price ($/Ton) Price Change Average Year Ago Freight",
    SECTION_OIL: "Region Sale Type Basis (¢/Lb) Basis Change Price (¢/Lb) Price Change Average Year Ago Freight",
}
_3511_ROW = re.compile(
    r"^(?P<region>.+?) (?P<sale>Bid/Ask/Trade|Ask|Bid|Trade) "
    rf"(?:(?P<basis>{_BASIS}) )?(?:{_CHG} )?"
    r"(?:(?P<price>\d+\.\d{2}(?:-\d+\.\d{2})?) (?:" + _CHG + r" )?(?P<average>\d+\.\d{2}) (?:\d+\.\d{2} )?)?"
    r"(?P<freight>(?:FOB|DLVD)-[A-Z/]+)$"
)


@dataclass(frozen=True)
class CashQuote:
    section: str                               # SECTION_MEAL or SECTION_OIL
    region: str
    sale: str
    basis: tuple[BasisLeg, BasisLeg] | None    # meal $/short ton, oil points
    price: tuple[float, float] | None          # meal $/short ton, oil ¢/lb
    average: float | None
    freight: str                               # "FOB-T/R"

    @property
    def terms(self) -> frozenset[str]:
        """The freight code's words, from the report's own Freight Codes note."""
        return freight_words(self.freight)


_FREIGHT_TERMS = {"FOB": "fob", "DLVD": "delivered"}
_FREIGHT_MODES = {"T": "truck", "R": "rail", "B": "barge", "RB": "river barge"}


def freight_words(code: str) -> frozenset[str]:
    terms, _, modes = code.partition("-")
    if terms not in _FREIGHT_TERMS or not modes:
        raise AmsDocumentError(f"freight code {code!r} is not FOB-… or DLVD-…")
    words = {_FREIGHT_TERMS[terms]}
    for mode in modes.split("/"):
        if mode not in _FREIGHT_MODES:
            raise AmsDocumentError(f"freight code {code!r} names no mode the report's note defines")
        words.add(_FREIGHT_MODES[mode])
    return frozenset(words)


@dataclass(frozen=True)
class Report3511:
    week_start: date
    week_end: date
    issued: date
    notes: tuple[str, ...]        # "***updated to include KC soybean meal ***"
    quotes: tuple[CashQuote, ...]


def parse_3511(document: bytes) -> Report3511:
    return parse_3511_lines(lines_of(document))


def parse_3511_lines(lines: list[str]) -> Report3511:
    week = _one(r"^Report for (\d{1,2}/\d{1,2}/\d{4}) - (\d{1,2}/\d{1,2}/\d{4})$", lines, "'Report for' weeks")
    week_start, week_end = _us_date(week.group(1), "report week"), _us_date(week.group(2), "report week")
    if not week_start <= week_end:
        raise AmsDocumentError(f"the report week {week_start}..{week_end} runs backwards")
    # The issue date is the one each page head prints after "Dept. of Ag Market News". Other lines can end in
    # a date too: "This report will not be released the week of December 21 and December 28, 2026" (#808).
    issued_lines = {m.group(1) for line in lines
                    if (m := re.match(rf"^Dept\. of Ag Market News ((?:{'|'.join(_MONTH_NAMES)}) \d{{1,2}}, \d{{4}})$",
                                      line))}
    if len(issued_lines) != 1:
        raise AmsDocumentError(f"the AMS PDF heads its pages with {len(issued_lines)} dates {sorted(issued_lines)}")
    issued = datetime.strptime(issued_lines.pop(), "%B %d, %Y").date()
    notes = tuple(m.group(1).strip() for line in lines if (m := re.match(r"^\*{3}(.+?)\*{3}$", line)))

    quotes: list[CashQuote] = []
    section: str | None = None
    seen: set[str] = set()
    previous = ""
    for line in lines:
        if line.startswith("Region Sale Type"):
            section = previous if previous in _EXPECTED_HEADER else None
            if section is not None:
                if line != _EXPECTED_HEADER[section]:
                    raise AmsDocumentError(f"the {section} columns read {line!r}, not the units this check reads")
                if section in seen:
                    raise AmsDocumentError(f"the AMS PDF shows the {section} section twice")
                seen.add(section)
        elif section is not None and (row := _3511_ROW.match(line)) is not None:
            quotes.append(CashQuote(
                section=section, region=row.group("region"), sale=row.group("sale"),
                basis=_basis(row.group("basis")), price=_range(row.group("price")),
                average=float(row.group("average")) if row.group("average") else None,
                freight=row.group("freight"),
            ))
        elif section is not None and re.search(r"(?:FOB|DLVD)-[A-Z/]+$", line):
            raise AmsDocumentError(f"a {section} row does not read as one quote: {line!r}")
        previous = line
    missing = sorted(set(_EXPECTED_HEADER) - seen)
    if missing:
        raise AmsDocumentError(f"the AMS PDF shows no {' or '.join(missing)} section")
    return Report3511(week_start=week_start, week_end=week_end, issued=issued, notes=notes, quotes=tuple(quotes))
