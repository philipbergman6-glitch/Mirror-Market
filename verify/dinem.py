"""MAGyP's official FOB circulars, read from the DINEM HTML pages.

The product's fetcher (Layer 21, ``fetchers/magyp_fob.py``) reads MAGyP's
JSON web service on www.magyp.gob.ar. This reads a different document of the
same publication, the DINEM "Consulta Precios FOB" pages on
dinem.magyp.gob.ar, with its own parser: the index of the newest circulars
(``wp_fob_consall``), then one circular (``wp_fob_conslista``). A defect in
the fetcher's request, position map or window parse cannot reappear here by
construction.

Both pages are GeneXus forms. The rows a reader sees are carried in one
hidden input, ``GridContainerDataV``, as a JSON array; the script on the page
renders them. That input is read here, and the circular's own number and date
from the form state, so a page for another day cannot pass as the one asked
for.

V1 (#474) saw the HTML lag the JSON by at least 40 h: a circular can be in
the product and not yet here. That is an availability fact, never a
discrepancy (spec #639).
"""

from __future__ import annotations

import html as html_lib
import json
import re
import urllib.error
import urllib.request
from dataclasses import dataclass
from datetime import date, datetime

from bs4 import BeautifulSoup, Tag

BASE = "https://dinem.magyp.gob.ar/"
INDEX_URL = f"{BASE}dinem_fob.wp_fob_consall.aspx"
IDENTITY = "MAGyP Subsecretaría de Mercados Agropecuarios, DINEM 'Precios FOB Oficiales' circular (HTML)"
# DINEM states a circular's date, never the hour it posted.
VINTAGE_NOTE = "publication time unknown"
# A generic client name: the verifier sends nothing that identifies the project's people.
_USER_AGENT = "soy-verifier/1 (+python-urllib)"
_TIMEOUT_S = 40

_SPANISH_MONTHS = {
    "ene": 1, "feb": 2, "mar": 3, "abr": 4, "may": 5, "jun": 6,
    "jul": 7, "ago": 8, "sep": 9, "set": 9, "oct": 10, "nov": 11, "dic": 12,
}
_MONTH_YEAR = re.compile(r"^([A-Za-z]{3})/(\d{4})$")


class SourceUnavailable(RuntimeError):
    """A DINEM page could not be fetched."""


class DinemDocumentError(ValueError):
    """DINEM answered, but not with a page this parser can trust."""


class NotPosted(DinemDocumentError):
    """DINEM served a circular's page with no rows: the empty shell of a circular not posted yet."""


@dataclass(frozen=True)
class CircularRef:
    """One row of the index: enough to address the circular's own page."""

    day: date
    number: int
    communique: int
    mod: int

    @property
    def url(self) -> str:
        return circular_url(self.day.strftime("%Y%m%d"), self.number, self.communique, self.mod)


@dataclass(frozen=True)
class Row:
    """One printed price: an NCM position, its description, one shipment window."""

    ncm: str
    description: str
    price: int          # USD/MT, whole dollars as printed
    window: tuple[str, str] | None  # ("YYYY-MM", "YYYY-MM"), None where the circular names no window


@dataclass(frozen=True)
class Circular:
    number: int
    day: date
    rows: tuple[Row, ...]


def circular_url(yyyymmdd: str, number: int, communique: int, mod: int) -> str:
    return f"{BASE}dinem_fob.wp_fob_conslista.aspx?{yyyymmdd},{number},{communique},{mod}"


def fetch(url: str) -> bytes:
    request = urllib.request.Request(url, headers={"User-Agent": _USER_AGENT})
    try:
        with urllib.request.urlopen(request, timeout=_TIMEOUT_S) as response:  # noqa: S310 — a fixed https host
            body: bytes = response.read()
    except (urllib.error.URLError, TimeoutError, OSError) as exc:
        raise SourceUnavailable(f"DINEM page {url} could not be fetched: {exc}") from exc
    return body


def _soup(document: bytes) -> BeautifulSoup:
    try:
        return BeautifulSoup(document.decode("utf-8"), "html.parser")
    except UnicodeDecodeError as exc:
        raise DinemDocumentError(f"DINEM page is not UTF-8: {exc}") from exc


def _grid(soup: BeautifulSoup) -> list[list[str]]:
    node = soup.find("input", attrs={"name": "GridContainerDataV"})
    value = node.get("value") if isinstance(node, Tag) else None
    if not isinstance(value, str):
        raise DinemDocumentError("DINEM page carries no GridContainerDataV grid")
    try:
        rows = json.loads(value)
    except json.JSONDecodeError as exc:
        raise DinemDocumentError(f"DINEM grid is not JSON: {exc}") from exc
    if not isinstance(rows, list) or not all(isinstance(r, list) and all(isinstance(c, str) for c in r) for r in rows):
        raise DinemDocumentError("DINEM grid is not a list of string rows")
    return rows


def _state(soup: BeautifulSoup) -> dict[str, object]:
    node = soup.find("input", attrs={"name": "GXState"})
    value = node.get("value") if isinstance(node, Tag) else None
    if not isinstance(value, str):
        raise DinemDocumentError("DINEM page carries no GXState form state")
    try:
        state = json.loads(html_lib.unescape(value))
    except json.JSONDecodeError as exc:
        raise DinemDocumentError(f"DINEM form state is not JSON: {exc}") from exc
    if not isinstance(state, dict):
        raise DinemDocumentError("DINEM form state is not an object")
    return state


def _int(text: str, what: str) -> int:
    if not re.fullmatch(r"\d+", text.strip()):
        raise DinemDocumentError(f"DINEM {what} {text!r} is not a whole number")
    return int(text.strip())


def parse_index(document: bytes) -> tuple[CircularRef, ...]:
    """The index's circulars, newest first, as the page lists them."""
    refs = []
    for row in _grid(_soup(document)):
        if len(row) != 7:
            raise DinemDocumentError(f"DINEM index row has {len(row)} cells, expected 7: {row!r}")
        try:
            day = datetime.strptime(row[2], "%d/%m/%Y").date()
        except ValueError as exc:
            raise DinemDocumentError(f"DINEM index date {row[2]!r} is not dd/mm/yyyy") from exc
        refs.append(CircularRef(day=day, number=_int(row[3], "circular number"),
                                communique=_int(row[4], "communiqué number"), mod=_int(row[5], "mod")))
    if not refs:
        raise DinemDocumentError("DINEM index lists no circulars")
    return tuple(refs)


def _month(text: str) -> str:
    match = _MONTH_YEAR.match(text.strip())
    if match is None or match.group(1).casefold() not in _SPANISH_MONTHS:
        raise DinemDocumentError(f"DINEM shipment month {text!r} is not 'Mmm/yyyy'")
    return f"{match.group(2)}-{_SPANISH_MONTHS[match.group(1).casefold()]:02d}"


def _window(start: str, end: str) -> tuple[str, str] | None:
    if not start.strip() and not end.strip():
        return None
    if not start.strip() or not end.strip():
        raise DinemDocumentError(f"DINEM shipment window {start!r}..{end!r} names one end only")
    window = (_month(start), _month(end))
    if window[1] < window[0]:
        raise DinemDocumentError(f"DINEM shipment window {start}..{end} ends before it starts")
    return window


def parse_circular(document: bytes) -> Circular:
    """One circular: its own number and date, and every printed row."""
    soup = _soup(document)
    state = _state(soup)
    number_text, day_text = state.get("vDIM_PRECIOFOB_NCIRC1"), state.get("vDIM_PRECIOFOB_FECHA")
    if not isinstance(number_text, str) or not isinstance(day_text, str):
        raise DinemDocumentError("DINEM circular page names no circular number or date")
    number = _int(number_text, "circular number")
    if number == 0:
        raise DinemDocumentError("DINEM circular page is the empty 'NCirc0' shell: the circular is not posted")
    try:
        day = datetime.strptime(day_text.strip(), "%Y/%m/%d").date()
    except ValueError as exc:
        raise DinemDocumentError(f"DINEM circular date {day_text!r} is not yyyy/mm/dd") from exc
    rows = []
    for cells in _grid(soup):
        if len(cells) != 5:
            raise DinemDocumentError(f"DINEM circular row has {len(cells)} cells, expected 5: {cells!r}")
        ncm, description, price, start, end = cells
        if not re.fullmatch(r"\d{8}", ncm.strip()):
            raise DinemDocumentError(f"DINEM position {ncm!r} is not an 8-digit NCM code")
        rows.append(Row(ncm=ncm.strip(), description=" ".join(description.split()),
                        price=_int(price, "price"), window=_window(start, end)))
    if not rows:
        raise NotPosted(f"DINEM serves circular {number} of {day} with no rows: the page of a circular not posted")
    return Circular(number=number, day=day, rows=tuple(rows))
