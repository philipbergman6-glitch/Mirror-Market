"""BCB PTAX closing rates for the US dollar, read from the BCB's PTAX CSV download (AL8 #647).

The product's fetcher (Layer 7, #701) reads the Olinda OData service
``CotacaoDolarPeriodo``. This reads a different document of the same
publication, the closing-bulletin (``Fechamento``) CSV of the ``ptax_internet``
service, with its own parser. A defect in the fetcher's request, parse or
inversion therefore cannot reappear here by construction.

Row shape, probed 2026-12-08: ``DDMMYYYY;220;A;USD;<compra>;<venda>;<paridade
compra>;<paridade venda>``, decimal comma, no header, one row per bulletin day.
A window holding no bulletin answers **HTTP 200 with an HTML page** ("Não
existe informação para a pesquisa efetuada!"), never an empty CSV, so a body
that is not the CSV is refused rather than read as a quiet window.

Reuse: BCB open data, no key; attributed "Banco Central do Brasil (PTAX)"
(``verify.publishers``).
"""

from __future__ import annotations

import re
import urllib.error
import urllib.request
from dataclasses import dataclass
from datetime import date, datetime, time, timedelta, timezone
from zoneinfo import ZoneInfo

# The service, US dollar (ChkMoeda=61); a request adds its dated window.
SERVICE_URL = (
    "https://ptax.bcb.gov.br/ptax_internet/consultaBoletim.do?method=gerarCSVFechamentoMoedaNoPeriodo&ChkMoeda=61"
)
CSV_URL = SERVICE_URL + "&DATAINI={start}&DATAFIM={end}"
IDENTITY = "BCB PTAX closing bulletin (Fechamento), USD, ptax_internet CSV"
# The CSV stamps a bulletin day, never a time.
VINTAGE_NOTE = "publication time unknown"
# The closing bulletin lands 13:00–13:59 Brasília on 3,585 of 3,768 days since
# 2011, and as late as 17:51 during the 2022 staff strike (LAYERS.md, Layer 7).
# Two hours past 18:00 a bulletin still absent is overdue: the copy is stale.
PUBLISHED_BY = time(18, 0)
PUBLICATION_TZ = ZoneInfo("America/Sao_Paulo")
OVERDUE_AFTER = timedelta(hours=2)
# The window asked for around a displayed date: three weeks back reaches a
# bulletin through any Brazilian holiday run, a week forward names a matching
# later day. The service accepts an end date in the future.
WINDOW_BEFORE = timedelta(days=21)
WINDOW_AFTER = timedelta(days=7)

# A generic client name: the verifier sends nothing that identifies the project's people.
_USER_AGENT = "soy-verifier/1 (+python-urllib)"
_TIMEOUT_S = 30
_ROW = re.compile(r"^(\d{2})(\d{2})(\d{4});(\d{3});([A-Z]);([A-Z]{3});([\d.,]+);([\d.,]+);([\d.,]+);([\d.,]+)$")
_USD_CODE = "220"


class SourceUnavailable(RuntimeError):
    """The PTAX document could not be fetched."""


class PtaxDocumentError(ValueError):
    """The BCB answered, but not with a PTAX closing CSV this parser can trust."""


@dataclass(frozen=True)
class Bulletin:
    compra: float  # BRL per USD, bid
    venda: float   # BRL per USD, offer: the contract convention the product shows


@dataclass(frozen=True)
class PtaxRates:
    """The closing bulletin for each day the document carries."""

    by_date: dict[date, Bulletin]

    @property
    def first(self) -> date:
        return min(self.by_date)

    @property
    def last(self) -> date:
        return max(self.by_date)


def due_by(day: date) -> datetime:
    """When ``day``'s closing bulletin is overdue, in UTC."""
    local = datetime.combine(day, PUBLISHED_BY, tzinfo=PUBLICATION_TZ) + OVERDUE_AFTER
    return local.astimezone(timezone.utc)


def window(around: date) -> tuple[date, date]:
    return around - WINDOW_BEFORE, around + WINDOW_AFTER


def url_for(start: date, end: date) -> str:
    return CSV_URL.format(start=start.strftime("%d/%m/%Y"), end=end.strftime("%d/%m/%Y"))


def fetch(url: str) -> bytes:
    request = urllib.request.Request(url, headers={"User-Agent": _USER_AGENT})
    try:
        with urllib.request.urlopen(request, timeout=_TIMEOUT_S) as response:  # noqa: S310 — https or a file: copy
            body: bytes = response.read()
    except (urllib.error.URLError, TimeoutError, OSError) as exc:
        raise SourceUnavailable(f"PTAX document {url} could not be fetched: {exc}") from exc
    return body


def _number(text: str, what: str) -> float:
    if "." in text:
        raise PtaxDocumentError(f"PTAX {what} {text!r} is not a decimal-comma number")
    try:
        value = float(text.replace(",", "."))
    except ValueError as exc:
        raise PtaxDocumentError(f"PTAX {what} {text!r} is not a number") from exc
    if not value > 0:
        raise PtaxDocumentError(f"PTAX {what} is {text}: rates must be positive")
    return value


def parse(document: bytes) -> PtaxRates:
    text = document.decode("latin-1")
    if "<html" in text.lower() or text.lstrip().startswith("<"):
        raise PtaxDocumentError(
            "the BCB answered with an HTML page, not the PTAX CSV: no closing bulletin in the window "
            "asked for, or the request was refused"
        )
    by_date: dict[date, Bulletin] = {}
    for line in text.splitlines():
        line = line.strip()
        if not line:
            continue
        match = _ROW.match(line)
        if match is None:
            raise PtaxDocumentError(f"PTAX row {line!r} is not DDMMYYYY;code;type;currency;compra;venda;…")
        dd, mm, yyyy, code, _kind, currency, compra_text, venda_text, *_ = match.groups()
        if currency != "USD" or code != _USD_CODE:
            raise PtaxDocumentError(f"PTAX row {line!r} is not the US dollar (code {_USD_CODE})")
        try:
            day = date(int(yyyy), int(mm), int(dd))
        except ValueError as exc:
            raise PtaxDocumentError(f"PTAX date {dd}{mm}{yyyy} is not a calendar date") from exc
        if day.weekday() >= 5:
            raise PtaxDocumentError(f"PTAX carries a bulletin on {day}, a weekend")
        bulletin = Bulletin(compra=_number(compra_text, f"compra on {day}"),
                            venda=_number(venda_text, f"venda on {day}"))
        if bulletin.compra > bulletin.venda:
            raise PtaxDocumentError(f"PTAX {day}: compra {bulletin.compra} is above venda {bulletin.venda}")
        if day in by_date and by_date[day] != bulletin:
            raise PtaxDocumentError(f"PTAX carries two different closing bulletins for {day}")
        by_date[day] = bulletin
    if not by_date:
        raise PtaxDocumentError("PTAX document carries no closing bulletin")
    return PtaxRates(by_date=by_date)
