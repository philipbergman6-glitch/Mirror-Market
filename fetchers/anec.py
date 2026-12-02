"""Layer 38 — ANEC weekly Brazil port shipments by port (#707, reopens #73).

ANEC (Associação Nacional dos Exportadores de Cereais) republishes
Cargonave's line-up data as a PDF report per week: tonnes of soybeans,
soybean meal, maize, wheat, DDGS and sorghum by Brazilian port, for two
windows side by side —

* **Last Week** — shipped (``basis="shipped"``);
* **Current Week\\*** — "\\*Based on shipment schedule": the line-up, what is
  scheduled to load (``basis="scheduled"``). Never called shipments.

Route (re-probed 2026-12-02; the Next.js ``__NEXT_DATA__`` route of #73 is
gone — the site is WordPress now):

1. ``config.ANEC_LISTING_URL`` lists the statistics articles as
   ``<a class="biblioteca_row">``; the weekly ones are titled
   "Estatísticas – Semana N – YYYY", the back-catalogue "… Compilado Semana
   A a B". Resolved every run (invariant 10) — never a stored deep link.
2. ``config.ANEC_SITEMAP_URL`` (the WordPress sitemap of the custom post
   type, which the REST API does not expose) carries each article's
   ``lastmod``. An article whose lastmod matches the one stored with its rows
   is carried from storage, not re-downloaded; anything else — a new article,
   a re-issue, no stored state at all — is read. Rows are stored per article
   (a compilation re-prints weeks a weekly article carried; both issues are
   kept), so a skipped article always finds its rows; the page draws the
   newer issue of each window. A listed article absent from the sitemap is
   refused: no lastmod, nothing to skip or rank on.
3. The article page links one PDF (``/redeilpf_content/<name>.pdf``).
4. Every page titled "Weekly shipments" holds one week's per-port table.

Traps (LAYERS.md → Layer 38):

* **Mod_Security 406** on a non-browser User-Agent: the request carries a
  generic browser UA and nothing that identifies us.
* **Two PDF producers.** The weekly report extracts as words; the
  compilation as single characters ("1 9 7 .2 0 2"). One character-level
  tokenizer reads both.
* **The table is sparse**: a row prints only its non-empty cells, so a
  number's column is its position on the page, anchored on the TOTAL row
  (which prints all twelve cells, "-" for none) and then checked — every
  column must sum to its printed TOTAL or the report is refused.
* **The printed month is unreliable**: week 35/2026 prints its windows as
  "(30th to 05th Aug)" and "(06th to 12th Aug)" for 30 Aug–5 Sep and
  6–12 Sep. The week number and the printed *days* date each window, and
  both must agree; the month label only warns.
* **Blank is not zero.** Only printed cells are stored. A printed "-" is the
  publisher's zero and is kept as 0.
"""

from __future__ import annotations

import hashlib
import io
import logging
import re
import xml.etree.ElementTree as ET
from collections.abc import Callable, Iterable
from dataclasses import dataclass
from datetime import date, timedelta

import pandas as pd
import requests
from bs4 import BeautifulSoup

import config
from config import ANEC_COMMODITIES, REQUEST_TIMEOUT
from pipeline.results import FetchResult, ScraperShapeError

logger = logging.getLogger(__name__)

# A generic desktop browser string: Mod_Security answers 406 to anything
# that does not look like one. No product name, no contact details.
_HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 "
        "(KHTML, like Gecko) Chrome/131.0 Safari/537.36"
    ),
    "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,application/pdf,*/*;q=0.8",
    "Accept-Language": "pt-BR,pt;q=0.9,en;q=0.8",
}

FRAME = "port_flows"
KEY = ("week_start", "basis", "port", "commodity", "article_url")
COLUMNS = (
    "week_start", "week_end", "basis", "port", "commodity", "mt",
    "report_year", "report_week", "article_url", "article_lastmod", "pdf_url", "pdf_sha256",
)
BASES = ("shipped", "scheduled")

# The monthly export projection (the starred month of "Monthly shipments
# YYYY"): a forecast, kept in its own frame and table, never in the shipped
# rows above. One row per printed cell per issue per article.
PROJECTION_FRAME = "export_projections"
PROJECTION_KEY = ("month", "commodity", "report_year", "report_week", "article_url")
PROJECTION_COLUMNS = (
    "month", "commodity", "mt", "report_year", "report_week", "lineup_start", "lineup_end",
    "article_url", "article_lastmod", "pdf_url", "pdf_sha256",
)

_WEEKLY_TITLE = re.compile(r"Estat[ií]sticas\s*[–-]\s*Semana\s*(\d{1,2})\s*[–-]\s*(\d{4})", re.I)
_COMPILATION_TITLE = re.compile(r"Compilado", re.I)
_STATS_TITLE = re.compile(r"Estat[ií]sticas", re.I)
_NUMBER = re.compile(r"\d{1,3}(?:\.\d{3})*")
_WEEK_ID = re.compile(r"Week(\d{1,2})/(\d{4})")
_WINDOW = re.compile(r"\((\d{1,2})(?:st|nd|rd|th)to(\d{1,2})(?:st|nd|rd|th)([A-Za-z]{3})[A-Za-z]*\)")
_MONTHS = {m: i for i, m in enumerate(
    ("jan", "feb", "mar", "apr", "may", "jun", "jul", "aug", "sep", "oct", "nov", "dec"), 1)}
_MONTH_NAMES = (
    "January", "February", "March", "April", "May", "June",
    "July", "August", "September", "October", "November", "December",
)
_MONTH_ROW = re.compile(rf"({'|'.join(_MONTH_NAMES)})(\*?)")
_MONTHLY_TITLE = re.compile(r"Monthlyshipments(\d{4})", re.I)
# The monthly table's header, compacted, and the stored commodity each
# column carries; "Total Products" is checked, never stored.
_MONTHLY_HEADER = ("soybean", "soybeanmeal", "maize", "wheat", "ddgs", "sorghum", "totalproducts")
_TOTAL_PRODUCTS = "Total Products"
_MONTHLY_FOOTNOTE = "*monthlytotalbasedonshipmentschedule"

# Character grouping on the page, in PDF points. Inside a number the glyphs
# touch (gap ~0); between words of a port name ~2; between columns ≥ 20.
_ROW_TOLERANCE = 3.0
_WORD_GAP = 1.5
_CELL_GAP = 8.0
# A cell's right edge sits within this of its column's TOTAL cell ("-" is
# centred, so a wheat number lands ~8 pt right of the wheat dash).
_ANCHOR_TOLERANCE = 15.0


# ---------------------------------------------------------------------------
# Listing, sitemap, article
# ---------------------------------------------------------------------------
@dataclass(frozen=True)
class Article:
    title: str
    url: str
    kind: str  # "weekly" | "compilation"


def parse_listing(html: str) -> list[Article]:
    """The statistics articles the listing names, in listing order.

    Raises when the listing has no rows (redesign) or no weekly article — the
    newest week is the layer's reason to exist, so a listing without one has
    changed shape, not gone quiet.
    """
    soup = BeautifulSoup(html, "html.parser")
    anchors = soup.select("a.biblioteca_row")
    if not anchors:
        raise ScraperShapeError("ANEC: the statistics listing has no a.biblioteca_row links")
    articles = []
    for a in anchors:
        title = " ".join(a.get_text().split())
        href = str(a.get("href") or "")
        if not href.startswith("https://"):
            raise ScraperShapeError(f"ANEC: listing row {title!r} has no absolute link")
        if _WEEKLY_TITLE.search(title):
            articles.append(Article(title, href, "weekly"))
        elif _STATS_TITLE.search(title) and _COMPILATION_TITLE.search(title):
            articles.append(Article(title, href, "compilation"))
    if not any(a.kind == "weekly" for a in articles):
        raise ScraperShapeError(
            "ANEC: the listing holds no weekly 'Estatísticas – Semana N – YYYY' article"
        )
    return articles


def parse_sitemap(xml: str) -> dict[str, str]:
    """{article URL: lastmod} from the custom post type's sitemap."""
    try:
        root = ET.fromstring(xml)
    except ET.ParseError as exc:
        raise ScraperShapeError(f"ANEC: sitemap is not XML ({exc})") from exc
    out: dict[str, str] = {}
    for url in root.iter():
        if not url.tag.endswith("}url") and url.tag != "url":
            continue
        loc = lastmod = None
        for child in url:
            if child.tag.endswith("loc"):
                loc = (child.text or "").strip()
            elif child.tag.endswith("lastmod"):
                lastmod = (child.text or "").strip()
        if loc and lastmod:
            out[loc] = lastmod
    if not out:
        raise ScraperShapeError("ANEC: sitemap lists no <url> with a <lastmod>")
    return out


def parse_article(html: str, article: str) -> str:
    """The one PDF the article links."""
    soup = BeautifulSoup(html, "html.parser")
    pdfs = sorted({
        str(a.get("href")) for a in soup.find_all("a", href=True)
        if str(a.get("href")).lower().split("?")[0].endswith(".pdf")
    })
    if len(pdfs) != 1:
        raise ScraperShapeError(f"ANEC: article {article} links {len(pdfs)} PDFs, expected 1: {pdfs}")
    return pdfs[0]


# ---------------------------------------------------------------------------
# The per-port table
# ---------------------------------------------------------------------------
@dataclass(frozen=True)
class Report:
    year: int
    week: int
    shipped_window: tuple[date, date]
    scheduled_window: tuple[date, date]
    rows: pd.DataFrame                       # basis, port, commodity, mt
    totals: dict[tuple[str, str], int]       # (basis, commodity) → printed TOTAL


@dataclass(frozen=True)
class _Cell:
    text: str
    x0: float
    x1: float

    @property
    def compact(self) -> str:
        return self.text.replace(" ", "")


def _number(text: str) -> int:
    """A printed cell: "1.472.845" → 1472845; "-" → 0 (the publisher's zero)."""
    if text == "-":
        return 0
    if not _NUMBER.fullmatch(text):
        raise ScraperShapeError(f"ANEC: {text!r} is not a printed tonnage")
    return int(text.replace(".", ""))


def _rows_of_cells(chars: Iterable[dict]) -> list[list[_Cell]]:
    """Glyphs → rows of cells, top to bottom, each row left to right."""
    glyphs = sorted(
        (c for c in chars if str(c.get("text", "")).strip()),
        key=lambda c: (float(c["top"]), float(c["x0"])),
    )
    rows: list[list[dict]] = []
    anchor = None
    for g in glyphs:
        if anchor is None or float(g["top"]) - anchor > _ROW_TOLERANCE:
            rows.append([])
            anchor = float(g["top"])
        rows[-1].append(g)
    out = []
    for row in rows:
        row.sort(key=lambda c: float(c["x0"]))
        cells: list[_Cell] = []
        text, x0, x1 = "", None, None
        for g in row:
            gx0, gx1 = float(g["x0"]), float(g["x1"])
            if x1 is not None and gx0 - x1 > _CELL_GAP:
                cells.append(_Cell(text, x0, x1))  # type: ignore[arg-type]
                text, x0 = "", None
            elif x1 is not None and gx0 - x1 > _WORD_GAP:
                text += " "
            text += str(g["text"])
            x0 = gx0 if x0 is None else x0
            x1 = gx1 if x1 is None else max(x1, gx1)
        cells.append(_Cell(text, x0, x1))  # type: ignore[arg-type]
        out.append(cells)
    return out


def _header_labels(cells: list[_Cell]) -> list[_Cell]:
    """The header cells after PORT (the tokenizer already joins "Soybean meal")."""
    return [c for c in cells if c.compact.upper() != "PORT"]


def _resolve_windows(
    year: int, week: int, *, shipped: tuple[int, int, str], scheduled: tuple[int, int, str],
) -> tuple[tuple[date, date], tuple[date, date]]:
    """Date both windows from the week number and the printed days.

    ANEC's week N is the shipped week: Sunday–Saturday from the N-th Sunday
    of the year, its line-up the week after (2026: week 32 = 9–15 Aug
    shipped, 16–22 Aug scheduled; week 45 = 8–14 / 15–21 Nov). The
    printed *days* must agree with that; the printed month is known to be
    wrong (week 35/2026) and only warns. A disagreement on days is a changed
    numbering, and is refused rather than guessed.
    """
    jan1 = date(year, 1, 1)
    first_sunday = jan1 + timedelta(days=(6 - jan1.weekday()) % 7)
    current = first_sunday + timedelta(weeks=week)
    expected = {
        "shipped": (current - timedelta(days=7), current - timedelta(days=1)),
        "scheduled": (current, current + timedelta(days=6)),
    }
    for name, (start_day, end_day, month) in (("shipped", shipped), ("scheduled", scheduled)):
        start, end = expected[name]
        if (start.day, end.day) != (start_day, end_day):
            raise ScraperShapeError(
                f"ANEC: week {week}/{year} {name} window prints days {start_day}–{end_day}, "
                f"but the week number dates it {start:%d %b}–{end:%d %b}"
            )
        printed = _MONTHS.get(month.lower())
        if printed not in (start.month, end.month):
            logger.warning(
                "ANEC: week %d/%d %s window prints month %r for %s–%s — dated by week "
                "number and days, the label is the publisher's typo",
                week, year, name, month, start, end,
            )
    return expected["shipped"], expected["scheduled"]


def _parse_table_page(rows: list[list[_Cell]], page_no: int) -> Report:
    year, week = _week_stamp(rows, f"page {page_no}")
    where = f"week {week}/{year} (page {page_no})"

    header_i = next(
        (i for i, row in enumerate(rows) if row and row[0].compact.upper() == "PORT"), None,
    )
    total_i = next(
        (i for i, row in enumerate(rows) if row and row[0].compact.upper() == "TOTAL"), None,
    )
    if header_i is None or total_i is None or total_i <= header_i:
        raise ScraperShapeError(f"ANEC: {where} has no PORT header above a TOTAL row")

    labels = _header_labels(rows[header_i])
    names = [" ".join(c.text.split()) for c in labels]
    expected_names = list(ANEC_COMMODITIES) * 2
    if [n.lower() for n in names] != [n.lower() for n in expected_names]:
        raise ScraperShapeError(f"ANEC: {where} header reads {names}, expected {expected_names}")

    total_cells = rows[total_i][1:]
    if len(total_cells) != len(labels):
        raise ScraperShapeError(
            f"ANEC: {where} TOTAL row prints {len(total_cells)} cells, expected {len(labels)}"
        )
    anchors = [c.x1 for c in total_cells]
    for i, label in enumerate(labels):
        centre = (label.x0 + label.x1) / 2
        upper = (labels[i + 1].x0 + labels[i + 1].x1) / 2 if i + 1 < len(labels) else float("inf")
        if not centre < anchors[i] < upper:
            raise ScraperShapeError(
                f"ANEC: {where} TOTAL cell {i + 1} does not sit under {names[i]!r}"
            )

    columns = [
        (basis, ANEC_COMMODITIES[name])
        for basis in BASES for name in ANEC_COMMODITIES
    ]
    totals = {col: _number(cell.compact) for col, cell in zip(columns, total_cells, strict=True)}

    windows = _windows(rows[:header_i], labels, where)
    shipped_window, scheduled_window = _resolve_windows(year, week, **windows)

    records = []
    sums = dict.fromkeys(columns, 0)
    counts = dict.fromkeys(columns, 0)
    for row in rows[header_i + 1:total_i]:
        port = " ".join(row[0].text.split())
        if not re.search(r"[A-Za-zÀ-ÿ]", port) or _NUMBER.fullmatch(row[0].compact):
            raise ScraperShapeError(f"ANEC: {where} row starts with {port!r}, not a port name")
        taken: set[int] = set()
        for cell in row[1:]:
            mt = _number(cell.compact)
            col = min(range(len(anchors)), key=lambda j: abs(anchors[j] - cell.x1))
            if abs(anchors[col] - cell.x1) > _ANCHOR_TOLERANCE or col in taken:
                raise ScraperShapeError(
                    f"ANEC: {where} {port} cell {cell.text!r} at x={cell.x1:.0f} sits under no column"
                )
            taken.add(col)
            basis, commodity = columns[col]
            sums[columns[col]] += mt
            counts[columns[col]] += 1
            records.append({"basis": basis, "port": port, "commodity": commodity, "mt": mt})

    for key in columns:
        # ANEC prints whole tonnes rounded from fractional ones, so a column
        # of n cells may miss its rounded TOTAL by up to (n + 1) / 2 t (week
        # 41/2026 soy: 1,237,000 against 1,236,999). A cell in the wrong
        # column misses by its whole tonnage, thousands at least.
        slack = (counts[key] + 1) // 2 + 1
        if abs(sums[key] - totals[key]) > slack:
            raise ScraperShapeError(
                f"ANEC: {where} {key[0]} {key[1]} ports sum to {sums[key]:,}, "
                f"TOTAL prints {totals[key]:,}"
            )
    frame = pd.DataFrame(records, columns=["basis", "port", "commodity", "mt"])
    return Report(year, week, shipped_window, scheduled_window, frame, totals)


def _windows(rows: list[list[_Cell]], labels: list[_Cell], where: str) -> dict:
    """The two "(DDth to DDth Mon)" spans, by which half of the table they head."""
    split = (labels[5].x1 + labels[6].x0) / 2
    last = [c for row in rows for c in row if c.compact.lower().startswith("lastweek")]
    current = [c for row in rows for c in row if c.compact.lower().startswith("currentweek")]
    if len(last) != 1 or len(current) != 1 or not last[0].x1 < split < current[0].x0:
        raise ScraperShapeError(f"ANEC: {where} has no 'Last Week' | 'Current Week' heading pair")
    spans = [
        (c, m) for row in rows for c in row if (m := _WINDOW.fullmatch(c.compact))
    ]
    left = [m for c, m in spans if c.x1 < split]
    right = [m for c, m in spans if c.x0 > split]
    if len(left) != 1 or len(right) != 1:
        raise ScraperShapeError(f"ANEC: {where} prints {len(spans)} window spans, expected 2")

    def span(m: re.Match) -> tuple[int, int, str]:
        return int(m.group(1)), int(m.group(2)), m.group(3)

    return {"shipped": span(left[0]), "scheduled": span(right[0])}


def _open_pdf(content: bytes):
    import pdfplumber
    from pdfminer.pdfparser import PDFSyntaxError

    try:
        return pdfplumber.open(io.BytesIO(content))
    except (PDFSyntaxError, ValueError, TypeError) as exc:
        raise ScraperShapeError(f"ANEC: not a readable PDF ({exc})") from exc
    except Exception as exc:  # noqa: BLE001 — pdfminer raises a family of its own
        raise ScraperShapeError(f"ANEC: not a readable PDF ({exc!r})") from exc


def _week_stamp(rows: list[list[_Cell]], where: str) -> tuple[int, int]:
    """(year, week) from the page's "Week N/YYYY" stamp."""
    found = None
    for row in rows:
        for cell in row:
            m = _WEEK_ID.search(cell.compact)
            if m:
                found = (int(m.group(2)), int(m.group(1)))
    if found is None:
        raise ScraperShapeError(f"ANEC: {where} has no 'Week N/YYYY' stamp")
    return found


@dataclass(frozen=True)
class _Projection:
    """One issue's starred month: what ANEC expects that month to total."""
    year: int
    week: int
    month: date
    cells: dict[str, int]  # commodity → tonnes, printed cells only


def _parse_monthly_page(rows: list[list[_Cell]], page_no: int) -> _Projection:
    """The starred month of a "Monthly shipments YYYY" page.

    The page prints the report year's months, one row each, the current
    month starred — "*Monthly total based on shipment schedule": shipped so
    far plus the line-up, a forecast that each issue revises. Every month
    row is read and every column checked against "Total of the Year"; only
    the starred row is returned. Above the table sits a second title,
    "Monthly shipments <year − 1>", over an *image* of last year's table:
    the year that heads the text table is the title nearest above it.
    """
    year, week = _week_stamp(rows, f"page {page_no}")
    where = f"week {week}/{year} monthly page ({page_no})"

    headers = [
        i for i, row in enumerate(rows)
        if tuple(c.compact.lower() for c in row) == _MONTHLY_HEADER
    ]
    if len(headers) != 1:
        raise ScraperShapeError(
            f"ANEC: {where} has {len(headers)} 'Soybean … Total Products' header rows, expected 1"
        )
    header_i = headers[0]
    titles = [
        (i, int(m.group(1))) for i, row in enumerate(rows[:header_i]) for c in row
        if (m := _MONTHLY_TITLE.fullmatch(c.compact))
    ]
    if not titles:
        raise ScraperShapeError(f"ANEC: {where} has no 'Monthly shipments YYYY' title above its table")
    table_year = titles[-1][1]
    total_i = next(
        (i for i, row in enumerate(rows) if i > header_i and row
         and row[0].compact.lower() == "totaloftheyear"), None,
    )
    if total_i is None:
        raise ScraperShapeError(f"ANEC: {where} has no 'Total of the Year' row")
    if not any(c.compact.lower() == _MONTHLY_FOOTNOTE for row in rows[total_i:] for c in row):
        raise ScraperShapeError(
            f"ANEC: {where} lacks the '*Monthly total based on shipment schedule' footnote — "
            "the star no longer says what we label it"
        )

    labels = rows[header_i]
    columns = [*ANEC_COMMODITIES.values(), _TOTAL_PRODUCTS]
    total_cells = rows[total_i][1:]
    if len(total_cells) != len(labels):
        raise ScraperShapeError(
            f"ANEC: {where} 'Total of the Year' prints {len(total_cells)} cells, expected {len(labels)}"
        )
    anchors = [c.x1 for c in total_cells]
    for i, label in enumerate(labels):
        centre = (label.x0 + label.x1) / 2
        upper = (labels[i + 1].x0 + labels[i + 1].x1) / 2 if i + 1 < len(labels) else float("inf")
        if not centre < anchors[i] < upper:
            raise ScraperShapeError(f"ANEC: {where} total cell {i + 1} does not sit under {columns[i]!r}")
    totals = {col: _number(cell.compact) for col, cell in zip(columns, total_cells, strict=True)}

    month_rows = rows[header_i + 1:total_i]
    names = [_MONTH_ROW.fullmatch(row[0].compact) if row else None for row in month_rows]
    if [m.group(1) if m else None for m in names] != list(_MONTH_NAMES):
        raise ScraperShapeError(
            f"ANEC: {where} month rows read {[r[0].text for r in month_rows if r]}, expected January–December"
        )
    starred = [i for i, m in enumerate(names) if m and m.group(2)]
    if len(starred) != 1:
        raise ScraperShapeError(f"ANEC: {where} stars {len(starred)} months, expected exactly 1")

    sums = dict.fromkeys(columns, 0)
    counts = dict.fromkeys(columns, 0)
    projected: dict[str, int] = {}
    for i, row in enumerate(month_rows):
        taken: set[int] = set()
        for cell in row[1:]:
            mt = _number(cell.compact)
            col = min(range(len(anchors)), key=lambda j: abs(anchors[j] - cell.x1))
            if abs(anchors[col] - cell.x1) > _ANCHOR_TOLERANCE or col in taken:
                raise ScraperShapeError(
                    f"ANEC: {where} {_MONTH_NAMES[i]} cell {cell.text!r} at x={cell.x1:.0f} sits under no column"
                )
            taken.add(col)
            sums[columns[col]] += mt
            counts[columns[col]] += 1
            if i == starred[0] and columns[col] != _TOTAL_PRODUCTS:
                projected[columns[col]] = mt
    for col in columns:
        # Whole tonnes rounded from fractional ones, as in the port table.
        slack = (counts[col] + 1) // 2 + 1
        if abs(sums[col] - totals[col]) > slack:
            raise ScraperShapeError(
                f"ANEC: {where} {col} months sum to {sums[col]:,}, 'Total of the Year' prints {totals[col]:,}"
            )
    return _Projection(year, week, date(table_year, starred[0] + 1, 1), projected)


def _read_pdf(content: bytes) -> tuple[list[Report], list[_Projection]]:
    """Every per-port table and every monthly-projection page, in page order."""
    reports, projections = [], []
    with _open_pdf(content) as pdf:
        for page_no, page in enumerate(pdf.pages, 1):
            rows = _rows_of_cells(page.chars)
            compact = {c.compact.lower() for row in rows for c in row}
            if "weeklyshipments" in compact:
                reports.append(_parse_table_page(rows, page_no))
            elif any(_MONTHLY_TITLE.fullmatch(c) for c in compact):
                projections.append(_parse_monthly_page(rows, page_no))
    if not reports:
        raise ScraperShapeError("ANEC: the PDF has no 'Weekly shipments' per-port table")
    return reports, projections


def parse_report(content: bytes) -> list[Report]:
    """Every per-port table in a report PDF, in page order.

    A page is a table page when it reads "Weekly shipments". A PDF with none
    is refused: every ANEC report since 2021 carries one, so its absence is
    a changed report, not a quiet week.
    """
    return _read_pdf(content)[0]


def _projection_frame(reports: list[Report], projections: list[_Projection]) -> pd.DataFrame:
    """Projections → rows, each dated by its own issue's port table.

    The monthly page prints only "Week N/YYYY"; the same issue's port table
    in the same PDF carries the line-up window whose schedule the projection
    is based on, and that window was already checked against the printed
    days. A projection with no port table of its week is refused rather than
    dated by inference.
    """
    windows = {(r.year, r.week): r.scheduled_window for r in reports}
    records = []
    for p in projections:
        window = windows.get((p.year, p.week))
        if window is None:
            raise ScraperShapeError(
                f"ANEC: week {p.week}/{p.year} prints a monthly projection but no port table to date it"
            )
        for commodity, mt in p.cells.items():
            records.append({
                "month": p.month.isoformat(), "commodity": commodity, "mt": mt,
                "report_year": p.year, "report_week": p.week,
                "lineup_start": window[0].isoformat(), "lineup_end": window[1].isoformat(),
            })
    return pd.DataFrame(records, columns=list(PROJECTION_COLUMNS[:7]))


def parse_projections(content: bytes) -> pd.DataFrame:
    """The monthly export projections a report PDF prints, one row per cell.

    ANEC's compilations carry, per week, a "Monthly shipments YYYY" page
    whose starred month is "*Monthly total based on shipment schedule" — a
    forecast. A report without that page (the one-page weekly "Shipment
    Flow" PDF since week 45/2026) returns an empty frame: absent, not zero.
    """
    return _projection_frame(*_read_pdf(content))


# ---------------------------------------------------------------------------
# Fetch
# ---------------------------------------------------------------------------
def _http_get(url: str) -> bytes:
    resp = requests.get(url, headers=_HEADERS, timeout=REQUEST_TIMEOUT)
    if resp.status_code != 200:
        raise requests.HTTPError(f"{url}: HTTP {resp.status_code}")
    return resp.content


def _report_frames(
    article: Article, lastmod: str, pdf_url: str, content: bytes,
) -> tuple[pd.DataFrame, pd.DataFrame]:
    """One article's PDF → (port-flow rows, projection rows), both stamped
    with the article, its lastmod, the PDF URL and its SHA-256."""
    digest = hashlib.sha256(content).hexdigest()
    reports, monthly = _read_pdf(content)
    frames = []
    for report in reports:
        for basis, (start, end) in (
            ("shipped", report.shipped_window), ("scheduled", report.scheduled_window),
        ):
            part = report.rows[report.rows["basis"] == basis].copy()
            part["week_start"], part["week_end"] = start.isoformat(), end.isoformat()
            part["report_year"], part["report_week"] = report.year, report.week
            frames.append(part)
    frame = pd.concat(frames, ignore_index=True) if frames else pd.DataFrame(columns=COLUMNS)
    projections = _projection_frame(reports, monthly)
    for f in (frame, projections):
        f["article_url"], f["article_lastmod"] = article.url, lastmod
        f["pdf_url"], f["pdf_sha256"] = pdf_url, digest
    if frame.duplicated(list(KEY)).any():
        raise ScraperShapeError(f"ANEC: {article.title} prints one window's cell twice")
    if projections.duplicated(list(PROJECTION_KEY)).any():
        raise ScraperShapeError(f"ANEC: {article.title} prints one issue's projection twice")
    return frame[list(COLUMNS)], projections[list(PROJECTION_COLUMNS)]


def fetch_anec_port_flows(
    *,
    get: Callable[[str], bytes] = _http_get,
    stored: pd.DataFrame | None = None,
    stored_projections: pd.DataFrame | None = None,
) -> FetchResult:
    """Resolve the listing, read new or re-issued reports, carry the rest.

    Returns two frames: ``port_flows`` (shipped / scheduled cells) and
    ``export_projections`` (the monthly projections — a forecast, kept apart).

    ``stored`` / ``stored_projections`` are what the two tables already hold
    (pipeline.query). An article whose sitemap lastmod equals the lastmod
    stored with its port rows is carried from there — its projection rows
    with it — without downloading its PDF. Missing port state reads
    everything; so does an empty projection table, once: the port rows may
    predate the projection parser, and only a full read can tell which
    articles carry a monthly page (a one-page weekly report carries none, so
    no projection row is not, by itself, a reason to re-read).
    """
    stored = stored if stored is not None else pd.DataFrame(columns=COLUMNS)
    stored_projections = (
        stored_projections if stored_projections is not None
        else pd.DataFrame(columns=PROJECTION_COLUMNS)
    )
    projections_known = not stored_projections.empty
    try:
        articles = parse_listing(get(config.ANEC_LISTING_URL).decode("utf-8", "replace"))
        lastmods = parse_sitemap(get(config.ANEC_SITEMAP_URL).decode("utf-8", "replace"))
    except ScraperShapeError as exc:
        logger.error("%s", exc)
        return FetchResult.failed(str(exc))
    except requests.RequestException as exc:
        return FetchResult.failed(f"ANEC: listing: {exc}")

    frames, projection_frames, errors = [], [], []
    for article in articles:
        lastmod = lastmods.get(article.url)
        if lastmod is None:
            # WordPress builds its sitemap per request, so a listed article
            # missing from it is a changed site, not lag. Without a lastmod
            # the article could neither be skipped nor ranked against another
            # issue of its windows: refused, never stored with a blank.
            message = f"{article.title}: listed but absent from the sitemap, so it has no lastmod"
            logger.error("ANEC: %s", message)
            errors.append(message)
            continue
        if not stored.empty and projections_known:
            held = stored[
                (stored["article_url"] == article.url) & (stored["article_lastmod"] == lastmod)
            ]
            if not held.empty:
                logger.info("ANEC: %s unchanged since %s — carried from storage", article.title, lastmod)
                frames.append(held[list(COLUMNS)])
                projection_frames.append(stored_projections[
                    (stored_projections["article_url"] == article.url)
                    & (stored_projections["article_lastmod"] == lastmod)
                ][list(PROJECTION_COLUMNS)])
                continue
        try:
            pdf_url = parse_article(get(article.url).decode("utf-8", "replace"), article.url)
            flows, projected = _report_frames(article, lastmod, pdf_url, get(pdf_url))
            frames.append(flows)
            projection_frames.append(projected)
        except (ScraperShapeError, requests.RequestException) as exc:
            # One unreadable article never discards the others' rows, and
            # never passes as complete: the run is graded failed (partial).
            logger.error("ANEC: %s: %s", article.title, exc)
            errors.append(f"{article.title}: {exc}")

    frame = pd.concat(frames, ignore_index=True) if frames else pd.DataFrame()
    projections = (
        pd.concat([f for f in projection_frames if not f.empty], ignore_index=True)
        if any(not f.empty for f in projection_frames)
        else pd.DataFrame(columns=PROJECTION_COLUMNS)
    )
    data = {FRAME: frame, PROJECTION_FRAME: projections}
    if errors:
        message = "; ".join(errors)
        return FetchResult.partial(data, message) if not frame.empty else FetchResult.failed(message)
    if frame.empty:
        return FetchResult.empty("ANEC: the statistics articles printed no port cells")
    return FetchResult.ok(data)
