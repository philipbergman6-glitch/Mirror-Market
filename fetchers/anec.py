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
   a re-issue, no stored state at all — is read.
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
KEY = ("week_start", "basis", "port", "commodity")
COLUMNS = (
    "week_start", "week_end", "basis", "port", "commodity", "mt",
    "report_year", "report_week", "article_url", "article_lastmod", "pdf_url", "pdf_sha256",
)
BASES = ("shipped", "scheduled")

_WEEKLY_TITLE = re.compile(r"Estat[ií]sticas\s*[–-]\s*Semana\s*(\d{1,2})\s*[–-]\s*(\d{4})", re.I)
_COMPILATION_TITLE = re.compile(r"Compilado", re.I)
_STATS_TITLE = re.compile(r"Estat[ií]sticas", re.I)
_NUMBER = re.compile(r"\d{1,3}(?:\.\d{3})*")
_WEEK_ID = re.compile(r"Week(\d{1,2})/(\d{4})")
_WINDOW = re.compile(r"\((\d{1,2})(?:st|nd|rd|th)to(\d{1,2})(?:st|nd|rd|th)([A-Za-z]{3})[A-Za-z]*\)")
_MONTHS = {m: i for i, m in enumerate(
    ("jan", "feb", "mar", "apr", "may", "jun", "jul", "aug", "sep", "oct", "nov", "dec"), 1)}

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
    where = f"page {page_no}"
    week_id = None
    for row in rows:
        for cell in row:
            m = _WEEK_ID.search(cell.compact)
            if m:
                week_id = (int(m.group(2)), int(m.group(1)))
    if week_id is None:
        raise ScraperShapeError(f"ANEC: {where} has no 'Week N/YYYY' stamp")
    year, week = week_id
    where = f"week {week}/{year} ({where})"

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


def parse_report(content: bytes) -> list[Report]:
    """Every per-port table in a report PDF, in page order.

    A page is a table page when it reads "Weekly shipments". A PDF with none
    is refused: every ANEC report since 2021 carries one, so its absence is
    a changed report, not a quiet week.
    """
    reports = []
    with _open_pdf(content) as pdf:
        for page_no, page in enumerate(pdf.pages, 1):
            rows = _rows_of_cells(page.chars)
            if not any(c.compact.lower() == "weeklyshipments" for row in rows for c in row):
                continue
            reports.append(_parse_table_page(rows, page_no))
    if not reports:
        raise ScraperShapeError("ANEC: the PDF has no 'Weekly shipments' per-port table")
    return reports


# ---------------------------------------------------------------------------
# Fetch
# ---------------------------------------------------------------------------
def _http_get(url: str) -> bytes:
    resp = requests.get(url, headers=_HEADERS, timeout=REQUEST_TIMEOUT)
    if resp.status_code != 200:
        raise requests.HTTPError(f"{url}: HTTP {resp.status_code}")
    return resp.content


def _report_frame(article: Article, lastmod: str, pdf_url: str, content: bytes) -> pd.DataFrame:
    digest = hashlib.sha256(content).hexdigest()
    frames = []
    for report in parse_report(content):
        for basis, (start, end) in (
            ("shipped", report.shipped_window), ("scheduled", report.scheduled_window),
        ):
            part = report.rows[report.rows["basis"] == basis].copy()
            part["week_start"], part["week_end"] = start.isoformat(), end.isoformat()
            part["report_year"], part["report_week"] = report.year, report.week
            frames.append(part)
    frame = pd.concat(frames, ignore_index=True) if frames else pd.DataFrame(columns=COLUMNS)
    frame["article_url"], frame["article_lastmod"] = article.url, lastmod
    frame["pdf_url"], frame["pdf_sha256"] = pdf_url, digest
    return frame[list(COLUMNS)]


def _newest_first(frame: pd.DataFrame) -> pd.DataFrame:
    """One row per key: the article with the later lastmod wins a shared window."""
    if frame.empty:
        return frame
    ordered = frame.sort_values(["article_lastmod", "report_week"], ascending=False, kind="stable")
    # Within an article the windows are disjoint per basis; across articles
    # (a weekly report and the compilation that re-issues it) the newer issue
    # replaces the whole window, so dedupe on the window, not the cell.
    winner = ordered.drop_duplicates(["week_start", "basis"])[["week_start", "basis", "article_url"]]
    kept = frame.merge(winner, on=["week_start", "basis", "article_url"], how="inner")
    return kept[list(COLUMNS)].reset_index(drop=True)


def fetch_anec_port_flows(
    *,
    get: Callable[[str], bytes] = _http_get,
    stored: pd.DataFrame | None = None,
) -> FetchResult:
    """Resolve the listing, read new or re-issued reports, carry the rest.

    ``stored`` is what the table already holds (pipeline.query); an article
    whose sitemap lastmod equals the lastmod stored with its rows is carried
    from there without downloading its PDF. Missing state reads everything.
    """
    stored = stored if stored is not None else pd.DataFrame(columns=COLUMNS)
    try:
        articles = parse_listing(get(config.ANEC_LISTING_URL).decode("utf-8", "replace"))
        lastmods = parse_sitemap(get(config.ANEC_SITEMAP_URL).decode("utf-8", "replace"))
    except ScraperShapeError as exc:
        logger.error("%s", exc)
        return FetchResult.failed(str(exc))
    except requests.RequestException as exc:
        return FetchResult.failed(f"ANEC: listing: {exc}")

    frames, errors = [], []
    for article in articles:
        lastmod = lastmods.get(article.url)
        if lastmod is None:
            # Not in the sitemap: no lastmod to skip on, so it is always read.
            logger.warning("ANEC: %s has no sitemap lastmod — reading it", article.url)
            lastmod = ""
        if lastmod and not stored.empty:
            held = stored[
                (stored["article_url"] == article.url) & (stored["article_lastmod"] == lastmod)
            ]
            if not held.empty:
                logger.info("ANEC: %s unchanged since %s — carried from storage", article.title, lastmod)
                frames.append(held[list(COLUMNS)])
                continue
        try:
            pdf_url = parse_article(get(article.url).decode("utf-8", "replace"), article.url)
            frames.append(_report_frame(article, lastmod, pdf_url, get(pdf_url)))
        except (ScraperShapeError, requests.RequestException) as exc:
            # One unreadable article never discards the others' rows, and
            # never passes as complete: the run is graded failed (partial).
            logger.error("ANEC: %s: %s", article.title, exc)
            errors.append(f"{article.title}: {exc}")

    frame = _newest_first(pd.concat(frames, ignore_index=True)) if frames else pd.DataFrame()
    if errors:
        message = "; ".join(errors)
        return FetchResult.partial({FRAME: frame}, message) if not frame.empty else FetchResult.failed(message)
    if frame.empty:
        return FetchResult.empty("ANEC: the statistics articles printed no port cells")
    return FetchResult.ok({FRAME: frame})
