"""Layer 38 — ANEC weekly Brazil port shipments by port (#707).

The read a buyer takes from it: how many tonnes of beans, meal and corn left
each Brazilian port last week, and how many are scheduled (line-up) for this
week. The expected numbers below are read off the published PDFs by hand
(week 45/2026; compilation weeks 41 and 35), never recomputed by the parser.

What these pin:

1. **Every cell lands in its column.** The table is sparse, so a number's
   column is its position on the page, checked against the printed TOTAL row.
2. **Both PDF producers parse** — the weekly report and the compilation,
   whose characters come out one by one.
3. **The windows are dated by the week number and the printed days**; the
   printed month is known to be wrong (week 35 prints Sep 6–12 as "Aug").
4. **Layout drift raises ScraperShapeError**, never a guessed number.
5. **The listing is resolved every run**, and an article whose sitemap
   lastmod has not moved is carried from storage, not re-downloaded.
"""

from __future__ import annotations

from datetime import date
from pathlib import Path

import pandas as pd
import pytest

import config
from fetchers import anec
from pipeline.results import ScraperShapeError

FIXTURES = Path(__file__).parent / "fixtures"
WEEK45 = FIXTURES / "anec_week45_2026.pdf"
COMPILADO = FIXTURES / "anec_compilado_2026_w41_w35.pdf"


def _cell(reports, report_week, basis, port, commodity):
    report = next(r for r in reports if r.week == report_week)
    rows = report.rows
    hit = rows[(rows["basis"] == basis) & (rows["port"] == port) & (rows["commodity"] == commodity)]
    assert len(hit) <= 1
    return None if hit.empty else int(hit["mt"].iloc[0])


# ---------------------------------------------------------------------------
# 1–3. The per-port table
# ---------------------------------------------------------------------------
def test_week45_windows_are_dated_shipped_and_scheduled():
    (report,) = anec.parse_report(WEEK45.read_bytes())
    assert (report.year, report.week) == (2026, 45)
    assert report.shipped_window == (date(2026, 11, 8), date(2026, 11, 14))
    assert report.scheduled_window == (date(2026, 11, 15), date(2026, 11, 21))


def test_week45_cells_land_in_their_columns():
    reports = anec.parse_report(WEEK45.read_bytes())
    # SANTOS — shipped 08–14 Nov: soy 145.548, meal 126.034, maize 647.380,
    # sorghum 50.418; no wheat, no DDGS printed.
    assert _cell(reports, 45, "shipped", "SANTOS", "Soybeans") == 145_548
    assert _cell(reports, 45, "shipped", "SANTOS", "Soybean Meal") == 126_034
    assert _cell(reports, 45, "shipped", "SANTOS", "Maize") == 647_380
    assert _cell(reports, 45, "shipped", "SANTOS", "Sorghum") == 50_418
    assert _cell(reports, 45, "shipped", "SANTOS", "Wheat") is None
    # SANTOS — scheduled 15–21 Nov: soy 318.218, meal 338.941, maize 889.751,
    # DDGS 27.500, sorghum 67.525.
    assert _cell(reports, 45, "scheduled", "SANTOS", "Soybeans") == 318_218
    assert _cell(reports, 45, "scheduled", "SANTOS", "DDGS") == 27_500
    assert _cell(reports, 45, "scheduled", "SANTOS", "Sorghum") == 67_525
    # A sparse row: VITÓRIA's first printed number, 71.405, sits under
    # Sorghum (last week) and its second, 70.494, under Soybean (current
    # week) — position on the page decides the column, not print order.
    assert _cell(reports, 45, "shipped", "VITÓRIA", "Sorghum") == 71_405
    assert _cell(reports, 45, "shipped", "VITÓRIA", "Soybeans") is None
    assert _cell(reports, 45, "scheduled", "VITÓRIA", "Soybeans") == 70_494
    assert _cell(reports, 45, "scheduled", "VITÓRIA", "Maize") == 66_000
    assert _cell(reports, 45, "scheduled", "VITÓRIA", "Sorghum") == 20_000
    # PARANAGUÁ is the only wheat line: 61.516 scheduled.
    assert _cell(reports, 45, "scheduled", "PARANAGUÁ", "Wheat") == 61_516


def test_week45_printed_cells_only_blank_is_not_zero():
    (report,) = anec.parse_report(WEEK45.read_bytes())
    rows = report.rows
    # 19 named ports, but ILHÉUS, BELÉM etc. print nothing: no row, not a 0.
    assert "ILHÉUS" not in set(rows["port"])
    assert "TOTAL" not in set(rows["port"])
    assert (rows["mt"] > 0).all()
    # Brazil soybean shipped total as printed: 806.106.
    shipped = rows[(rows["basis"] == "shipped") & (rows["commodity"] == "Soybeans")]
    assert shipped["mt"].sum() == 806_106
    assert report.totals[("shipped", "Soybeans")] == 806_106
    assert report.totals[("shipped", "Wheat")] == 0   # printed "-"


def test_compilation_pages_parse_and_week35_month_typo_is_overruled():
    reports = anec.parse_report(COMPILADO.read_bytes())
    assert [r.week for r in reports] == [41, 35]
    w41, w35 = reports
    assert w41.shipped_window == (date(2026, 10, 11), date(2026, 10, 17))
    assert w41.scheduled_window == (date(2026, 10, 18), date(2026, 10, 24))
    # Week 35 prints "(30th to 05th Aug)" and "(06th to 12th Aug)": the days
    # and the week number agree on 30 Aug–5 Sep and 6–12 Sep.
    assert w35.shipped_window == (date(2026, 8, 30), date(2026, 9, 5))
    assert w35.scheduled_window == (date(2026, 9, 6), date(2026, 9, 12))
    # Week 41 shipped soy: SANTOS 197.202, TOTAL 1.236.999 (character-spaced
    # producer).
    assert _cell(reports, 41, "shipped", "SANTOS", "Soybeans") == 197_202
    assert w41.totals[("shipped", "Soybeans")] == 1_236_999
    assert _cell(reports, 41, "scheduled", "SANTOS", "Soybeans") == 480_943


# ---------------------------------------------------------------------------
# 4. Drift raises
# ---------------------------------------------------------------------------
def test_a_column_that_does_not_sum_to_its_total_raises(monkeypatch):
    # Rounding slack is half a tonne a cell; a misread cell is off by far more.
    real = anec._number

    def skewed(text):
        value = real(text)
        return value + 100 if value == 145_548 else value

    monkeypatch.setattr(anec, "_number", skewed)
    with pytest.raises(ScraperShapeError, match="TOTAL"):
        anec.parse_report(WEEK45.read_bytes())


def test_a_pdf_with_no_port_table_raises():
    import io

    from pypdf import PdfWriter

    blank = PdfWriter()
    blank.add_blank_page(width=200, height=200)
    buf = io.BytesIO()
    blank.write(buf)
    with pytest.raises(ScraperShapeError, match="Weekly shipments"):
        anec.parse_report(buf.getvalue())


def test_not_a_pdf_raises():
    with pytest.raises(ScraperShapeError):
        anec.parse_report(b"<html>Not Acceptable!</html>")


def test_window_days_that_disagree_with_the_week_number_raise():
    with pytest.raises(ScraperShapeError, match="week 45"):
        anec._resolve_windows(2026, 45, shipped=(1, 7, "Nov"), scheduled=(8, 14, "Nov"))


def test_windows_across_the_new_year():
    # Week 52/2026 ships from the 52nd Sunday of 2026 (27 Dec) into 2027.
    shipped, scheduled = anec._resolve_windows(
        2026, 52, shipped=(27, 2, "Jan"), scheduled=(3, 9, "Jan"),
    )
    assert shipped == (date(2026, 12, 27), date(2027, 1, 2))
    assert scheduled == (date(2027, 1, 3), date(2027, 1, 9))
    # Week 1/2027 starts on the first Sunday of 2027 (3 Jan).
    shipped, _ = anec._resolve_windows(2027, 1, shipped=(3, 9, "Jan"), scheduled=(10, 16, "Jan"))
    assert shipped == (date(2027, 1, 3), date(2027, 1, 9))


# ---------------------------------------------------------------------------
# 5. Listing, sitemap, article
# ---------------------------------------------------------------------------
def test_listing_names_the_statistics_articles():
    articles = anec.parse_listing((FIXTURES / "anec_estatisticas.html").read_text())
    assert [a.url for a in articles] == [
        "https://anec.com.br/biblioteca/estatisticas-semana-45-2026/",
        "https://anec.com.br/biblioteca/anec-estatisticas-de-2026-compilado-semana-32-a-41/",
    ]
    assert [a.kind for a in articles] == ["weekly", "compilation"]


def test_listing_without_rows_raises():
    with pytest.raises(ScraperShapeError, match="biblioteca_row"):
        anec.parse_listing("<html><body>nothing</body></html>")


def test_listing_without_a_weekly_article_raises():
    html = '<a href="https://anec.com.br/biblioteca/soja-2008/" class="biblioteca_row">Soja 2008</a>'
    with pytest.raises(ScraperShapeError, match="weekly"):
        anec.parse_listing(html)


def test_sitemap_gives_each_article_its_lastmod():
    lastmods = anec.parse_sitemap((FIXTURES / "anec_sitemap_biblioteca.xml").read_text())
    assert lastmods["https://anec.com.br/biblioteca/estatisticas-semana-45-2026/"] == (
        "2026-11-19T19:31:55+00:00"
    )


def test_article_names_exactly_one_pdf():
    url = anec.parse_article((FIXTURES / "anec_article_week45.html").read_text(), "a")
    assert url == "https://anec.com.br/redeilpf_content/Shipment-Flow-ANEC-Week-45-2026.pdf"


def test_article_with_two_different_pdfs_raises():
    html = '<a href="https://x/a.pdf">a</a><a href="https://x/b.pdf">b</a>'
    with pytest.raises(ScraperShapeError, match="2 PDFs"):
        anec.parse_article(html, "art")


# ---------------------------------------------------------------------------
# Fetch orchestration: resolve every run, skip unchanged lastmods
# ---------------------------------------------------------------------------
WEEKLY_URL = "https://anec.com.br/biblioteca/estatisticas-semana-45-2026/"
COMP_URL = "https://anec.com.br/biblioteca/anec-estatisticas-de-2026-compilado-semana-32-a-41/"
WEEKLY_PDF = "https://anec.com.br/redeilpf_content/Shipment-Flow-ANEC-Week-45-2026.pdf"
COMP_PDF = "https://anec.com.br/redeilpf_content/ANEC-Estatisticas-de-2026-Compilado.pdf"


class _Web:
    """Serves the fixtures by URL and records what was asked for."""

    def __init__(self, sitemap: str | None = None):
        comp_article = f'<a href="{COMP_PDF}">pdf</a>'
        self.pages: dict[str, bytes] = {
            config.ANEC_LISTING_URL: (FIXTURES / "anec_estatisticas.html").read_bytes(),
            config.ANEC_SITEMAP_URL: (
                sitemap or (FIXTURES / "anec_sitemap_biblioteca.xml").read_text()
            ).encode(),
            WEEKLY_URL: (FIXTURES / "anec_article_week45.html").read_bytes(),
            COMP_URL: comp_article.encode(),
            WEEKLY_PDF: WEEK45.read_bytes(),
            COMP_PDF: COMPILADO.read_bytes(),
        }
        self.asked: list[str] = []

    def __call__(self, url: str) -> bytes:
        self.asked.append(url)
        return self.pages[url]


def test_fetch_reads_every_statistics_article_when_nothing_is_stored():
    web = _Web()
    result = anec.fetch_anec_port_flows(get=web, stored=pd.DataFrame())
    assert result.status == "ok"
    frame = result.data["port_flows"]
    assert {WEEKLY_PDF, COMP_PDF} <= set(web.asked)
    assert set(frame["report_week"]) == {45, 41, 35}
    assert set(frame["article_lastmod"]) == {
        "2026-11-19T19:31:55+00:00", "2026-10-30T14:30:42+00:00",
    }
    assert frame["pdf_sha256"].str.len().eq(64).all()


def test_fetch_carries_an_unchanged_article_from_storage_without_downloading():
    first = anec.fetch_anec_port_flows(get=_Web(), stored=pd.DataFrame()).data["port_flows"]
    web = _Web()
    again = anec.fetch_anec_port_flows(get=web, stored=first)
    assert WEEKLY_PDF not in web.asked and COMP_PDF not in web.asked
    # The listing and the sitemap are still asked: the newest article is
    # resolved every run (invariant 10).
    assert config.ANEC_LISTING_URL in web.asked and config.ANEC_SITEMAP_URL in web.asked
    pd.testing.assert_frame_equal(
        again.data["port_flows"].sort_values(list(anec.KEY)).reset_index(drop=True),
        first.sort_values(list(anec.KEY)).reset_index(drop=True),
        check_dtype=False,
    )


def test_fetch_rereads_an_article_whose_lastmod_moved():
    first = anec.fetch_anec_port_flows(get=_Web(), stored=pd.DataFrame()).data["port_flows"]
    moved = (FIXTURES / "anec_sitemap_biblioteca.xml").read_text().replace(
        "2026-11-19T19:31:55+00:00", "2026-11-26T10:00:00+00:00",
    )
    web = _Web(sitemap=moved)
    anec.fetch_anec_port_flows(get=web, stored=first)
    assert WEEKLY_PDF in web.asked and COMP_PDF not in web.asked


def test_an_article_that_fails_keeps_its_stored_rows(patched_db):
    # The weekly article's PDF stops answering after a good first run. Its
    # rows were stored under its own article key, so the partial run's save
    # neither drops them nor lets another issue overwrite them.
    from pipeline.query import read_brazil_port_flows
    from pipeline.store import save_brazil_port_flows

    first = anec.fetch_anec_port_flows(get=_Web(), stored=pd.DataFrame())
    save_brazil_port_flows("port_flows", first.data["port_flows"])
    before = read_brazil_port_flows()

    moved = (FIXTURES / "anec_sitemap_biblioteca.xml").read_text().replace(
        "2026-11-19T19:31:55+00:00", "2026-11-26T10:00:00+00:00",
    )
    web = _Web(sitemap=moved)
    web.pages[WEEKLY_PDF] = b"<html>maintenance</html>"
    again = anec.fetch_anec_port_flows(get=web, stored=before)
    assert again.status == "failed" and again.data["port_flows"]["report_week"].ne(45).all()
    save_brazil_port_flows("port_flows", again.data["port_flows"])

    after = read_brazil_port_flows()
    assert len(after) == len(before)
    assert (after["report_week"] == 45).sum() == (before["report_week"] == 45).sum()


def test_an_article_missing_from_the_sitemap_is_refused_and_the_rest_kept():
    # No lastmod is "never learned": it is not stored as a blank, and it
    # cannot rank against a dated re-issue of the same window.
    xml = (FIXTURES / "anec_sitemap_biblioteca.xml").read_text()
    web = _Web(sitemap=xml.replace(f"<loc>{WEEKLY_URL}</loc>", "<loc>https://anec.com.br/x/</loc>"))
    result = anec.fetch_anec_port_flows(get=web, stored=pd.DataFrame())
    assert result.status == "failed"  # partial: graded failed, rows carried
    assert "sitemap" in result.error
    frame = result.data["port_flows"]
    assert 45 not in set(frame["report_week"]) and not frame.empty
    assert WEEKLY_PDF not in web.asked


def test_fetch_fails_loudly_on_a_drifted_listing():
    web = _Web()
    web.pages[config.ANEC_LISTING_URL] = b"<html>redesigned</html>"
    result = anec.fetch_anec_port_flows(get=web, stored=pd.DataFrame())
    assert result.status == "failed"
    assert "biblioteca_row" in result.error


def test_the_user_agent_is_a_generic_browser_with_no_contact_details():
    ua = anec._HEADERS["User-Agent"]
    assert ua.startswith("Mozilla/5.0")
    assert "@" not in ua and "MirrorMarket" not in ua


def test_stored_issues_survive_the_history_csv_and_still_skip(patched_db, tmp_path, monkeypatch):
    # ANEC's archive is gone, so data/history/ is the only record of past
    # weeks; after a fresh runner re-seeds from the CSV, the lastmods must
    # still match so no PDF is downloaded again.
    import sqlite3

    from pipeline.history import export_history, import_history
    from pipeline.query import read_brazil_port_flows
    from pipeline.store import save_brazil_port_flows

    monkeypatch.setattr("pipeline.history.HISTORY_DIR", str(tmp_path / "history"))
    monkeypatch.setattr("pipeline.history.get_connection", lambda: sqlite3.connect(str(patched_db)))
    first = anec.fetch_anec_port_flows(get=_Web(), stored=pd.DataFrame()).data["port_flows"]
    save_brazil_port_flows("port_flows", first)
    assert export_history() > 0

    conn = sqlite3.connect(str(patched_db))
    conn.execute("DELETE FROM brazil_port_flows")
    conn.commit()
    conn.close()
    assert import_history() == len(first)

    web = _Web()
    again = anec.fetch_anec_port_flows(get=web, stored=read_brazil_port_flows())
    assert again.status == "ok"
    assert WEEKLY_PDF not in web.asked and COMP_PDF not in web.asked
    assert len(again.data["port_flows"]) == len(first)
