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
    read = anec.fetch_anec_port_flows(get=_Web(), stored=pd.DataFrame()).data
    first, projections = read["port_flows"], read[anec.PROJECTION_FRAME]
    web = _Web()
    again = anec.fetch_anec_port_flows(
        get=web, stored=first, stored_projections=projections,
        stored_shipments=read[anec.SHIPMENT_FRAME],
    )
    assert WEEKLY_PDF not in web.asked and COMP_PDF not in web.asked
    # The listing and the sitemap are still asked: the newest article is
    # resolved every run (invariant 10).
    assert config.ANEC_LISTING_URL in web.asked and config.ANEC_SITEMAP_URL in web.asked
    pd.testing.assert_frame_equal(
        again.data["port_flows"].sort_values(list(anec.KEY)).reset_index(drop=True),
        first.sort_values(list(anec.KEY)).reset_index(drop=True),
        check_dtype=False,
    )
    # The compilation's projections ride along with its carried port rows.
    pd.testing.assert_frame_equal(
        again.data[anec.PROJECTION_FRAME].sort_values(list(anec.PROJECTION_KEY)).reset_index(drop=True),
        projections.sort_values(list(anec.PROJECTION_KEY)).reset_index(drop=True),
        check_dtype=False,
    )
    assert len(again.data[anec.SHIPMENT_FRAME]) == len(read[anec.SHIPMENT_FRAME])


def test_fetch_rereads_an_article_whose_lastmod_moved():
    read = anec.fetch_anec_port_flows(get=_Web(), stored=pd.DataFrame()).data
    moved = (FIXTURES / "anec_sitemap_biblioteca.xml").read_text().replace(
        "2026-11-19T19:31:55+00:00", "2026-11-26T10:00:00+00:00",
    )
    web = _Web(sitemap=moved)
    anec.fetch_anec_port_flows(
        get=web, stored=read["port_flows"], stored_projections=read[anec.PROJECTION_FRAME],
    )
    assert WEEKLY_PDF in web.asked and COMP_PDF not in web.asked


def test_an_article_that_fails_keeps_its_stored_rows(patched_db):
    # The weekly article's PDF stops answering after a good first run. Its
    # rows were stored under its own article key, so the partial run's save
    # neither drops them nor lets another issue overwrite them.
    from pipeline.query import read_brazil_export_projections, read_brazil_port_flows
    from pipeline.store import save_brazil_export_projections, save_brazil_port_flows

    first = anec.fetch_anec_port_flows(get=_Web(), stored=pd.DataFrame())
    save_brazil_port_flows("port_flows", first.data["port_flows"])
    save_brazil_export_projections(anec.PROJECTION_FRAME, first.data[anec.PROJECTION_FRAME])
    before = read_brazil_port_flows()
    projected_before = read_brazil_export_projections()

    moved = (FIXTURES / "anec_sitemap_biblioteca.xml").read_text().replace(
        "2026-11-19T19:31:55+00:00", "2026-11-26T10:00:00+00:00",
    )
    web = _Web(sitemap=moved)
    web.pages[WEEKLY_PDF] = b"<html>maintenance</html>"
    again = anec.fetch_anec_port_flows(get=web, stored=before, stored_projections=projected_before)
    assert again.status == "failed" and again.data["port_flows"]["report_week"].ne(45).all()
    save_brazil_port_flows("port_flows", again.data["port_flows"])
    save_brazil_export_projections(anec.PROJECTION_FRAME, again.data[anec.PROJECTION_FRAME])

    after = read_brazil_port_flows()
    assert len(after) == len(before)
    assert (after["report_week"] == 45).sum() == (before["report_week"] == 45).sum()
    # Its November projection survives the failed re-read the same way.
    projected_after = read_brazil_export_projections()
    assert len(projected_after) == len(projected_before)
    assert (projected_after["report_week"] == 45).sum() > 0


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
    from pipeline.query import (
        read_brazil_export_projections,
        read_brazil_monthly_shipments,
        read_brazil_port_flows,
    )
    from pipeline.store import (
        save_brazil_export_projections,
        save_brazil_monthly_shipments,
        save_brazil_port_flows,
    )

    monkeypatch.setattr("pipeline.history.HISTORY_DIR", str(tmp_path / "history"))
    monkeypatch.setattr("pipeline.history.get_connection", lambda: sqlite3.connect(str(patched_db)))
    read = anec.fetch_anec_port_flows(get=_Web(), stored=pd.DataFrame()).data
    first, projections = read["port_flows"], read[anec.PROJECTION_FRAME]
    save_brazil_port_flows("port_flows", first)
    save_brazil_export_projections(anec.PROJECTION_FRAME, projections)
    shipments = read[anec.SHIPMENT_FRAME]
    save_brazil_monthly_shipments(anec.SHIPMENT_FRAME, shipments)
    assert export_history() > 0

    conn = sqlite3.connect(str(patched_db))
    conn.execute("DELETE FROM brazil_port_flows")
    conn.execute("DELETE FROM brazil_export_projections")
    conn.execute("DELETE FROM brazil_monthly_shipments")
    conn.commit()
    conn.close()
    assert import_history() == len(first) + len(projections) + len(shipments)

    web = _Web()
    again = anec.fetch_anec_port_flows(
        get=web, stored=read_brazil_port_flows(), stored_projections=read_brazil_export_projections(),
        stored_shipments=read_brazil_monthly_shipments(),
    )
    assert again.status == "ok"
    assert WEEKLY_PDF not in web.asked and COMP_PDF not in web.asked
    assert len(again.data[anec.PROJECTION_FRAME]) == len(projections)
    assert len(again.data[anec.SHIPMENT_FRAME]) == len(shipments)
    assert len(again.data["port_flows"]) == len(first)


# ---------------------------------------------------------------------------
# 6. The monthly export projection (the starred month of "Monthly shipments")
# ---------------------------------------------------------------------------
W38 = FIXTURES / "anec_compilado_2026_w38.pdf"


def _projected(frame, report_week, commodity):
    hit = frame[(frame["report_week"] == report_week) & (frame["commodity"] == commodity)]
    assert len(hit) <= 1
    return None if hit.empty else int(hit["mt"].iloc[0])


def test_week41_projects_october_from_its_starred_row():
    # Week 41/2026 "Monthly shipments 2026", row "October*" — "*Monthly total
    # based on shipment schedule": soy 6.401.519, meal 2.517.167, maize
    # 6.871.429, DDGS 49.000, sorghum 1.469.468; wheat printed blank.
    frame = anec.parse_projections(COMPILADO.read_bytes())
    w41 = frame[frame["report_week"] == 41]
    assert set(w41["month"]) == {"2026-10-01"}
    assert _projected(frame, 41, "Soybeans") == 6_401_519
    assert _projected(frame, 41, "Soybean Meal") == 2_517_167
    assert _projected(frame, 41, "Maize") == 6_871_429
    assert _projected(frame, 41, "DDGS") == 49_000
    assert _projected(frame, 41, "Sorghum") == 1_469_468
    assert _projected(frame, 41, "Wheat") is None  # blank is not zero


def test_each_issue_keeps_its_own_projection_of_a_month_dated_by_its_line_up():
    # September 2026 projected twice: week 35 (line-up 06–12 Sep) soy
    # 7.738.339; week 38 (line-up 27 Sep–03 Oct) soy 7.239.498. A revision
    # is a new issue's row, never an overwrite of the old one.
    w35 = anec.parse_projections(COMPILADO.read_bytes())
    w38 = anec.parse_projections(W38.read_bytes())
    assert _projected(w35, 35, "Soybeans") == 7_738_339
    assert _projected(w38, 38, "Soybeans") == 7_239_498
    assert set(w35[w35["report_week"] == 35]["month"]) == {"2026-09-01"}
    assert set(w38["month"]) == {"2026-09-01"}
    row = w38.iloc[0]
    assert (row["lineup_start"], row["lineup_end"]) == ("2026-09-27", "2026-10-03")
    w41 = w35[w35["report_week"] == 41].iloc[0]
    assert (w41["lineup_start"], w41["lineup_end"]) == ("2026-10-18", "2026-10-24")


def test_the_weekly_report_projects_its_month_and_reports_the_months_before():
    # Week 45/2026, "November*": soy 4.395.190, meal 2.581.740, maize
    # 8.057.774, wheat 210.266, DDGS 27.500, sorghum 851.858. October, now
    # unstarred, is ANEC's shipped total: soy 6.003.836 — against week 41's
    # projection of 6.401.519.
    projected, shipped = anec.parse_months(WEEK45.read_bytes())
    assert set(projected["month"]) == {"2026-11-01"}
    assert _projected(projected, 45, "Soybeans") == 4_395_190
    assert _projected(projected, 45, "Wheat") == 210_266
    assert _projected(projected, 45, "Sorghum") == 851_858
    october = shipped[shipped["month"] == "2026-10-01"]
    assert _projected(october, 45, "Soybeans") == 6_003_836
    assert _projected(october, 45, "Maize") == 5_625_445
    # Shipped months are the ones before the star; the month after (December)
    # prints only a "-" total and has no row at all.
    assert shipped["month"].max() == "2026-10-01"
    assert "2026-12-01" not in set(shipped["month"]) | set(projected["month"])
    # A printed "-" is the publisher's zero: April wheat.
    april_wheat = shipped[(shipped["month"] == "2026-04-01") & (shipped["commodity"] == "Wheat")]
    assert april_wheat["mt"].tolist() == [0]
    # June prints no wheat cell at all: no row, never a 0.
    assert shipped[(shipped["month"] == "2026-06-01") & (shipped["commodity"] == "Wheat")].empty


def test_a_report_without_a_monthly_page_has_no_monthly_rows():
    import io

    from pypdf import PdfReader, PdfWriter

    out = PdfWriter()
    out.add_page(PdfReader(WEEK45).pages[0])   # the port table alone
    buf = io.BytesIO()
    out.write(buf)
    projected, shipped = anec.parse_months(buf.getvalue())
    assert projected.empty and shipped.empty
    assert list(projected.columns)[:3] == ["month", "commodity", "mt"]


def _edit_monthly_rows(monkeypatch, edit):
    """Rewrite the cells of every monthly page before the parser reads them."""
    real = anec._rows_of_cells

    def rows(chars):
        out = real(chars)
        if any(anec._MONTHLY_TITLE.fullmatch(c.compact) for row in out for c in row):
            out = edit(out)
        return out

    monkeypatch.setattr(anec, "_rows_of_cells", rows)


def test_a_monthly_page_with_no_starred_month_raises(monkeypatch):
    def unstar(rows):
        return [
            [anec._Cell(c.text.replace("*", ""), c.x0, c.x1) if i == 0 else c for i, c in enumerate(row)]
            if row and anec._MONTH_ROW.fullmatch(row[0].compact) else row
            for row in rows
        ]
    _edit_monthly_rows(monkeypatch, unstar)
    with pytest.raises(ScraperShapeError, match="stars 0 months"):
        anec.parse_projections(W38.read_bytes())


def test_a_monthly_page_without_the_schedule_footnote_raises(monkeypatch):
    def drop_footnote(rows):
        return [[c for c in row if c.compact.lower() != anec._MONTHLY_FOOTNOTE] for row in rows]
    _edit_monthly_rows(monkeypatch, drop_footnote)
    with pytest.raises(ScraperShapeError, match="footnote"):
        anec.parse_projections(W38.read_bytes())


def test_a_monthly_column_that_misses_its_year_total_raises(monkeypatch):
    real = anec._number

    def skewed(text):
        value = real(text)
        return value + 100 if value == 7_239_498 else value

    monkeypatch.setattr(anec, "_number", skewed)
    with pytest.raises(ScraperShapeError, match="Total of the Year"):
        anec.parse_projections(W38.read_bytes())


def test_a_projection_without_its_weeks_port_table_is_refused():
    import io

    from pypdf import PdfReader, PdfWriter

    out = PdfWriter()
    out.add_page(PdfReader(COMPILADO).pages[0])   # week 41 port table
    out.add_page(PdfReader(W38).pages[1])          # week 38 monthly page
    buf = io.BytesIO()
    out.write(buf)
    with pytest.raises(ScraperShapeError, match="no port table to date it"):
        anec.parse_projections(buf.getvalue())


def test_fetch_returns_projections_as_their_own_frame_with_their_article():
    data = anec.fetch_anec_port_flows(get=_Web(), stored=pd.DataFrame()).data
    proj = data[anec.PROJECTION_FRAME]
    assert set(proj["report_week"]) == {45, 41, 35}
    assert set(proj["article_url"]) == {COMP_URL, WEEKLY_URL}
    assert set(proj[proj["report_week"] == 45]["article_lastmod"]) == {"2026-11-19T19:31:55+00:00"}
    assert set(proj[proj["report_week"] == 41]["pdf_url"]) == {COMP_PDF}
    assert proj["pdf_sha256"].str.len().eq(64).all()
    assert list(proj.columns) == list(anec.PROJECTION_COLUMNS)
    months = data[anec.SHIPMENT_FRAME]
    assert list(months.columns) == list(anec.SHIPMENT_COLUMNS)
    assert set(months["report_week"]) == {45, 41, 35}
    # Never mixed into the shipped rows.
    assert "projected" not in set(data["port_flows"]["basis"])


def test_fetch_rereads_every_article_once_when_no_projection_was_ever_stored():
    # The table predates the projection parser: port rows are held at the
    # current lastmod, but no projection was ever read from those PDFs. One
    # full read fills it; an empty projection table is the only trigger.
    first = anec.fetch_anec_port_flows(get=_Web(), stored=pd.DataFrame()).data["port_flows"]
    web = _Web()
    again = anec.fetch_anec_port_flows(get=web, stored=first, stored_projections=pd.DataFrame())
    assert COMP_PDF in web.asked and WEEKLY_PDF in web.asked
    assert set(again.data[anec.PROJECTION_FRAME]["report_week"]) == {45, 41, 35}


# ---------------------------------------------------------------------------
# #775: a shipped window cannot end after the run
# ---------------------------------------------------------------------------
def test_a_shipped_week_ending_after_the_run_is_refused_and_the_rest_kept():
    """Week 45's shipped window ends 2026-11-14; read on 11-13 it would be a future observation.

    Refused at the source (ScraperShapeError → the article fails, the run is
    graded failed with the other article's rows kept), never clamped.
    """
    result = anec.fetch_anec_port_flows(get=_Web(), stored=pd.DataFrame(), today=date(2026, 11, 13))

    assert result.status == "failed"
    assert "shipped window ends 2026-11-14, after the run date 2026-11-13" in result.error
    assert set(result.data["port_flows"]["report_week"]) == {41, 35}


def test_the_layer_is_dated_by_its_shipped_weeks_never_the_line_up():
    """The scheduled (line-up) week ends after the article posts: dating on it stamped an
    observed_at ahead of the run (2026-11-21 on the 11-19 post). Shipped dates the layer."""
    import main
    from pipeline.layer_rows import LayerRowsError, observed_frame

    frame = anec.fetch_anec_port_flows(get=_Web(), stored=pd.DataFrame()).data["port_flows"]

    assert frame["week_end"].max() == "2026-11-21"
    assert main._latest_observation_date({"port_flows": frame}, layer="anec") == pd.Timestamp("2026-11-14")
    assert set(observed_frame("anec", "port_flows", frame)["basis"]) == {"shipped"}
    with pytest.raises(LayerRowsError, match="basis"):
        main._latest_observation_date({"port_flows": frame.drop(columns="basis")}, layer="anec")


def test_the_stored_rows_cap_anec_by_its_shipped_weeks(tmp_db):
    from pipeline.layer_rows import Held, rows_held

    tmp_db.executemany(
        "INSERT INTO brazil_port_flows (week_start, week_end, basis, port, commodity, mt, "
        "report_year, report_week, article_url, article_lastmod, pdf_url, pdf_sha256) "
        "VALUES (?,?,?,'Santos','Soybeans',1,2026,45,'a','l','p','s')",
        [("2026-11-08", "2026-11-14", "shipped"), ("2026-11-15", "2026-11-21", "scheduled")],
    )

    assert rows_held(tmp_db, "anec") == Held("2026-11-14")
