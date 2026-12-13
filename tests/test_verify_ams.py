"""AL7 #646: strata 1b, 5 and 9 — the CBOT page's AMS numbers vs the AMS reports.

Seams: ``verify.ams_pdf`` (the verifier's own 3147/3511 parser), and
``verify.ams.check_gulf`` / ``check_zs`` / ``check_cash`` (a built edition in,
records out). The fixture page is blocks 04 and 03 of the 2026-12-08 08:45 UTC
CBOT edition with the AL7 locators; the fixture PDFs are the AMS issues it
shows (3147 of 2026-12-07, 3511 for 2026-11-30 – 2026-12-04).
"""

from __future__ import annotations

import hashlib
import json
from dataclasses import asdict, replace
from datetime import date, datetime, timezone
from pathlib import Path

import pytest

from verify import ams, ams_archive, ams_pdf, census, record, tolerances

FIXTURES = Path(__file__).parent / "fixtures"
VERIFY = FIXTURES / "verify"
PDF_3147 = (VERIFY / "ams_3147_2026-12-07.pdf").read_bytes()
PDF_3511 = (VERIFY / "ams_3511_2026-11-30_12-04.pdf").read_bytes()
# #808: the issue of 2026-12-11 carries a release notice ("... the week of December 21 and December 28, 2026")
# whose line ends in a date, beside the page-head date.
PDF_3511_NOTICE = (VERIFY / "ams_3511_2026-12-07_12-11.pdf").read_bytes()
PAGE = (VERIFY / "cbot_edition.html").read_text(encoding="utf-8")
NOW = datetime(2026, 12, 8, 12, 0, tzinfo=timezone.utc)


def _edition(tmp_path: Path, *swaps: tuple[str, str]) -> Path:
    html = PAGE
    for old, new in swaps:
        assert old in html, old
        html = html.replace(old, new)
    edition = tmp_path / "edition"
    (edition / "markets").mkdir(parents=True, exist_ok=True)
    (edition / "markets" / "cbot.html").write_text(html, encoding="utf-8")
    return edition


def _gulf(edition: Path, document: bytes | None = PDF_3147, now: datetime = NOW) -> list[record.Record]:
    return ams.check_gulf(edition, document=document, url="saved copy", tolerances_path=tolerances.DEFAULT_PATH,
                          now=now)


def _zs(edition: Path, document: bytes | None = PDF_3147, now: datetime = NOW) -> list[record.Record]:
    return ams.check_zs(edition, document=document, url="saved copy", tolerances_path=tolerances.DEFAULT_PATH,
                        now=now)


def _cash(edition: Path, document: bytes | None = PDF_3511, now: datetime = NOW) -> list[record.Record]:
    return ams.check_cash(edition, document=document, url="saved copy", tolerances_path=tolerances.DEFAULT_PATH,
                          now=now)


def _by_series(records: list[record.Record]) -> dict[str, record.Record]:
    out = {r.series: r for r in records}
    assert len(out) == len(records), "a series names more than one displayed number"
    return out


# ---------------------------------------------------------------------------
# The parser
# ---------------------------------------------------------------------------
def test_3147_reads_the_futures_price_table_and_the_gulf_soybean_rows():
    report = ams_pdf.parse_3147(PDF_3147)
    assert (report.report_date, report.vintage, report.futures_as_of) == (date(2026, 12, 7), "Final", date(2026, 12, 7))
    assert [(z.symbol, z.cents_per_bu) for z in report.zs][:2] == [("ZSF27", 1254.75), ("ZSH27", 1252.5)]
    assert len(report.zs) == 7
    current = next(q for q in report.soybeans if q.slot == "Current")
    assert (current.location, current.average, current.price) == ("Gulf Coast Ports", 13.6875, (13.6775, 13.6975))
    assert [(leg.value, leg.code) for leg in current.basis] == [(113.0, "F"), (115.0, "F")]
    assert report.unquoted_slots == ()


def test_3147_keeps_an_unquoted_slot_out_of_the_rows_and_names_it():
    report = ams_pdf.parse_3147((FIXTURES / "ams_3147_2026-11-16.pdf").read_bytes())
    assert report.unquoted_slots == ("Current", "Nov²")
    assert [q.slot for q in report.soybeans] == ["Dec", "Jan", "Feb", "Mar"]


def test_3147_reads_a_slot_quoted_over_two_contracts_as_two_legs():
    report = ams_pdf.parse_3147((FIXTURES / "ams_3147_2026-08-11.pdf").read_bytes())
    current = next(q for q in report.soybeans if q.slot == "Current")
    assert [leg.code for leg in current.basis] == ["Q", "X"]
    assert [q.slot for q in report.soybeans][1:3] == ["Sep¹", "Sep²"]


def test_3511_reads_the_week_and_every_meal_and_oil_row():
    report = ams_pdf.parse_3511(PDF_3511)
    assert (report.week_start, report.week_end, report.issued) == (date(2026, 11, 30), date(2026, 12, 4),
                                                                    date(2026, 12, 7))
    assert report.notes == ("updated to include KC soybean meal",)
    sections = [q.section for q in report.quotes]
    assert sections.count(ams_pdf.SECTION_MEAL) == 9 and sections.count(ams_pdf.SECTION_OIL) == 4
    illinois_oil = next(q for q in report.quotes if q.section == ams_pdf.SECTION_OIL and q.region == "Illinois")
    assert (illinois_oil.average, illinois_oil.price, illinois_oil.terms) == (61.9, (58.02, 65.77),
                                                                               frozenset({"fob", "truck", "rail"}))
    assert [(leg.value, leg.code) for leg in illinois_oil.basis or ()] == [(-175.0, "Z"), (600.0, "Z")]


def test_3511_issue_date_is_the_page_head_not_a_release_notice_date():
    # #808: "This report will not be released the week of December 21 and December 28, 2026" ends in a date too.
    report = ams_pdf.parse_3511(PDF_3511_NOTICE)
    assert (report.week_start, report.week_end, report.issued) == (date(2026, 12, 7), date(2026, 12, 11),
                                                                    date(2026, 12, 11))
    sections = [q.section for q in report.quotes]
    assert sections.count(ams_pdf.SECTION_MEAL) == 10 and sections.count(ams_pdf.SECTION_OIL) == 4


HEAD_3511 = "Dept. of Ag Market News December 11, 2026"


@pytest.mark.parametrize("heads", [
    lambda n: ["Dept. of Ag Market News December 12, 2026"] + [HEAD_3511] * (n - 1),  # pages head two dates
    lambda n: ["Dept. of Ag Market News"] * n,                                         # no page heads a date
])
def test_3511_page_heads_that_do_not_agree_on_one_date_are_refused(heads):
    lines = ams_pdf.lines_of(PDF_3511_NOTICE)
    at = [i for i, line in enumerate(lines) if line == HEAD_3511]
    assert len(at) == 5  # one per page
    for i, line in zip(at, heads(len(at)), strict=True):
        lines[i] = line
    with pytest.raises(ams_pdf.AmsDocumentError, match="heads its pages"):
        ams_pdf.parse_3511_lines(lines)


def test_a_document_that_is_not_an_ams_report_is_refused():
    with pytest.raises(ams_pdf.AmsDocumentError):
        ams_pdf.parse_3147(PDF_3511)
    with pytest.raises(ams_pdf.AmsDocumentError):
        ams_pdf.parse_3511(PDF_3147)


@pytest.mark.parametrize("slot, label", [
    ("Current", "Current (prompt)"), ("Jan", "Jan 2027"), ("Dec", "Dec 2026"),
    ("Dec²", "Dec 2026 2nd half"), ("Sep¹", "Sep 2027 1st half"),
])
def test_a_3147_slot_reads_as_the_page_labels_it(slot, label):
    assert ams.slot_label(slot, date(2026, 12, 7)) == label


# ---------------------------------------------------------------------------
# Fixture PDFs + the fixture page give records for all three checks
# ---------------------------------------------------------------------------
def test_the_gulf_local_leg_and_basis_pass_against_3147(tmp_path):
    rows = _by_series(_gulf(_edition(tmp_path)))
    leg, basis = rows[ams.SERIES_GULF_LEG], rows[ams.SERIES_GULF_BASIS]
    assert (leg.result, leg.displayed_value, leg.displayed_unit, leg.source_value) == ("pass", "13.6875", "USD/bu",
                                                                                      13.6875)
    assert leg.stratum == "5" and leg.tier == "1" and leg.transport == "same document, independent parser"
    assert leg.contract_or_window == "Current (prompt) · over ZSF27" and leg.observation_date == "2026-12-07"
    assert "±5e-05 USD/bu" in leg.tolerance
    # (13.6875 − 12.5475) × 36.74371 = 41.8878: the page's +41.9.
    assert basis.result == "pass" and basis.source_value == pytest.approx(41.887829, abs=1e-6)
    assert basis.tolerance.startswith("±0.05 USD/MT")
    assert {r.publisher for r in rows.values()} == {"usda_ams"}


def test_the_named_zs_closes_pass_against_the_ams_report_3147_futures_price(tmp_path):
    rows = _by_series(_zs(_edition(tmp_path)))
    assert set(rows) == {ams.SERIES_ZS_BOARD, ams.SERIES_ZS_BEAN}
    for row in rows.values():
        assert (row.result, row.contract_or_window, row.source_value, row.source_unit) == ("pass", "ZSF27",
                                                                                          1254.75, "¢/bu")
        assert row.stratum == "1b" and row.tier == "2" and row.transport == "independent document"
        assert row.threshold == 0.5
    assert rows[ams.SERIES_ZS_BEAN].observation_date == "2026-12-07"


def test_every_3511_cash_row_passes_figure_by_figure(tmp_path):
    rows = _cash(_edition(tmp_path))
    assert {r.result for r in rows} == {"pass"}
    assert len(rows) == 13 * 5 - 1 - 2  # Indiana-Ohio meal truck shows no premium high; Minnesota meal neither
    by = _by_series(rows)
    oil = by["Crude soybean oil · Illinois · FOB · truck/rail · ask avg"]
    assert (oil.displayed_value, oil.source_value, oil.source_unit, oil.threshold) == ("$1,364.7", 61.9, "¢/lb", 1.5)
    meal = by["Soybean meal 46.5–48% · Illinois · FOB · truck · premium high"]
    assert (meal.displayed_value, meal.source_value, meal.source_unit, meal.threshold) == ("+59.5", 54.0,
                                                                                          "$/short ton", 0.5)
    points = by["Crude soybean oil · Illinois · FOB · truck/rail · premium low"]
    assert (points.source_value, points.source_unit) == (-175.0, "points")
    assert oil.contract_or_window == "week 2026-11-30 – 2026-12-04" and oil.stratum == "9"


# ---------------------------------------------------------------------------
# Grades
# ---------------------------------------------------------------------------
def test_a_basis_off_by_a_dollar_is_a_material_discrepancy(tmp_path):
    rows = _by_series(_gulf(_edition(tmp_path, ('<span class="up">+41.9</span></div>',
                                                '<span class="up">+42.9</span></div>'))))
    basis = rows[ams.SERIES_GULF_BASIS]
    assert (basis.result, basis.material, basis.disposition) == ("discrepancy", True, "unexplained")
    assert basis.delta_usd_mt == pytest.approx(1.0122, abs=1e-4)
    assert rows[ams.SERIES_GULF_LEG].result == "pass"


def test_a_leg_off_by_one_tick_of_display_is_a_discrepancy_below_the_threshold(tmp_path):
    rows = _by_series(_gulf(_edition(tmp_path, ("13.6875 USD/bu as printed", "13.6876 USD/bu as printed"))))
    leg = rows[ams.SERIES_GULF_LEG]
    assert (leg.result, leg.material) == ("discrepancy", False)
    assert leg.delta_usd_mt == pytest.approx(0.0001 * 36.74371, abs=1e-4)


def test_a_slot_the_report_does_not_quote_is_a_metadata_fail(tmp_path):
    rows = _gulf(_edition(tmp_path, ("local leg: Dec loading (Current (prompt))", "local leg: Jun loading (Jun 2027)")))
    assert {r.result for r in rows} == {"metadata fail"}
    assert all(r.material is True and "wrong delivery slot" in r.explanation for r in rows)


def test_a_slot_over_another_contract_is_a_metadata_fail(tmp_path):
    rows = _gulf(_edition(tmp_path, ("· over ZSF27", "· over ZSH27"), ("ZSF27 close", "ZSH27 close")))
    assert {r.result for r in rows} == {"metadata fail"}
    assert all("wrong contract" in r.explanation and "ZSF27" in r.explanation for r in rows)


def test_a_mean_of_more_quotes_than_ams_prints_is_a_metadata_fail(tmp_path):
    rows = _gulf(_edition(tmp_path, ("USD/bu as printed", "USD/bu as printed · mean of 2 quotes")))
    assert {r.result for r in rows} == {"metadata fail"}


def test_a_page_ahead_of_the_pdf_is_not_yet_published_until_due_then_stale(tmp_path):
    edition = _edition(tmp_path, ("as of 2026-12-07", "as of 2026-12-08"))
    early = _gulf(edition, now=datetime(2026, 12, 8, 19, 0, tzinfo=timezone.utc))
    assert {r.result for r in early} == {"not yet published"}
    # Due 14:30 CT + 2 h = 22:30 UTC: past it, the unmoved PDF is a stale source.
    late = _gulf(edition, now=datetime(2026, 12, 8, 22, 31, tzinfo=timezone.utc))
    assert {r.result for r in late} == {"not checked"}
    assert all(r.explanation.startswith("source stale") and "2026-12-08T22:30Z" in r.explanation for r in late)
    assert {r.cause for r in late} == {"source stale"}  # #807


def test_a_pdf_newer_than_the_page_is_not_checked_with_the_reason(tmp_path):
    rows = _gulf(_edition(tmp_path, ("as of 2026-12-07", "as of 2026-12-04")))
    assert {r.result for r in rows} == {"not checked"}
    assert all(r.explanation.startswith("source moved on") for r in rows)
    assert {r.cause for r in rows} == {"source moved on"}  # #807


def test_an_unreachable_source_is_not_checked(tmp_path, monkeypatch):
    def down(url):
        raise ams_pdf.SourceUnavailable(f"AMS document {url} could not be fetched: timed out")

    monkeypatch.setattr(ams_pdf, "fetch", down)
    for run in (_gulf, _zs, _cash):
        rows = run(_edition(tmp_path), document=None)
        assert rows and {r.result for r in rows} == {"not checked"}
        assert all("source down" in r.explanation for r in rows)
        assert {r.cause for r in rows} == {"source down"}  # #807


def test_a_live_document_that_is_not_the_report_is_not_checked_as_source_unreadable(tmp_path):
    # #807, the 2026-12-12 shape: AMS answered, the verifier's parser could not read the issue.
    for run, document in ((_gulf, PDF_3511), (_zs, PDF_3511), (_cash, PDF_3147)):
        rows = run(_edition(tmp_path), document=document)
        assert rows and {r.result for r in rows} == {"not checked"}
        assert all(r.explanation.startswith("source unreadable") for r in rows)
        assert {r.cause for r in rows} == {"source unreadable"}


def test_a_zs_contract_outside_the_ams_table_is_unverifiable_with_the_reason(tmp_path):
    rows = _by_series(_zs(_edition(tmp_path, ("bean — ZSF27", "bean — ZSF28"))))
    bean = rows[ams.SERIES_ZS_BEAN]
    assert bean.result == "unverifiable" and "not ZSF28" in bean.explanation
    assert rows[ams.SERIES_ZS_BOARD].result == "pass"


def test_a_zs_close_off_by_a_quarter_cent_is_a_discrepancy(tmp_path):
    # 0.25 ¢/bu = 0.0919 USD/MT: past display rounding, inside the 0.5 threshold.
    rows = _by_series(_zs(_edition(tmp_path, ('<div class="mc-val">$461.0</div>\n<div class="mc-delta muted">'
                                              'USD/MT</div>\n<div class="mc-delta muted">2027-01',
                                              '<div class="mc-val">$461.2</div>\n<div class="mc-delta muted">'
                                              'USD/MT</div>\n<div class="mc-delta muted">2027-01'))))
    bean = rows[ams.SERIES_ZS_BEAN]
    assert (bean.result, bean.material) == ("discrepancy", False)


def test_an_oil_cash_miss_is_graded_on_the_oil_threshold_and_a_meal_miss_on_the_bean_scale(tmp_path):
    rows = _by_series(_cash(_edition(tmp_path, ("$1,364.7", "$1,365.7"), ("$424.1", "$425.1"))))
    oil = rows["Crude soybean oil · Illinois · FOB · truck/rail · ask avg"]
    meal = rows["Soybean meal 46.5–48% · Illinois · FOB · truck · ask avg"]
    assert (oil.result, oil.material, oil.threshold) == ("discrepancy", False, 1.5)
    assert (meal.result, meal.material, meal.threshold) == ("discrepancy", True, 0.5)


def test_a_premium_over_another_board_contract_is_a_metadata_fail_and_the_asks_still_grade(tmp_path):
    rows = _by_series(_cash(_edition(tmp_path, ('<td class="num">ZLZ26 $1,317.7</td>',
                                                '<td class="num">ZLF27 $1,321.7</td>'))))
    prefix = "Crude soybean oil · Illinois · FOB · truck/rail"
    assert rows[f"{prefix} · premium low"].result == "metadata fail"
    assert "wrong board contract" in rows[f"{prefix} · premium low"].explanation
    assert rows[f"{prefix} · ask avg"].result == "pass"


def test_a_cash_row_the_report_does_not_print_is_a_metadata_fail(tmp_path):
    rows = _cash(_edition(tmp_path, ("<td>KC Region</td>", "<td>Kansas</td>")))
    kansas = [r for r in rows if "Kansas" in r.series]
    assert kansas and {r.result for r in kansas} == {"metadata fail"}


def test_a_cash_week_ahead_of_the_pdf_is_not_yet_published_until_due_then_stale(tmp_path):
    edition = _edition(tmp_path, ("Week 2026-11-30 – 2026-12-04, published 2026-12-07 15:04 UTC",
                                  "Week 2026-12-07 – 2026-12-11, published 2026-12-14 15:04 UTC"))
    early = _cash(edition, now=datetime(2026, 12, 14, 16, 0, tzinfo=timezone.utc))
    assert {r.result for r in early} == {"not yet published"}
    late = _cash(edition, now=datetime(2026, 12, 14, 17, 5, tzinfo=timezone.utc))
    assert {r.result for r in late} == {"not checked"}
    assert all(r.explanation.startswith("source stale") for r in late)
    assert {r.cause for r in late} == {"source stale"}  # #807


def test_a_cash_week_older_than_the_pdf_is_not_checked_with_the_reason(tmp_path):
    rows = _cash(_edition(tmp_path, ("Week 2026-11-30 – 2026-12-04", "Week 2026-11-23 – 2026-11-27")))
    assert {r.result for r in rows} == {"not checked"}
    assert all(r.explanation.startswith("source moved on") for r in rows)
    assert {r.cause for r in rows} == {"source moved on"}  # #807


def test_a_page_without_the_cash_table_has_nothing_to_verify(tmp_path):
    html = PAGE.replace(' data-verify-figure="cash-ask"', "")
    edition = tmp_path / "edition"
    (edition / "markets").mkdir(parents=True)
    (edition / "markets" / "cbot.html").write_text(html, encoding="utf-8")
    (row,) = _cash(edition)
    assert row.result == "nothing to verify"


# ---------------------------------------------------------------------------
# Wording (#478) and the ZL/ZM rule
# ---------------------------------------------------------------------------
_FORBIDDEN = ("settlement", "cme")


def _every_record(tmp_path: Path) -> list[record.Record]:
    good = _edition(tmp_path)
    bad = _edition(tmp_path / "bad", ("as of 2026-12-07", "as of 2026-12-08"), ("bean — ZSF27", "bean — ZSF28"),
                   ("<td>KC Region</td>", "<td>Kansas</td>"), ("+41.9", "+45.9"))
    late = datetime(2026, 12, 9, 12, 0, tzinfo=timezone.utc)
    return [*_gulf(good), *_zs(good), *_cash(good), *_gulf(bad, now=late), *_zs(bad, now=late), *_cash(bad)]


def test_no_ams_record_calls_a_number_a_settlement_or_names_the_exchange(tmp_path):
    for row in _every_record(tmp_path):
        text = json.dumps(asdict(row), ensure_ascii=False).casefold()
        assert not [word for word in _FORBIDDEN if word in text], row


def test_no_rendered_ams_row_on_the_accuracy_page_says_settlement_or_names_the_exchange(tmp_path):
    from bs4 import BeautifulSoup

    from scripts import generate_site

    records = tmp_path / "records"
    record.write(_every_record(tmp_path), records / "2026-12-08", "20261208T120000Z-ams")
    path = generate_site._render_accuracy(tmp_path / "docs", [], now=NOW, records_dir=records)
    page = BeautifulSoup(path.read_text(encoding="utf-8"), "html.parser")
    rows = [tr for tr in page.select("tr[data-stratum]") if tr["data-stratum"] in ("1b", "5", "9")]
    assert rows, "the ledger renders the AMS strata"
    for tr in rows:
        text = tr.get_text(" ").casefold()
        assert not [word for word in _FORBIDDEN if word in text], tr.get_text(" ")


def test_no_zl_or_zm_close_is_ever_sourced_from_ams(tmp_path):
    rows = _every_record(tmp_path)
    graded_closes = [r for r in rows if r.stratum in ("1", "1b")]
    assert graded_closes and all((r.contract_or_window or "ZS").startswith("ZS") for r in graded_closes)
    # The crush's oil and meal legs are on the page; no record carries them.
    assert not {"$1,264.8", "$389.6"} & {r.displayed_value for r in rows}
    assert not [r for r in rows if r.series.startswith(("ZL", "ZM"))]


# ---------------------------------------------------------------------------
# The census and the CLI
# ---------------------------------------------------------------------------
def test_the_census_registers_the_three_ams_checks():
    checks = {c.name: c for c in census.CHECKS}
    assert {"ams-gulf", "ams-zs", "ams-cash"} <= set(checks)
    for name, stratum in (("ams-gulf", "5"), ("ams-zs", "1b"), ("ams-cash", "9")):
        check = checks[name]
        assert (check.stratum, check.page, check.publisher) == (stratum, "markets/cbot.html", "usda_ams")
    assert checks["ams-cash"].source_url == ams_pdf.URL_3511
    assert checks["ams-gulf"].transport == "same document, independent parser"


def test_a_census_over_the_cbot_page_grades_all_three_from_the_saved_pdfs(tmp_path, monkeypatch):
    monkeypatch.setattr(ams_pdf, "fetch", lambda url: {ams_pdf.URL_3147: PDF_3147, ams_pdf.URL_3511: PDF_3511}[url])
    ams_checks = [c for c in census.CHECKS if c.name.startswith("ams-")]
    outcomes = census.run(_edition(tmp_path), out=tmp_path / "records", now=NOW, label="run1", checks=ams_checks)
    assert {o.check: set(o.results) for o in outcomes} == {"ams-gulf": {"pass"}, "ams-zs": {"pass"},
                                                          "ams-cash": {"pass"}}
    assert census.failed(outcomes) is False


def test_cli_grades_a_saved_pdf(tmp_path, capsys):
    edition = _edition(tmp_path)
    code = ams.main(["zs", "--edition", str(edition), "--pdf", str(VERIFY / "ams_3147_2026-12-07.pdf"),
                     "--out", str(tmp_path / "out")], now=NOW)
    assert code == 0
    assert capsys.readouterr().out.count("pass ") == 2


def test_a_prelim_3147_is_not_graded_for_zs_until_the_final_then_stale(tmp_path, monkeypatch):
    # A prelim's futures table can be an earlier snapshot (LAYERS.md Layer 20, 2026-07-30).
    from dataclasses import replace

    real = ams_pdf.parse_3147_lines
    monkeypatch.setattr(ams_pdf, "parse_3147_lines", lambda lines: replace(real(lines), vintage="Prelim"))
    early = _zs(_edition(tmp_path), now=datetime(2026, 12, 7, 21, 0, tzinfo=timezone.utc))
    assert {r.result for r in early} == {"not yet published"}
    late = _zs(_edition(tmp_path))
    assert {r.result for r in late} == {"not checked"}
    assert all("still a Prelim issue" in r.explanation for r in late)
    assert {r.cause for r in late} == {"source stale"}  # #807


def test_every_ams_record_says_its_publication_time_is_unknown(tmp_path):
    rows = [*_gulf(_edition(tmp_path)), *_zs(_edition(tmp_path)), *_cash(_edition(tmp_path))]
    assert all("publication time unknown" in r.source_vintage for r in rows)


# ---------------------------------------------------------------------------
# Transcripts: a later census grades an issue AMS has since replaced (owner 2026-12-08)
# ---------------------------------------------------------------------------
def _sources(root: Path) -> ams_archive.Sources:
    return ams_archive.Sources(read=(root,), write=root)


def _newer_3147(monkeypatch) -> None:
    """The fixed URL now serves the 2026-12-08 issue: other bytes, the next day's date."""
    real = ams_pdf.lines_of

    def lines_of(document: bytes) -> list[str]:
        lines = real(PDF_3147)
        if document == PDF_3147:
            return lines
        return [line.replace("12/7/2026", "12/8/2026").replace("December 7, 2026", "December 8, 2026")
                for line in lines]

    monkeypatch.setattr(ams_pdf, "lines_of", lines_of)
    monkeypatch.setattr(ams_pdf, "fetch", lambda url: PDF_3147 + b"\n% the 8 December issue\n")


def test_each_fetched_issue_is_transcribed_once_with_its_hash(tmp_path):
    root = tmp_path / "sources"
    for _ in range(2):  # the same PDF twice: one transcript
        ams.check_gulf(_edition(tmp_path), document=PDF_3147, url=ams_pdf.URL_3147,
                       tolerances_path=tolerances.DEFAULT_PATH, now=NOW, sources=_sources(root))
    (path,) = (root / "usda_ams" / "3147" / "2026-12-07").glob("*.json")
    body = json.loads(path.read_text(encoding="utf-8"))
    sha = hashlib.sha256(PDF_3147).hexdigest()
    assert path.name == f"{sha[:16]}.json"
    assert (body["publisher"], body["report"], body["issue"], body["url"]) == ("usda_ams", "3147", "2026-12-07",
                                                                              ams_pdf.URL_3147)
    assert (body["pdf_sha256"], body["pdf_bytes"], body["fetched_at"]) == (sha, len(PDF_3147), "2026-12-08T12:00:00Z")
    assert body["lines"] == ams_pdf.lines_of(PDF_3147)


def test_an_issue_ams_has_replaced_is_graded_from_its_transcript(tmp_path, monkeypatch):
    root = tmp_path / "sources"
    monkeypatch.setattr(ams_pdf, "fetch", lambda url: PDF_3147)
    first = ams.check_gulf(_edition(tmp_path), document=None, url=ams_pdf.URL_3147,
                           tolerances_path=tolerances.DEFAULT_PATH, now=NOW, sources=_sources(root))
    _newer_3147(monkeypatch)
    later = datetime(2026, 12, 9, 12, 0, tzinfo=timezone.utc)
    for run in (ams.check_gulf, ams.check_zs):
        rows = run(_edition(tmp_path), document=None, url=ams_pdf.URL_3147,
                   tolerances_path=tolerances.DEFAULT_PATH, now=later, sources=_sources(root))
        assert {r.result for r in rows} == {"pass"}
        assert all("read from the verifier's transcript of the PDF fetched 2026-12-08T12:00Z" in r.source_vintage
                   and "sources/usda_ams/3147/2026-12-07/" in r.source_vintage for r in rows)
    graded = ams.check_gulf(_edition(tmp_path), document=None, url=ams_pdf.URL_3147,
                            tolerances_path=tolerances.DEFAULT_PATH, now=later, sources=_sources(root))
    assert [r.source_value for r in graded] == [r.source_value for r in first]
    # The newer issue is transcribed too, beside the first.
    assert sorted(p.name for p in (root / "usda_ams" / "3147").iterdir()) == ["2026-12-07", "2026-12-08"]


def test_without_a_transcript_the_replaced_issue_is_not_checked_and_says_so(tmp_path, monkeypatch):
    _newer_3147(monkeypatch)
    rows = ams.check_gulf(_edition(tmp_path), document=None, url=ams_pdf.URL_3147,
                          tolerances_path=tolerances.DEFAULT_PATH, now=NOW, sources=_sources(tmp_path / "s"))
    assert {r.result for r in rows} == {"not checked"}
    assert all(r.explanation.startswith("source moved on") and "holds no transcript" in r.explanation for r in rows)
    assert {r.cause for r in rows} == {"source moved on"}  # #807


def test_a_transcript_grades_while_ams_is_down(tmp_path, monkeypatch):
    root = tmp_path / "sources"
    ams.check_cash(_edition(tmp_path), document=PDF_3511, url=ams_pdf.URL_3511,
                   tolerances_path=tolerances.DEFAULT_PATH, now=NOW, sources=_sources(root))

    def down(url):
        raise ams_pdf.SourceUnavailable(f"AMS document {url} could not be fetched: timed out")

    monkeypatch.setattr(ams_pdf, "fetch", down)
    rows = ams.check_cash(_edition(tmp_path), document=None, url=ams_pdf.URL_3511,
                          tolerances_path=tolerances.DEFAULT_PATH, now=NOW, sources=_sources(root))
    assert rows and {r.result for r in rows} == {"pass"}
    without = ams.check_cash(_edition(tmp_path), document=None, url=ams_pdf.URL_3511,
                             tolerances_path=tolerances.DEFAULT_PATH, now=NOW, sources=None)
    assert {r.result for r in without} == {"not checked"}
    assert all("source down" in r.explanation and "holds no transcript" in r.explanation for r in without)
    assert {r.cause for r in without} == {"source down"}  # #807: the fetch failed, not the archive


def test_the_issue_with_a_release_notice_is_transcribed_under_its_week(tmp_path):
    # #808: the unreadable issue of 2026-12-11 was never transcribed; once read, it is kept under its week's last day.
    root = tmp_path / "sources"
    ams.check_cash(_edition(tmp_path), document=PDF_3511_NOTICE, url=ams_pdf.URL_3511,
                   tolerances_path=tolerances.DEFAULT_PATH, now=datetime(2026, 12, 12, 12, 0, tzinfo=timezone.utc),
                   sources=_sources(root))
    (path,) = (root / "usda_ams" / "3511" / "2026-12-11").glob("*.json")
    assert path.name == hashlib.sha256(PDF_3511_NOTICE).hexdigest()[:16] + ".json"


def test_a_final_transcript_is_preferred_to_a_later_prelim(tmp_path, monkeypatch):
    root = tmp_path / "sources"
    ams.check_zs(_edition(tmp_path), document=PDF_3147, url=ams_pdf.URL_3147,
                 tolerances_path=tolerances.DEFAULT_PATH, now=NOW, sources=_sources(root))
    real = ams_pdf.lines_of
    prelim_pdf = PDF_3147 + b"\n% a later reissue, marked Prelim\n"
    monkeypatch.setattr(ams_pdf, "lines_of", lambda document: real(PDF_3147) if document == PDF_3147 else
                        [line.replace("- Final", "- Prelim") for line in real(PDF_3147)])
    assert ams_pdf.parse_3147_lines(ams_pdf.lines_of(prelim_pdf)).vintage == "Prelim"
    rows = ams.check_zs(_edition(tmp_path), document=prelim_pdf, url=ams_pdf.URL_3147,
                        tolerances_path=tolerances.DEFAULT_PATH, now=NOW, sources=_sources(root))
    assert {r.result for r in rows} == {"pass"}
    assert all("(Final)" in r.source_vintage and "transcript" in r.source_vintage for r in rows)


@pytest.mark.parametrize("corrupt", [
    lambda body: "not json",
    lambda body: json.dumps({**body, "issue": "2026-12-04"}),
    lambda body: json.dumps({**body, "lines": []}),
    lambda body: json.dumps({k: v for k, v in body.items() if k != "url"}),
    lambda body: json.dumps({**body, "fetched_at": "2026-12-08T12:00:00"}),
])
def test_a_transcript_that_cannot_be_read_is_refused_never_skipped(tmp_path, monkeypatch, corrupt):
    root = tmp_path / "sources"
    ams.check_gulf(_edition(tmp_path), document=PDF_3147, url=ams_pdf.URL_3147,
                   tolerances_path=tolerances.DEFAULT_PATH, now=NOW, sources=_sources(root))
    (path,) = (root / "usda_ams" / "3147" / "2026-12-07").glob("*.json")
    path.write_text(corrupt(json.loads(path.read_text(encoding="utf-8"))), encoding="utf-8")
    _newer_3147(monkeypatch)
    rows = ams.check_gulf(_edition(tmp_path), document=None, url=ams_pdf.URL_3147,
                          tolerances_path=tolerances.DEFAULT_PATH, now=NOW, sources=_sources(root))
    assert {r.result for r in rows} == {"not checked"}  # red, never a silent pass or skip
    assert all(r.explanation.startswith("verifier cannot grade: transcript") for r in rows)
    # #807: the transcript is the verifier's own archive (verification/sources), so its failure is ours: red.
    assert {r.cause for r in rows} == {"verifier cannot grade"}
    with pytest.raises(ams_archive.TranscriptError):
        ams_archive.issue(_sources(root), "3147", "2026-12-07")


def test_a_census_hands_its_sources_to_the_ams_checks_and_not_to_the_others(tmp_path, monkeypatch):
    root = tmp_path / "sources"
    monkeypatch.setattr(ams_pdf, "fetch", lambda url: {ams_pdf.URL_3147: PDF_3147, ams_pdf.URL_3511: PDF_3511}[url])
    ams_checks = [c for c in census.CHECKS if c.name.startswith("ams-")]
    census.run(_edition(tmp_path), out=tmp_path / "records", now=NOW, label="run1", checks=ams_checks,
               sources=_sources(root))
    assert {p.relative_to(root).parts[:3] for p in root.rglob("*.json")} == {
        ("usda_ams", "3147", "2026-12-07"), ("usda_ams", "3511", "2026-12-04")}
    assert [c.name for c in census.CHECKS if c.reads_sources] == ["ams-gulf", "ams-zs", "ams-cash"]
    _newer_3147(monkeypatch)
    later = datetime(2026, 12, 9, 12, 0, tzinfo=timezone.utc)
    outcomes = census.run(_edition(tmp_path), out=tmp_path / "records", now=later, label="run2",
                          checks=ams_checks[:2], sources=_sources(root))
    assert {o.check: set(o.results) for o in outcomes} == {"ams-gulf": {"pass"}, "ams-zs": {"pass"}}


# ---------------------------------------------------------------------------
# #791: a withheld basis block is nothing to verify, never an unreadable page.
# The fixture is blocks 04 and 03 of refresh-prices run 48240291929 (edition
# 2026-12-09 06:01 UTC) as deployed: block 04 carries only its empty state,
# because the 2026-12-08 local leg is quoted over ZSF27 and no ZSF27 close for
# that session was stored (invariant 8).
# ---------------------------------------------------------------------------
WITHHELD_PAGE = (VERIFY / "cbot_basis_withheld_edition.html").read_text(encoding="utf-8")
WITHHELD_NOW = datetime(2026, 12, 9, 6, 10, tzinfo=timezone.utc)


def _withheld_edition(tmp_path: Path, html: str = WITHHELD_PAGE) -> Path:
    edition = tmp_path / "edition"
    (edition / "markets").mkdir(parents=True, exist_ok=True)
    (edition / "markets" / "cbot.html").write_text(html, encoding="utf-8")
    return edition


def test_a_withheld_basis_block_is_nothing_to_verify_with_the_pages_own_reason(tmp_path):
    (row,) = _gulf(_withheld_edition(tmp_path), now=WITHHELD_NOW)
    assert row.result == "nothing to verify"
    # The deployed page labels it 'no data' (the product struck none), not 'withheld' (#653): the record says which.
    assert row.explanation.startswith("block-basis shows its own empty state, labelled 'no data': ")
    assert "no ZSF27 close is stored for that session (its newest is 2026-12-07)" in row.explanation
    assert row.displayed_value is None and row.observation_date is None


def test_a_withheld_basis_block_gives_the_zs_check_no_board_figure_and_no_unread_record(tmp_path):
    records = _zs(_withheld_edition(tmp_path), now=WITHHELD_NOW)
    assert all("could not be read" not in (r.explanation or "") for r in records)
    assert ams.SERIES_ZS_BOARD not in {r.series for r in records}
    # The crush's own ZSF27 bean leg (all observed 2026-12-08) is still graded or awaited.
    (bean,) = records
    assert bean.series == ams.SERIES_ZS_BEAN and bean.contract_or_window == "ZSF27"
    assert bean.observation_date == "2026-12-08"


def test_a_basis_block_with_an_empty_state_and_figures_is_not_read(tmp_path):
    # Ambiguous: the block both withholds and shows a basis. Hard-fail, never pick one.
    page = PAGE.replace('<section class="block" data-verify-stratum="5" id="block-basis">',
                        '<section class="block" data-verify-stratum="5" id="block-basis">'
                        '<div class="empty-state state-empty"><span class="es-label">withheld</span>held</div>', 1)
    assert page != PAGE
    (row,) = _gulf(_withheld_edition(tmp_path, page))
    assert row.result == "not checked" and "could not be read" in row.explanation
    assert row.cause == "page unreadable"  # #807


def test_a_3511_printing_a_row_twice_cannot_be_graded(tmp_path, monkeypatch):
    # Owner 2026-12-13 (#807): which of two matching rows the page shows is an
    # ambiguity only a person can settle: ours (red), never the source's outage.
    parse = ams_pdf.parse_3511_lines

    def doubled(lines: list[str]) -> ams_pdf.Report3511:
        report = parse(lines)
        oil = next(q for q in report.quotes if q.section == ams_pdf.SECTION_OIL and q.region == "Illinois")
        return replace(report, quotes=(*report.quotes, oil))

    monkeypatch.setattr(ams_pdf, "parse_3511_lines", doubled)
    rows = [r for r in _cash(_edition(tmp_path)) if r.result == "not checked"]
    assert rows and all("prints 2" in r.explanation for r in rows)
    assert {r.cause for r in rows} == {"verifier cannot grade"}
