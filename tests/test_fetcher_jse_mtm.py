"""Layer 18b — the JSE's own daily mark-to-market file (#706).

Every expected value below was read off the fixture by eye (xlrd dump,
2026-12-02), not recomputed the way the parser computes it.
"""

from __future__ import annotations

from datetime import date, datetime, timezone
from pathlib import Path

import pandas as pd
import pytest

from fetchers import jse_mtm
from pipeline.results import ScraperShapeError

FIXTURES = Path(__file__).parent / "fixtures" / "jse_mtm"
SOY = "Soybean (SAFEX)"
SUN = "Sunflower (SAFEX)"


def _read(name: str) -> bytes:
    return (FIXTURES / name).read_bytes()


def _row(frame, commodity: str, contract: str) -> dict:
    hit = frame[(frame["commodity"] == commodity) & (frame["contract"] == contract)]
    assert len(hit) == 1, f"{commodity} {contract}: {len(hit)} rows"
    return hit.iloc[0].to_dict()


# ── the parser, on the file as the JSE serves it today ─────────────────────
def test_current_file_carries_its_own_session_date():
    parsed = jse_mtm.parse_mtm_workbook(_read("dayagr_2026-12-01.xls"))
    assert parsed.session == date(2026, 12, 1)


def test_current_file_soy_and_sunflower_by_contract_month():
    rows = jse_mtm.parse_mtm_workbook(_read("dayagr_2026-12-01.xls")).rows

    mar = _row(rows, SOY, "MAR27")
    assert mar["contract_month"] == "2027-03"
    assert mar["mtm"] == 9269.0
    assert mar["volume"] == 1986.0
    assert mar["open_interest"] == 5490.0
    assert mar["bid"] == 9267.0 and mar["offer"] == 9279.0
    assert mar["high"] == 9290.0 and mar["low"] == 9257.0
    assert mar["change"] == -30.0

    sun = _row(rows, SUN, "DEC26")
    assert (sun["mtm"], sun["volume"], sun["open_interest"]) == (10185.0, 497.0, 1052.0)

    assert sorted(rows[rows["commodity"] == SOY]["contract"]) == sorted(
        ["DEC26", "JAN27", "MAR27", "MAY27", "JUL27", "SEP27", "DEC27"]
    )
    assert len(rows[rows["commodity"] == SUN]) == 6


def test_cbot_referenced_soybean_contract_is_never_read_as_domestic_soy():
    """'SOYBEAN CONTRACT' (MTM 8050 for Mar-27) is the JSE's cash-settled
    CBOT soybean in rand, not the domestic SOYB bean (9269)."""
    rows = jse_mtm.parse_mtm_workbook(_read("dayagr_2026-12-01.xls")).rows
    assert 8050.0 not in set(rows["mtm"])
    assert set(rows["commodity"]) == {SOY, SUN}


def test_zero_volume_month_keeps_its_mark_and_says_it_did_not_trade():
    rows = jse_mtm.parse_mtm_workbook(_read("dayagr_2026-12-01.xls")).rows
    jul = _row(rows, SOY, "JUL27")
    assert jul["mtm"] == 9040.0
    assert jul["volume"] == 0.0
    # High/Low print 0.00 on an untraded month: that is "no trade", never a price.
    assert pd.isna(jul["high"]) and pd.isna(jul["low"])


def test_headline_is_the_month_with_the_largest_open_interest():
    rows = jse_mtm.parse_mtm_workbook(_read("dayagr_2026-12-01.xls")).rows
    heads = rows[rows["headline"] == 1]
    assert dict(zip(heads["commodity"], heads["contract"], strict=True)) == {SOY: "MAR27", SUN: "MAR27"}


# ── the archive's older shapes ──────────────────────────────────────────────
def test_2009_file_date_serial_months_and_old_section_title():
    """2009: header on row 1 in mixed case, months as Excel date serials,
    domestic soy titled 'SOYBEAN FUTURE', open interest a float."""
    parsed = jse_mtm.parse_mtm_workbook(_read("agr_2009-01-05.xls"))
    assert parsed.session == date(2009, 1, 5)
    mar = _row(parsed.rows, SOY, "MAR09")
    assert (mar["contract_month"], mar["mtm"], mar["volume"], mar["open_interest"]) == (
        "2009-03", 3599.0, 13.0, 1401.0,
    )
    assert _row(parsed.rows, SUN, "MAR09")["mtm"] == 3510.0
    assert len(parsed.rows[parsed.rows["commodity"] == SOY]) == 4


def test_late_2009_file_blank_rows_between_months_stay_inside_the_section():
    """Sep-2009 vintage: a blank row after every title and every month, text
    months ('Oct-2009'), domestic soy last before the CBOT-corn section."""
    parsed = jse_mtm.parse_mtm_workbook(_read("agr_2009-09-28.xls"))
    assert parsed.session == date(2009, 9, 28)
    assert sorted(parsed.rows[parsed.rows["commodity"] == SOY]["contract"]) == sorted(
        ["OCT09", "DEC09", "MAR10", "MAY10"]
    )
    dec = _row(parsed.rows, SOY, "DEC09")
    assert (dec["mtm"], dec["volume"], dec["open_interest"]) == (2675.0, 98.0, 5860.0)
    assert len(parsed.rows[parsed.rows["commodity"] == SUN]) == 4
    assert _row(parsed.rows, SUN, "DEC09")["mtm"] == 2580.0
    # 'CHICAGO CORN CONTRACT' (983 for Dec-09) follows soy and stays out.
    assert 983.0 not in set(parsed.rows["mtm"])


def test_sections_with_no_month_rows_fail_as_shape_drift():
    """Every month row gone (titles still there): a shape error, not a crash."""
    rows = [["" for _ in r] if r[0] and jse_mtm._contract_month(r[0], 0) else r for r in _sheet()]
    with pytest.raises(ScraperShapeError, match="no contract rows"):
        jse_mtm.parse_mtm_rows(rows)


def test_2015_file_soya_future_title_and_padded_open_interest():
    parsed = jse_mtm.parse_mtm_workbook(_read("agr_2015-06-01.xls"))
    assert parsed.session == date(2015, 6, 1)
    jul = _row(parsed.rows, SOY, "JUL15")
    assert (jul["mtm"], jul["volume"], jul["open_interest"]) == (4710.0, 950.0, 3846.0)
    # 'SOYBEAN CONTRACT' (CBOT in rand, 4188 for Jul-15) stays out here too.
    assert 4188.0 not in set(parsed.rows["mtm"])


def test_2014_soya_bean_50t_title():
    """From 2014-02-24 (the mini's last month gone) to 2014-04-11 'SOYA BEAN FUTURE
    (50t)' is the only domestic soy listed. Serial 41722 = 2014-03-24; the raw
    row reads MTM 6640, volume 163, open interest '    1117' (padded text)."""
    parsed = jse_mtm.parse_mtm_workbook(_read("agr_2014-02-24.xls"))
    assert parsed.session == date(2014, 2, 24)
    mar = _row(parsed.rows, SOY, "MAR14")
    assert (mar["mtm"], mar["volume"], mar["open_interest"]) == (6640.0, 163.0, 1117.0)
    assert set(parsed.rows.loc[parsed.rows["commodity"] == SOY, "section"]) == {"SOYA BEAN FUTURE (50T)"}


def test_2013_mini_soya_bean_is_the_domestic_bean_that_year():
    """2013-04-08 → 2013-05-22 the file lists domestic soy only as 'MINI SOYA BEAN
    (25t)' — a 25 t lot, still quoted in ZAR/MT. Serial 41418 = 2013-05-23."""
    parsed = jse_mtm.parse_mtm_workbook(_read("agr_2013-05-02.xls"))
    may = _row(parsed.rows, SOY, "MAY13")
    assert (may["mtm"], may["volume"], may["open_interest"]) == (4575.0, 1578.0, 4123.0)
    assert may["section"] == "MINI SOYA BEAN (25T)"
    # 'CBOT SOYBEAN CONTRACT' and 'CBOT SOYBEAN MEAL CONTRACT' stay out.
    assert set(parsed.rows.loc[parsed.rows["commodity"] == SOY, "section"]) == {"MINI SOYA BEAN (25T)"}


def test_2013_mini_and_50t_listed_side_by_side_are_one_changeover():
    """2013-05-23 → 2014-02-21 the mini (25t) runs off old-crop months while the
    full-size (50t) lists new-crop ones. On 2013-12-02 both list Dec-13 at MTM
    6,660, change +80 — identical, as on all 22 sessions both listed Dec-13
    (2013-11-11 → 2013-12-10): one price per ton. Dec-13 keeps the 50t row
    (OI 20; the mini's is 2,962); the mini's Jan-14 (MTM 6,560, OI 307) stands."""
    rows = jse_mtm.parse_mtm_workbook(_read("agr_2013-12-02.xls")).rows
    soy = rows[rows["commodity"] == SOY]
    assert sorted(soy["contract"]) == sorted(["DEC13", "JAN14", "MAR14", "MAY14", "JUL14"])
    dec = _row(rows, SOY, "DEC13")
    assert (dec["section"], dec["mtm"], dec["open_interest"]) == ("SOYA BEAN FUTURE (50T)", 6660.0, 20.0)
    jan = _row(rows, SOY, "JAN14")
    assert (jan["section"], jan["mtm"], jan["open_interest"]) == ("MINI SOYA BEAN (25T)", 6560.0, 307.0)
    # Largest open interest left once Dec-13 is the 50t row: May-14, 2,176.
    assert soy.loc[soy["headline"] == 1, "contract"].tolist() == ["MAY14"]


def test_2024_spec_changeover_the_successor_section_wins_a_shared_month():
    """2024-08-05 → 2025-03-24 the old 'SOYA FUTURE' and its successor 'SOYA
    BEANS FUTURE' are both listed. On 2024-09-02 both list May-25 (MTM 7,635
    each; OI 13 old, 80 new): the successor's row is kept, the old spec's
    other months stand, and every row names its section."""
    rows = jse_mtm.parse_mtm_workbook(_read("agr_2024-09-02.xls")).rows
    soy = rows[rows["commodity"] == SOY]
    assert sorted(soy["contract"]) == sorted(["SEP24", "OCT24", "DEC24", "MAR25", "MAY25"])
    may = _row(rows, SOY, "MAY25")
    assert (may["section"], may["open_interest"], may["volume"]) == ("SOYA BEANS FUTURE", 80.0, 1.0)
    dec = _row(rows, SOY, "DEC24")
    assert (dec["section"], dec["mtm"], dec["open_interest"]) == ("SOYA FUTURE", 8575.0, 12384.0)
    assert soy.loc[soy["headline"] == 1, "contract"].tolist() == ["DEC24"]


def test_two_soy_sections_that_are_not_a_known_succession_still_fail():
    rows = _sheet("agr_2024-09-02.xls")
    rows[_find(rows, "SOYA BEANS FUTURE")][0] = "SOYBEAN FUTURE"
    with pytest.raises(ScraperShapeError, match="two sections"):
        jse_mtm.parse_mtm_rows(rows)


# ── shape drift hard-fails ──────────────────────────────────────────────────
def _sheet(name: str = "dayagr_2026-12-01.xls") -> list[list]:
    import xlrd

    sheet = xlrd.open_workbook(FIXTURES / name).sheet_by_index(0)
    return [sheet.row_values(r) for r in range(sheet.nrows)]


def _find(rows: list[list], text: str) -> int:
    return next(i for i, r in enumerate(rows) if isinstance(r[0], str) and r[0].strip() == text)


def test_untouched_rows_parse():
    assert jse_mtm.parse_mtm_rows(_sheet()).session == date(2026, 12, 1)


def test_renamed_mtm_column_fails_naming_it():
    rows = _sheet()
    rows[_find(rows, "Contract")][4] = "Mark"
    with pytest.raises(ScraperShapeError, match="mtm"):
        jse_mtm.parse_mtm_rows(rows)


def test_missing_date_header_fails():
    rows = _sheet()
    rows[2][0] = "DOMESTIC FUTURES PRICES"
    with pytest.raises(ScraperShapeError, match="DOMESTIC FUTURES PRICES"):
        jse_mtm.parse_mtm_rows(rows)


def test_renamed_soy_section_fails_rather_than_matching_loosely():
    rows = _sheet()
    rows[_find(rows, "SOYA BEANS FUTURE")][0] = "SOYBEANS FUTURE (DOMESTIC)"
    with pytest.raises(ScraperShapeError, match="Soybean"):
        jse_mtm.parse_mtm_rows(rows)


def test_two_domestic_soy_sections_fail():
    rows = _sheet()
    rows[_find(rows, "SOYBEAN CONTRACT")][0] = "SOYBEAN FUTURE"  # the 2009 title: no succession
    with pytest.raises(ScraperShapeError, match="two sections"):
        jse_mtm.parse_mtm_rows(rows)


def test_missing_mtm_on_a_tracked_month_fails():
    rows = _sheet()
    rows[_find(rows, "SOYA BEANS FUTURE") + 1][4] = ""
    with pytest.raises(ScraperShapeError, match="no MTM"):
        jse_mtm.parse_mtm_rows(rows)


def test_non_numeric_open_interest_fails():
    rows = _sheet()
    rows[_find(rows, "SUNFLOWER SEEDS FUTURE") + 1][9] = "*"
    with pytest.raises(ScraperShapeError, match="open interest"):
        jse_mtm.parse_mtm_rows(rows)


def test_blank_volume_fails_rather_than_reading_as_untraded():
    rows = _sheet()
    rows[_find(rows, "SOYA BEANS FUTURE") + 1][8] = ""
    with pytest.raises(ScraperShapeError, match="volume"):
        jse_mtm.parse_mtm_rows(rows)


def test_an_unreadable_month_inside_a_tracked_section_fails():
    """'Mar 27' (no hyphen) is not a footer: dropping it and every month after
    it would be a silent hole in the curve."""
    rows = _sheet()
    rows[_find(rows, "SOYA BEANS FUTURE") + 2][0] = "Jan 27"
    with pytest.raises(ScraperShapeError, match="Jan 27"):
        jse_mtm.parse_mtm_rows(rows)


def test_html_answer_is_not_a_file():
    with pytest.raises(ScraperShapeError, match="not an .xls"):
        jse_mtm.parse_mtm_workbook(_read("missing_day_soft404.html"))


# ── the run: the file's own date against the expected session ───────────────
class _Resp:
    def __init__(self, content: bytes, status: int = 200, url: str = ""):
        self.content, self.status_code, self.url = content, status, url


def _serve(monkeypatch, daily: bytes | None, archive: dict[str, bytes] | None = None):
    """Stub the network: the fixed daily URL, and archive files by AGR name."""
    import requests

    asked: list[str] = []

    def fake_get(url, **_):
        asked.append(url)
        if url == jse_mtm.JSE_MTM_URL:
            if daily is None:
                raise requests.ConnectionError("down")
            return _Resp(daily, url=url)
        name = url.rsplit("/", 1)[-1]
        return _Resp((archive or {}).get(name, _read("missing_day_soft404.html")), url=url)

    monkeypatch.setattr(jse_mtm.requests, "get", fake_get)
    monkeypatch.setattr(jse_mtm, "retry_sleep", lambda attempt: None)
    return asked


def _utc(*args) -> datetime:
    return datetime(*args, tzinfo=timezone.utc)


def test_file_for_the_expected_session_is_ok(monkeypatch):
    asked = _serve(monkeypatch, _read("dayagr_2026-12-01.xls"))
    # Wed 2 Dec 06:13 UTC: Tuesday's file is the newest one out.
    result = jse_mtm.fetch_jse_mtm(now=_utc(2026, 12, 2, 6, 13))
    assert result.status == "ok"
    assert set(result.data) == {SOY, SUN}
    assert set(result.data[SOY]["Date"]) == {"2026-12-01"}
    assert asked == [jse_mtm.JSE_MTM_URL]   # no archive call on the happy path


def test_frozen_daily_file_fails_when_the_archive_has_the_session(monkeypatch):
    # Wed 2 Dec 18:00 SAST: Wednesday's file is due; the fixed URL still serves
    # Tuesday while the archive already holds AGR1202.
    _serve(monkeypatch, _read("dayagr_2026-12-01.xls"), {"AGR1202.xls": _read("dayagr_2026-12-01.xls")})
    result = jse_mtm.fetch_jse_mtm(now=_utc(2026, 12, 2, 16, 0))
    assert result.status == "failed"
    assert "frozen" in result.error and "2026-12-02" in result.error


def test_no_file_anywhere_for_the_session_is_no_publication(monkeypatch):
    """A JSE holiday (or a late file): the archive answers its 'no file' page
    for 2 Dec too. Nothing new was published — empty, graded no_publication
    (main.py runs the layer with empty_fails=False); the 1 Dec rows were
    stored by the run that saw them as current."""
    _serve(monkeypatch, _read("dayagr_2026-12-01.xls"))
    result = jse_mtm.fetch_jse_mtm(now=_utc(2026, 12, 2, 16, 0))
    assert result.status == "empty"
    assert "2026-12-02" in result.error and "2026-12-01" in result.error


def test_archive_unreachable_on_an_old_header_fails(monkeypatch):
    """Without the archive's answer a frozen URL and a holiday look alike —
    so the run fails rather than guessing holiday."""
    import requests

    _serve(monkeypatch, _read("dayagr_2026-12-01.xls"))
    real = jse_mtm.requests.get

    def archive_down(url, **kw):
        if url != jse_mtm.JSE_MTM_URL:
            raise requests.ConnectionError("archive down")
        return real(url, **kw)

    monkeypatch.setattr(jse_mtm.requests, "get", archive_down)
    result = jse_mtm.fetch_jse_mtm(now=_utc(2026, 12, 2, 16, 0))
    assert result.status == "failed" and "archive" in result.error


def test_archive_answering_something_else_fails(monkeypatch):
    _serve(monkeypatch, _read("dayagr_2026-12-01.xls"), {"AGR1202.xls": b"<html>Sorry, you have been blocked</html>"})
    result = jse_mtm.fetch_jse_mtm(now=_utc(2026, 12, 2, 16, 0))
    assert result.status == "failed"


def test_header_dated_after_today_fails(monkeypatch):
    _serve(monkeypatch, _read("dayagr_2026-12-01.xls"))
    result = jse_mtm.fetch_jse_mtm(now=_utc(2026, 11, 30, 6, 0))
    assert result.status == "failed"
    assert "2026-12-01" in result.error


def test_transport_failure_fails(monkeypatch):
    _serve(monkeypatch, None)
    assert jse_mtm.fetch_jse_mtm(now=_utc(2026, 12, 2, 6, 13)).status == "failed"


def test_html_on_the_daily_url_fails(monkeypatch):
    _serve(monkeypatch, _read("missing_day_soft404.html"))
    result = jse_mtm.fetch_jse_mtm(now=_utc(2026, 12, 2, 6, 13))
    assert result.status == "failed" and "not an .xls" in result.error


@pytest.mark.parametrize(
    ("now", "expected"),
    [
        (_utc(2026, 12, 2, 14, 59), date(2026, 12, 1)),   # 16:59 SAST Wed: Tuesday's
        (_utc(2026, 12, 2, 15, 0), date(2026, 12, 2)),    # 17:00 SAST Wed: Wednesday's
        (_utc(2026, 12, 5, 12, 0), date(2026, 12, 4)),    # Saturday: Friday's
        (_utc(2026, 12, 7, 6, 0), date(2026, 12, 4)),     # Monday morning: still Friday's
    ],
)
def test_expected_session(now, expected):
    assert jse_mtm.expected_session(now) == expected
