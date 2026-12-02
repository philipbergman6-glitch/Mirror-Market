"""Layer 39 — USDA NASS Fats & Oils (cafo), all US crushers (#708).

The fixtures are the real files as served on 2026-12-02:
``nass_cafo1226.zip`` (released 1 Dec 2026, October 2026 data) and the NASS
release calendar ``nass_release_calendar_2026.ics``.

Pins the things that can silently break this layer:

1. The zip is cp1252 (the table title carries a 0x96 en dash); a UTF-8 read
   either raises or mangles, so the decode is explicit.
2. ``(D)`` is NASS's "withheld to avoid disclosing data for individual
   operations": a value that exists and is not published. It is stored as a
   NULL value with ``withheld`` set, never 0 and never dropped.
3. The release date printed in the file must be the date NASS's own calendar
   scheduled; a disagreement is a frozen or misnamed file, and it hard-fails.
4. A changed table layout (a renamed row, a changed unit) hard-fails with a
   shape error rather than storing a different number under the same name.
"""

from __future__ import annotations

import io
import zipfile
from datetime import UTC, date, datetime
from pathlib import Path

import pandas as pd
import pytest

import config
from fetchers import nass_fats_oils as nfo
from pipeline.results import ScraperShapeError

FIXTURES = Path(__file__).parent / "fixtures"
ZIP_1226 = (FIXTURES / "nass_cafo1226.zip").read_bytes()
ICS_2026 = (FIXTURES / "nass_release_calendar_2026.ics").read_text(encoding="utf-8")


def _rezip(transform) -> bytes:
    """The fixture zip with its all-tables CSV passed through ``transform``."""
    src = zipfile.ZipFile(io.BytesIO(ZIP_1226))
    out = io.BytesIO()
    with zipfile.ZipFile(out, "w") as dst:
        for name in src.namelist():
            raw = src.read(name)
            if name == "cafo_all_tables.csv":
                raw = transform(raw.decode("cp1252")).encode("cp1252")
            dst.writestr(name, raw)
    return out.getvalue()


# ---------------------------------------------------------------- calendar


def test_calendar_lists_every_2026_fats_and_oils_release_in_eastern_time():
    releases = nfo.parse_release_calendar(ICS_2026)
    assert [r.date() for r in releases] == [
        date(2026, 1, 2), date(2026, 2, 2), date(2026, 3, 2), date(2026, 4, 1),
        date(2026, 5, 1), date(2026, 6, 1), date(2026, 7, 1), date(2026, 8, 3),
        date(2026, 9, 1), date(2026, 10, 1), date(2026, 11, 2), date(2026, 12, 1),
    ]
    # 15:00 Eastern both sides of the DST change (20:00Z in winter, 19:00Z in summer).
    assert {(r.hour, r.minute) for r in releases} == {(15, 0)}
    # "Fats & Oils Annual Summary" is a different report and is not a release of this one.
    assert len(releases) == 12


def test_calendar_without_a_fats_and_oils_event_is_a_shape_error():
    with pytest.raises(ScraperShapeError, match="Fats & Oils"):
        nfo.parse_release_calendar("BEGIN:VCALENDAR\nEND:VCALENDAR\n")


def test_latest_release_is_the_newest_one_already_out():
    releases = nfo.parse_release_calendar(ICS_2026)
    # 1 Dec 2026 14:59 ET is before the 15:00 release: November's is still the newest.
    before = datetime(2026, 12, 1, 19, 59, tzinfo=UTC)
    after = datetime(2026, 12, 1, 20, 0, tzinfo=UTC)
    assert nfo.latest_release(releases, now=before).date() == date(2026, 11, 2)
    assert nfo.latest_release(releases, now=after).date() == date(2026, 12, 1)


def test_no_release_yet_is_a_shape_error_not_a_guess():
    releases = nfo.parse_release_calendar(ICS_2026)
    with pytest.raises(ScraperShapeError, match="no Fats & Oils release"):
        nfo.latest_release(releases, now=datetime(2025, 12, 31, tzinfo=UTC))


def test_zip_url_is_named_by_the_release_month():
    assert nfo.cafo_url(date(2026, 12, 1)) == "https://release.nass.usda.gov/reports/cafo1226.zip"
    assert nfo.cafo_url(date(2026, 3, 2)) == "https://release.nass.usda.gov/reports/cafo0326.zip"


# ---------------------------------------------------------------- the zip


def test_parses_the_us_soybean_table_in_its_published_units():
    frames = nfo.parse_cafo(ZIP_1226, released_on=date(2026, 12, 1))
    assert sorted(frames) == sorted(config.NASS_FATS_OILS_ITEMS)
    crush = frames["soybeans_crushed"].set_index("month_end")
    assert crush.loc[pd.Timestamp("2026-10-31"), "value"] == 7134098
    assert crush.loc[pd.Timestamp("2026-09-30"), "value"] == 5964861
    assert crush.loc[pd.Timestamp("2025-10-31"), "value"] == 7090382
    assert set(crush["unit"]) == {"short_tons"}
    assert set(crush["release_date"]) == {pd.Timestamp("2026-12-01")}

    stocks = frames["crude_oil_stocks"].set_index("month_end")
    assert stocks.loc[pd.Timestamp("2026-10-31"), "value"] == 1378816
    assert set(stocks["unit"]) == {"thousand_lb"}
    assert frames["crude_oil_produced"].set_index("month_end").loc[
        pd.Timestamp("2026-10-31"), "value"] == 2808800
    assert frames["meal_produced"].set_index("month_end").loc[
        pd.Timestamp("2026-10-31"), "value"] == 5145519


def test_withheld_cell_is_null_and_flagged_never_zero():
    def withhold(text: str) -> str:
        return text.replace('"Soybeans crushed","tons",7090382', '"Soybeans crushed","tons","(D)"')

    frames = nfo.parse_cafo(_rezip(withhold), released_on=date(2026, 12, 1))
    row = frames["soybeans_crushed"].set_index("month_end").loc[pd.Timestamp("2025-10-31")]
    assert pd.isna(row["value"])
    assert bool(row["withheld"]) is True
    others = frames["soybeans_crushed"][frames["soybeans_crushed"]["month_end"] != "2025-10-31"]
    assert not others["withheld"].any()


def test_release_date_disagreeing_with_the_calendar_is_a_shape_error():
    with pytest.raises(ScraperShapeError, match="December 1, 2026"):
        nfo.parse_cafo(ZIP_1226, released_on=date(2026, 11, 2))


@pytest.mark.parametrize("old, new", [
    ('"Soybeans crushed","tons"', '"Soybeans crushed","1,000 tons"'),
    ('"Crude oil on hand end of month"', '"Crude oil stocks"'),
    ("Soybean Crushing, Production, Consumption and Stocks", "Soybean Crushing and Stocks"),
])
def test_a_changed_layout_is_a_shape_error(old, new):
    with pytest.raises(ScraperShapeError):
        nfo.parse_cafo(_rezip(lambda t: t.replace(old, new)), released_on=date(2026, 12, 1))


def test_a_non_numeric_cell_other_than_withheld_is_a_shape_error():
    def blank(text: str) -> str:
        return text.replace('"Soybeans crushed","tons",7090382', '"Soybeans crushed","tons","NA"')

    with pytest.raises(ScraperShapeError, match="NA"):
        nfo.parse_cafo(_rezip(blank), released_on=date(2026, 12, 1))


# ---------------------------------------------------------------- the fetch


class _Resp:
    def __init__(self, status: int, content: bytes = b""):
        self.status_code = status
        self.content = content
        self.text = content.decode("latin-1")


def test_fetch_reads_the_calendar_then_the_due_zip(monkeypatch):
    seen: list[str] = []

    def fake_get(url, **_kw):
        seen.append(url)
        if url == config.NASS_FATS_OILS_CALENDAR_URL:
            return _Resp(200, ICS_2026.encode())
        if url.endswith("cafo1226.zip"):
            return _Resp(200, ZIP_1226)
        return _Resp(404)

    monkeypatch.setattr(nfo.requests, "get", fake_get)
    frames = nfo.fetch_nass_fats_oils(now=datetime(2026, 12, 2, 12, tzinfo=UTC))
    assert seen == [config.NASS_FATS_OILS_CALENDAR_URL, "https://release.nass.usda.gov/reports/cafo1226.zip"]
    assert frames["soybeans_crushed"]["month_end"].max() == pd.Timestamp("2026-10-31")


def test_a_scheduled_release_whose_zip_is_missing_fails_loudly(monkeypatch):
    def fake_get(url, **_kw):
        return _Resp(200, ICS_2026.encode()) if url == config.NASS_FATS_OILS_CALENDAR_URL else _Resp(404)

    monkeypatch.setattr(nfo.requests, "get", fake_get)
    with pytest.raises(RuntimeError, match="HTTP 404"):
        nfo.fetch_nass_fats_oils(now=datetime(2026, 12, 2, 12, tzinfo=UTC))


# ---------------------------------------------------------------- the release-calendar row


def test_the_release_calendar_row_is_transcribed_from_nass_own_ics():
    """analysis/futures/release_schedule.py carries NASS's dates, not a cadence guess."""
    from analysis.futures.release_schedule import PUBLISHED_DATES

    assert PUBLISHED_DATES["nass_crush"] == tuple(r.date() for r in nfo.parse_release_calendar(ICS_2026))


def _fetch_with_calendar(monkeypatch, ics: str):
    def fake_get(url, **_kw):
        if url == config.NASS_FATS_OILS_CALENDAR_URL:
            return _Resp(200, ics.encode())
        return _Resp(200, ZIP_1226) if url.endswith("cafo1226.zip") else _Resp(404)

    monkeypatch.setattr(nfo.requests, "get", fake_get)
    return nfo.fetch_nass_fats_oils(now=datetime(2026, 12, 2, 12, tzinfo=UTC))


def test_a_calendar_matching_the_transcription_raises_no_renewal_warning(monkeypatch, caplog):
    with caplog.at_level("WARNING", logger=nfo.logger.name):
        _fetch_with_calendar(monkeypatch, ICS_2026)
    assert "release_schedule.py" not in caplog.text


def test_a_newly_published_nass_date_asks_for_the_calendar_row_to_be_renewed(monkeypatch, caplog):
    """NASS adds 2027: the data still loads, and the stale calendar row is named, not silent."""
    extra = (
        "BEGIN:VEVENT\nUID:x@nass.usda.gov\nDTSTART:20270104T200000Z\n"
        "SUMMARY:Fats & Oils\nEND:VEVENT\nEND:VCALENDAR"
    )
    ics = ICS_2026.replace("END:VCALENDAR", extra)
    with caplog.at_level("WARNING", logger=nfo.logger.name):
        frames = _fetch_with_calendar(monkeypatch, ics)
    assert frames["soybeans_crushed"]["month_end"].max() == pd.Timestamp("2026-10-31")
    assert "2027-01-04" in caplog.text and "release_schedule.py" in caplog.text
