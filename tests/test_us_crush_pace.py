"""US crush pace (#708): NASS Fats & Oils (Layer 39) beside NOPA (hand-entered).

The two are different measures and never mix: NASS counts every US crusher
and is fetched; NOPA counts its members, is not public, and is typed in by the
desk under data/reference/nopa/. These tests pin:

* NASS rows read back in their stored units, with bushels and oil yield
  derived through pipeline/units.py and labelled derived;
* a withheld "(D)" cell shows as withheld, and a derived number that would
  need it is withheld too, never computed around it;
* nothing released after ``as_of`` shows on a page built for ``as_of``;
* the NOPA file hard-fails on anything ambiguous, and a scheduled NOPA release
  with no row is reported missing — never filled from an older row.
"""

from __future__ import annotations

import sqlite3
from datetime import date
from pathlib import Path

import pytest

from analysis import us_crush_pace as pace
from pipeline import schema

HEADER = "report_month,release_date,crush_bu,oil_stocks_lb,source_url\n"
OCT_ROW = "2026-10,2026-11-16,234191000,1171000000,https://example.org/nopa-oct\n"


@pytest.fixture
def conn():
    connection = sqlite3.connect(":memory:")
    for ddl in schema.ALL_SCHEMAS:
        connection.execute(ddl)
    rows = [
        # The 1 Dec 2026 release, as printed (October 2026 with comparisons).
        ("2026-10-31", "soybeans_crushed", 7134098, 0, "short_tons", "2026-12-01"),
        ("2026-10-31", "crude_oil_produced", 2808800, 0, "thousand_lb", "2026-12-01"),
        ("2026-10-31", "meal_produced", 5145519, 0, "short_tons", "2026-12-01"),
        ("2026-10-31", "crude_oil_stocks", 1378816, 0, "thousand_lb", "2026-12-01"),
        ("2026-09-30", "soybeans_crushed", 5964861, 0, "short_tons", "2026-12-01"),
        ("2026-09-30", "crude_oil_produced", None, 1, "thousand_lb", "2026-12-01"),
        ("2026-09-30", "meal_produced", 4360140, 0, "short_tons", "2026-12-01"),
        ("2026-09-30", "crude_oil_stocks", 1068795, 0, "thousand_lb", "2026-12-01"),
        # An older month from an older release.
        ("2026-08-31", "soybeans_crushed", 6000000, 0, "short_tons", "2026-10-01"),
    ]
    connection.executemany(
        "INSERT INTO nass_fats_oils (month_end, item, value, withheld, unit, release_date) "
        "VALUES (?,?,?,?,?,?)", rows,
    )
    yield connection
    connection.close()


def _nopa(tmp_path: Path, body: str) -> Path:
    path = tmp_path / "releases.csv"
    path.write_text(body, encoding="utf-8")
    return path


# ---------------------------------------------------------------- NASS


def test_nass_months_are_newest_first_in_stored_units_with_derived_labelled(conn):
    months = pace.nass_months(conn, as_of=date(2026, 12, 2))
    assert [m["month"] for m in months] == ["2026-10", "2026-09", "2026-08"]
    october = months[0]
    assert october["month_label"] == "October 2026"
    assert october["release_date"] == "2026-12-01"
    assert october["cells"]["soybeans_crushed"] == {
        "value": 7134098.0, "unit_label": "short tons", "state": "published",
    }
    assert october["cells"]["crude_oil_stocks"]["unit_label"] == "1,000 lb"
    # 7,134,098 short tons × 2,000 lb / 60 lb = 237,803,266.7 bu (NASS's own
    # text reads "238 million bushels").
    assert october["derived"]["crush_bushels"] == pytest.approx(237_803_266.67, abs=0.01)
    # 2,808,800,000 lb ÷ 237,803,266.7 bu = 11.81 lb/bu.
    assert october["derived"]["oil_yield_lb_per_bu"] == pytest.approx(11.8115, abs=1e-4)
    assert october["derived"]["withheld_reason"] is None


def test_withheld_cell_is_shown_withheld_and_its_derived_yield_withheld_too(conn):
    september = pace.nass_months(conn, as_of=date(2026, 12, 2))[1]
    assert september["cells"]["crude_oil_produced"] == {
        "value": None, "unit_label": "1,000 lb", "state": "withheld",
    }
    assert september["derived"]["crush_bushels"] == pytest.approx(198_828_700.0)
    assert september["derived"]["oil_yield_lb_per_bu"] is None
    assert "withheld" in september["derived"]["withheld_reason"]


def test_an_item_never_stored_is_absent_not_zero(conn):
    august = pace.nass_months(conn, as_of=date(2026, 12, 2))[2]
    assert august["cells"]["crude_oil_stocks"] == {
        "value": None, "unit_label": "1,000 lb", "state": "absent",
    }
    assert august["derived"]["oil_yield_lb_per_bu"] is None


def test_a_zero_crush_withholds_the_yield_with_its_reason(conn):
    conn.execute(
        "UPDATE nass_fats_oils SET value = 0 WHERE month_end = '2026-10-31' AND item = 'soybeans_crushed'"
    )
    october = pace.nass_months(conn, as_of=date(2026, 12, 2))[0]
    assert october["cells"]["soybeans_crushed"]["value"] == 0.0
    assert october["derived"]["crush_bushels"] == 0.0
    assert october["derived"]["oil_yield_lb_per_bu"] is None
    assert "zero" in october["derived"]["withheld_reason"]


def test_a_release_after_as_of_is_not_shown(conn):
    months = pace.nass_months(conn, as_of=date(2026, 11, 30))
    assert [m["month"] for m in months] == ["2026-08"]


def test_only_the_newest_release_title_month_is_labelled_released(conn):
    """Each NASS release repeats the prior month and the year-ago month, and the
    store keeps only the newest release that carried a month. So only the newest
    month of the newest release is known to be a first release; every other row
    is "as of" the release it was last read from — its first-release date is not
    stored, and none is invented."""
    months = pace.nass_months(conn, as_of=date(2026, 12, 2))
    assert [(m["month"], m["release_date"], m["release_is_first"]) for m in months] == [
        ("2026-10", "2026-12-01", True),    # the 1 Dec release's own month
        ("2026-09", "2026-12-01", False),   # repeated (possibly revised) by 1 Dec
        ("2026-08", "2026-10-01", False),   # cannot be proven either way
    ]


def test_a_page_dated_before_the_newest_release_proves_no_first_release(conn):
    # On 30 Nov the 1 Dec rows are hidden; August is the newest shown, but the
    # store's newest month and release are October / 1 Dec, so nothing is provable.
    (august,) = pace.nass_months(conn, as_of=date(2026, 11, 30))
    assert august["release_is_first"] is False


def test_no_rows_is_an_empty_tuple(conn):
    conn.execute("DELETE FROM nass_fats_oils")
    assert pace.nass_months(conn, as_of=date(2026, 12, 2)) == ()


# ---------------------------------------------------------------- NOPA file


def test_the_tracked_nopa_file_loads():
    releases = pace.load_nopa_releases()
    assert all(r.release_date > r.report_month for r in releases)


def test_nopa_rows_load_in_their_physical_units(tmp_path):
    (oct_release,) = pace.load_nopa_releases(_nopa(tmp_path, HEADER + OCT_ROW))
    assert oct_release.report_month == date(2026, 10, 1)
    assert oct_release.release_date == date(2026, 11, 16)
    assert oct_release.crush_bu == 234_191_000
    assert oct_release.oil_stocks_lb == 1_171_000_000


def test_header_only_file_is_no_releases(tmp_path):
    assert pace.load_nopa_releases(_nopa(tmp_path, HEADER)) == ()


@pytest.mark.parametrize("body, match", [
    ("report_month,release_date,crush_bu\n", "header"),
    (HEADER + "2026-10,2026-11-16,,1171000000,https://example.org/x\n", "crush_bu"),
    (HEADER + "2026-10,2026-11-16,234.19,1171000000,https://example.org/x\n", "crush_bu"),
    (HEADER + "2026-10,2026-11-16,0,1171000000,https://example.org/x\n", "crush_bu"),
    (HEADER + "Oct 2026,2026-11-16,234191000,1171000000,https://example.org/x\n", "report_month"),
    (HEADER + "2026-10,16/11/2026,234191000,1171000000,https://example.org/x\n", "release_date"),
    (HEADER + "2026-10,2026-11-16,234191000,1171000000,\n", "source_url"),
    (HEADER + OCT_ROW + OCT_ROW, "twice"),
    # Off NOPA's own 2026 calendar: the October report came out on the 16th.
    (HEADER + "2026-10,2026-11-15,234191000,1171000000,https://example.org/x\n", "schedule"),
    (HEADER + "2026-10,2026-10-15,234191000,1171000000,https://example.org/x\n", "schedule"),
])
def test_an_ambiguous_nopa_row_hard_fails(tmp_path, body, match):
    with pytest.raises(ValueError, match=match):
        pace.load_nopa_releases(_nopa(tmp_path, body))


def test_nopa_view_shows_entered_rows_and_names_the_missing_release(tmp_path):
    releases = pace.load_nopa_releases(_nopa(tmp_path, HEADER + OCT_ROW))
    # 15 Dec 2026 is NOPA's next scheduled release; on the 16th it is out and not entered.
    view = pace.nopa_view(releases, as_of=date(2026, 12, 16))
    assert [r["report_month"] for r in view["rows"]] == ["2026-10"]
    assert view["rows"][0]["release_date"] == "2026-11-16"
    # The last three scheduled releases by as_of: 15 Oct (Sep), 16 Nov (Oct), 15 Dec (Nov).
    assert view["missing_releases"] == ["2026-12-15", "2026-10-15"]
    assert "2026-10-15" in view["missing_reason"] and "not entered" in view["missing_reason"]


def test_nopa_view_names_every_unentered_release_in_its_window(tmp_path):
    releases = pace.load_nopa_releases(_nopa(tmp_path, HEADER + OCT_ROW))
    view = pace.nopa_view(releases, as_of=date(2026, 12, 2))
    # 15 Oct and 15 Sep (the Sep and Aug reports) are inside the window and not entered.
    assert view["missing_releases"] == ["2026-10-15", "2026-09-15"]
    full = pace.load_nopa_releases(_nopa(
        tmp_path, HEADER + "2026-09,2026-10-15,196300000,1053000000,https://example.org/sep\n" + OCT_ROW
        + "2026-08,2026-09-15,190000000,1100000000,https://example.org/aug\n"))
    complete = pace.nopa_view(full, as_of=date(2026, 12, 2))
    assert complete["missing_releases"] == []
    assert complete["missing_reason"] is None
    # A row released after as_of is not shown on a page built for as_of.
    early = pace.nopa_view(releases, as_of=date(2026, 11, 15))
    assert early["rows"] == []


# ---------------------------------------------------------------- end to end


def test_the_real_release_stores_and_reads_back_including_a_withheld_cell(patched_db):
    """Fixture zip → parser → cleaner → store → reader, with one cell withheld."""
    import io
    import zipfile

    from fetchers import nass_fats_oils as nfo
    from pipeline.clean import clean_nass_fats_oils
    from pipeline.store import save_nass_fats_oils

    src = zipfile.ZipFile(Path(__file__).parent / "fixtures" / "nass_cafo1226.zip")
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w") as dst:
        for name in src.namelist():
            raw = src.read(name)
            if name == "cafo_all_tables.csv":
                raw = raw.replace(b'"Crude oil produced","1,000 pounds",2740993,2309806,2808800',
                                  b'"Crude oil produced","1,000 pounds",2740993,"(D)",2808800')
            dst.writestr(name, raw)

    for item, frame in nfo.parse_cafo(buf.getvalue(), released_on=date(2026, 12, 1)).items():
        save_nass_fats_oils(item, clean_nass_fats_oils(frame))

    connection = sqlite3.connect(str(patched_db))
    try:
        stored = connection.execute(
            "SELECT value, withheld FROM nass_fats_oils "
            "WHERE month_end = '2026-09-30' AND item = 'crude_oil_produced'"
        ).fetchone()
        assert stored == (None, 1)
        months = pace.nass_months(connection, as_of=date(2026, 12, 2))
    finally:
        connection.close()
    assert [m["month"] for m in months] == ["2026-10", "2026-09", "2025-10"]
    assert months[0]["cells"]["soybeans_crushed"]["value"] == 7134098
    assert months[1]["cells"]["crude_oil_produced"]["state"] == "withheld"
    assert months[1]["derived"]["oil_yield_lb_per_bu"] is None


def test_a_database_from_before_layer_39_reads_as_nothing_stored():
    bare = sqlite3.connect(":memory:")
    try:
        assert pace.nass_months(bare, as_of=date(2026, 12, 2)) == ()
    finally:
        bare.close()
