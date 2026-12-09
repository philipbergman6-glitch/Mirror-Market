"""#756: a freshness stamp never claims rows the database does not hold.

`data_freshness` is a history table (it rides the committed CSV), but most of
the layers it describes keep their rows in the R2 seed. A deploy run commits
its CSVs *before* the candidate smoke and promotes its seed only after it, so a
run that fails smoke leaves the next run reading a newer freshness row against
an older seed's rows. These tests replay that skew on the real store, history
and snapshot code and read the result through the public read paths.
"""

from __future__ import annotations

import sqlite3
from datetime import date, datetime, timezone
from pathlib import Path
from types import SimpleNamespace

import pandas as pd
import pytest

from pipeline import history
from pipeline import store as pipeline_store
from pipeline.db_snapshot import pull, push
from tests.test_db_snapshot import MemoryStore

BUILT_AT = datetime(2026, 12, 4, 23, 0, tzinfo=timezone.utc)
SESSION_A = date(2026, 12, 1)  # the seed's newest COT report
SESSION_B = date(2026, 12, 8)  # the failed-smoke run's newest COT report


def _clock(observed_on: date) -> SimpleNamespace:
    return SimpleNamespace(
        observed_on=observed_on, fetch_started_at=None, fetch_completed_at=None, stored_at=None
    )


def _cot_frame(through: date) -> pd.DataFrame:
    dates = pd.date_range(end=pd.Timestamp(through), periods=3, freq="7D")
    return pd.DataFrame({
        "Date": dates,
        "commercial_long": 1.0, "commercial_short": 2.0, "commercial_net": -1.0,
        "noncommercial_long": 3.0, "noncommercial_short": 1.0, "noncommercial_net": 2.0,
        "total_open_interest": 10.0,
    })


def _run_cot(observed_through: date) -> None:
    """One pipeline run's COT leg: import history, store rows, grade them."""
    history.import_history()
    pipeline_store.save_cot_data("Soybeans", _cot_frame(observed_through))
    pipeline_store.save_freshness(
        "cot", rows_fetched=3, status="success", clock=_clock(observed_through)
    )


@pytest.fixture
def skewed(patched_db: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    """The issue's scenario, replayed: seed A, CSVs from failed-smoke run B.

    1. Run A stores COT through SESSION_A, exports history, passes smoke: it is
       the seed.
    2. Run B stores COT through SESSION_B and exports history (CSV committed),
       then fails smoke, so the seed stays A.
    3. Run C restores seed A and imports B's CSVs, and does not fetch COT.
    """
    monkeypatch.setattr("pipeline.history.HISTORY_DIR", str(tmp_path / "history"))
    monkeypatch.setattr("pipeline.history.get_connection", lambda: sqlite3.connect(str(patched_db)))

    _run_cot(SESSION_A)
    history.export_history()
    seed = MemoryStore()
    push(patched_db, seed, run_id="A", built_at=BUILT_AT)

    _run_cot(SESSION_B)
    history.export_history()

    patched_db.unlink()
    pull(patched_db, seed)
    history.import_history()
    return patched_db


def test_scan_page_stamp_is_clipped_to_the_rows_the_database_holds(skewed: Path) -> None:
    """Before #756 the scan page read cot as observed SESSION_B over rows ending SESSION_A."""
    from pipeline.query import read_freshness

    row = read_freshness().set_index("layer_name").loc["cot"]

    assert row["observed_at"] == pd.Timestamp(SESSION_A)


def test_a_failed_rerun_does_not_carry_a_success_the_database_lacks(patched_db: Path) -> None:
    """A row ahead of its rows, then a failed re-run: the success is not carried.

    The issue's scenario no longer produces this row on a seed restore, which
    keeps a seed-only layer's own freshness row (#756 (a),
    tests/test_freshness_authority.py). A row can still be ahead of its rows
    where the seed had none for the layer and the CSV supplied it, or where a
    database predates (a). Before #756 ``save_freshness`` copied that row's
    ``last_success`` into the failed row, so ``recovered_in_session`` read the
    session as recovered and the INGEST_OUTAGE blocker and the market-page
    outage verdict went silent over rows that end a week earlier.
    """
    from pipeline import reliability

    pipeline_store.save_cot_data("Soybeans", _cot_frame(SESSION_A))
    pipeline_store.save_freshness("cot", rows_fetched=3, status="success", clock=_clock(SESSION_B))

    pipeline_store.save_freshness("cot", rows_fetched=0, status="failed", clock=_clock(None))

    conn = sqlite3.connect(str(patched_db))
    try:
        last_success, last_attempt = conn.execute(
            "SELECT last_success, last_attempt FROM data_freshness WHERE layer_name = 'cot'"
        ).fetchone()
    finally:
        conn.close()
    assert last_success == SESSION_A.isoformat()
    assert reliability.recovered_in_session(last_success, last_attempt) is False


def test_outage_blocker_reads_the_capped_success(tmp_db: sqlite3.Connection) -> None:
    """A restored failed row whose own observation is past the rows held.

    Run B1 stored Gulf bids for 11-19 and succeeded; B2 re-ran the same
    session, received the 11-19 report, failed and stored nothing, then
    failed smoke. Run C holds the seed's bids through 11-18 under B2's row, so
    the success that "recovered" the session is not in this database and the
    outage blocker must stand.
    """
    from analysis.opportunities.domain import BlockerCode
    from analysis.opportunities.rules import assess_blockers
    from tests.opportunity_fixtures import make_detection

    tmp_db.execute(
        "INSERT INTO gulf_bids (report_date, commodity, location, delivery) "
        "VALUES ('2026-11-18', 'Soybeans', 'Gulf', 'Dec')"
    )
    tmp_db.execute(
        "INSERT INTO data_freshness (layer_name, last_success, last_attempt, status, observed_at) "
        "VALUES ('gulf_bids', '2026-11-19 11:04:00', '2026-11-19 12:50:00', 'failed', '2026-11-19')"
    )
    tmp_db.commit()

    found = assess_blockers(make_detection(), conn=tmp_db, today=date(2026, 11, 20), has_counterparty=True)

    outage = next(b for b in found if b.code is BlockerCode.INGEST_OUTAGE)
    assert "last good run 2026-11-18" in outage.message


# ── the registry ─────────────────────────────────────────────────────


def test_every_production_layer_names_its_own_rows() -> None:
    """A layer missing from the map would silently pass its stamps uncapped."""
    from config import PRODUCTION_LAYER_KEYS
    from pipeline.layer_rows import LAYER_ROWS

    assert sorted(set(PRODUCTION_LAYER_KEYS) - set(LAYER_ROWS)) == []
    assert sorted(set(LAYER_ROWS) - set(PRODUCTION_LAYER_KEYS)) == []


def test_every_mapped_table_and_column_exists_in_the_schema(tmp_db: sqlite3.Connection) -> None:
    from pipeline.layer_rows import LAYER_ROWS, Held, Unknown, rows_held

    for layer in LAYER_ROWS:
        assert isinstance(rows_held(tmp_db, layer), (Held, Unknown))  # raises on a wrong name


def test_a_table_the_database_lacks_is_a_hard_failure(monkeypatch: pytest.MonkeyPatch) -> None:
    from pipeline import layer_rows

    monkeypatch.setitem(layer_rows.LAYER_ROWS, "cot", (layer_rows.OwnRows("cot", "Date"),))
    conn = sqlite3.connect(":memory:")
    with pytest.raises(layer_rows.LayerRowsError, match="cot"):
        layer_rows.rows_held(conn, "cot")


def test_a_layer_off_the_map_is_unknown_and_passes_unchanged(tmp_db: sqlite3.Connection) -> None:
    from pipeline.layer_rows import Unknown, cap, rows_held

    held = rows_held(tmp_db, "retired_layer")
    capped = cap("2026-12-08", "2026-12-08 08:00:00", held)

    assert isinstance(held, Unknown)
    assert (capped.observed_at, capped.last_success) == ("2026-12-08", "2026-12-08 08:00:00")
    assert capped.note and capped.note.startswith("unknown: retired_layer has no entry")


def test_a_layer_holding_no_rows_has_its_stamps_withheld(tmp_db: sqlite3.Connection) -> None:
    """A row restored for a layer the seed never stored: nothing to describe."""
    from pipeline.layer_rows import cap, rows_held

    capped = cap("2026-12-08", "2026-12-08 08:00:00", rows_held(tmp_db, "cot"))

    assert (capped.observed_at, capped.last_success) == (None, None)
    assert capped.note and capped.note.startswith("withheld")


def test_stamps_within_the_rows_held_are_untouched() -> None:
    from pipeline.layer_rows import Held, cap

    capped = cap("2026-12-01", "2026-12-02 08:00:00", Held("2026-12-01"))

    assert capped == type(capped)("2026-12-01", "2026-12-02 08:00:00", None)


def test_a_row_that_never_succeeded_is_not_given_a_success() -> None:
    from pipeline.layer_rows import Held, cap

    capped = cap("2026-12-08", None, Held("2026-12-01"))

    assert (capped.observed_at, capped.last_success) == ("2026-12-01", None)


# ── #775: whole-row and edition-date readers ─────────────────────────


def _skewed_cot(conn: sqlite3.Connection) -> None:
    """Run B's cot row (observed and succeeded 12-08) over seed A's rows (through 12-01)."""
    conn.execute(
        "INSERT INTO cot (Date, commodity, commercial_net) VALUES ('2026-12-01', 'Soybeans', 1.0)"
    )
    conn.execute(
        "INSERT INTO data_freshness (layer_name, last_success, last_attempt, rows_fetched, "
        "status, observed_at) VALUES ('cot', '2026-12-08 21:00:00', '2026-12-08 21:00:00', 3, "
        "'success', '2026-12-08')"
    )
    conn.commit()


def test_a_whole_freshness_row_is_capped_and_says_so(tmp_db: sqlite3.Connection) -> None:
    """export_world ships every column of the row: the two dating stamps are capped, the rest kept."""
    from pipeline.layer_rows import cap_row

    _skewed_cot(tmp_db)
    tmp_db.row_factory = sqlite3.Row
    row = dict(tmp_db.execute("SELECT * FROM data_freshness").fetchone())

    capped = cap_row(tmp_db, row)

    assert (capped["observed_at"], capped["last_success"]) == ("2026-12-01", "2026-12-01")
    assert (capped["rows_fetched"], capped["status"]) == (3, "success")
    assert capped["last_attempt"] == "2026-12-08 21:00:00"
    assert capped["freshness_cap"] == "clipped: observed 2026-12-08 but the rows held end 2026-12-01"
    assert row["observed_at"] == "2026-12-08"  # the caller's row is not mutated


def test_the_edition_day_is_the_newest_capped_success(tmp_db: sqlite3.Connection) -> None:
    """Before #775 the world edition date was MAX(last_success) raw: run B's 12-08."""
    from pipeline.layer_rows import edition_day

    _skewed_cot(tmp_db)
    tmp_db.execute("INSERT INTO prices (Date, commodity, Close) VALUES ('2026-12-04', 'Soybeans', 1.0)")
    tmp_db.execute(
        "INSERT INTO data_freshness (layer_name, last_success, status, observed_at) "
        "VALUES ('prices', '2026-12-05 03:00:00', 'success', '2026-12-04')"
    )
    tmp_db.commit()

    assert edition_day(tmp_db) == date(2026, 12, 5)


def test_a_stamp_no_rows_can_bound_never_dates_the_edition(tmp_db: sqlite3.Connection) -> None:
    """An uncappable row (no LAYER_ROWS entry, or no observed_at) is run B's stamp unchecked (#775).

    Before: a 12-08 stamp on a layer with no registry entry moved the edition to 12-08.
    """
    from pipeline.layer_rows import edition_day

    _skewed_cot(tmp_db)
    tmp_db.execute(
        "INSERT INTO data_freshness (layer_name, last_success, status, observed_at) "
        "VALUES ('no_such_layer', '2026-12-08 21:00:00', 'success', '2026-12-08')"
    )
    tmp_db.execute("INSERT INTO prices (Date, commodity, Close) VALUES ('2026-12-04', 'Soybeans', 1.0)")
    tmp_db.execute(
        "INSERT INTO data_freshness (layer_name, last_success, status) "
        "VALUES ('prices', '2026-12-08 21:00:00', 'success')"
    )
    tmp_db.commit()

    assert edition_day(tmp_db) == date(2026, 12, 1)


def test_no_success_anywhere_has_no_edition_day(tmp_db: sqlite3.Connection) -> None:
    from pipeline.layer_rows import edition_day

    tmp_db.execute(
        "INSERT INTO data_freshness (layer_name, last_attempt, status) "
        "VALUES ('cot', '2026-12-08 21:00:00', 'failed')"
    )
    tmp_db.commit()

    assert edition_day(tmp_db) is None


def test_every_public_row_is_capped_and_private_rows_are_left_out(
    tmp_db: sqlite3.Connection, monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The world edition's layer health (export_world, export_overnight) shipped run B's cot row."""
    import config
    from pipeline.public_view import public_freshness_rows

    _skewed_cot(tmp_db)
    tmp_db.execute(
        "INSERT INTO data_freshness (layer_name, last_success, status, observed_at, keys_returned) "
        "VALUES ('desk_book', '2026-12-08 21:00:00', 'success', '2026-12-08', '')"
    )
    tmp_db.commit()
    monkeypatch.setattr(config, "PRIVATE_LAYERS", ("desk_book",))

    rows = public_freshness_rows(tmp_db)

    assert [r["layer_name"] for r in rows] == ["cot"]
    assert (rows[0]["observed_at"], rows[0]["last_success"]) == ("2026-12-01", "2026-12-01")
    assert rows[0]["freshness_cap"].startswith("clipped:")


def test_cyclone_hazards_name_the_capped_last_success(tmp_db: sqlite3.Connection) -> None:
    """The ledger/origins storm chip said 'last success' off run B's stamp (#775).

    Run B checked NHC on 10-12 and stamped it; the seed's cyclone_source_status
    ends 10-07. A failed NHC grade names the last success this database holds.
    """
    from app import block_builders as bb
    from tests.cyclone_fixtures import seed_quiet
    from tests.test_hazards import _utc

    now = _utc("2026-10-07T20:00:00Z")
    seed_quiet(tmp_db, now)
    tmp_db.execute(
        "UPDATE data_freshness SET status = 'failed', last_success = '2026-10-12 19:05:00', "
        "observed_at = '2026-10-12' WHERE layer_name = 'cyclones_nhc'"
    )
    tmp_db.commit()

    graded, _ = bb._read_place_hazards(tmp_db, date(2026, 10, 13), _utc("2026-10-13T20:00:00Z"))

    gulf = next(h for h in graded.values() if h.short == "New Orleans")
    assert gulf.reason.endswith("last success 2026-10-07")
