"""#756 (a): a restored layer's freshness row comes from where its rows come from.

On a seed restore, ``data_freshness`` rows for layers whose tables are not
history tables are the **seed's** own copy — written by the run that stored
exactly the rows the seed carries. Rows for layers whose tables all ride the
CSVs come from the CSV. The layer → tables map is ``pipeline.layer_rows``, the
same seam the read-side cap (#756 (c)) uses.

The scenario is the issue's: seed A, CSVs from run B that failed smoke, run C
restores A and imports B's CSVs.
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
SESSION_A = date(2026, 12, 1)
SESSION_B = date(2026, 12, 8)


def _clock(observed_on: date | None) -> SimpleNamespace:
    return SimpleNamespace(
        observed_on=observed_on, fetch_started_at=None, fetch_completed_at=None, stored_at=None
    )


def _cot_frame(through: date) -> pd.DataFrame:
    return pd.DataFrame({
        "Date": pd.date_range(end=pd.Timestamp(through), periods=3, freq="7D"),
        "commercial_long": 1.0, "commercial_short": 2.0, "commercial_net": -1.0,
        "noncommercial_long": 3.0, "noncommercial_short": 1.0, "noncommercial_net": 2.0,
        "total_open_interest": 10.0,
    })


def _bids_frame(through: date) -> pd.DataFrame:
    return pd.DataFrame({
        "report_date": [through.isoformat()],
        "commodity": ["Soybeans"], "location": ["Gulf"], "delivery": ["Jan"],
        "basis_low": [50.0], "basis_high": [60.0], "futures_month": ["F"],
        "price_low": [11.0], "price_high": [11.1], "average": [11.05], "year_ago": [10.0],
    })


def _freshness(db: Path) -> dict[str, tuple]:
    conn = sqlite3.connect(str(db))
    try:
        return {
            row[0]: row[1:]
            for row in conn.execute(
                "SELECT layer_name, status, last_success, last_attempt, observed_at FROM data_freshness"
            )
        }
    finally:
        conn.close()


def _run(through: date) -> None:
    """One pipeline run: import history, store COT (seed-only) and Gulf bids (history)."""
    history.import_history()
    pipeline_store.save_cot_data("Soybeans", _cot_frame(through))
    pipeline_store.save_freshness("cot", rows_fetched=3, clock=_clock(through))
    pipeline_store.save_gulf_bids(_bids_frame(through))
    pipeline_store.save_freshness("gulf_bids", rows_fetched=1, clock=_clock(through))


@pytest.fixture
def restored(patched_db: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
    """Run C's database after the skew, with A's and B's own freshness rows."""
    monkeypatch.setattr("pipeline.history.HISTORY_DIR", str(tmp_path / "history"))
    monkeypatch.setattr("pipeline.history.get_connection", lambda: sqlite3.connect(str(patched_db)))

    _run(SESSION_A)
    history.export_history()
    seed = MemoryStore()
    push(patched_db, seed, run_id="A", built_at=BUILT_AT)
    run_a = _freshness(patched_db)

    _run(SESSION_B)
    history.export_history()  # committed, then smoke fails: the seed stays A
    run_b = _freshness(patched_db)

    patched_db.unlink()
    pull(patched_db, seed)
    history.import_history()
    return patched_db, run_a, run_b


def test_a_seed_only_layer_keeps_the_seeds_own_freshness_row(restored) -> None:
    """COT's rows came from seed A, so its row is A's — not B's, not B's clipped.

    Before (a) the row was B's from the CSV; the read-side cap clipped it to a
    day-granular lower bound, which withholds but no longer says when A ran.
    """
    db, run_a, run_b = restored

    assert run_a["cot"] != run_b["cot"]
    assert _freshness(db)["cot"] == run_a["cot"]


def test_a_history_layer_keeps_the_csvs_freshness_row(restored) -> None:
    """Gulf bids ride the CSV, so B's bids and B's freshness row arrive together."""
    db, _, run_b = restored

    assert _freshness(db)["gulf_bids"] == run_b["gulf_bids"]


def test_the_capped_read_of_the_restored_row_is_the_seeds_own(restored) -> None:
    from pipeline.query import read_freshness

    row = read_freshness().set_index("layer_name").loc["cot"]

    assert row["observed_at"] == pd.Timestamp(SESSION_A)
    assert row["freshness_cap"] is None  # nothing left to clip: the row matches its rows


def test_authority_follows_where_every_table_of_the_layer_comes_from() -> None:
    """All tables CSV-refilled → CSV row; any table from the seed → seed row."""
    from pipeline.history import HISTORY_TABLES
    from pipeline.layer_rows import seed_governed_layers

    seed = seed_governed_layers(HISTORY_TABLES)

    assert {"cot", "prices", "weather", "dce", "psd"} <= seed  # seed-only tables
    assert "crush_inspections" in seed  # usda rides the seed, inspections the CSV
    assert not {"gulf_bids", "forward_curve", "cyclones_nhc", "anec", "jse_mtm"} & seed
    assert "retired_layer" not in seed  # off the map: left to the CSV


def test_a_history_table_without_its_csv_yet_leaves_its_layer_to_the_seed() -> None:
    """A table not yet exported keeps its seed rows, so its layer keeps the seed's row."""
    from pipeline.history import HISTORY_TABLES
    from pipeline.layer_rows import seed_governed_layers

    assert "gulf_bids" in seed_governed_layers(set(HISTORY_TABLES) - {"gulf_bids"})
