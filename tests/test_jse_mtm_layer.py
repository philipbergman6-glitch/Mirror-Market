"""Layer 18b wiring (#706): the JSE MTM file stored, exported, served and
read by the South Africa page in place of Grain SA's last-traded print."""

from __future__ import annotations

import sqlite3
from pathlib import Path

import pandas as pd

import config
import main
from app import markets as markets_mod
from fetchers import jse_mtm
from pipeline import history, query, store
from pipeline.results import FetchResult

FIXTURE = Path(__file__).parent / "fixtures" / "jse_mtm" / "dayagr_2026-12-01.xls"
SOY = "Soybean (SAFEX)"
SUN = "Sunflower (SAFEX)"


def _save_fixture() -> None:
    parsed = jse_mtm.parse_mtm_workbook(FIXTURE.read_bytes())
    for name, frame in parsed.rows.groupby("commodity"):
        store.save_jse_mtm(str(name), frame)


def test_every_month_is_stored_with_volume_and_open_interest(patched_db):
    _save_fixture()
    curve = query.read_jse_mtm_curve()
    assert len(curve) == 13
    mar = curve[(curve["commodity"] == SOY) & (curve["contract"] == "MAR27")].iloc[0]
    assert (mar["mtm"], mar["volume"], mar["open_interest"]) == (9269.0, 1986.0, 5490.0)
    assert set(curve["quote_kind"]) == {"board_mtm"}


def test_the_headline_table_holds_one_row_per_commodity_per_session(patched_db):
    _save_fixture()
    _save_fixture()  # a re-read of the same session dedupes
    head = query.read_jse_mtm()
    assert len(head) == 2
    soy = head[head["commodity"] == SOY].iloc[0]
    assert (str(soy["Date"].date()), soy["contract"], soy["Close"], soy["Volume"], soy["open_interest"]) == (
        "2026-12-01", "MAR27", 9269.0, 1986.0, 5490.0,
    )
    assert head[head["commodity"] == SUN].iloc[0]["Close"] == 9425.0  # Mar-27, OI 1917


def test_both_tables_round_trip_through_the_history_export():
    assert history.HISTORY_TABLES["jse_mtm_curve"] == ("Date", "commodity", "contract")
    assert history.HISTORY_TABLES["jse_mtm_prices"] == ("Date", "commodity")


def test_the_layer_is_on_the_roster_with_a_recency_budget():
    roster = {row[0]: row for row in config.PRODUCTION_LAYERS}
    assert roster["jse_mtm"][1] == "18b"
    assert config.LAYER_MAX_DATA_AGE_DAYS["jse_mtm"] == 7
    assert config.HEALTH_TABLE_WRITER_LAYERS["jse_mtm_prices"] == ("jse_mtm",)


def test_the_pipeline_fetches_and_saves_it(monkeypatch):
    called: list[int] = []
    monkeypatch.setattr(main, "fetch_jse_mtm", lambda: called.append(1) or FetchResult.empty())
    seen: dict[str, dict] = {}

    def run(key, label, desc, *, fetch, **kwargs):
        seen[key] = {"label": label, **kwargs}
        if key == "jse_mtm":
            fetch()
        return True

    monkeypatch.setattr(main, "_run_scraper_layer", run)
    monkeypatch.setattr(main, "read_matif_instruments", lambda: {})
    main._run_custom_layers({})
    assert called == [1]
    assert seen["jse_mtm"]["label"] == "Layer 18b"
    # A JSE holiday is a quiet day, not an outage (LAYERS.md run states).
    assert seen["jse_mtm"]["empty_fails"] is False
    assert "safex" in seen, "Grain SA keeps ingesting as the fallback"


def test_the_mcp_serves_both_tables():
    from mirror_mcp import db

    assert {"jse_mtm_prices", "jse_mtm_curve"} <= set(db.servable_tables())


def test_the_south_africa_price_block_reads_the_jse_mtm():
    market = markets_mod.load_markets()["south_africa"]
    assert market.price is not None
    assert market.price.table == "jse_mtm_prices"
    assert market.price.layer == "jse_mtm"
    assert market.price.quote_kind == "board_mtm"
    assert market.price.kind_label == "board · JSE MTM"
    assert "last traded" not in (market.venue or "").lower()


def test_store_refuses_a_frame_without_the_parsed_columns(patched_db):
    frame = pd.DataFrame([{"Date": "2026-12-01", "contract": "MAR27", "mtm": 1.0}])
    try:
        store.save_jse_mtm(SOY, frame)
    except ValueError as exc:
        assert "lacks" in str(exc)
    else:  # pragma: no cover - the assertion is the point
        raise AssertionError("a partial frame was stored")
    with sqlite3.connect(str(patched_db)) as conn:
        assert conn.execute("SELECT COUNT(*) FROM jse_mtm_curve").fetchone()[0] == 0
