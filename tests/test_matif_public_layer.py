"""Layer 37 is a public layer (owner decision 2026-12-01).

MATIF rapeseed (ECO) runs in CI like every other layer, with no desk
switch; its table round-trips through data/history/ like the others; the
MCP serves it; and the curve reader answers while config.MATIF_PUBLISH is
True and withholds if it is ever flipped back. PRIVATE_LAYERS stays as a
mechanism (tests/test_private_layer_policy.py exercises it with a synthetic
member) and no longer names this layer.
"""

from __future__ import annotations

import sqlite3
from datetime import date
from pathlib import Path

import pandas as pd
import pytest

import config
import main
from analysis import matif_curve
from analysis.futures.privacy import ClientDataLeak
from pipeline import history, query, reliability, schema, store
from pipeline.clean import clean_matif
from pipeline.layer_runs import LayerRun
from pipeline.results import FetchResult

ROOT = Path(__file__).resolve().parents[1]
TABLE = "matif_futures"


def test_the_layer_is_public():
    assert config.MATIF_PUBLISH is True
    assert "matif" not in config.PRIVATE_LAYERS
    desc = {row[0]: row[-1] for row in config.PRODUCTION_LAYERS}["matif"]
    assert "(private)" not in desc


def test_the_table_is_in_the_history_export_keyed_on_session_and_month():
    assert history.HISTORY_TABLES[TABLE] == ("Date", "contract_month")


def test_no_switch_gates_the_layer():
    """CI runs it: no catalog entry skips it and no run_if is registered for it."""
    assert not [spec.name for spec in config.API_KEY_CATALOG.values() if "matif" in spec.skips]
    assert "matif" not in main.SCRAPER_LAYER_RUN_IF
    assert not hasattr(config, "MATIF_FETCH_ENV")


def test_the_pipeline_fetches_it_with_no_environment_set(monkeypatch):
    """main.py's own Layer 37 call fetches, whatever the environment says."""
    monkeypatch.delenv("MATIF_PRIVATE_FETCH", raising=False)
    called: list[int] = []
    monkeypatch.setattr(main, "fetch_matif_trades", lambda **_: called.append(1) or FetchResult.empty())
    seen: dict[str, dict] = {}

    def run(key, label, desc, *, fetch, **kwargs):
        seen[key] = kwargs
        if key == "matif":
            fetch()
        return True

    monkeypatch.setattr(main, "_run_scraper_layer", run)
    monkeypatch.setattr(main, "read_matif_instruments", lambda: {})
    main._run_custom_layers({})
    assert called == [1]
    assert seen["matif"].get("run_if") is None, "Layer 37 must not be gated"


def test_the_mcp_serves_it_and_starts_on_a_database_holding_rows(tmp_db):
    from mirror_mcp import db

    assert TABLE in db.servable_tables()
    tmp_db.execute(
        f"INSERT INTO {TABLE}(Date, contract_month, isin, firds_name, last) VALUES ('2026-11-04','2027-02','X','Y',470)"
    )
    tmp_db.commit()
    db.assert_public_roster(tmp_db)  # no PrivacyRefusal


def test_a_ci_history_export_carries_its_rows_and_its_dated_freshness_row(patched_db, tmp_path, monkeypatch):
    monkeypatch.setenv("GITHUB_ACTIONS", "true")
    monkeypatch.setattr("pipeline.history.HISTORY_DIR", str(tmp_path / "history"))
    monkeypatch.setattr("pipeline.history.get_connection", lambda: sqlite3.connect(str(patched_db)))
    with sqlite3.connect(str(patched_db)) as conn:
        conn.execute(
            "INSERT INTO data_freshness(layer_name,last_success,last_attempt,rows_fetched,status,observed_at) "
            "VALUES ('matif','2026-11-25 20:05:00','2026-11-25 20:05:00',3,'success','2026-11-25')"
        )
    store.save_matif_futures("ECO", clean_matif(_rows()))
    assert history.export_history() > 0  # no PrivateLayerLeak
    exported = pd.read_csv(tmp_path / "history" / f"{TABLE}.csv")
    assert set(exported["contract_month"]) == {"2027-02", "2027-05", "2027-08"}
    assert "matif" in (tmp_path / "history" / "data_freshness.csv").read_text()


def test_the_curve_print_still_refuses_docs(tmp_path):
    target = matif_curve.curve_print_target(tmp_path / "workspace")
    assert target.name == "matif_curve.md" and "docs" not in target.parts
    with pytest.raises(ClientDataLeak):
        matif_curve.curve_print_target(ROOT / "docs")


# ── store, query, clean, curve: the layer works end to end ───────────────


def _rows() -> pd.DataFrame:
    return pd.DataFrame([
        {"Date": "2026-11-04", "contract_month": "2027-02", "isin": "FREN27722858",
         "firds_name": "Rapeseed / Colza FUTR PHYS JAN 2027", "expiry_date": "2027-01-29",
         "open": 470.0, "high": 474.5, "low": 470.0, "last": 473.0, "vwap": 472.9, "lots": 22.0,
         "trade_count": 4, "last_trade_at": "2026-11-04T19:14:59Z", "off_book_trades": 1,
         "off_book_lots": 100.0, "cancelled_trades": 0},
        {"Date": "2026-11-04", "contract_month": "2027-05", "isin": "FREX00164092",
         "firds_name": "Rapeseed / Colza FUTR PHYS APR 2027", "expiry_date": "2027-04-30",
         "open": 478.0, "high": 478.0, "low": 478.0, "last": 478.0, "vwap": 478.0, "lots": 1.0,
         "trade_count": 1, "last_trade_at": "2026-11-04T10:00:00Z", "off_book_trades": 0,
         "off_book_lots": 0.0, "cancelled_trades": 1},
        {"Date": "2026-11-03", "contract_month": "2027-08", "isin": "FREX00508066",
         "firds_name": "Rapeseed / Colza FUTR PHYS JUL 2027", "expiry_date": "2027-07-30",
         "open": 480.0, "high": 481.0, "low": 479.0, "last": 480.5, "vwap": 480.2, "lots": 3.0,
         "trade_count": 2, "last_trade_at": "2026-11-03T15:00:00Z", "off_book_trades": 0,
         "off_book_lots": 0.0, "cancelled_trades": 0},
    ])


def test_clean_sorts_types_and_hard_fails_on_a_last_outside_its_range():
    cleaned = clean_matif(_rows())
    assert list(cleaned["Date"].dt.strftime("%Y-%m-%d")) == ["2026-11-03", "2026-11-04", "2026-11-04"]
    bad = _rows()
    bad.loc[0, "last"] = 999.0
    with pytest.raises(ValueError, match="outside"):
        clean_matif(bad)


@pytest.fixture
def patched_store(tmp_path, monkeypatch):
    db_path = tmp_path / "matif.db"
    monkeypatch.setattr(store, "DB_PATH", str(db_path))
    monkeypatch.setattr(query, "DB_PATH", str(db_path))
    import pipeline.connection as connection
    monkeypatch.setattr(connection, "DB_PATH", str(db_path))
    conn = sqlite3.connect(str(db_path))
    for ddl in schema.ALL_SCHEMAS:
        conn.execute(ddl)
    conn.commit()
    conn.close()
    return db_path


def test_store_query_and_instrument_cache_round_trip(patched_store):
    store.save_matif_futures("ECO", clean_matif(_rows()))
    stored = query.read_matif_futures()
    assert len(stored) == 3 and set(stored["quote_kind"]) == {"board_last_traded"}
    assert set(stored["unit"]) == {"EUR/t"}
    feb = query.read_matif_futures("2027-02")
    assert len(feb) == 1 and feb["last"].iloc[0] == 473.0
    known = query.read_matif_instruments()
    assert set(known) == {"FREN27722858", "FREX00164092", "FREX00508066"}
    assert known["FREN27722858"].contract_month == "2027-02"
    assert known["FREN27722858"].expiry_date == date(2027, 1, 29)


def test_store_refuses_a_frame_missing_a_column(patched_store):
    with pytest.raises(ValueError, match="lacks column"):
        store.save_matif_futures("ECO", _rows().drop(columns=["vwap"]))


def test_latest_curve_is_one_session_and_flags_the_older_month(patched_store):
    store.save_matif_futures("ECO", clean_matif(_rows()))
    conn = sqlite3.connect(str(patched_store))
    env = matif_curve.latest_curve(conn, today=date(2026, 11, 6))
    assert env["state"] == "ok"
    data = env["data"]
    assert data["curve_session"] == "2026-11-04" and data["age_days"] == 2
    assert data["unit"] == "EUR/t" and "same day" in data["unit_note"]
    by_month = {m["contract_month"]: m for m in data["months"]}
    assert not by_month["2027-02"]["stale"] and by_month["2027-08"]["stale"]
    assert data["calendar_spreads"] == [
        {"near": "2027-02", "far": "2027-05", "far_minus_near": 5.0, "session": "2026-11-04"},
    ]
    text = matif_curve.render_markdown(env)
    assert "last on-book trade" in text and "settlement" not in text.lower().replace("not a settlement", "")
    assert "PRIVATE" not in text and "internal use" not in text


def _eur_usd(db_path, *rows):
    conn = sqlite3.connect(str(db_path))
    conn.executemany("INSERT INTO currencies (pair, Date, Open, High, Low, Close) VALUES ('EUR/USD', ?, ?, ?, ?, ?)",
                     [(d, c, c, c, c) for d, c in rows])
    conn.commit()
    return conn


def test_a_month_gets_usd_mt_only_at_the_ecb_rate_of_its_own_session(patched_store):
    """QA M10 (1 Dec 2026): EUR/USD is stored now, so MATIF prints USD/MT — at the same day's ECB
    rate, never another day's (invariant 7). 473.00 EUR/t x 1.1102 USD/EUR = 525.12 USD/MT."""
    store.save_matif_futures("ECO", clean_matif(_rows()))
    conn = _eur_usd(patched_store, ("2026-11-03", 1.1050), ("2026-11-04", 1.1102))
    data = matif_curve.latest_curve(conn, today=date(2026, 11, 6))["data"]
    by_month = {m["contract_month"]: m for m in data["months"]}
    feb = by_month["2027-02"]
    assert feb["usd_mt"] == pytest.approx(525.1246)
    assert feb["eur_usd"] == {"usd_per_eur": 1.1102, "observed_on": "2026-11-04", "source": "ECB reference rate"}
    assert feb["usd_reason"] is None
    # The stale month traded on 3 Nov converts at 3 Nov's rate, its own session's.
    assert by_month["2027-08"]["usd_mt"] == pytest.approx(480.5 * 1.1050)


def test_a_session_with_no_same_day_ecb_rate_prints_no_usd(patched_store):
    store.save_matif_futures("ECO", clean_matif(_rows()))
    conn = _eur_usd(patched_store, ("2026-11-03", 1.1050))  # the ECB has not published 4 Nov
    feb = {m["contract_month"]: m for m in matif_curve.latest_curve(conn, today=date(2026, 11, 6))["data"]["months"]}["2027-02"]
    assert feb["usd_mt"] is None and feb["eur_usd"] is None
    assert "2026-11-04" in feb["usd_reason"] and "another day" in feb["usd_reason"]


def test_latest_curve_withholds_on_an_empty_table(patched_store):
    env = matif_curve.latest_curve(sqlite3.connect(str(patched_store)), today=date(2026, 11, 6))
    assert env["state"] == "empty" and env["reason"]
    assert matif_curve.render_markdown(env).startswith("MATIF ECO: withheld")


def test_latest_curve_withholds_if_the_flag_is_flipped_back(monkeypatch, patched_store):
    monkeypatch.setattr(config, "MATIF_PUBLISH", False)
    env = matif_curve.latest_curve(sqlite3.connect(str(patched_store)), today=date(2026, 11, 6))
    assert env["state"] == "withheld" and "MATIF_PUBLISH" in env["reason"]


def test_main_writes_the_markdown_print(patched_store, tmp_path, monkeypatch, capsys):
    store.save_matif_futures("ECO", clean_matif(_rows()))
    monkeypatch.setattr(matif_curve, "private_output_dir", lambda: tmp_path / "workspace")
    assert matif_curve.main(["--write"]) == 0
    written = tmp_path / "workspace" / "matif_curve.md"
    assert written.exists() and "2027-02" in written.read_text()
    assert "written:" in capsys.readouterr().out


# ── a CI that never asks is not a dead source ─────────────────────────────


def _run(layer: str, session: date, status: str) -> LayerRun:
    stamp = f"{session.isoformat()}T20:00:00+00:00"
    return LayerRun(run_id=f"r{session.isoformat()}", workflow="deploy", run_started_at=stamp,
                    session_date=session, layer_name=layer, status=status, observed_at=None, rendered_at=None)


def test_a_streak_of_skipped_unconfigured_is_not_a_dead_source():
    days = [date(2026, 11, 2), date(2026, 11, 3), date(2026, 11, 4), date(2026, 11, 5)]
    rows = [_run("matif", d, "skipped_unconfigured") for d in days]
    assert reliability.dead_layers(rows, layers=("matif",)) == {}
    # One real verdict inside the streak and the whole streak counts.
    rows[-1] = _run("matif", days[-1], "failed")
    assert set(reliability.dead_layers(rows, layers=("matif",))) == {"matif"}


def test_no_run_sessions_before_a_layers_first_record_do_not_make_it_dead():
    # Seen on the first deploy after #589: weeks of `no_run` from before Layer 37
    # joined the roster plus one `skipped_unconfigured` read as a dead source.
    others = [_run("prices", date(2026, 10, d), "ok") for d in (20, 21, 22)]
    rows = others + [_run("matif", date(2026, 11, 5), "skipped_unconfigured")]
    assert reliability.dead_layers(rows, layers=("matif",)) == {}
    # A layer with no record at all is still silent, not exempt.
    assert set(reliability.dead_layers(others, layers=("matif",))) == {"matif"}
