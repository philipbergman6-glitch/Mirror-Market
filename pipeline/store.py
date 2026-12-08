"""Database write functions for Mirror Market.

`upsert_dataframe` factors all batch INSERT OR REPLACE writes into one
executemany call — replaces 19 iterrows loops with a single helper. Each
`save_*` function reshapes its input DataFrame (rename, date-format, add
key columns), then delegates to `_save` for the transactional write.
"""

import json
import logging
import os
from collections.abc import Sequence
from datetime import date, datetime, time, timedelta, timezone
from typing import Any

import pandas as pd

from config import (
    CYCLONE_ATTRIBUTION,
    DB_PATH,
    EC_OILSEEDS_CADENCE,
    EC_OILSEEDS_QUOTE_KIND,
    FORWARD_CURVE_REPAIR_LOOKBACK_DAYS,
    FX_REFERENCE_PAIRS,
    FX_SESSION_WEEKDAYS,
    GTR_OCEAN_ATTRIBUTION,
    GTR_OCEAN_CADENCE,
    GTR_OCEAN_QUOTE_KIND,
    GTR_VESSEL_ATTRIBUTION,
    GTR_VESSEL_CADENCE,
    GTR_VESSEL_UNIT,
    MATIF_QUOTE_KIND,
    PROCESSOR_CASH_CADENCE,
    PROCESSOR_CASH_QUOTE_KIND,
    STORAGE_DIR,
)
from pipeline import divergence, grading, layer_rows
from pipeline.connection import get_connection, managed_connection
from pipeline.schema import _CREATE_ARGENTINA_FOB, ALL_SCHEMAS, INDEXES

logger = logging.getLogger(__name__)


# --- Lifecycle --------------------------------------------------------------


def _ensure_storage_dir():
    os.makedirs(STORAGE_DIR, exist_ok=True)


def _migrate_data_freshness(conn) -> None:
    """Add status/last_attempt/key-coverage to data_freshness if absent.

    Idempotent. CREATE TABLE IF NOT EXISTS never widens an existing table,
    so every column added after the original definition needs an entry here
    or a pre-existing local DB silently keeps the narrow shape.
    """
    try:
        cols = {r[1] for r in conn.execute("PRAGMA table_info(data_freshness)").fetchall()}
    except Exception:
        return
    for col, ddl in (
        ("status", "ALTER TABLE data_freshness ADD COLUMN status TEXT NOT NULL DEFAULT 'success'"),
        ("last_attempt", "ALTER TABLE data_freshness ADD COLUMN last_attempt TEXT"),
        ("keys_returned", "ALTER TABLE data_freshness ADD COLUMN keys_returned INTEGER"),
        ("keys_expected", "ALTER TABLE data_freshness ADD COLUMN keys_expected INTEGER"),
        ("observed_at", "ALTER TABLE data_freshness ADD COLUMN observed_at TEXT"),
        ("fetch_started_at", "ALTER TABLE data_freshness ADD COLUMN fetch_started_at TEXT"),
        ("fetch_completed_at", "ALTER TABLE data_freshness ADD COLUMN fetch_completed_at TEXT"),
        ("stored_at", "ALTER TABLE data_freshness ADD COLUMN stored_at TEXT"),
    ):
        if col not in cols:
            try:
                conn.execute(ddl)
            except Exception as exc:
                logger.warning("Could not add %s column to data_freshness: %s", col, exc)


def _migrate_export_sales_unit(conn) -> None:
    """Add the unit column to export_sales if absent. Idempotent."""
    try:
        cols = {r[1] for r in conn.execute("PRAGMA table_info(export_sales)").fetchall()}
    except Exception:
        return
    if cols and "unit" not in cols:
        try:
            conn.execute("ALTER TABLE export_sales ADD COLUMN unit TEXT")
        except Exception as exc:
            logger.warning("Could not add unit column to export_sales: %s", exc)


def _migrate_safex_contract(conn) -> None:
    """Add the contract column to safex_prices if absent. Idempotent."""
    try:
        cols = {r[1] for r in conn.execute("PRAGMA table_info(safex_prices)").fetchall()}
    except Exception:
        return
    if cols and "contract" not in cols:
        try:
            conn.execute("ALTER TABLE safex_prices ADD COLUMN contract TEXT")
        except Exception as exc:
            logger.warning("Could not add contract column to safex_prices: %s", exc)


def _migrate_weather_is_forecast(conn) -> None:
    """Add the is_forecast column to weather if absent. Idempotent.

    NULL means the row predates the flag — treated as observed downstream.
    """
    try:
        cols = {r[1] for r in conn.execute("PRAGMA table_info(weather)").fetchall()}
    except Exception:
        return
    if cols and "is_forecast" not in cols:
        try:
            conn.execute("ALTER TABLE weather ADD COLUMN is_forecast INTEGER")
        except Exception as exc:
            logger.warning("Could not add is_forecast column to weather: %s", exc)


def _migrate_weather_basis(conn) -> None:
    """Add the basis column to weather if absent. Idempotent (B15 #455).

    NULL means the row predates the label — never learned, so never
    backfilled with a guess (invariant 2).
    """
    try:
        cols = {r[1] for r in conn.execute("PRAGMA table_info(weather)").fetchall()}
    except Exception:
        return
    if cols and "basis" not in cols:
        try:
            conn.execute("ALTER TABLE weather ADD COLUMN basis TEXT")
        except Exception as exc:
            logger.warning("Could not add basis column to weather: %s", exc)


def _migrate_india_domestic_arrivals(conn) -> None:
    """Add the arrivals_mt column to india_domestic_prices if absent. Idempotent.

    NULL means the row predates arrivals (or came from a source without
    them) — never learned, not zero tonnes.
    """
    try:
        cols = {r[1] for r in conn.execute("PRAGMA table_info(india_domestic_prices)").fetchall()}
    except Exception:
        return
    if cols and "arrivals_mt" not in cols:
        try:
            conn.execute("ALTER TABLE india_domestic_prices ADD COLUMN arrivals_mt REAL")
        except Exception as exc:
            logger.warning("Could not add arrivals_mt column to india_domestic_prices: %s", exc)


def _migrate_india_domestic_filling(conn) -> None:
    """Add the filling column to india_domestic_prices if absent. Idempotent.

    #621: 1 = read while the publisher was still filling the day, 0 = read
    after its fill window closed, NULL = never learned (rows stored before the
    column, or a source with no measured fill window).
    """
    try:
        cols = {r[1] for r in conn.execute("PRAGMA table_info(india_domestic_prices)").fetchall()}
    except Exception:
        return
    if cols and "filling" not in cols:
        try:
            conn.execute("ALTER TABLE india_domestic_prices ADD COLUMN filling INTEGER")
        except Exception as exc:
            logger.warning("Could not add filling column to india_domestic_prices: %s", exc)


def _migrate_gulf_bids_price_change(conn) -> None:
    """Add the price_change column to gulf_bids if absent. Idempotent.

    Ranged price changes are what dropped the headline soybean row (#190);
    the column is stored verbatim, both endpoints kept.
    """
    try:
        cols = {r[1] for r in conn.execute("PRAGMA table_info(gulf_bids)").fetchall()}
    except Exception:
        return
    if cols and "price_change" not in cols:
        try:
            conn.execute("ALTER TABLE gulf_bids ADD COLUMN price_change TEXT")
        except Exception as exc:
            logger.warning("Could not add price_change column to gulf_bids: %s", exc)


def _migrate_gulf_bids_futures_month_high(conn) -> None:
    """Add the futures_month_high column to gulf_bids if absent. Idempotent.

    A ranged basis quote can span two CBOT contracts ("95.00Q to 100.00X");
    storing only the low leg's month labelled the high leg with the wrong
    futures contract (#196). Rows predating this column keep NULL, which
    readers treat as "same contract as the low leg".
    """
    try:
        cols = {r[1] for r in conn.execute("PRAGMA table_info(gulf_bids)").fetchall()}
    except Exception:
        return
    if cols and "futures_month_high" not in cols:
        try:
            conn.execute("ALTER TABLE gulf_bids ADD COLUMN futures_month_high INTEGER")
        except Exception as exc:
            logger.warning(
                "Could not add futures_month_high column to gulf_bids: %s", exc
            )


def _migrate_usda_pk(conn) -> None:
    """Rebuild the usda table with reference_period_desc in the PK. Idempotent.

    The original 3-column key collapsed monthly NASS series (crush) to one
    surviving row per year. SQLite can't alter a PK in place, so detect the
    old shape and rebuild. The stale 3-column unique index is dropped in
    both cases — left behind, it would keep collapsing rows on upsert.
    """
    try:
        conn.execute("DROP INDEX IF EXISTS ux_usda_cat_year_desc")
        pk_cols = {r[1] for r in conn.execute("PRAGMA table_info(usda)").fetchall() if r[5]}
    except Exception:
        return
    if "reference_period_desc" in pk_cols or not pk_cols:
        return
    try:
        conn.execute("ALTER TABLE usda RENAME TO usda_old_pk")
        conn.execute(
            """CREATE TABLE usda (
                   stat_category           TEXT,
                   year                    TEXT,
                   short_desc              TEXT,
                   Value                   TEXT,
                   unit_desc               TEXT,
                   state_name              TEXT,
                   reference_period_desc   TEXT,
                   PRIMARY KEY (stat_category, year, short_desc, reference_period_desc)
               )"""
        )
        conn.execute(
            """INSERT OR REPLACE INTO usda
               SELECT stat_category, year, short_desc, Value,
                      unit_desc, state_name, reference_period_desc
               FROM usda_old_pk"""
        )
        conn.execute("DROP TABLE usda_old_pk")
        logger.info("Migrated usda table PK to include reference_period_desc")
    except Exception:
        logger.exception("usda PK migration failed — leaving table as-is")


def _migrate_forward_curve_pk(conn) -> None:
    """Rebuild forward_curve with fetched_date in the PK. Idempotent.

    The original (commodity, contract_month) key overwrote the whole curve
    every run, making term-structure history structurally impossible.
    SQLite can't alter a PK in place, so detect the old shape and rebuild.
    The stale 2-column unique index is dropped in both cases — left behind,
    it would keep collapsing one row per contract on upsert.
    """
    try:
        conn.execute("DROP INDEX IF EXISTS ux_forward_curve_commodity_contract")
        pk_cols = {r[1] for r in conn.execute("PRAGMA table_info(forward_curve)").fetchall() if r[5]}
    except Exception:
        return
    if "fetched_date" in pk_cols or not pk_cols:
        return
    try:
        conn.execute("ALTER TABLE forward_curve RENAME TO forward_curve_old_pk")
        conn.execute(
            """CREATE TABLE forward_curve (
                   commodity       TEXT    NOT NULL,
                   contract_month  TEXT    NOT NULL,
                   label           TEXT,
                   ticker          TEXT,
                   close           REAL,
                   fetched_date    TEXT    NOT NULL,
                   PRIMARY KEY (commodity, contract_month, fetched_date)
               )"""
        )
        conn.execute(
            """INSERT OR REPLACE INTO forward_curve
               SELECT commodity, contract_month, label, ticker, close, fetched_date
               FROM forward_curve_old_pk"""
        )
        conn.execute("DROP TABLE forward_curve_old_pk")
        logger.info("Migrated forward_curve table PK to include fetched_date")
    except Exception:
        logger.exception("forward_curve PK migration failed — leaving table as-is")


def _migrate_forward_curve_observation_date(conn) -> None:
    """Add the observation_date column to forward_curve if absent. Idempotent.

    Must run *after* _migrate_forward_curve_pk, which rebuilds the table at
    its pre-observation_date shape. Legacy rows keep NULL — they were stored
    with mixed leg dates, so there is no single date to backfill them with.
    """
    try:
        cols = {r[1] for r in conn.execute("PRAGMA table_info(forward_curve)").fetchall()}
    except Exception:
        return
    if cols and "observation_date" not in cols:
        try:
            conn.execute("ALTER TABLE forward_curve ADD COLUMN observation_date TEXT")
        except Exception as exc:
            logger.warning("Could not add observation_date column to forward_curve: %s", exc)


def _migrate_forward_curve_liquidity(conn) -> None:
    """Add volume / open_interest to forward_curve if absent. Idempotent.

    Both stay NULL on legacy rows. That is the honest backfill: the fetcher
    discarded volume before Phase 3, and no source here has ever published open
    interest, so there is nothing to fill them with and a zero would read as a
    contract that did not trade.
    """
    try:
        cols = {r[1] for r in conn.execute("PRAGMA table_info(forward_curve)").fetchall()}
    except Exception:
        return
    for column in ("volume", "open_interest"):
        if cols and column not in cols:
            try:
                conn.execute(f"ALTER TABLE forward_curve ADD COLUMN {column} REAL")
            except Exception as exc:
                logger.warning("Could not add %s column to forward_curve: %s", column, exc)


def _migrate_contract_bars_ohlc(conn) -> None:
    """Add Open / High / Low to contract_bars if absent. Idempotent.

    All three stay NULL on legacy rows — nothing to fill them with (the
    trio was not fetched before #332's candle chart). Listed contracts
    heal on the next Layer 11b run, which re-downloads every session with
    the full bar; expired contracts' rows keep NULLs forever, because
    Yahoo no longer serves the symbol — the close is the only fact we
    hold, and a candle will simply never be drawn for those sessions.
    Without this, a database created by the close-only #335 cut fails
    BOTH paths loudly — the save's named-column INSERT and the provider's
    SELECT — and stays broken until a manual ALTER.
    """
    try:
        cols = {r[1] for r in conn.execute("PRAGMA table_info(contract_bars)").fetchall()}
    except Exception:
        return
    for column in ("Open", "High", "Low"):
        if cols and column not in cols:
            try:
                conn.execute(f'ALTER TABLE contract_bars ADD COLUMN "{column}" REAL')
            except Exception as exc:
                logger.warning("Could not add %s column to contract_bars: %s", column, exc)


class MigrationError(RuntimeError):
    """A schema migration found rows it cannot carry across without guessing."""


_ARGENTINA_FOB_COLUMNS = ("date", "product", "position", "ship_from", "ship_to", "price_usd_mt")
_ARGENTINA_FOB_KEY = ("date", "position", "ship_from", "ship_to")


def _migrate_argentina_fob_pk(conn) -> None:
    """Rebuild argentina_fob onto the band key, ship_to included. Idempotent.

    The old (date, position, ship_from) key let two same-start bands on one
    day replace each other (B40 #541). SQLite can't alter a PK in place, so
    detect any other shape and rebuild from the schema's own DDL.

    Unlike the older PK migrations above, this one raises rather than logs:
    the table is snapshot-only history (pipeline.history), so a half-done or
    lossy rebuild is unrecoverable. Every row is carried across or none is —
    a NULL ship_to or two rows on one band stop the run with the table
    untouched, because picking a survivor or inventing an end month would be
    a guess (invariant 1). The old key is a subset of the new one, so a table
    that really had it cannot collide; the check is for any other shape.
    """
    info = conn.execute("PRAGMA table_info(argentina_fob)").fetchall()
    pk_cols = {r[1] for r in info if r[5]}
    if not info or pk_cols == set(_ARGENTINA_FOB_KEY):
        return
    missing = [c for c in _ARGENTINA_FOB_COLUMNS if c not in {r[1] for r in info}]
    if missing:
        raise MigrationError(
            f"argentina_fob: column(s) {missing} absent — this shape cannot be "
            "carried onto the band key without inventing them; table left as-is"
        )
    cols = ", ".join(_ARGENTINA_FOB_COLUMNS)
    key = ", ".join(_ARGENTINA_FOB_KEY)
    null_ends = conn.execute(
        "SELECT COUNT(*) FROM argentina_fob WHERE ship_to IS NULL"
    ).fetchone()[0]
    if null_ends:
        raise MigrationError(
            f"argentina_fob: {null_ends} row(s) have a NULL ship_to — it is part "
            "of the key now and cannot be guessed; table left as-is"
        )
    collisions = conn.execute(
        f"SELECT {key}, COUNT(*) FROM argentina_fob GROUP BY {key} "
        "HAVING COUNT(*) > 1 LIMIT 5"
    ).fetchall()
    if collisions:
        raise MigrationError(
            f"argentina_fob: rows collide under the key ({key}) — no survivor "
            f"will be picked; table left as-is. First collisions: {collisions}"
        )
    before = conn.execute("SELECT COUNT(*) FROM argentina_fob").fetchone()[0]
    conn.execute("SAVEPOINT migrate_argentina_fob_pk")
    try:
        conn.execute("ALTER TABLE argentina_fob RENAME TO argentina_fob_old_pk")
        conn.execute(_CREATE_ARGENTINA_FOB)
        conn.execute(
            f"INSERT INTO argentina_fob ({cols}) SELECT {cols} FROM argentina_fob_old_pk"
        )
        after = conn.execute("SELECT COUNT(*) FROM argentina_fob").fetchone()[0]
        if after != before:
            raise MigrationError(
                f"argentina_fob: rebuild carried {after} of {before} rows — rolled back"
            )
        conn.execute("DROP TABLE argentina_fob_old_pk")
    except Exception as exc:
        conn.execute("ROLLBACK TO migrate_argentina_fob_pk")
        conn.execute("RELEASE migrate_argentina_fob_pk")
        if isinstance(exc, MigrationError):
            raise
        raise MigrationError(f"argentina_fob PK migration failed: {exc}") from exc
    conn.execute("RELEASE migrate_argentina_fob_pk")
    logger.info("Migrated argentina_fob PK to include ship_to (%d rows kept)", before)


def _migrate_quarantined_revisions(conn) -> None:
    """Add the A2 (#299) verdict columns to quarantined_revisions if absent.

    Idempotent. A local DB created before B5 (#311) has the narrow shape and
    the release rule needs `run_id` to tell an independent fetch from a
    replay — without the column every re-serve would look like the same run.
    """
    try:
        cols = {r[1] for r in conn.execute("PRAGMA table_info(quarantined_revisions)").fetchall()}
    except Exception:
        return
    for column in ("kind", "run_id", "released_at", "released_run_id"):
        if cols and column not in cols:
            try:
                conn.execute(f"ALTER TABLE quarantined_revisions ADD COLUMN {column} TEXT")
            except Exception as exc:
                logger.warning("Could not add %s column to quarantined_revisions: %s", column, exc)


def init_database():
    """Create tables + unique indexes if missing. Idempotent."""
    _ensure_storage_dir()
    with managed_connection(get_connection()) as conn:
        for ddl in ALL_SCHEMAS:
            conn.execute(ddl)
        _migrate_usda_pk(conn)
        _migrate_forward_curve_pk(conn)
        _migrate_forward_curve_observation_date(conn)
        _migrate_forward_curve_liquidity(conn)
        _migrate_export_sales_unit(conn)
        _migrate_weather_is_forecast(conn)
        _migrate_weather_basis(conn)
        _migrate_india_domestic_arrivals(conn)
        _migrate_india_domestic_filling(conn)
        _migrate_safex_contract(conn)
        _migrate_gulf_bids_price_change(conn)
        _migrate_gulf_bids_futures_month_high(conn)
        _migrate_contract_bars_ohlc(conn)
        _migrate_quarantined_revisions(conn)
        _migrate_argentina_fob_pk(conn)
        for index_sql in INDEXES:
            conn.execute(index_sql)
        _migrate_data_freshness(conn)
    logger.info("Database initialised (tables verified) at %s", DB_PATH)


def clear_database():
    """Drop all tables. Manual-only utility."""
    _ensure_storage_dir()
    tables = [
        "prices", "economic", "usda", "cot", "weather", "psd",
        "currencies", "worldbank_prices", "dce_futures", "dce_contract_bars", "crop_progress",
        "export_sales", "forward_curve", "wasde", "inspections",
        "inspection_port_flows", "inspection_destinations", "gulf_bids",
        "us_processor_cash",
        "argentina_fob",
        "eia_energy", "brazil_estimates", "data_freshness", "layer_partial_streak",
        "commodity_freshness", "india_domestic_prices",
        "brazil_spot_prices", "nigeria_spot_prices", "safex_prices",
        "sagis_deliveries", "briefings",
        "quarantined_revisions",
    ]
    with managed_connection(get_connection()) as conn:
        for table in tables:
            conn.execute(f"DROP TABLE IF EXISTS {table}")
    logger.info("Database cleared.")


# --- Generic helpers --------------------------------------------------------


def upsert_dataframe(conn, table: str, df: pd.DataFrame, key_cols: list[str]) -> int:
    """Bulk INSERT OR REPLACE a DataFrame into `table` via executemany.

    The DataFrame's columns must match the destination table's columns
    exactly — pre-shape the df before calling. NaN → NULL.

    `key_cols` is informational (used in debug log); uniqueness is
    enforced by the table's PRIMARY KEY / UNIQUE INDEX. Returns rows
    written. Empty df returns 0 without opening the DB.
    """
    if df.empty:
        return 0
    cols = list(df.columns)
    sql = (
        f"INSERT OR REPLACE INTO {table} ({','.join(cols)}) "
        f"VALUES ({','.join('?' * len(cols))})"
    )
    df_obj = df.astype(object).where(df.notna(), None)
    rows = list(df_obj.itertuples(index=False, name=None))
    conn.executemany(sql, rows)
    logger.debug("upsert %s: %d rows (keys=%s)", table, len(rows), ",".join(key_cols))
    return len(rows)


def _save(
    table: str,
    df: pd.DataFrame,
    key_cols: list[str],
    label: str,
    *,
    clear: tuple[str, tuple] | None = None,
) -> int:
    """Open a connection and run a transactional upsert. Logs result.

    ``clear`` is an optional ``(sql, params)`` DELETE run inside the same
    transaction, before the upsert — for tables whose rewrite replaces a
    window rather than merging into it. One transaction means a failed write
    rolls the delete back too, instead of leaving the window empty.

    Every table write passes through here, which is why the same-PK
    divergence screen (T19 · F9, #67) hangs off this function rather than
    off the individual ``save_*`` bodies: a guard wired per call site is a
    guard the next ``save_*`` forgets. Tables not in
    ``divergence.GUARDED_TABLES`` pass through untouched.

    The screen, the quarantine record and any confirmation release share
    the write's transaction, so a rolled-back save leaves no record of a
    rejection that never happened — nor of a release whose value never
    stored.
    """
    if df.empty:
        return 0
    with managed_connection(get_connection()) as conn:
        conn.execute("BEGIN")
        try:
            if clear is not None:
                removed = conn.execute(*clear).rowcount
                if removed:
                    logger.info("%s: cleared %d stored row(s) before rewriting", label, removed)
            df, held, released = divergence.screen(conn, table, df, key_cols, label)
            divergence.record(conn, held)
            divergence.release(conn, released)
            n = upsert_dataframe(conn, table, df, key_cols)
            conn.execute("COMMIT")
        except Exception:
            conn.execute("ROLLBACK")
            logger.error("Transaction failed for %s — rolled back", label)
            raise
    logger.info("Saved %d rows for %s → %s table", n, label, table)
    return n


def _date(s: pd.Series) -> pd.Series:
    """ISO-format a date column. NaT becomes NaT and is NULLed at write."""
    return pd.to_datetime(s, errors="coerce").dt.strftime("%Y-%m-%d")


def _str_cols(df: pd.DataFrame, *cols: str, default: str = "") -> pd.DataFrame:
    """In-place: ensure each `cols` column exists and is string-typed."""
    for c in cols:
        if c not in df.columns:
            df[c] = default
        df[c] = df[c].fillna(default).astype(str)
    return df


# --- save_* functions -------------------------------------------------------


def save_price_data(name: str, df: pd.DataFrame):
    """Write OHLCV → 'prices'."""
    if df.empty:
        return
    df = df.reset_index().copy()
    df["commodity"] = name
    df["Date"] = _date(df["Date"])
    df = df[["commodity", "Date", "Open", "High", "Low", "Close", "Volume"]]
    _save("prices", df, ["commodity", "Date"], f"prices/{name}")


# Series whose FRED id was replaced with one on a different index base.
# Stored history from the old id must be wiped before the new values land,
# otherwise the 'economic' table would mix two incompatible bases under one
# display name. ("Soybean Oil PPI": WPU0612 → PCU31122431122431, 2026-07.)
_ECONOMIC_SERIES_RESET = {"Soybean Oil PPI"}


def save_fred_data(name: str, series: pd.Series):
    """Write FRED Series → 'economic'."""
    if series.empty:
        return
    if name in _ECONOMIC_SERIES_RESET:
        with managed_connection(get_connection()) as conn:
            conn.execute("BEGIN")
            try:
                conn.execute("DELETE FROM economic WHERE series_name = ?", (name,))
                conn.execute("COMMIT")
            except Exception:
                conn.execute("ROLLBACK")
                logger.error("Failed to reset economic/%s — rolled back", name)
                raise
        logger.info("Reset stored history for economic/%s (series id changed)", name)
    df = series.reset_index()
    df.columns = ["Date", "value"]
    df["series_name"] = name
    df["Date"] = _date(df["Date"])
    _save("economic", df[["series_name", "Date", "value"]],
          ["series_name", "Date"], f"economic/{name}")


def save_usda_data(df: pd.DataFrame, stat_category: str):
    """Write USDA → 'usda'."""
    if df.empty:
        return
    df = df.copy()
    df["stat_category"] = stat_category
    cols = ["stat_category", "year", "short_desc", "Value",
            "unit_desc", "state_name", "reference_period_desc"]
    for c in cols:
        if c not in df.columns:
            df[c] = ""
    _save("usda", df[cols], ["stat_category", "year", "short_desc"], f"usda/{stat_category}")


def save_crop_progress(commodity: str, df: pd.DataFrame):
    """Write crop progress → 'crop_progress'. Source 'statisticcat_desc' → 'stat_category'."""
    if df.empty:
        return
    df = df.copy()
    df["commodity"] = commodity
    if "statisticcat_desc" in df.columns:
        df["stat_category"] = df["statisticcat_desc"]
    cols = ["commodity", "week_ending", "year", "short_desc",
            "Value", "unit_desc", "stat_category"]
    for c in cols:
        if c not in df.columns:
            df[c] = ""
    _save("crop_progress", df[cols],
          ["commodity", "week_ending", "short_desc"], f"crop_progress/{commodity}")


def save_cot_data(name: str, df: pd.DataFrame):
    """Write COT positioning → 'cot'."""
    if df.empty:
        return
    df = df.copy()
    df["commodity"] = name
    df["Date"] = _date(df["Date"])
    _save("cot", df[[
        "commodity", "Date", "commercial_long", "commercial_short", "commercial_net",
        "noncommercial_long", "noncommercial_short", "noncommercial_net", "total_open_interest",
    ]], ["commodity", "Date"], f"cot/{name}")


def save_weather_data(region: str, df: pd.DataFrame):
    """Write weather → 'weather'."""
    if df.empty:
        return
    df = df.copy()
    df["region"] = region
    df["Date"] = _date(df["Date"])
    if "is_forecast" not in df.columns:
        df["is_forecast"] = None  # legacy callers: NULL = observed
    if "basis" not in df.columns:
        df["basis"] = None  # legacy callers: NULL = never labelled
    _save("weather",
          df[["region", "Date", "temp_max", "temp_min", "precipitation",
              "is_forecast", "basis"]],
          ["region", "Date"], f"weather/{region}")


def save_river_levels(gauge: str, df: pd.DataFrame):
    """Write river stage → 'river_levels' (Layers 27/28).

    `unit` is required rather than defaulted: the two rivers are measured in
    different units and a row that cannot say which is a number nobody can
    read. Hard-fails rather than guessing (invariant 1).
    """
    if df.empty:
        return
    df = df.copy()
    df["gauge"] = gauge
    df["Date"] = _date(df["Date"])
    if "unit" not in df.columns or df["unit"].isna().any():
        raise ValueError(
            f"river_levels/{gauge}: every row must carry its unit — feet and "
            "metres are both plausible readings for either river"
        )
    if "is_forecast" not in df.columns:
        df["is_forecast"] = None  # legacy callers: NULL = observed
    for column in ("source", "attribution"):
        if column not in df.columns:
            df[column] = None
    _save("river_levels",
          df[["gauge", "Date", "stage", "unit", "is_forecast", "source", "attribution"]],
          ["gauge", "Date"], f"river_levels/{gauge}")


def save_psd_data(commodity: str, df: pd.DataFrame):
    """Write PSD → 'psd'. Drops rows with NaN year (INTEGER NOT NULL key)."""
    if df.empty:
        return
    df = df.copy()
    if "commodity" not in df.columns:
        df["commodity"] = commodity
    df = _str_cols(df, "commodity", "country", "attribute", "unit")
    df = df.dropna(subset=["year"])
    if df.empty:
        return
    df["year"] = df["year"].astype(int)
    _save("psd", df[["commodity", "country", "year", "attribute", "value", "unit"]],
          ["commodity", "country", "year", "attribute"], f"psd/{commodity}")


# SQLite's strftime('%w') numbers Sunday 0; config's weekdays number Monday 0.
_FX_OFF_DAYS_SQLITE = tuple(
    str((weekday + 1) % 7) for weekday in range(7) if weekday not in FX_SESSION_WEEKDAYS
)


def save_currency_data(pair: str, df: pd.DataFrame):
    """Write currency OHLC → 'currencies'.

    A weekend-labelled row is Yahoo's live tick, never a London-day bar
    (B26 #496; config.FX_SESSION_WEEKDAYS). The guard drops it before it gets
    here, so one arriving is a bug and raises. One already stored — written
    before the guard knew, and kept by the cached CI database because an
    upsert never deletes — is purged in the same transaction as the pair's
    next save. The purge only fires on a non-empty save for that pair: a pair
    whose fetch came back empty keeps its stored weekend row until it next
    returns bars.

    A row with no parseable Date also raises: it has no session to judge.
    """
    if df.empty:
        return
    df = df.reset_index().copy()
    df["pair"] = pair
    dates = pd.to_datetime(df["Date"], errors="coerce")
    if dates.isna().any():
        raise ValueError(
            f"currencies/{pair}: refusing {int(dates.isna().sum())} row(s) with no parseable Date "
            "— an FX close must carry its session date"
        )
    weekend = dates.dt.weekday.map(lambda d: d not in FX_SESSION_WEEKDAYS)
    if weekend.any():
        raise ValueError(
            f"currencies/{pair}: refusing weekend-labelled row(s) "
            f"{sorted(_date(df.loc[weekend, 'Date']))} — a provider live tick, not an FX close"
        )
    df["Date"] = _date(df["Date"])
    off_days = ", ".join("?" * len(_FX_OFF_DAYS_SQLITE))
    where = f"strftime('%w', Date) IN ({off_days})"
    params: tuple = (pair, *_FX_OFF_DAYS_SQLITE)
    if pair in FX_REFERENCE_PAIRS:
        # B25 (#495) ECB pairs, #701 PTAX pairs: an official reference is the
        # publisher of record, so inside the incoming window a stored date it
        # did not publish (a TARGET or Brazilian holiday Yahoo printed on) is
        # a leftover feed snapshot, not history.
        published = sorted(set(df["Date"]))
        where += f" OR (Date >= ? AND Date NOT IN ({', '.join('?' * len(published))}))"
        params = (*params, published[0], *published)
    _save("currencies", df[["pair", "Date", "Open", "High", "Low", "Close"]],
          ["pair", "Date"], f"currencies/{pair}",
          clear=(f"DELETE FROM currencies WHERE pair = ? AND ({where})", params))


def save_worldbank_data(commodity: str, df: pd.DataFrame):
    """Write World Bank monthly prices → 'worldbank_prices'."""
    if df.empty:
        return
    df = df.copy()
    df["commodity"] = commodity
    df["Date"] = _date(df["Date"])
    df = _str_cols(df, "unit")
    _save("worldbank_prices", df[["commodity", "Date", "price", "unit"]],
          ["commodity", "Date"], f"worldbank/{commodity}")


def save_ec_oilseed_prices(series: str, df: pd.DataFrame):
    """Write EC weekly world oilseed prices → 'ec_oilseed_prices'.

    cadence and quote_kind are stamped on every row rather than looked up at
    display time: this is a weekly *physical assessment*, and map #142 carries
    a standing risk that such quotes get read as daily board prices once they
    share a USD/MT axis with CBOT and Dalian.
    """
    if df.empty:
        return
    df = df.copy()
    df["series"] = series
    df["Date"] = _date(df["Date"])
    df["cadence"] = EC_OILSEEDS_CADENCE
    df["quote_kind"] = EC_OILSEEDS_QUOTE_KIND
    _save(
        "ec_oilseed_prices",
        df[["series", "Date", "price_usd", "price_eur", "cadence", "quote_kind"]],
        ["series", "Date"],
        f"ec_oilseeds/{series}",
    )


_BRAZIL_EXPORT_COLUMNS = [
    "month_end", "ncm", "product", "country", "state", "kg", "fob_usd", "qty_stat",
]


def save_brazil_exports(product: str, df: pd.DataFrame):
    """Write MDIC Comex Stat monthly exports → 'brazil_exports' (Layer 31).

    Not a plain upsert. MDIC revises every month of the current year until
    its February re-issue, and a revision can *move* a row — bulk cargo first
    filed under "Não Declarada" is later allocated to its real state. An
    upsert would keep the old row beside the new one and double-count it, so
    this product's stored rows from the incoming window's first month onward
    are cleared and the window rewritten whole, in one transaction. Open-ended
    at the top: the window runs to MDIC's declared month, so a stored month
    after it is one the publisher no longer declares. Earlier months are
    untouched.
    """
    if df.empty:
        return
    df = df.copy()
    df["product"] = product
    df["month_end"] = _date(df["month_end"])
    missing = [c for c in _BRAZIL_EXPORT_COLUMNS if c not in df.columns]
    if missing:
        raise ValueError(f"save_brazil_exports: frame missing columns {missing}")
    _save(
        "brazil_exports", df[_BRAZIL_EXPORT_COLUMNS],
        ["month_end", "ncm", "country", "state"], f"comexstat/{product}",
        clear=(
            "DELETE FROM brazil_exports WHERE product = ? AND month_end >= ?",
            (product, df["month_end"].min()),
        ),
    )


_BRAZIL_PORT_FLOW_COLUMNS = [
    "week_start", "week_end", "basis", "port", "commodity", "mt",
    "report_year", "report_week", "article_url", "article_lastmod", "pdf_url", "pdf_sha256",
]


def save_brazil_port_flows(name: str, df: pd.DataFrame):
    """Write ANEC weekly port flows → 'brazil_port_flows' (Layer 38).

    Keyed per article, and not a plain upsert: a re-read article (its sitemap
    lastmod moved) can drop a cell — a port the re-issue no longer prints —
    and an upsert would keep that cell beside the revision. So every article
    the frame carries has its rows cleared and rewritten whole, in one
    transaction. Other articles' rows are untouched, including an article the
    run failed to read: its last good issue stays, and no other issue
    overwrites it. Choosing between two issues of one window is the reader's
    job (newer lastmod wins), never the writer's.
    """
    del name
    if df.empty:
        return
    missing = [c for c in _BRAZIL_PORT_FLOW_COLUMNS if c not in df.columns]
    if missing:
        raise ValueError(f"save_brazil_port_flows: frame missing columns {missing}")
    df = df[_BRAZIL_PORT_FLOW_COLUMNS].copy()
    for col in ("week_start", "week_end"):
        df[col] = _date(df[col])
    if df[["week_start", "week_end"]].isna().any().any():
        raise ValueError("save_brazil_port_flows: undatable window")
    key = ["week_start", "basis", "port", "commodity", "article_url"]
    if df[key + ["article_lastmod"]].isna().any().any() or (df["article_lastmod"] == "").any():
        raise ValueError("save_brazil_port_flows: a row with no article or no lastmod")
    if df.duplicated(key).any():
        raise ValueError("save_brazil_port_flows: duplicate (window, basis, port, commodity, article)")
    articles = sorted(set(df["article_url"]))
    _save(
        "brazil_port_flows", df, key, "anec/port_flows",
        clear=(
            f"DELETE FROM brazil_port_flows WHERE article_url IN ({','.join('?' * len(articles))})",  # noqa: S608 — placeholders only
            tuple(articles),
        ),
    )


_BRAZIL_EXPORT_PROJECTION_COLUMNS = [
    "month", "commodity", "mt", "report_year", "report_week", "lineup_start", "lineup_end",
    "article_url", "article_lastmod", "pdf_url", "pdf_sha256",
]
_BRAZIL_MONTHLY_SHIPMENT_COLUMNS = [
    "month", "commodity", "mt", "report_year", "report_week",
    "article_url", "article_lastmod", "pdf_url", "pdf_sha256",
]


def _save_anec_monthly(table: str, columns: list[str], dates: list[str], df: pd.DataFrame):
    """Article-replaced write of one of ANEC's monthly-page tables.

    Every article the frame carries has its rows cleared and rewritten in one
    transaction, so a cell a re-issue drops does not linger. Every issue of a
    month is kept (keyed on the report week); which one a reader draws is the
    reader's job. An article re-read with *no* monthly page keeps the rows
    its earlier issue printed — what that issue said.
    """
    fn = f"save_{table}"
    if df.empty:
        return
    missing = [c for c in columns if c not in df.columns]
    if missing:
        raise ValueError(f"{fn}: frame missing columns {missing}")
    df = df[columns].copy()
    for col in dates:
        df[col] = _date(df[col])
    if df[dates].isna().any().any():
        raise ValueError(f"{fn}: undatable {dates}")
    if (pd.to_datetime(df["month"]).dt.day != 1).any():
        raise ValueError(f"{fn}: month is not a first-of-month date")
    if df["mt"].isna().any() or (df["mt"] < 0).any():
        raise ValueError(f"{fn}: a blank or negative tonnage")
    key = ["month", "commodity", "report_year", "report_week", "article_url"]
    if df[key + ["article_lastmod"]].isna().any().any() or (df["article_lastmod"] == "").any():
        raise ValueError(f"{fn}: a row with no article or no lastmod")
    if df.duplicated(key).any():
        raise ValueError(f"{fn}: duplicate (month, commodity, issue, article)")
    articles = sorted(set(df["article_url"]))
    _save(
        table, df, key, f"anec/{table}",
        clear=(
            f"DELETE FROM {table} WHERE article_url IN ({','.join('?' * len(articles))})",  # noqa: S608 — placeholders only
            tuple(articles),
        ),
    )


def save_brazil_export_projections(name: str, df: pd.DataFrame):
    """Write ANEC monthly export projections → 'brazil_export_projections' (Layer 38).

    A forecast — the starred month, shipped so far plus the line-up — written
    to its own table, never to brazil_port_flows or brazil_monthly_shipments.
    """
    del name
    _save_anec_monthly(
        "brazil_export_projections", _BRAZIL_EXPORT_PROJECTION_COLUMNS,
        ["month", "lineup_start", "lineup_end"], df,
    )


def save_brazil_monthly_shipments(name: str, df: pd.DataFrame):
    """Write ANEC's shipped month totals → 'brazil_monthly_shipments' (Layer 38)."""
    del name
    _save_anec_monthly("brazil_monthly_shipments", _BRAZIL_MONTHLY_SHIPMENT_COLUMNS, ["month"], df)


_NASS_FATS_OILS_COLUMNS = ["month_end", "item", "value", "withheld", "unit", "release_date"]


def save_nass_fats_oils(item: str, df: pd.DataFrame):
    """Write one NASS Fats & Oils item → 'nass_fats_oils' (Layer 39, #708).

    A plain upsert on (month_end, item): each release repeats the prior month
    and the year-ago month, and the newer release's figure and release date
    replace the stored ones. A withheld "(D)" cell arrives as value NaN with
    withheld True and is written as NULL / 1 — the schema refuses a NULL that
    is not flagged withheld, and a flagged cell that carries a number.
    """
    if df.empty:
        return
    df = df.copy()
    df["item"] = item
    df["month_end"] = _date(df["month_end"])
    df["release_date"] = _date(df["release_date"])
    df["withheld"] = df["withheld"].astype(bool).astype(int)
    missing = [c for c in _NASS_FATS_OILS_COLUMNS if c not in df.columns]
    if missing:
        raise ValueError(f"save_nass_fats_oils: frame missing columns {missing}")
    _save("nass_fats_oils", df[_NASS_FATS_OILS_COLUMNS], ["month_end", "item"], f"nass_fats_oils/{item}")


def save_sea_india_rates(series: str, df: pd.DataFrame):
    """Write SEA weekly comparative rates → 'sea_india_rates' (Layer 32).

    A plain upsert on (Date, series): a sheet re-read next run carries the
    same values (the fetcher withholds a date whose re-uploads disagree).
    """
    if df.empty:
        return
    df = df.copy()
    df["series"] = series
    df["Date"] = _date(df["Date"])
    _save(
        "sea_india_rates", df[["Date", "series", "value", "unit"]],
        ["Date", "series"], f"sea_india/{series}",
    )


_SOPA_COLUMNS = [
    "crop_year", "state", "fetched_date",
    "area_lakh_ha", "yield_kg_ha", "production_lakh_t",
]


def save_sopa_crop_estimates(name: str, df: pd.DataFrame):
    """Write SOPA's state-wise crop estimate → 'sopa_crop_estimates' (Layer 33).

    Upsert on (crop_year, state, fetched_date): a page re-read the same day
    rewrites the same rows, and a later day's reading adds its own — the
    page is overwritten in place upstream, so the reading date is the only
    identity a revision has. ``name`` is the fetcher's frame key
    (``kharif_<year>``) and is used for logging only; the year is a column.
    """
    if df.empty:
        return
    df = df.copy()
    df["fetched_date"] = _date(df["fetched_date"])
    missing = [c for c in _SOPA_COLUMNS if c not in df.columns]
    if missing:
        raise ValueError(f"save_sopa_crop_estimates: frame missing columns {missing}")
    _save(
        "sopa_crop_estimates", df[_SOPA_COLUMNS],
        ["crop_year", "state", "fetched_date"], f"sopa/{name}",
    )


# Layers 34/35 — frame name → (table, primary key, columns), spec §3.2.
_CYCLONE_RADII = [f"r{band}_{q}" for band in (34, 50, 64) for q in ("ne", "se", "sw", "nw")]
_CYCLONE_TABLES: dict[str, tuple[str, list[str], list[str]]] = {
    "status": (
        "cyclone_source_status", ["source", "Date"],
        ["source", "Date", "checked_at", "storms_listed", "storms_parsed",
         "products_absent", "index_last_modified", "attribution"],
    ),
    "storms": (
        "cyclone_storms", ["source", "storm_id", "issued_at"],
        ["source", "storm_id", "issued_at", "synoptic_at", "checked_at", "basin_prefix",
         "storm_number", "season", "name", "classification", "advisory", "lat", "lon",
         "vmax_kt", "max_tau_h", "track_state", "attribution"],
    ),
    "track": (
        "cyclone_track_points", ["source", "storm_id", "issued_at", "tau_h"],
        ["source", "storm_id", "issued_at", "tau_h", "lat", "lon", "vmax_kt",
         *_CYCLONE_RADII, "is_forecast"],
    ),
}
# A read track ('ok') has all of these; only an absent JTWC product may not.
_CYCLONE_OK_REQUIRED = ("lat", "lon", "vmax_kt", "max_tau_h", "synoptic_at")


def save_cyclone_frame(source: str, name: str, df: pd.DataFrame):
    """Write one cyclone frame (Layers 34/35) — spec §3.3.

    ``status`` and ``storms`` upsert. ``track`` is **window-replaced**: every
    stored point for ``source`` is deleted and the incoming frame inserted, in
    one transaction — and that runs on an *empty* frame too, so a source that
    answered "no storms" clears yesterday's tracks rather than leaving a
    dissipated storm on the map. A failed write rolls the delete back.

    Hard-fails (``ValueError``) on an unknown source, a row that says another
    source, a missing attribution, or a read track (``track_state = 'ok'``)
    with no position, wind, horizon or synoptic time.
    """
    if source not in CYCLONE_ATTRIBUTION:
        raise ValueError(
            f"save_cyclone_frame: unknown cyclone source {source!r} — "
            f"expected one of {sorted(CYCLONE_ATTRIBUTION)}"
        )
    if name not in _CYCLONE_TABLES:
        raise ValueError(f"save_cyclone_frame: unknown cyclone frame {name!r}")
    table, key, columns = _CYCLONE_TABLES[name]
    label = f"{table}/{source}"

    df = df.copy()
    if not df.empty:
        missing = [c for c in columns if c not in df.columns]
        if missing:
            raise ValueError(f"save_cyclone_frame({label}): frame is missing columns {missing}")
        others = sorted(set(df["source"].astype(str)) - {source})
        if others:
            raise ValueError(
                f"save_cyclone_frame({label}): rows say source {others}, saved as {source!r}"
            )
        if "attribution" in columns:
            attribution = df["attribution"]
            if attribution.isna().any() or (attribution.astype(str).str.strip() == "").any():
                raise ValueError(f"save_cyclone_frame({label}): every row must carry its attribution")
        if name == "storms":
            states = sorted(set(df["track_state"].astype(str)) - {"ok", "absent"})
            if states:
                raise ValueError(f"save_cyclone_frame({label}): unknown track_state {states}")
            read = df[df["track_state"] == "ok"]
            for column in _CYCLONE_OK_REQUIRED:
                if read[column].isna().any():
                    raise ValueError(
                        f"save_cyclone_frame({label}): a read track (track_state='ok') "
                        f"has no {column}"
                    )
        if name == "status":
            df["Date"] = _date(df["Date"])

    if name != "track":
        if df.empty:
            return
        _save(table, df[columns], key, label)
        return

    clear = ("DELETE FROM cyclone_track_points WHERE source = ?", (source,))
    if not df.empty:
        _save(table, df[columns], key, label, clear=clear)
        return
    # _save returns early on an empty frame, so the empty answer's clear runs here.
    with managed_connection(get_connection()) as conn:
        conn.execute("BEGIN")
        try:
            removed = conn.execute(*clear).rowcount
            conn.execute("COMMIT")
        except Exception:
            conn.execute("ROLLBACK")
            logger.error("Clearing %s failed — rolled back", label)
            raise
    if removed:
        logger.info("%s: no active storm — cleared %d stored track point(s)", label, removed)


_HAZARD_FLAG_COLUMNS = [
    "run_date", "place_id", "source", "storm_id", "state", "severity", "band_kt",
    "storm_name", "advisory", "issued_at", "first_arrival_tau_h", "first_arrival_at",
    "closest_km", "closest_tau_h", "place_lat", "place_lon", "legs",
]
_HAZARD_FLAG_KEY = ["run_date", "place_id", "source", "storm_id"]
_HAZARD_FLAG_PUBLISHED_STATES = ("flag", "watch")


def save_hazard_flags(rows: list[dict]) -> int:
    """Write what the site published → 'hazard_flags' (spec §3.2 / §7.4).

    Called from the site generator after the market pages render, never from
    a fetcher: the table records a *publication*, so only ``flag`` and
    ``watch`` rows belong here — a ``clear`` or ``not_covered`` place was not
    published as a hazard and is refused rather than stored as one. An empty
    list is a quiet day, not an error. ``INSERT OR REPLACE`` on the run date,
    so a second render of the same edition is idempotent.
    """
    if not rows:
        return 0
    df = pd.DataFrame(rows)
    missing = [c for c in _HAZARD_FLAG_COLUMNS if c not in df.columns]
    if missing:
        raise ValueError(f"save_hazard_flags: rows are missing columns {missing}")
    states = set(df["state"].astype(str))
    if not states <= set(_HAZARD_FLAG_PUBLISHED_STATES):
        raise ValueError(
            f"save_hazard_flags: only {_HAZARD_FLAG_PUBLISHED_STATES} are published flags, "
            f"got {sorted(states - set(_HAZARD_FLAG_PUBLISHED_STATES))}"
        )
    for column in ("legs", "severity", "run_date", "place_id", "source", "storm_id"):
        if df[column].isna().any() or (df[column].astype(str).str.strip() == "").any():
            raise ValueError(f"save_hazard_flags: every row needs a non-empty {column}")
    return _save("hazard_flags", df[_HAZARD_FLAG_COLUMNS], _HAZARD_FLAG_KEY, "hazard_flags")


def save_ocean_freight(route: str, df: pd.DataFrame):
    """Write GTR monthly ocean freight rates → 'ocean_freight_rates'.

    attribution is stamped per row rather than looked up at display time: the
    rate is assessed by O'Neil Commodity Consulting and only *republished* by
    USDA, and a surface that reads this beside the AMS Gulf bids would
    otherwise credit both to the same author.
    """
    if df.empty:
        return
    df = df.copy()
    df["route"] = route
    df["Date"] = _date(df["Date"])
    df["cadence"] = GTR_OCEAN_CADENCE
    df["quote_kind"] = GTR_OCEAN_QUOTE_KIND
    df["attribution"] = GTR_OCEAN_ATTRIBUTION
    _save(
        "ocean_freight_rates",
        df[["route", "Date", "rate_usd_mt", "cadence", "quote_kind", "attribution"]],
        ["route", "Date"],
        f"gtr_ocean_freight/{route}",
    )


def save_port_vessel_activity(port_region: str, df: pd.DataFrame):
    """Write GTR weekly vessel activity → 'port_vessel_activity'."""
    if df.empty:
        return
    df = df.copy()
    df["port_region"] = port_region
    df["week_ending"] = _date(df["week_ending"])
    df["unit"] = GTR_VESSEL_UNIT
    df["cadence"] = GTR_VESSEL_CADENCE
    df["attribution"] = GTR_VESSEL_ATTRIBUTION
    _save(
        "port_vessel_activity",
        df[[
            "port_region", "week_ending", "loading", "waiting_to_load",
            "in_port", "loaded_7day", "due_10day", "unit", "cadence",
            "attribution",
        ]],
        ["port_region", "week_ending"],
        f"gtr_vessels/{port_region}",
    )


def save_export_sales(commodity: str, df: pd.DataFrame):
    """Write weekly export sales → 'export_sales'."""
    if df.empty:
        return
    df = df.copy()
    df["commodity"] = commodity
    if "week_ending" in df.columns:
        df["week_ending"] = _date(df["week_ending"])
    df = _str_cols(df, "country", "unit")
    _save("export_sales", df[[
        "commodity", "week_ending", "country", "net_sales",
        "weekly_exports", "accumulated_exports", "outstanding_sales", "unit",
    ]], ["commodity", "week_ending", "country"], f"export_sales/{commodity}")


def save_forward_curve(commodity: str, df: pd.DataFrame):
    """Write forward curve → 'forward_curve'. Stamps fetched_date with today UTC.

    observation_date is the fetcher's — the session the whole curve was read
    at — and is never derived from the clock here.

    A curve **replaces** whatever this commodity already had under the same
    fetched_date rather than merging into it. INSERT OR REPLACE alone leaves a
    leg from an earlier run on the same day standing, because the key is
    (commodity, contract_month, fetched_date) and a leg the newer run did not
    fetch is never touched. That is not hypothetical: the committed history for
    2026-08-11 carries seven Soybean legs, six stamped that session by the run
    that added the current delivery month and ``ZSN27.CBT`` left over from the
    earlier one, undated. A curve is a snapshot of one moment, so a partial
    merge of two snapshots is not a curve — and the stale leg is invisible,
    since it has the right key and a plausible price (Phase 3).
    """
    if df.empty:
        return
    df = df.copy()
    df["commodity"] = commodity
    fetched_date = datetime.now(timezone.utc).strftime("%Y-%m-%d")
    df["fetched_date"] = fetched_date
    df = _str_cols(df, "contract_month", "label", "ticker")
    # Kept nullable rather than "" — a curve stored without an observation
    # date must read as "never learned", not as a blank date.
    df["observation_date"] = (
        df["observation_date"].map(lambda v: None if pd.isna(v) else str(v))
        if "observation_date" in df.columns else None
    )
    # Volume is per-contract and the provider does give it; open interest is
    # not published by any source this project ingests and is written NULL
    # rather than zero — "never learned" and "none traded" are different facts.
    for column in ("volume", "open_interest"):
        if column not in df.columns:
            df[column] = None
    _replace_curve_snapshot(commodity, fetched_date)
    _save(
        "forward_curve",
        df[["commodity", "contract_month", "label", "ticker", "close",
            "observation_date", "volume", "open_interest", "fetched_date"]],
        ["commodity", "contract_month", "fetched_date"],
        f"forward_curve/{commodity}",
    )


def _replace_curve_snapshot(commodity: str, fetched_date: str) -> None:
    """Clear this commodity's rows for one fetched_date before rewriting them."""
    with managed_connection(get_connection()) as conn:
        cursor = conn.execute(
            "DELETE FROM forward_curve WHERE commodity = ? AND fetched_date = ?",
            (commodity, fetched_date),
        )
        removed = cursor.rowcount if cursor.rowcount is not None else 0
        if removed:
            logger.info(
                "forward_curve/%s: cleared %d leg(s) already stored for %s before rewriting "
                "this run's snapshot",
                commodity, removed, fetched_date,
            )


def repair_forward_curve(
    today: date | None = None, lookback_days: int = FORWARD_CURVE_REPAIR_LOOKBACK_DAYS
) -> dict[str, int]:
    """Correct stored curve legs that were captured before their bar was final.

    B47 (#622). Yahoo's futures bar labelled D is final only at 00:00 New York
    on D+1; until the guard learned that, a run in the evening stored D's last
    trade or the live overnight print as D's close. ``forward_curve`` is keyed
    by ``fetched_date``, so such a leg was written once and never re-read.
    ``contract_bars`` (Layer 11b) re-fetches every listed contract in full each
    daily run, so it holds the bar Yahoo finished. This copies that bar's close
    and volume onto the leg of the same ticker and the same session — the
    value the leg always claimed to be — and touches nothing else.

    A bar is used only when it is **provably final**: the settlement guard's
    rule for the ticker's venue (``fetchers._settlement.exchange_rule_for``)
    had finished it by 00:00 UTC on its own ``fetched_date``, the earliest
    instant that read can have been. For CBOT and CME that is "fetched at
    least two days after the session" — 00:00 UTC on D+2 is after New York
    midnight on D+1 in both seasons. For ICE US cotton and sugar it is later,
    New York midnight ending the next weekday (B48 #626): a Friday ICE bar
    fetched on the Sunday passes the CBOT test and was revised on the Monday.

    A snapshot (one commodity, one ``fetched_date``) is repaired whole or not
    at all (invariant 8). Repairing some legs and not others would leave an
    overnight move between them reading as curve structure. A leg without an
    ``observation_date`` never said which session it was, so it is never
    matched to one — and a snapshot holding such a leg, or legs on two
    observation dates, is not one session and is left whole. A final bar
    without a volume corrects the close and keeps the leg's own volume
    (NULL is "never learned", invariant 2).

    ``lookback_days`` bounds which snapshots are revisited, counting back
    from ``today`` (UTC) by ``fetched_date``. Returns repaired legs per
    commodity; a leg that already equals its final bar is not counted.
    Idempotent: a second call repairs nothing.
    """
    if lookback_days < 1:
        raise ValueError(f"forward_curve repair lookback must be >= 1 day, got {lookback_days}")
    today = today or datetime.now(timezone.utc).date()
    since = (today - timedelta(days=lookback_days)).isoformat()
    with managed_connection(get_connection()) as conn:
        legs = conn.execute(
            """
            SELECT fc.commodity, fc.fetched_date, fc.contract_month, fc.ticker,
                   fc.observation_date, fc.close, fc.volume,
                   cb.Close, COALESCE(cb.Volume, fc.volume),
                   cb.Date, cb.fetched_date
              FROM forward_curve fc
              LEFT JOIN contract_bars cb
                ON cb.ticker = fc.ticker AND cb.Date = fc.observation_date
             WHERE fc.fetched_date >= ?
             ORDER BY fc.commodity, fc.fetched_date, fc.contract_month
            """,
            (since,),
        ).fetchall()
        snapshots: dict[tuple[str, str], list[tuple]] = {}
        for leg in legs:
            # leg[9] becomes "the bar is provably final" — the guard's own
            # venue rule, never a second statement of it here.
            final = leg[9] is not None and _bar_provably_final(leg[3], leg[9], leg[10])
            snapshots.setdefault((leg[0], leg[1]), []).append((*leg[:9], final))

        repaired: dict[str, int] = {}
        for (commodity, fetched), snapshot in snapshots.items():
            changed = [
                leg for leg in snapshot
                if leg[9] and (leg[5] != leg[7] or leg[6] != leg[8])
            ]
            if not changed:
                continue
            # The whole-or-nothing rule is judged over every leg of the
            # snapshot, dated or not: an undated leg (it never said which
            # session it was) or a second observation date means the
            # snapshot is not one session to correct (invariant 8).
            observed = {leg[4] for leg in snapshot}
            if len(observed) != 1 or None in observed:
                logger.warning(
                    "forward_curve/%s fetched %s: %d leg(s) differ from their final bar but "
                    "the snapshot is not repaired — its legs carry observation dates %s, "
                    "not one session",
                    commodity, fetched, len(changed),
                    ", ".join(sorted(str(d) for d in observed)),
                )
                continue
            unproven = [leg[3] for leg in snapshot if not leg[9]]
            if unproven:
                logger.warning(
                    "forward_curve/%s fetched %s: %d leg(s) differ from their final bar but "
                    "the snapshot is not repaired — %s ha%s no provably final bar for "
                    "observation %s, and a part-repaired curve is not one session",
                    commodity, fetched, len(changed), ", ".join(unproven),
                    "s" if len(unproven) == 1 else "ve", snapshot[0][4],
                )
                continue
            conn.executemany(
                "UPDATE forward_curve SET close = ?, volume = ? "
                "WHERE commodity = ? AND fetched_date = ? AND contract_month = ?",
                [(leg[7], leg[8], commodity, fetched, leg[2]) for leg in changed],
            )
            repaired[commodity] = repaired.get(commodity, 0) + len(changed)
            logger.warning(
                "forward_curve/%s fetched %s: repaired %d leg(s) to the final bar of "
                "observation %s (captured before Yahoo finished it, B47 #622): %s",
                commodity, fetched, len(changed), snapshot[0][4],
                ", ".join(f"{leg[3]} {leg[5]} -> {leg[7]}" for leg in changed),
            )
    return repaired


def _bar_provably_final(ticker: str, session: str, fetched_date: str) -> bool:
    """Was this ``contract_bars`` row read after its venue finished the bar?

    ``fetched_date`` is a UTC date, so the earliest the read can have been is
    00:00 UTC that day; the bar is provably final only if the settlement
    guard's rule for the ticker's venue finished it by then. For CBOT/CME
    that is "fetched at least two days after the session"; for ICE US it is
    later (B48 #626).
    """
    from fetchers._settlement import exchange_rule_for

    read_no_earlier_than = datetime.combine(date.fromisoformat(fetched_date), time(0), tzinfo=timezone.utc)
    return exchange_rule_for(ticker).final_at(date.fromisoformat(session)) <= read_no_earlier_than


def save_contract_bars(commodity: str, df: pd.DataFrame):
    """Write named-contract daily bars → 'contract_bars' (Layer 11b).

    Plain INSERT OR REPLACE upsert on (ticker, Date) — this table
    *accumulates*: a re-fetch of a listed contract rewrites the same
    history plus one new bar, and an expired contract's rows are never
    touched again (Yahoo no longer serves the symbol; the row here is the
    only copy). No snapshot-replace like forward_curve — bars are keyed by
    session, not by fetch, so two runs on one day agree by construction.
    Open/High/Low/Volume default to None — "never learned", never zero.
    """
    if df.empty:
        return
    df = df.copy()
    df["commodity"] = commodity
    df["fetched_date"] = datetime.now(timezone.utc).strftime("%Y-%m-%d")
    df = _str_cols(df, "ticker", "contract_month", "Date")
    for optional in ("Open", "High", "Low", "Volume"):
        if optional not in df.columns:
            df[optional] = None
    _save(
        "contract_bars",
        df[["commodity", "ticker", "contract_month", "Date",
            "Open", "High", "Low", "Close", "Volume", "fetched_date"]],
        ["ticker", "Date"],
        f"contract_bars/{commodity}",
    )


def save_dce_futures_data(commodity: str, df: pd.DataFrame):
    """Write DCE futures → 'dce_futures'."""
    if df.empty:
        return
    df = df.copy()
    df["commodity"] = commodity
    df["Date"] = _date(df["Date"])
    _save("dce_futures", df[[
        "commodity", "Date", "Open", "High", "Low", "Close",
        "Volume", "Open_Interest", "Settle",
    ]], ["commodity", "Date"], f"dce_futures/{commodity}")


def save_dce_contract_bars(commodity: str, df: pd.DataFrame):
    """Write named-month DCE crush legs → 'dce_contract_bars' (B29 #503).

    Upsert on (contract, Date), like contract_bars: bars are keyed by session,
    so two runs on one day agree by construction.
    """
    if df.empty:
        return
    df = df.copy()
    df["commodity"] = commodity
    df["Date"] = _date(df["Date"])
    _save("dce_contract_bars", df[[
        "commodity", "contract", "delivery_month", "Date", "Open", "High", "Low",
        "Close", "Volume", "Open_Interest", "Settle",
    ]], ["contract", "Date"], f"dce_contract_bars/{commodity}")


def save_wasde(commodity_key: str, df: pd.DataFrame):
    """Write WASDE forecast → 'wasde'.

    commodity_key (e.g., 'SOYBEANS/PRODUCTION') is used as a fallback when
    source columns commodity_desc / statisticcat_desc are missing or NaN.
    """
    if df.empty:
        return
    df = df.copy()
    parts = commodity_key.split("/")
    c_default = parts[0] if parts else ""
    a_default = parts[-1] if len(parts) > 1 else c_default
    df["commodity"] = (df["commodity_desc"] if "commodity_desc" in df.columns
                       else pd.Series([c_default] * len(df), index=df.index))
    df["attribute"] = (df["statisticcat_desc"] if "statisticcat_desc" in df.columns
                       else pd.Series([a_default] * len(df), index=df.index))
    df["commodity"] = df["commodity"].fillna(c_default).astype(str)
    df["attribute"] = df["attribute"].fillna(a_default).astype(str)
    df["year"] = df.get("year", pd.Series([""] * len(df), index=df.index)).fillna("").astype(str)
    df["value"] = df.get("Value")
    df["unit"] = df.get("unit_desc", pd.Series([""] * len(df), index=df.index)).fillna("").astype(str)
    df["reference_period"] = df.get(
        "reference_period_desc", pd.Series([""] * len(df), index=df.index)
    ).fillna("").astype(str)
    _save("wasde", df[["commodity", "year", "attribute", "value", "unit", "reference_period"]],
          ["commodity", "year", "attribute", "reference_period"], f"wasde/{commodity_key}")


def save_inspections(commodity: str, df: pd.DataFrame):
    """Write export inspections → 'inspections'."""
    if df.empty:
        return
    df = df.copy()
    df["commodity"] = commodity
    if "week_ending" in df.columns:
        df["week_ending"] = _date(df["week_ending"])
    _save("inspections", df[["commodity", "week_ending", "inspections_mt"]],
          ["commodity", "week_ending"], f"inspections/{commodity}")


def save_port_flows(df: pd.DataFrame):
    """Write AMS port-area export inspections → 'inspection_port_flows'."""
    if df.empty:
        return
    df = df.copy()
    if "week_ending" in df.columns:
        df["week_ending"] = _date(df["week_ending"])
    df = _str_cols(df, "region", "port_area", "commodity")
    _save(
        "inspection_port_flows",
        df[["week_ending", "region", "port_area", "commodity", "inspections_mt"]],
        ["week_ending", "region", "port_area", "commodity"],
        "inspection_port_flows",
    )


def save_inspection_destinations(df: pd.DataFrame):
    """Write AMS destination-country export inspections → 'inspection_destinations'."""
    if df.empty:
        return
    df = df.copy()
    if "week_ending" in df.columns:
        df["week_ending"] = _date(df["week_ending"])
    df = _str_cols(df, "region", "country", "commodity")
    _save(
        "inspection_destinations",
        df[["week_ending", "region", "country", "commodity", "inspections_mt"]],
        ["week_ending", "region", "country", "commodity"],
        "inspection_destinations",
    )


def save_argentina_fob(df: pd.DataFrame):
    """Write MAGyP official Argentina FOB prices → 'argentina_fob'."""
    if df.empty:
        return
    df = df.copy()
    # Both band ends are key columns (B40 #541): _str_cols would turn a
    # missing one into "", a band MAGyP never printed.
    for col in ("ship_from", "ship_to"):
        if col not in df.columns or (df[col].isna() | (df[col].astype(str).str.strip() == "")).any():
            raise ValueError(f"argentina_fob: blank {col} — a band needs both ends")
    if "date" in df.columns:
        df["date"] = _date(df["date"])
    df = _str_cols(df, "product", "position", "ship_from", "ship_to")
    _save(
        "argentina_fob",
        df[list(_ARGENTINA_FOB_COLUMNS)],
        list(_ARGENTINA_FOB_KEY),
        "argentina_fob",
    )


def save_gulf_bids(df: pd.DataFrame):
    """Write AMS CIF Gulf export bids → 'gulf_bids'."""
    if df.empty:
        return
    df = df.copy()
    if "report_date" in df.columns:
        df["report_date"] = _date(df["report_date"])
    df = _str_cols(df, "commodity", "location", "delivery", "sale_type", "freight")
    # AMS leaves the change columns blank on some deliveries (#190) — those
    # stay NULL rather than becoming an empty string that reads as a value.
    for col in ("basis_change", "price_change"):
        if col not in df.columns:
            df[col] = None
        df[col] = df[col].where(df[col].notna(), None)
    # A frame predating the split-contract column (#196) quotes both legs
    # against the same contract by construction — carry the low leg across.
    if "futures_month_high" not in df.columns:
        df["futures_month_high"] = df.get("futures_month")
    _save(
        "gulf_bids",
        df[[
            "report_date", "commodity", "location", "delivery", "sale_type",
            "basis_low", "basis_high", "futures_month", "futures_month_high",
            "basis_change",
            "price_change", "price_low", "price_high", "average", "year_ago",
            "freight",
        ]],
        ["report_date", "commodity", "location", "delivery"],
        "gulf_bids",
    )


def save_processor_cash(_name: str, df: pd.DataFrame):
    """Write AMS 3511 US processor cash oil and meal → 'us_processor_cash'.

    cadence and quote_kind are stamped per row like Layers 22 and 26: a weekly
    processor *ask* shares a USD/MT axis with daily board closes on the CBOT
    page, and the label has to travel with the number to survive that.
    """
    if df.empty:
        return
    df = df.copy()
    for col in ("week_end", "week_start"):
        df[col] = _date(df[col])
    df["cadence"] = PROCESSOR_CASH_CADENCE
    df["quote_kind"] = PROCESSOR_CASH_QUOTE_KIND
    for col in ("futures_month_low", "futures_month_high"):
        df[col] = df[col].astype(object).where(df[col].notna(), None)
    _save(
        "us_processor_cash",
        df[[
            "week_end", "commodity", "location", "freight", "trans_mode",
            "week_start", "published_at", "sale_type", "protein",
            "price_low", "price_high", "price_avg", "price_unit",
            "basis_low", "basis_high", "basis_unit",
            "futures_month_low", "futures_month_high", "cadence", "quote_kind",
        ]],
        ["week_end", "commodity", "location", "freight", "trans_mode"],
        "us_processor_cash",
    )


def save_eia_data(series_name: str, df: pd.DataFrame):
    """Write EIA energy → 'eia_energy'."""
    if df.empty:
        return
    df = df.copy()
    df["series_name"] = series_name
    if "Date" in df.columns:
        df["Date"] = _date(df["Date"])
    df = _str_cols(df, "unit")
    _save("eia_energy", df[["series_name", "Date", "value", "unit"]],
          ["series_name", "Date"], f"eia/{series_name}")


def save_epa_rfs(key: str, df: pd.DataFrame):
    """Write one Layer 29 key → rin_generation | rin_prices | rfs_rvo.

    None of these tables is in HISTORY_TABLES: the generation file and the
    Qlik app both re-serve their whole history on every fetch, and the RVOs
    come from config, so a fresh CI database rebuilds all three.
    """
    if df.empty:
        return
    df = df.copy()
    if key == "rin_generation":
        df["Date"] = _date(df["Date"])
        _save(
            "rin_generation",
            df[["d_code", "Date", "rins", "batch_volume_gal", "preliminary", "attribution"]],
            ["d_code", "Date"],
            "epa_rfs/rin_generation",
        )
    elif key == "rin_prices":
        df["Date"] = _date(df["Date"])
        df["unit"] = "USD/RIN"
        _save(
            "rin_prices",
            df[["d_code", "Date", "price_usd_per_rin", "rins_in_average", "unit", "attribution"]],
            ["d_code", "Date"],
            "epa_rfs/rin_prices",
        )
    elif key == "rvo":
        _save(
            "rfs_rvo",
            df[[
                "compliance_year", "category", "base_rins", "sre_reallocation_rins",
                "total_rins", "epa_reported_rins", "unit", "rule_status",
                "rule_citation", "rule_published", "rule_effective", "attribution",
            ]],
            ["compliance_year", "category"],
            "epa_rfs/rvo",
        )
    else:
        raise ValueError(f"unknown epa_rfs key {key!r}")


def save_brazil_estimates(df: pd.DataFrame):
    """Write CONAB estimates → 'brazil_estimates'."""
    if df.empty:
        return
    df = df.copy()
    df = _str_cols(df, "source", "commodity", "crop_year", "attribute", "unit", "report_date")
    df["source"] = df["source"].replace("", "CONAB")
    _save(
        "brazil_estimates",
        df[["source", "commodity", "crop_year", "attribute", "value", "unit", "report_date"]],
        ["source", "commodity", "crop_year", "attribute", "report_date"],
        "brazil_estimates",
    )


def save_india_domestic(commodity: str, df: pd.DataFrame):
    """Write India domestic soy prices (INR/MT) → 'india_domestic_prices'.

    Serves the mandi (Agmarknet) series since 2026-08; the retired NCDEX
    rows share the table under their own commodity keys, never spliced.
    ``arrivals_mt`` (the day's total tonnes) is NULL when the frame has none,
    and so is ``filling`` (#621: 1 = the publisher was still filling the day
    when it was read) — never learned, not "complete".
    """
    if df.empty:
        return
    df = df.copy()
    df["commodity"] = commodity
    if "Date" in df.columns:
        df["Date"] = _date(df["Date"])
    if "Unit" in df.columns:
        df["unit"] = df["Unit"].fillna("INR/MT").astype(str)
    else:
        df["unit"] = "INR/MT"
    if "arrivals_mt" not in df.columns:
        df["arrivals_mt"] = float("nan")
    if "filling" not in df.columns:
        df["filling"] = pd.NA
    _save("india_domestic_prices",
          df[["Date", "commodity", "Open", "High", "Low", "Close", "Volume", "unit",
              "arrivals_mt", "filling"]],
          ["Date", "commodity"], f"india_domestic/{commodity}")


def save_brazil_spot(commodity: str, df: pd.DataFrame):
    """Write Brazil domestic spot (BRL/MT) → 'brazil_spot_prices'.

    Shared by three layers, not CEPEA-only (#313): CEPEA ESALQ, AgRural FOB
    and CONAB farmgate rows all land here, each under its own commodity key —
    the key is what keeps the series apart, so a caller must never write two
    sources under one key. Renames price_brl_mt → price_brl.
    """
    if df.empty:
        return
    df = df.copy()
    df["commodity"] = commodity
    if "Date" in df.columns:
        df["Date"] = _date(df["Date"])
    if "price_brl_mt" in df.columns:
        df["price_brl"] = df["price_brl_mt"]
    if "Unit" in df.columns:
        df["unit"] = df["Unit"].fillna("BRL/MT").astype(str)
    else:
        df["unit"] = "BRL/MT"
    _save("brazil_spot_prices", df[["Date", "commodity", "price_brl", "unit"]],
          ["Date", "commodity"], f"brazil_spot/{commodity}")


def save_nigeria_spot(commodity: str, df: pd.DataFrame):
    """Write AFEX Nigeria reference prices (NGN/MT) → 'nigeria_spot_prices'."""
    if df.empty:
        return
    df = df.copy()
    df["commodity"] = commodity
    if "Date" in df.columns:
        df["Date"] = _date(df["Date"])
    if "price_ngn_mt" in df.columns:
        df["price_ngn"] = df["price_ngn_mt"]
    if "Unit" in df.columns:
        df["unit"] = df["Unit"].fillna("NGN/MT").astype(str)
    else:
        df["unit"] = "NGN/MT"
    _save("nigeria_spot_prices", df[["Date", "commodity", "price_ngn", "unit"]],
          ["Date", "commodity"], f"nigeria_spot/{commodity}")


def save_safex(commodity: str, df: pd.DataFrame):
    """Write JSE SAFEX (ZAR/MT) → 'safex_prices'."""
    if df.empty:
        return
    df = df.copy()
    df["commodity"] = commodity
    if "Date" in df.columns:
        df["Date"] = _date(df["Date"])
    if "Unit" in df.columns:
        df["unit"] = df["Unit"].fillna("ZAR/MT").astype(str)
    else:
        df["unit"] = "ZAR/MT"
    if "Contract" in df.columns:
        df["contract"] = df["Contract"]
    elif "contract" not in df.columns:
        df["contract"] = None
    _save("safex_prices", df[["Date", "commodity", "Close", "Volume", "unit", "contract"]],
          ["Date", "commodity"], f"safex/{commodity}")


_JSE_MTM_CURVE_COLUMNS = [
    "Date", "commodity", "contract", "contract_month", "mtm", "change", "bid", "offer",
    "high", "low", "volume", "open_interest", "headline", "unit", "quote_kind", "section",
]


def save_jse_mtm(commodity: str, df: pd.DataFrame):
    """Write Layer 18b (the JSE MTM file, ZAR/MT) → 'jse_mtm_curve' + 'jse_mtm_prices'.

    Every month goes to the curve, keyed (Date, commodity, contract); the
    month flagged ``headline`` (largest open interest, fetchers.jse_mtm) goes
    to the prices table the South Africa page reads, keyed (Date, commodity).
    A frame missing a parsed column is refused rather than stored with gaps.
    """
    if df.empty:
        return
    missing = [c for c in _JSE_MTM_CURVE_COLUMNS if c not in df.columns]
    if missing:
        raise ValueError(f"jse_mtm_curve: frame lacks column(s) {missing}")
    df = df.copy()
    if set(df["commodity"]) != {commodity}:
        raise ValueError(f"jse_mtm_curve: frame for {commodity!r} carries {sorted(set(df['commodity']))}")
    df["Date"] = _date(df["Date"])
    _save("jse_mtm_curve", df[_JSE_MTM_CURVE_COLUMNS], ["Date", "commodity", "contract"], f"jse_mtm/{commodity}")
    head = df[df["headline"] == 1].rename(columns={"mtm": "Close", "volume": "Volume"})
    if head.duplicated(["Date"]).any():
        raise ValueError(f"jse_mtm_prices: two headline months for {commodity} on one session")
    _save(
        "jse_mtm_prices",
        head[["Date", "commodity", "Close", "Volume", "open_interest", "contract", "unit", "quote_kind"]],
        ["Date", "commodity"], f"jse_mtm_head/{commodity}",
    )


_MATIF_COLUMNS = [
    "Date", "contract_month", "isin", "firds_name", "expiry_date",
    "open", "high", "low", "last", "vwap", "lots", "trade_count", "last_trade_at",
    "off_book_trades", "off_book_lots", "cancelled_trades", "currency", "unit", "quote_kind",
]


def save_matif_futures(contract: str, df: pd.DataFrame):
    """Write Layer 37 ECO session rows (EUR/t, last traded) → 'matif_futures'.

    A plain upsert on (Date, contract_month): a session re-read from the
    PREVIOUS_TRADING_DAY file next run carries the same prints. Exported to
    data/history/ through pipeline.history.HISTORY_TABLES while
    config.MATIF_PUBLISH is True.
    """
    if df.empty:
        return
    df = df.copy()
    df["Date"] = _date(df["Date"])
    for col, default in (("currency", "EUR"), ("unit", "EUR/t"), ("quote_kind", MATIF_QUOTE_KIND)):
        if col not in df.columns:
            df[col] = default
    missing = [c for c in _MATIF_COLUMNS if c not in df.columns]
    if missing:
        raise ValueError(f"matif_futures: frame lacks column(s) {missing}")
    _save("matif_futures", df[_MATIF_COLUMNS], ["Date", "contract_month"], f"matif/{contract}")


_SAGIS_COLUMNS = [
    "commodity", "season_year", "week_number", "week_end", "season_status",
    "first_published", "adjustments", "week_total", "unit",
]


def save_sagis_deliveries(commodity: str, df: pd.DataFrame):
    """Write SAGIS weekly producer deliveries (MT) → 'sagis_deliveries'.

    INSERT OR REPLACE on (commodity, season_year, week_number) is load-
    bearing here, not just re-run safety: SAGIS revises past weeks for
    months — a closed season's `adjustments` keep moving — so every run
    legitimately rewrites rows it has already stored.
    """
    if df.empty:
        return
    df = df.copy()
    df["commodity"] = commodity
    if "unit" not in df.columns:
        df["unit"] = "MT"
    if "week_end" in df.columns:
        # The cleaner hands back a Timestamp column; SQLite takes ISO text.
        df["week_end"] = _date(df["week_end"])
    missing = [c for c in _SAGIS_COLUMNS if c not in df.columns]
    if missing:
        raise ValueError(f"save_sagis_deliveries: frame missing columns {missing}")
    _save("sagis_deliveries", df[_SAGIS_COLUMNS],
          ["commodity", "season_year", "week_number"], f"sagis/{commodity}")


_SAGIS_SMD_COLUMNS = [
    "commodity", "season_year", "month_number", "month_end", "report_month",
    "opening_stock", "deliveries", "imports", "processed_total",
    "processed_human", "processed_feed", "processed_oil_oilcake",
    "withdrawn_by_producers", "released_to_end_consumers", "seed_for_planting",
    "exports_whole", "exports_border_posts", "exports_harbours",
    "sundries_net_dispatches", "sundries_surplus_deficit", "unutilised_stock",
    "stock_storers_traders", "stock_processors", "products_exported",
    "products_exported_africa", "products_exported_other", "unit",
]


def save_sagis_smd(commodity: str, df: pd.DataFrame):
    """Write SAGIS monthly soybean supply & demand (MT) → 'sagis_supply_demand'.

    INSERT OR REPLACE on (commodity, season_year, month_number) is load-
    bearing, as it is for Layer 23: SAGIS revises months for a year or more
    after the fact — a month first published as preliminary is restated in
    later reports, and closed seasons keep moving — so every run legitimately
    rewrites rows it has already stored. `report_month` records which vintage
    the stored numbers came from.
    """
    if df.empty:
        return
    df = df.copy()
    df["commodity"] = commodity
    if "unit" not in df.columns:
        df["unit"] = "MT"
    for col in ("month_end", "report_month"):
        if col in df.columns:
            # The cleaner hands back Timestamp columns; SQLite takes ISO text.
            df[col] = _date(df[col])
    missing = [c for c in _SAGIS_SMD_COLUMNS if c not in df.columns]
    if missing:
        raise ValueError(f"save_sagis_smd: frame missing columns {missing}")
    _save("sagis_supply_demand", df[_SAGIS_SMD_COLUMNS],
          ["commodity", "season_year", "month_number"], f"sagis_smd/{commodity}")


_CEC_COLUMNS = [
    "commodity", "season_year", "release_date", "estimate_kind",
    "forecast_seq", "forecast_label", "area_ha", "production_t", "unit",
    "source_url",
]


def save_cec_estimates(commodity: str, df: pd.DataFrame):
    """Write CEC South Africa crop estimates → 'cec_estimates'.

    One row per release per season, so the revision path is kept rather than
    collapsed to a current estimate. The upsert key includes release_date:
    re-reading the same PDF rewrites the same row, and a *new* release adds
    one — a report is never edited in place upstream.
    """
    if df.empty:
        return
    df = df.copy()
    df["commodity"] = commodity
    if "unit" not in df.columns:
        df["unit"] = "MT"
    missing = [c for c in _CEC_COLUMNS if c not in df.columns]
    if missing:
        raise ValueError(f"save_cec_estimates: frame missing columns {missing}")
    _save("cec_estimates", df[_CEC_COLUMNS],
          ["commodity", "season_year", "release_date"], f"cec/{commodity}")


# --- Briefing archive -------------------------------------------------------


def save_briefing(
    briefing_date: str,
    text: str,
    signals: list[dict] | None = None,
    snapshot: dict[str, Any] | None = None,
) -> None:
    """Archive a generated briefing. INSERT OR REPLACE keyed on briefing_date.

    `signals` and `snapshot` are serialized to JSON with `default=str` so
    pandas Timestamps and numpy scalars survive without a custom encoder.
    """
    if not briefing_date or not text:
        raise ValueError("briefing_date and text are required")
    signals_json = json.dumps(signals or [], default=str)
    snapshot_json = json.dumps(snapshot or {}, default=str)
    generated_at = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S")
    with managed_connection(get_connection()) as conn:
        conn.execute(
            """INSERT OR REPLACE INTO briefings
               (briefing_date, text, signals_json, snapshot_json, generated_at)
               VALUES (?, ?, ?, ?, ?)""",
            (briefing_date, text, signals_json, snapshot_json, generated_at),
        )
    logger.info("Archived briefing for %s (%d signals)", briefing_date, len(signals or []))


def save_origin_ranking(rows: list[dict[str, Any]]) -> int:
    """Archive one origin comparison, one row per origin. Returns rows written.

    Stored rather than re-derived for the same reason the briefing is: the
    ranking is a function of that morning's database *and* of the assumption
    file as it stood at the time, and an expired freight assumption leaves the
    working set by design. "What did we say on the 12th, and what did we say it
    on" is unanswerable from any source once the day has passed.

    Unrankable rows are written with ``rank = NULL``. That is a result — an
    origin quoted for the wrong window is a fact about that day's market — and
    dropping them would leave the history claiming an origin was silent when it
    was merely offering something else.
    """
    if not rows:
        return 0
    required = {
        "run_date", "destination", "window_start", "window_end", "origin",
        "comparability", "confidence", "freshness", "method_version",
        "assumption_set_id", "input_digest",
    }
    for row in rows:
        missing = required - row.keys()
        if missing:
            raise ValueError(f"origin ranking row missing {sorted(missing)}")
    generated_at = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S")
    columns = (
        "run_date", "destination", "window_start", "window_end", "origin", "rank",
        "landed_usd_mt", "fob_usd_mt", "origin_usd_mt", "comparability", "confidence",
        "freshness", "observation_date", "shipment_window", "incoterm", "quote_kind",
        "method_version", "assumption_set_id", "input_digest", "snapshot_json",
        "generated_at",
    )
    payload = [
        tuple(
            json.dumps(row[column], default=str)
            if column == "snapshot_json" and not isinstance(row.get(column), (str, type(None)))
            else (generated_at if column == "generated_at" else row.get(column))
            for column in columns
        )
        for row in rows
    ]
    with managed_connection(get_connection()) as conn:
        conn.executemany(
            f"INSERT OR REPLACE INTO origin_rankings ({','.join(columns)}) "  # noqa: S608 - fixed column list
            f"VALUES ({','.join('?' * len(columns))})",
            payload,
        )
    logger.info("Archived origin ranking: %d row(s)", len(payload))
    return len(payload)


def save_opportunity_detections(rows: list[dict[str, Any]]) -> int:
    """Archive one run's opportunity detections, one row per identity.

    Written for the same reason the origin ranking is — a detection is a
    function of that morning's database and of an assumption file that expires
    by design — plus one that is specific to this phase: the archive is what
    makes an opportunity **id stable**. The id is derived from the identity and
    the date it was FIRST seen, so without a persisted history a fresh CI
    database would mint a new id every morning and silently break the link to
    the trader's own workflow file.

    Nothing a person typed is accepted here. ``status``, ``owner``, ``notes``,
    contact dates and outcomes live only in the local workflow directory; a row
    carrying any of them is a programming error and is rejected rather than
    stored, because a private note in a git-committed table is a leak that no
    template check would catch.
    """
    if not rows:
        return 0
    required = {
        "run_date", "identity", "opportunity_id", "rule_id", "ladder", "product",
        "first_detected_on", "expires_on", "confidence", "method_version",
    }
    forbidden = {"status", "owner", "notes", "contacted_on", "next_action", "feedback", "audit"}
    for row in rows:
        missing = required - row.keys()
        if missing:
            raise ValueError(f"opportunity detection row missing {sorted(missing)}")
        leaked = forbidden & row.keys()
        if leaked:
            raise ValueError(
                f"opportunity detection row carries private workflow field(s) {sorted(leaked)} — "
                "the detection archive is public by construction and must never hold them"
            )
    generated_at = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S")
    columns = (
        "run_date", "identity", "opportunity_id", "rule_id", "ladder", "product",
        "origin", "destination", "window_start", "first_detected_on", "expires_on",
        "confidence", "composite_score", "blocker_codes", "score_json", "snapshot_json",
        "method_version", "generated_at",
    )
    payload = [
        tuple(
            json.dumps(row[column], default=str)
            if column in ("score_json", "snapshot_json")
            and not isinstance(row.get(column), (str, type(None)))
            else (generated_at if column == "generated_at" else row.get(column))
            for column in columns
        )
        for row in rows
    ]
    with managed_connection(get_connection()) as conn:
        conn.executemany(
            f"INSERT OR REPLACE INTO opportunity_detections ({','.join(columns)}) "  # noqa: S608 - fixed column list
            f"VALUES ({','.join('?' * len(columns))})",
            payload,
        )
    logger.info("Archived opportunity detections: %d row(s)", len(payload))
    return len(payload)


# --- Freshness tracking (special-case: bespoke SQL) -------------------------


def save_freshness(
    layer_name: str,
    rows_fetched: int = 0,
    status: str = "success",
    keys_returned: int | None = None,
    keys_expected: int | None = None,
    clock: Any = None,
    missing_keys: Sequence[str] | None = None,
) -> None:
    """Record a freshness row. ``success`` and ``usable_partial`` stamp last_success; other states preserve it.

    The vocabulary is ``pipeline.grading.FRESHNESS_STATUSES`` (A3 #300). A
    ``usable_partial`` write must name the catalog keys it is partial on
    (``missing_keys``) and no other status may carry them — the streak that
    escalates a persistent partial into a catalog-drift alert is advanced or
    cleared here, on every write, so it can never outlive a run that graded
    anything else.

    'disabled' marks a layer intentionally short-circuited (e.g. an upstream
    anti-bot wall) — distinct from 'failed' so it doesn't read as an outage,
    and distinct from 'success' so it doesn't fabricate freshness.

    keys_returned/keys_expected describe how much of a multi-key layer came
    back (#182). They describe, they never grade: LAYER_MIN_KEYS remains the
    sole verdict. None (the default) records NULL, meaning "never learned" —
    a transport failure before any payload existed, or a layer for which
    partial coverage is not a meaningful state.

    ``clock`` carries the latency instrumentation (``latency.clock``).
    Omitted, it is looked up from the run registry by layer name — which is
    why the pipeline's eight ``_mark_*`` paths need no knowledge of it. The
    lookup lives here rather than at those call sites for the same reason
    the settlement guard lives at ``fetch_one``: this is the single choke
    point every freshness write passes through, and instrumentation attached
    anywhere else is instrumentation somebody can forget.

    A run with no clock writes NULL stamps, which is the honest record of a
    write with no fetch behind it. Never defaulted to ``now``: a fabricated
    fetch stamp would make the fetch look instantaneous, which is the one
    shape of wrong a latency measurement cannot survive.

    ``observed_at`` is stamped on EVERY status, not just success. A stale or
    failed layer's newest observation is exactly what a reader needs to see
    the size of the hole, and withholding it there would leave the surfaces
    reporting an outage with no measure of it.
    """
    if status not in grading.FRESHNESS_STATUSES:
        raise ValueError(
            f"status must be one of {sorted(grading.FRESHNESS_STATUSES)}, got {status!r}"
        )
    if status == grading.STATUS_USABLE_PARTIAL and not missing_keys:
        raise ValueError(
            f"{layer_name}: status='usable_partial' requires missing_keys — the "
            "catalog keys the run did not answer for"
        )
    if status != grading.STATUS_USABLE_PARTIAL and missing_keys:
        raise ValueError(
            f"{layer_name}: missing_keys is only meaningful with "
            f"status='usable_partial', got status={status!r}"
        )
    now = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S")

    if clock is None:
        from latency import clock as run_clock

        clock = run_clock.get(layer_name)

    def _stamp(value: Any) -> str | None:
        if value is None:
            return None
        if isinstance(value, datetime):
            return value.strftime("%Y-%m-%d %H:%M:%S")
        return str(value)

    observed_at = _stamp(getattr(clock, "observed_on", None))
    fetch_started_at = _stamp(getattr(clock, "fetch_started_at", None))
    fetch_completed_at = _stamp(getattr(clock, "fetch_completed_at", None))
    # A layer whose rows were written but whose clock was never told so still
    # stored them at this instant — the freshness write is the last thing the
    # runner does. That is a measurement, not a default.
    stored_at = _stamp(getattr(clock, "stored_at", None)) or (now if clock else None)

    with managed_connection(get_connection()) as conn:
        prior_success: str | None
        if status in grading.ADVANCES_LAST_SUCCESS:
            prior_success = now
        else:
            # Carry the prior success forward only as far as the rows it
            # describes are here (#756): a row restored from a newer run's
            # CSV than the seed's rows would otherwise outlive the rows.
            row = conn.execute(
                "SELECT last_success, observed_at FROM data_freshness WHERE layer_name = ?",
                (layer_name,),
            ).fetchone()
            prior_success = (
                layer_rows.cap(row[1], row[0], layer_rows.rows_held(conn, layer_name)).last_success
                if row else None
            )
        conn.execute(
            """INSERT OR REPLACE INTO data_freshness
               (layer_name, last_success, last_attempt, rows_fetched, status,
                keys_returned, keys_expected,
                observed_at, fetch_started_at, fetch_completed_at, stored_at)
               VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)""",
            (layer_name, prior_success, now, rows_fetched, status,
             keys_returned, keys_expected,
             observed_at, fetch_started_at, fetch_completed_at, stored_at),
        )
        grading.update_partial_streak(conn, layer_name, status, missing_keys, now=now)
    logger.debug(
        "Freshness recorded for %s at %s (status=%s, %d rows, keys=%s/%s, observed=%s)",
        layer_name, now, status, rows_fetched, keys_returned, keys_expected, observed_at,
    )


def update_commodity_freshness():
    """Scan data tables, record per-commodity last_date + row count."""
    if not os.path.exists(DB_PATH):
        return
    now = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S")
    # The optional fourth element is a WHERE fragment. `river_levels` stores
    # NWPS forecast rows dated up to 14 days ahead, and MAX(Date) over those
    # reports a gauge as fresh into next week — the same trap
    # `main._latest_observation_date` exists to avoid. NULL is observed.
    table_specs: list[tuple[str, str, str] | tuple[str, str, str, str]] = [
        ("prices", "commodity", "Date"),
        ("cot", "commodity", "Date"),
        ("weather", "region", "Date"),
        ("river_levels", "gauge", "Date", "is_forecast IS NULL OR is_forecast != 1"),
        ("currencies", "pair", "Date"),
        ("dce_futures", "commodity", "Date"),
        ("worldbank_prices", "commodity", "Date"),
        ("forward_curve", "commodity", "fetched_date"),
    ]
    with managed_connection(get_connection()) as conn:
        for spec in table_specs:
            table, key_col, date_col = spec[0], spec[1], spec[2]
            where = f" WHERE {spec[3]}" if len(spec) > 3 else ""
            try:
                rows = conn.execute(
                    f"SELECT {key_col}, MAX({date_col}), COUNT(*) "
                    f"FROM {table}{where} GROUP BY {key_col}"
                ).fetchall()
            except Exception:
                continue
            if rows:
                conn.executemany(
                    """INSERT OR REPLACE INTO commodity_freshness
                       (commodity, table_name, last_date_in_db, rows_total, checked_at)
                       VALUES (?, ?, ?, ?, ?)""",
                    [(c, table, ld, ct, now) for c, ld, ct in rows],
                )
    logger.info("Commodity freshness updated at %s", now)
