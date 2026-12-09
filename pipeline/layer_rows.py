"""Each layer's own rows, and the freshness cap they impose (#756).

``data_freshness`` describes a layer's rows, but the row and the rows can come
from two runs. History CSVs are committed before the candidate smoke and the R2
seed is promoted only after it, so a run that fails smoke leaves the next run
reading that run's ``data_freshness`` row (from the CSV) against an older
seed's rows (``ARCHITECTURE.md`` → "Durable DB seed"). The row then claims an
observation the database does not hold, against invariant 3.

``LAYER_ROWS`` is the one map from a layer to the table(s) it stores, and the
column its ``observed_at`` is dated from. Every reader of a freshness stamp
asks this module what the layer's own rows reach (``rows_held``) and clips the
stamp to it (``cap``), so a stamp withholds rather than over-claims. A new
per-layer rule is a registry entry here, never a branch in a reader
(invariant 5).

Three answers, each with its own meaning:

- ``Held(through=<date>)``: the newest observation date among the layer's own
  rows. A stamp past it is clipped to it.
- ``Held(through=None)``: the layer's table holds none of its rows, so any stamp
  is withheld.
- ``Unknown(reason)``: the cap cannot be computed — the layer stamps no
  observation date, or it has no registry entry (a retired layer or a test
  double). The stamp is passed through as stored, with the reason.

A mapped table or column that the database lacks raises ``LayerRowsError``:
``init_database`` creates every table, so its absence is a broken database or
a registry that names the wrong table, never a reason to guess.

Imports nothing from the pipeline: the store's own write path imports it.
"""

from __future__ import annotations

import sqlite3
from collections.abc import Iterable, Mapping
from dataclasses import dataclass
from datetime import date
from typing import Any

import config


class LayerRowsError(RuntimeError):
    """The registry names a table or column the database does not have."""


@dataclass(frozen=True)
class OwnRows:
    """One table a layer writes.

    ``date_column`` is the stored column carrying the date
    ``main._latest_observation_date`` stamps as ``observed_at``; ``None`` when
    this table is written but does not date the layer. ``where`` selects the
    layer's own rows in a shared table, and excludes forecast rows, which are
    dated ahead of any observation.
    """

    table: str
    date_column: str | None = None
    where: str | None = None


@dataclass(frozen=True)
class Held:
    """The newest observation among the layer's own rows; ``None`` if it holds none."""

    through: str | None


@dataclass(frozen=True)
class Unknown:
    """The cap cannot be computed for this layer, and why."""

    reason: str


def _in(column: str, values: Iterable[object]) -> str:
    """``column IN ('a', 'b')`` from config constants, quoted for SQLite."""
    quoted = ", ".join("'" + str(v).replace("'", "''") + "'" for v in values)
    return f'"{column}" IN ({quoted})'


# Observations only: an Open-Meteo / NWPS forecast row is dated ahead of any
# observation. NULL is observed, the convention main._latest_observation_date
# and the store share.
_OBSERVED = "(is_forecast IS NULL OR is_forecast != 1)"

# Layers whose frames also carry rows dated ahead of the run that are not
# observations: the frame (as the fetcher names it) and table holding them,
# and the column and values that keep the observed rows. Read on both sides,
# so the stamp and its cap date the same rows: the cap below (``LAYER_ROWS``)
# and ``main._latest_observation_date`` (``observed_frame``).
# anec: the scheduled (line-up) week ends after the article posts, so dating
# on it stamped an observed_at ahead of the run (#775); the shipped week dates.


@dataclass(frozen=True)
class ObservedOnly:
    """The rows of one frame/table that date a layer."""

    frame: str
    column: str
    values: tuple[str, ...]


OBSERVED_ONLY: dict[str, ObservedOnly] = {
    "anec": ObservedOnly("port_flows", "basis", ("shipped",)),
}


def _observed_where(layer: str) -> str:
    rule = OBSERVED_ONLY[layer]
    return _in(rule.column, rule.values)


def observed_frame(layer: str | None, name: str, frame: Any) -> Any:
    """Frame ``name`` of ``layer`` without the rows that do not date the layer.

    Only the frame ``OBSERVED_ONLY`` names is filtered; that frame without
    the column raises, since passing it whole would date the layer on the
    rows the entry exists to exclude.
    """
    rule = OBSERVED_ONLY.get(layer) if layer is not None else None
    if rule is None or name != rule.frame:
        return frame
    if rule.column not in getattr(frame, "columns", ()):
        raise LayerRowsError(f"{layer}: frame {name!r} has no {rule.column!r} column to date it by")
    return frame[frame[rule.column].isin(rule.values)]


# Every production layer, with every table its save path writes (the authority
# split of #756 reads the whole tuple), and the column that dates it where the
# layer stamps an observed_at. Read off main.py's layer definitions and the
# pipeline/store.py save_* functions; tests/test_freshness_cap.py pins that the
# map covers config.PRODUCTION_LAYERS exactly and that every name exists.
LAYER_ROWS: dict[str, tuple[OwnRows, ...]] = {
    "prices": (OwnRows("prices", "Date"),),
    # No observed_at: the QuickStats frame carries no column in _DATE_COLUMNS.
    "usda": (OwnRows("usda"),),
    "crop_progress": (OwnRows("crop_progress", "week_ending"),),
    "fred": (OwnRows("economic", "Date"),),
    "cot": (OwnRows("cot", "Date"),),
    "weather": (OwnRows("weather", "Date", _OBSERVED),),
    # No observed_at: PSD rows are dated by marketing year only.
    "psd": (OwnRows("psd"),),
    "currencies": (OwnRows("currencies", "Date"),),
    "worldbank": (OwnRows("worldbank_prices", "Date"),),
    "dce": (OwnRows("dce_futures", "Date"), OwnRows("dce_contract_bars", "Date")),
    "export_sales": (OwnRows("export_sales", "week_ending"),),
    # The session the curve was observed on; contract_month is a future month.
    "forward_curve": (OwnRows("forward_curve", "observation_date"),),
    "contract_bars": (OwnRows("contract_bars", "Date"),),
    # No observed_at: the period sits in reference_period_desc, not a date column.
    "wasde": (OwnRows("wasde"),),
    "eia": (OwnRows("eia_energy", "Date"),),
    # rfs_rvo is dated by compliance year only, so it dates nothing.
    "epa_rfs": (
        OwnRows("rin_generation", "Date"), OwnRows("rin_prices", "Date"), OwnRows("rfs_rvo"),
    ),
    # Layer 14 starts no run clock, so its observed_at is NULL today; the
    # dating columns are named so a clock added later is capped at once.
    "crush_inspections": (
        OwnRows("usda", None, "stat_category = 'CRUSHED'"),
        OwnRows("inspections", "week_ending"),
        OwnRows("inspection_port_flows", "week_ending"),
        OwnRows("inspection_destinations", "week_ending"),
    ),
    # Layer 15 starts no run clock either (observed_at NULL), same reason.
    "conab": (OwnRows("brazil_estimates", "report_date"),),
    "conab_precos": (
        OwnRows("brazil_spot_prices", "Date", _in("commodity", [config.CONAB_FARMGATE_SERIES])),
    ),
    "india_domestic": (
        OwnRows("india_domestic_prices", "Date", _in("commodity", config.INDIA_DOMESTIC_SERIES)),
    ),
    "cepea": (OwnRows("brazil_spot_prices", "Date", _in("commodity", config.CEPEA_INDICATORS)),),
    "safex": (OwnRows("safex_prices", "Date"),),
    # observed_at is dated over every month, which only the curve stores;
    # jse_mtm_prices holds the headline month alone.
    "jse_mtm": (OwnRows("jse_mtm_curve", "Date"), OwnRows("jse_mtm_prices")),
    "agrural": (
        OwnRows("brazil_spot_prices", "Date", _in("commodity", config.AGRURAL_COMMODITIES)),
    ),
    "gulf_bids": (OwnRows("gulf_bids", "report_date"),),
    "magyp_fob": (OwnRows("argentina_fob", "date"),),
    "ec_oilseeds": (OwnRows("ec_oilseed_prices", "Date"),),
    "sagis": (OwnRows("sagis_deliveries", "week_end"),),
    "sagis_smd": (OwnRows("sagis_supply_demand", "month_end"),),
    "cec": (OwnRows("cec_estimates", "release_date"),),
    "gtr_ocean_freight": (OwnRows("ocean_freight_rates", "Date"),),
    "gtr_vessels": (OwnRows("port_vessel_activity", "week_ending"),),
    "river_us": (
        OwnRows("river_levels", "Date",
                f"{_in('gauge', config.RIVER_GAUGES_NWPS)} AND {_OBSERVED}"),
    ),
    "river_ar": (
        OwnRows("river_levels", "Date",
                f"{_in('gauge', config.RIVER_GAUGES_INA)} AND {_OBSERVED}"),
    ),
    "us_processor_cash": (OwnRows("us_processor_cash", "week_end"),),
    "comexstat": (OwnRows("brazil_exports", "month_end"),),
    "sea_india": (OwnRows("sea_india_rates", "Date"),),
    # No observed_at: the only date column is fetched_date.
    "sopa_crop": (OwnRows("sopa_crop_estimates"),),
    # Dated by the check: cyclone_source_status gets a row every run, storm
    # or no storm, so a quiet ocean is still held rows.
    "cyclones_nhc": (
        OwnRows("cyclone_source_status", "Date", "source = 'NHC'"),
        OwnRows("cyclone_storms"), OwnRows("cyclone_track_points"),
    ),
    "cyclones_jtwc": (
        OwnRows("cyclone_source_status", "Date", "source = 'JTWC'"),
        OwnRows("cyclone_storms"), OwnRows("cyclone_track_points"),
    ),
    "afex": (OwnRows("nigeria_spot_prices", "Date"),),
    "matif": (OwnRows("matif_futures", "Date"),),
    # Shipped weeks only (OBSERVED_ONLY): a line-up week is dated ahead (#775).
    "anec": (
        OwnRows("brazil_port_flows", "week_end", _observed_where("anec")),
        OwnRows("brazil_export_projections"),
        OwnRows("brazil_monthly_shipments"),
    ),
    "nass_fats_oils": (OwnRows("nass_fats_oils", "month_end"),),
}


def seed_governed_layers(csv_tables: Iterable[str]) -> frozenset[str]:
    """Layers whose ``data_freshness`` row a restored seed keeps (#756 (a)).

    ``csv_tables`` are the tables a seed restore empties for the committed
    CSVs to refill (``pipeline.history.committed_tables``). A layer whose
    every table is among them has its rows, and so its freshness row, from
    the CSVs. A layer with any table outside them keeps rows from the seed,
    so the seed's own freshness row — written by the run that stored exactly
    those rows — is the one that describes them. For a layer split across
    both, the seed's row is the withholding direction: it is exact for the
    seed's tables and can only understate the CSV-refilled ones.

    A layer off the map is in neither set: its row is left to the CSV, as
    before (#756), and the read-side cap reports it ``unknown``.
    """
    governed = set(csv_tables)
    return frozenset(
        layer for layer, tables in LAYER_ROWS.items()
        if any(own.table not in governed for own in tables)
    )


def rows_held(conn: sqlite3.Connection, layer: str) -> Held | Unknown:
    """How far the layer's own rows in this database reach."""
    tables = LAYER_ROWS.get(layer)
    if tables is None:
        return Unknown(f"{layer} has no entry in pipeline.layer_rows.LAYER_ROWS")
    dated = [t for t in tables if t.date_column is not None]
    if not dated:
        return Unknown(f"{layer} stamps no observation date, so there is nothing to compare")
    through: str | None = None
    for own in dated:
        where = f" WHERE {own.where}" if own.where else ""
        sql = f'SELECT MAX("{own.date_column}") FROM "{own.table}"{where}'  # noqa: S608 — registry literals
        try:
            value = conn.execute(sql).fetchone()[0]
        except sqlite3.OperationalError as exc:
            raise LayerRowsError(f"{layer}: cannot read {own.table}.{own.date_column}: {exc}") from exc
        if value is not None and (through is None or _day(value) > _day(through)):
            through = str(value)
    return Held(through)


@dataclass(frozen=True)
class Capped:
    """A freshness row's two dating stamps after the cap, and what the cap did."""

    observed_at: str | None
    last_success: str | None
    note: str | None  # None: the stamps were within the rows held


def cap(observed_at: str | None, last_success: str | None, held: Held | Unknown) -> Capped:
    """Clip a row's stamps to the rows the database holds; never raise them.

    A row whose ``observed_at`` falls after the layer's newest held row was
    written by a run whose rows this database does not have. Its
    ``observed_at`` becomes the newest held date, and so does its
    ``last_success``: the run that stored the held rows ran no earlier than
    the day they observe, so that day is a lower bound on its success — a
    day-granular stamp that can only overstate an age, never understate it.

    A row with no ``observed_at`` cannot be compared and passes unchanged
    unless the layer holds no rows at all, which no stamp can describe.
    """
    if isinstance(held, Unknown):
        return Capped(observed_at, last_success, f"unknown: {held.reason}")
    if held.through is None:
        if observed_at is None and last_success is None:
            return Capped(None, None, None)
        return Capped(None, None, "withheld: the database holds none of this layer's rows")
    if observed_at is None or _day(observed_at) <= _day(held.through):
        return Capped(observed_at, last_success, None)
    through = _day(held.through)
    # Never invent a success: a row that never succeeded keeps its NULL.
    clipped_success = (
        through if last_success is not None and _day(last_success) > through else last_success
    )
    return Capped(
        through,
        clipped_success,
        f"clipped: observed {_day(observed_at)} but the rows held end {through}",
    )


@dataclass(frozen=True)
class Stamps:
    """One layer's ``data_freshness`` verdict with its stamps capped."""

    status: str
    last_success: str | None
    last_attempt: str | None
    observed_at: str | None
    note: str | None


def read_stamps(conn: sqlite3.Connection, layer: str) -> Stamps | None:
    """The layer's freshness row, capped to its rows held; ``None`` with no row.

    For readers that query one layer's verdict directly rather than through
    ``pipeline.query.read_freshness`` — the outage blocker, the market pages'
    ingest clause, the signal evidence date — so that every reader of a stamp
    sees the same capped value.
    """
    row = conn.execute(
        "SELECT status, last_success, last_attempt, observed_at FROM data_freshness "
        "WHERE layer_name = ?",
        (layer,),
    ).fetchone()
    if row is None:
        return None
    status, last_success, last_attempt, observed_at = row
    capped = cap(observed_at, last_success, rows_held(conn, layer))
    return Stamps(status, capped.last_success, last_attempt, capped.observed_at, capped.note)


def cap_row(conn: sqlite3.Connection, row: Mapping[str, Any]) -> dict[str, Any]:
    """A whole ``data_freshness`` row, as stored, with its two dating stamps capped (#775).

    For readers that ship every column of the row rather than one verdict
    (the world edition's layer health). Every other column passes as stored;
    ``freshness_cap`` says what the cap did, as ``read_freshness`` does. The
    caller's mapping is not changed.
    """
    out = dict(row)
    capped = cap(
        _text(out.get("observed_at")), _text(out.get("last_success")),
        rows_held(conn, str(out["layer_name"])),
    )
    out["observed_at"], out["last_success"] = capped.observed_at, capped.last_success
    out["freshness_cap"] = capped.note
    return out


def edition_day(conn: sqlite3.Connection) -> date | None:
    """The newest capped ``last_success`` day over the layers the cap can check; ``None`` with none.

    The day an edition built from this database describes: a stamp written by
    a run whose rows this database lacks cannot move it ahead of the rows (#775).
    A row the cap cannot check (an ``Unknown`` layer, or no ``observed_at``)
    passes ``cap`` unchanged, so it may be exactly that stamp: it never dates
    the edition.
    """
    newest: str | None = None
    for layer, observed_at, last_success in conn.execute(
        "SELECT layer_name, observed_at, last_success FROM data_freshness"
    ):
        held = rows_held(conn, str(layer))
        if isinstance(held, Unknown) or _text(observed_at) is None:
            continue
        success = cap(_text(observed_at), _text(last_success), held).last_success
        if success is not None and (newest is None or _day(success) > newest):
            newest = _day(success)
    return None if newest is None else date.fromisoformat(newest)


def _text(value: object) -> str | None:
    """A stored stamp as text; NULL and an empty CSV cell are both never learned."""
    return None if value is None or value == "" else str(value)


def _day(value: object) -> str:
    """The calendar day of a stored stamp (``YYYY-MM-DD…`` text)."""
    text = str(value)
    if len(text) < 10 or text[4] != "-" or text[7] != "-":
        raise LayerRowsError(f"not a dated stamp: {value!r}")
    return text[:10]
