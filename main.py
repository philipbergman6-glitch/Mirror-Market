"""
Mirror Market — main entry point.

Run this script to fetch, clean, and store every layer in
config.PRODUCTION_LAYERS (count from that roster, never from prose) — then
print a verification summary.

Usage:
    python main.py

Key concepts for learning:
    - Graceful degradation: if one layer fails, we still save the rest.
    - try/except per layer means a USDA outage doesn't lose your prices.
    - logging replaces print() for professional, filterable output.
"""

import argparse
import json
import logging
import sys
from collections.abc import Callable
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import pandas as pd

from config import (
    API_KEY_CATALOG,
    DCE_NAMED_MONTH_KEYS,
    DEFAULT_HISTORY_PERIOD,
    FAST_REFRESH_HISTORY_PERIOD,
    FAST_REFRESH_LAYERS,
    LAYER_AGE_BUDGET_EXEMPT,
    LAYER_KEY_CATALOGS,
    LAYER_MAX_DATA_AGE_DAYS,
    LAYER_MIN_KEYS,
    MAX_FAILED_LAYERS,
    PRODUCTION_LAYER_KEYS,
    USABLE_PARTIAL_ESCALATION_RUNS,
    layer_expected_keys,
    missing_api_keys,
    setup_logging,
)
from fetchers import anec
from fetchers.afex import fetch_afex
from fetchers.agrural import fetch_agrural
from fetchers.akshare import fetch_dce_futures, fetch_dce_named_months
from fetchers.anec import fetch_anec_port_flows
from fetchers.cec import fetch_cec_estimates
from fetchers.cepea import fetch_cepea
from fetchers.comexstat import fetch_brazil_exports
from fetchers.conab import fetch_conab_estimates
from fetchers.conab_precos import fetch_conab_farmgate
from fetchers.contract_history import fetch_all_contract_bars
from fetchers.cot import fetch_cot_recent
from fetchers.cyclones import fetch_jtwc_storms, fetch_nhc_storms
from fetchers.ec_oilseeds import fetch_ec_oilseed_prices
from fetchers.eia import fetch_all_eia
from fetchers.eia import is_configured as eia_configured
from fetchers.epa_rfs import fetch_epa_rfs
from fetchers.export_sales import fetch_all_export_sales
from fetchers.export_sales import is_configured as export_sales_configured
from fetchers.forward_curve import fetch_all_forward_curves
from fetchers.fred import fetch_all_series
from fetchers.fred import is_configured as fred_configured
from fetchers.gtr import fetch_gtr_ocean_freight, fetch_gtr_vessel_activity
from fetchers.gulf_bids import fetch_gulf_bids
from fetchers.india_prices import fetch_india_domestic
from fetchers.jse_mtm import fetch_jse_mtm
from fetchers.magyp_fob import fetch_magyp_fob
from fetchers.matif import fetch_matif_trades
from fetchers.nass_fats_oils import fetch_nass_fats_oils
from fetchers.processor_cash import fetch_processor_cash
from fetchers.processor_cash import is_configured as processor_cash_configured
from fetchers.psd import fetch_psd_all
from fetchers.river import fetch_ina_gauges, fetch_nwps_gauges
from fetchers.safex import fetch_safex
from fetchers.sagis import fetch_sagis_deliveries, fetch_sagis_supply_demand
from fetchers.sea import fetch_sea_rates
from fetchers.sopa import fetch_sopa_estimates
from fetchers.usda import (
    fetch_all_crop_progress,
    fetch_crush_data,
    fetch_export_inspections,
    fetch_soybean_overview,
)
from fetchers.usda import is_configured as usda_configured
from fetchers.wasde import fetch_wasde_estimates
from fetchers.weather import fetch_all_regions
from fetchers.worldbank import fetch_worldbank_prices
from fetchers.yfinance import fetch_all as fetch_prices
from fetchers.yfinance import fetch_currencies
from latency import clock as run_clock
from pipeline import layer_rows, layer_runs, quarantine
from pipeline.clean import (
    clean_brazil_exports,
    clean_brazil_spot,
    clean_conab,
    clean_contract_bars,
    clean_cot,
    clean_cyclone_frame,
    clean_dce_futures,
    clean_ec_oilseeds,
    clean_eia,
    clean_epa_rfs,
    clean_export_sales,
    clean_forward_curve,
    clean_fred_series,
    clean_india_domestic,
    clean_inspections,
    clean_matif,
    clean_nass_fats_oils,
    clean_nigeria_spot,
    clean_ocean_freight,
    clean_ohlcv,
    clean_port_vessel_activity,
    clean_psd,
    clean_river_levels,
    clean_safex,
    clean_sagis_deliveries,
    clean_sagis_smd,
    clean_wasde,
    clean_weather,
    clean_worldbank,
)
from pipeline.grading import missing_catalog_keys, read_partial_streaks
from pipeline.history import HistoryImportError, export_history, import_history
from pipeline.query import (
    captured_contract_tickers,
    captured_dce_contracts,
    read_brazil_export_projections,
    read_brazil_monthly_shipments,
    read_brazil_port_flows,
    read_matif_instruments,
    read_prices,
)
from pipeline.results import FetchResult, UpstreamRateLimited
from pipeline.store import (
    init_database,
    repair_forward_curve,
    save_argentina_fob,
    save_brazil_estimates,
    save_brazil_export_projections,
    save_brazil_exports,
    save_brazil_monthly_shipments,
    save_brazil_port_flows,
    save_brazil_spot,
    save_cec_estimates,
    save_contract_bars,
    save_cot_data,
    save_crop_progress,
    save_currency_data,
    save_cyclone_frame,
    save_dce_contract_bars,
    save_dce_futures_data,
    save_ec_oilseed_prices,
    save_eia_data,
    save_epa_rfs,
    save_export_sales,
    save_forward_curve,
    save_fred_data,
    save_freshness,
    save_gulf_bids,
    save_india_domestic,
    save_inspection_destinations,
    save_inspections,
    save_jse_mtm,
    save_matif_futures,
    save_nass_fats_oils,
    save_nigeria_spot,
    save_ocean_freight,
    save_port_flows,
    save_port_vessel_activity,
    save_price_data,
    save_processor_cash,
    save_psd_data,
    save_river_levels,
    save_safex,
    save_sagis_deliveries,
    save_sagis_smd,
    save_sea_india_rates,
    save_sopa_crop_estimates,
    save_usda_data,
    save_wasde,
    save_weather_data,
    save_worldbank_data,
    update_commodity_freshness,
)

logger = logging.getLogger(__name__)

# Layers whose failure means the pipeline run is unusable for traders.
# main() exits non-zero if any of these fail so CI can fail the deploy.
CRITICAL_LAYERS = ("prices", "fred")

# Layers deliberately switched off (upstream anti-bot walls) — excluded from
# the failed-layer count so they don't trip the systemic-outage backstop.
# Empty since 2026-08: Layer 16 came back on the Agmarknet mandi feed.
DISABLED_LAYERS: frozenset[str] = frozenset()


# Layers hard-failed during the current run() — transport/parse/shape
# failures, not quiet empties. Feeds the systemic-outage backstop.
_HARD_FAILURES: set[str] = set()
_NO_PUBLICATION: set[str] = set()
_STALE_LAST_KNOWN_GOOD: set[str] = set()
_INCOMPLETE_KEY_COVERAGE: set[str] = set()
# Above the floor, inside the age budget, short of the full catalog (A3 #300).
# Not a hard failure: the layer rendered and last_success advanced. Carried
# separately so the run summary can tally amber apart from green and red.
_USABLE_PARTIAL: set[str] = set()
# Refused by the upstream's quota (#637), layer -> the upstream's reason. Also
# in _HARD_FAILURES (no fresh rows, last_success held), but classified apart
# from upstream_failure: the fix for a shared quota is not the fix for a
# broken API.
_RATE_LIMITED: dict[str, str] = {}


def _mark_failed(
    layer: str,
    rows_fetched: int = 0,
    keys_returned: int | None = None,
    keys_expected: int | None = None,
) -> None:
    """Best-effort 'failed' freshness row — never crashes the pipeline itself.

    Callers that already computed the run's counts pass them through, so a
    partial outage records "3 of 10 keys" instead of a fabricated zero
    (#182). Callers with no payload at all — the transport-exception paths —
    leave the key counts None, which records NULL: never learned, as opposed
    to asked-and-got-nothing.
    """
    _HARD_FAILURES.add(layer)
    try:
        save_freshness(
            layer, rows_fetched=rows_fetched, status="failed",
            keys_returned=keys_returned, keys_expected=keys_expected,
        )
    except Exception:
        logger.exception("Could not record failed-freshness row for %s", layer)


def _mark_rate_limited(layer: str, reason: str, data: dict) -> None:
    """Record a layer the upstream refused for quota (#637) — `rate_limited`.

    The freshness word is ``failed`` (A3's vocabulary; last_success is not
    stamped), and the run summary carries the distinct class with the
    upstream's reason, which the CI alert prints beside the layer. Rows that
    arrived before the refusal were saved by the caller and are counted here.
    """
    logger.error("[%s] rate-limited by upstream: %s", layer, reason)
    _RATE_LIMITED[layer] = reason
    expected = layer_expected_keys(layer)
    returned = sum(1 for v in data.values() if not v.empty) if expected is not None else None
    _mark_failed(
        layer, rows_fetched=sum(len(v) for v in data.values()),
        keys_returned=returned, keys_expected=expected,
    )


def _mark_empty(layer: str) -> None:
    """Record a successful run that returned zero rows.

    Distinct from _mark_failed: the layer ran to completion and the upstream
    legitimately had nothing to publish (no inspection report this week, no
    matching contracts traded, etc). Without this, an empty result is
    indistinguishable from "the layer never ran" on the dashboard.

    Zero rows is the truth here, so rows_fetched=0 stands; key coverage is
    left NULL because the layers that reach this path have no key catalog
    to be partial against (#182).
    """
    try:
        _NO_PUBLICATION.add(layer)
        save_freshness(layer, rows_fetched=0, status="no_publication")
    except Exception:
        logger.exception("Could not record no-publication freshness row for %s", layer)


def _mark_stale(
    layer: str,
    latest: pd.Timestamp,
    age_days: int,
    budget: int,
    rows_fetched: int = 0,
    keys_returned: int | None = None,
    keys_expected: int | None = None,
) -> None:
    """Record a layer that fetched fine but delivered stale data (audit F3).

    Recorded as 'stale' rather than 'success' so last_success is preserved
    and stops advancing: the layer then ages out of its freshness window on
    its own, and every surface that already reads freshness reports it stale
    without needing to know about this check.

    Counted as a hard failure — a frozen upstream is an outage, just a quiet
    one, and the CI alerter should raise it like any other.
    """
    _HARD_FAILURES.add(layer)
    _STALE_LAST_KNOWN_GOOD.add(layer)
    logger.error(
        "[%s] fetched OK but newest observation is %s (%d days old, budget %d) "
        "— upstream looks frozen; recording stale last-known-good rather than stamping "
        "a fresh last_success",
        layer, latest.strftime("%Y-%m-%d"), age_days, budget,
    )
    try:
        save_freshness(
            layer, rows_fetched=rows_fetched, status="stale",
            keys_returned=keys_returned, keys_expected=keys_expected,
        )
    except Exception:
        logger.exception("Could not record stale-freshness row for %s", layer)


# Column names that carry the observation date across the layers. The frames
# reaching _finalize_layer are post-clean, so these are the cleaners' own
# conventions (pipeline/clean.py), not the raw upstream ones.
_DATE_COLUMNS = (
    "Date", "date", "week_ending", "week_end", "month_end", "report_date",
    "release_date",
    # Last, and only reached by a frame carrying none of the above: the
    # forward curve, whose rows are keyed by *contract month* — dates in the
    # future — but which also carries the session every leg was observed on
    # (fetchers/forward_curve.py enforces one such date per curve). That
    # session is the curve's real observation date, and without it a
    # board-price layer reports a NULL observation and no measurable age.
    #
    # It is also the date forward_curve's recency verdict is made on: the
    # layer carries a LAYER_MAX_DATA_AGE_DAYS budget (A3 #300 §7) keyed to
    # this session date, which is a board session on the same venue and
    # cadence as prices. The contract_month column never dates anything.
    "observation_date",
)


def _latest_observation_date(data: dict, layer: str | None = None) -> pd.Timestamp | None:
    """Newest observation date across a layer's frames, or None if undatable.

    Handles every shape the layers actually produce:
      - DataFrame with a DatetimeIndex   (prices, currencies — clean_ohlcv)
      - Series with a DatetimeIndex      (fred — clean_fred_series)
      - DataFrame with a date column     (cot, weather, dce, worldbank, eia)
      - DataFrame with 'week_ending'     (export_sales)

    Returns None when nothing datable is present. Callers must treat that as
    "cannot certify recency", never as "recent".

    Rows flagged ``is_forecast == 1`` (weather's Open-Meteo forward days) are
    excluded before dating: a forecast is a model output, not an observation,
    and counting them stamped observed_at six days into the future and would
    let a dead upstream pass recency on forecast rows alone. NULL/NaN is
    treated as observed — the same convention the store writes ("legacy
    callers: NULL = observed").

    ``layer`` drops the rows ``pipeline.layer_rows.OBSERVED_ONLY`` says do not
    date it (anec's scheduled line-up weeks, #775), the same rows the
    read-side cap leaves out.
    """
    candidates: list[pd.Timestamp] = []

    for name, frame in data.items():
        if frame is None or frame.empty:
            continue
        frame = layer_rows.observed_frame(layer, name, frame)
        if frame.empty:
            continue

        columns = getattr(frame, "columns", None)
        if columns is not None and "is_forecast" in columns:
            frame = frame[frame["is_forecast"] != 1]
            if frame.empty:
                continue

        if isinstance(frame.index, pd.DatetimeIndex):
            candidates.append(frame.index.max())
            continue

        columns = getattr(frame, "columns", None)
        if columns is None:  # a Series without a DatetimeIndex — undatable
            continue

        for col in _DATE_COLUMNS:
            if col in columns:
                values = pd.to_datetime(frame[col], errors="coerce")
                if values.notna().any():
                    candidates.append(values.max())
                break

    if not candidates:
        return None
    # tz-aware and naive timestamps cannot be compared; normalise to naive
    # UTC, which is what the rest of the freshness path uses.
    normalised = [
        ts.tz_convert("UTC").tz_localize(None) if ts.tz is not None else ts
        for ts in candidates
    ]
    return max(normalised)


def _check_layer_recency(
    layer: str,
    data: dict,
    rows_fetched: int = 0,
    keys_returned: int | None = None,
    keys_expected: int | None = None,
) -> bool:
    """True if the layer's data is recent enough for 'success' to be honest.

    Every production layer is either budgeted in LAYER_MAX_DATA_AGE_DAYS or
    listed with a reason in LAYER_AGE_BUDGET_EXEMPT — config.validate_age_budgets
    hard-fails at import otherwise (A3 #300 §7). An exempt layer passes here
    without reading a date; a layer in neither map can only be a test double.

    The counts are pass-through: both failure paths here run against a real
    payload, so they record what it contained rather than defaulting to zero.
    """
    if layer in LAYER_AGE_BUDGET_EXEMPT:
        return True
    budget = LAYER_MAX_DATA_AGE_DAYS.get(layer)
    if budget is None:
        logger.debug("[%s] no recency budget and no exemption — not a production layer", layer)
        return True

    latest = _latest_observation_date(data, layer)
    if latest is None:
        # The layer is configured for a recency check but produced nothing
        # datable. That is a shape change, not a clean bill of health, so it
        # must not stamp a fresh last_success.
        logger.error(
            "[%s] is configured for a recency check but no observation date "
            "could be found in its frames — treating as unverifiable, not fresh",
            layer,
        )
        _mark_failed(layer, rows_fetched, keys_returned, keys_expected)
        return False

    age_days = (pd.Timestamp.now().normalize() - latest.normalize()).days
    if age_days > budget:
        _mark_stale(
            layer, latest, age_days, budget,
            rows_fetched=rows_fetched,
            keys_returned=keys_returned,
            keys_expected=keys_expected,
        )
        return False
    return True


def _mark_disabled(layer: str) -> None:
    """Record an intentionally disabled layer without fabricating freshness.

    Unlike _mark_empty this does NOT stamp last_success, so a hard-disabled
    layer (anti-bot wall) never reads as freshly successful on the dashboard.
    """
    try:
        save_freshness(layer, rows_fetched=0, status="disabled")
    except Exception:
        logger.exception("Could not record disabled freshness row for %s", layer)


def _mark_incomplete(
    layer: str,
    rows_fetched: int = 0,
    keys_returned: int | None = None,
    keys_expected: int | None = None,
) -> None:
    """Record usable rows from a run that did not meet key coverage."""
    _HARD_FAILURES.add(layer)
    _INCOMPLETE_KEY_COVERAGE.add(layer)
    try:
        save_freshness(
            layer,
            rows_fetched=rows_fetched,
            status="incomplete",
            keys_returned=keys_returned,
            keys_expected=keys_expected,
        )
    except Exception:
        logger.exception("Could not record incomplete freshness row for %s", layer)


def _mark_usable_partial(
    layer: str,
    rows_fetched: int,
    keys_returned: int,
    keys_expected: int,
    missing_keys: list[str],
) -> None:
    """Record a fresh, above-floor run that is short of the full catalog (A3 §3).

    Advances last_success — the data is renderable and fresh — and is not a
    hard failure. The shortfall travels as the status word, the coverage
    pair and the named keys; save_freshness advances the streak that turns
    a persistent partial into a catalog-drift alert.
    """
    _USABLE_PARTIAL.add(layer)
    logger.warning(
        "[%s] usable partial: %d/%d keys returned data, missing %s — fresh and "
        "renderable, recording usable_partial",
        layer, keys_returned, keys_expected, ", ".join(missing_keys),
    )
    save_freshness(
        layer, rows_fetched=rows_fetched, status="usable_partial",
        keys_returned=keys_returned, keys_expected=keys_expected,
        missing_keys=missing_keys,
    )


def _outcome_classes() -> dict[str, Any]:
    """The run's degradation classes, each layer in exactly one (#637 split rate_limited out).

    ``degraded`` is their union — the run summary's ``failed`` list.
    """
    rate_limited = set(_RATE_LIMITED) - DISABLED_LAYERS
    upstream = (
        _HARD_FAILURES
        - _STALE_LAST_KNOWN_GOOD
        - _INCOMPLETE_KEY_COVERAGE
        - rate_limited
        - DISABLED_LAYERS
    )
    return {
        "upstream_failure": sorted(upstream),
        "stale_last_known_good": sorted(_STALE_LAST_KNOWN_GOOD),
        "incomplete_key_coverage": sorted(_INCOMPLETE_KEY_COVERAGE),
        "rate_limited": sorted(rate_limited),
        "rate_limited_detail": {k: _RATE_LIMITED[k] for k in sorted(rate_limited)},
        "degraded": sorted(
            upstream | _STALE_LAST_KNOWN_GOOD | _INCOMPLETE_KEY_COVERAGE | rate_limited
        ),
    }


def _write_pipeline_status(payload: dict) -> None:
    """Write the run summary JSON next to the DB (data/storage/ — gitignored).

    Resolves STORAGE_DIR at call time so tests that monkeypatch config see
    their tmp_path. A write failure propagates: better a non-zero exit than
    a CI alerter reading yesterday's status.
    """
    import config as _config

    path = Path(_config.STORAGE_DIR) / "pipeline_status.json"
    path.write_text(json.dumps(payload, indent=2) + "\n", encoding="utf-8")
    logger.info("Pipeline status written to: %s", path)


def _write_run_evidence(block: dict) -> None:
    """Write this run's roster and key configuration before fetching anything (B38 #535).

    The record step reads it when the run dies before its summary: it runs
    from a checkout that may have moved and with no keys of its own, so this
    file is the only word on what a crashed run was. Same block as the
    summary's ``run_evidence``; booleans, never key values.
    """
    import config as _config

    path = Path(_config.STORAGE_DIR) / layer_runs.RUN_EVIDENCE_FILENAME
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(block, indent=2) + "\n", encoding="utf-8")
    logger.info("Run evidence written to: %s", path)


def _empty_is_failure(layer: str, empty_fails: bool | None) -> bool:
    """Can this layer's zero-row result only mean the fetch broke? (F3b, #175)

    Derived from the LAYER_MIN_KEYS floor rather than a second hand-kept
    list: a floor of 2+ says the layer has that many independent keys, so
    zero of them is an outage by construction. Without this, severity
    inverts — 1 of 10 keys is below floor and records failed, while 0 of 10
    records an empty-*success* that stamps a fresh last_success.

    empty_fails overrides in both directions for layers with no floor to
    derive from: True for a single-key source whose upstream always has
    history (worldbank, wasde), False for one that legitimately publishes
    nothing sometimes. None (the default) derives.
    """
    if empty_fails is not None:
        return empty_fails
    return LAYER_MIN_KEYS.get(layer, 1) >= 2


def _finalize_layer(layer: str, data: dict, empty_fails: bool | None = None) -> bool:
    """Record freshness for a dict-of-frames layer; return overall success.

    The gates are the vocabulary's precedence (A3 #300 §4, pipeline/grading.py):

    1. Shape — the per-layer expected-count floor from LAYER_MIN_KEYS. A
       layer where only 1 of 13 keys returned data is an outage, not a
       success, so below-floor runs are recorded as `incomplete` (which
       preserves last_success for staleness display); recency is not judged.
       All-empty is recorded as no-publication only for layers that can
       legitimately publish nothing — see _empty_is_failure; critical layers
       never can.
    2. Recency — LAYER_MAX_DATA_AGE_DAYS (audit F3). Rows arriving is not
       the same as *new* rows arriving; a frozen upstream clears gate 1
       every day forever. Past budget is `stale` even when also partial.
    3. Coverage — a fresh run above the floor is `success` only when every
       catalog key answered; short of that it is `usable_partial`, which
       still advances last_success and still returns True.

    It also stamps the run clock's observation date on the way through. This
    is the only place in the pipeline that has both the cleaned frames and
    the layer's identity, and the recency gate below already computes the
    quantity — so recording it here costs nothing and guarantees the latency
    surfaces read the *same* newest-observation date the recency verdict was
    made on. Two independent answers to "how new is this data" is precisely
    the drift this project keeps eliminating.
    """
    clock = run_clock.get(layer)
    if clock is not None:
        latest = _latest_observation_date(data, layer)
        clock.observed(latest.date() if latest is not None else None)

    non_empty = sum(1 for v in data.values() if not v.empty)
    total_rows = sum(len(v) for v in data.values())
    floor = LAYER_MIN_KEYS.get(layer, 1)
    # keys_returned is the non-empty-key count — the same quantity the floor
    # is graded against — so displayed coverage can never contradict the
    # verdict it explains (#182).
    expected = layer_expected_keys(layer)
    # A layer with no catalog records NULL coverage rather than "n of
    # unknown" — 1/1 on a single-key layer is noise both surfaces would
    # then have to filter back out.
    returned = non_empty if expected is not None else None

    if non_empty == 0:
        logger.warning("[%s] returned no data", layer)
        if layer in CRITICAL_LAYERS or _empty_is_failure(layer, empty_fails):
            _mark_failed(layer, total_rows, returned, expected)
        else:
            _mark_empty(layer)
        return False
    if non_empty < floor:
        logger.warning(
            "[%s] partial: only %d/%d keys returned data (floor %d) — recording incomplete coverage",
            layer, non_empty, expected or len(data), floor,
        )
        _mark_incomplete(layer, total_rows, returned, expected)
        return False
    if not _check_layer_recency(layer, data, total_rows, returned, expected):
        return False
    # Gate 3, coverage: the verdict is by count against the catalog (#182's
    # denominator); the missing keys are named for the drift alert.
    if returned is not None and expected is not None and returned < expected:
        missing = missing_catalog_keys(LAYER_KEY_CATALOGS[layer], data)
        _mark_usable_partial(layer, total_rows, returned, expected, missing)
        return True
    save_freshness(
        layer, total_rows, keys_returned=returned, keys_expected=expected,
    )
    return True


@dataclass(frozen=True)
class DictLayer:
    """One fetch → clean → save → finalize pass over a dict-of-frames layer.

    Every DictLayer goes through _finalize_layer, so the LAYER_MIN_KEYS
    partial-outage floor applies uniformly (previously six layers bypassed
    it with hand-rolled success checks).
    """

    key: str                                    # results/freshness key
    label: str                                  # "Layer 4" — for log prefixes
    desc: str                                   # human description for logs
    fetch: Callable[[], dict]
    save: Callable[[str, Any], None]            # (name, frame) -> None
    clean: Callable[[str, Any], Any] | None = None  # (name, frame) -> frame
    # API-key-gated layers (F3c, #180). run_if() is consulted *before*
    # fetch(); when it returns False the layer is logged with skip_msg and
    # no freshness row is written, matching "the layer never ran". The two
    # fields always travel together — test_layer_run_if.py pins that.
    #
    # The question has to be asked of the *config*, ahead of the fetch,
    # never inferred from the result: a fetcher's empty return means both
    # "no key, never ran" and "key set, upstream had nothing", and only the
    # second is an outage. Reading it off the result made those two
    # indistinguishable, so a dead upstream could record no status at all —
    # nothing for scripts/ci_layer_alert.py or the dashboard to see. Asked
    # this way, a configured layer always reaches _finalize_layer and its
    # empty result is graded under the #175 rules.
    run_if: Callable[[], bool] | None = None
    skip_msg: str | None = None
    # Override for _empty_is_failure's LAYER_MIN_KEYS-derived default (#175).
    # None derives; set it only for a layer with no floor to derive from.
    # True: World Bank returns {} on both download failure and its own
    # stale-file guard, and WASDE workbooks always carry 12+ months —
    # neither empty is "upstream had nothing to publish this month".
    empty_fails: bool | None = None


def _run_dict_layer(layer: DictLayer) -> bool:
    try:
        if layer.run_if is not None and not layer.run_if():
            logger.info("[%s] %s", layer.label, layer.skip_msg)
            return False

        # Started AFTER run_if: a skipped layer never fetched, and a clock on
        # it would claim otherwise.
        clock = run_clock.start(layer.key)
        logger.info("[%s] Fetching %s ...", layer.label, layer.desc)
        try:
            data = layer.fetch()
        except UpstreamRateLimited as exc:
            clock.fetched()
            # Save first, grade second: keys an earlier pass got are stored.
            partial = _clean_and_save(layer, exc.data)
            clock.stored()
            _mark_rate_limited(layer.key, exc.reason, partial)
            return False
        clock.fetched()

        _clean_and_save(layer, data)
        clock.stored()

        return _finalize_layer(layer.key, data, empty_fails=layer.empty_fails)
    except Exception:
        logger.exception("[%s] %s failed — see error above", layer.label, layer.desc)
        _mark_failed(layer.key)
        return False


def _clean_and_save(layer: DictLayer, data: dict) -> dict:
    """Clean every frame in place, then save each; returns `data`."""
    if layer.clean is not None and data:
        logger.info("[Cleaning] Processing %s data ...", layer.key)
        for name in data:
            data[name] = layer.clean(name, data[name])

    for name, df in data.items():
        layer.save(name, df)
    return data


def _run_scraper_layer(
    key: str,
    label: str,
    desc: str,
    fetch: Callable[[], FetchResult],
    save: Callable[[str, Any], None],
    clean: Callable[[Any], Any] | None = None,
    empty_fails: bool = True,
    run_if: Callable[[], bool] | None = None,
    skip_msg: str | None = None,
) -> bool:
    """One FetchResult-based scraper layer (Layers 17-20).

    run_if/skip_msg: the DictLayer contract (#180) for a scraper layer —
    consulted before fetch(); False logs skip_msg and writes no freshness
    row, because the layer never ran. SCRAPER_LAYER_RUN_IF names the gated
    scraper layers so tests/test_doctor.py can pin the catalog against them.

    empty_fails: a daily quote source that returns zero rows is broken
    (CEPEA, AgRural, Gulf bids); SAFEX legitimately publishes nothing on
    JSE holidays, so its empty result records as no-publication instead.

    Rows arriving is not the same as *new* rows arriving, so the success
    path runs the same LAYER_MAX_DATA_AGE_DAYS recency gate the dict layers
    get. It previously did not, which left every scraper layer able to stamp
    a fresh last_success off a frozen upstream — the exact failure the gate
    exists to catch, and a live risk here because the SAFEX page re-serves
    the previous session's rows rather than emptying (#157). Layers absent
    from LAYER_MAX_DATA_AGE_DAYS are still not checked, so this changes
    behaviour only for those that opt in by carrying a budget.
    """
    try:
        if run_if is not None and not run_if():
            logger.info("[%s] %s", label, skip_msg or f"{desc} skipped (not configured)")
            return False

        clock = run_clock.start(key)
        logger.info("[%s] Fetching %s ...", label, desc)
        result = fetch()
        clock.fetched()

        if result.has_rows:
            # Clean before the recency check: the check reads the cleaners'
            # own date conventions (_DATE_COLUMNS), not the raw upstream ones.
            cleaned: dict[str, Any] = {}
            for name, df in result.data.items():
                if clean is not None:
                    df = clean(df)
                cleaned[name] = df
                # Save before grading, as _run_dict_layer does: a stale
                # upstream still gets its rows stored (they dedupe against
                # what is there), and only the freshness verdict changes.
                save(name, df)
            clock.stored()
            # Same reasoning as _finalize_layer: stamp the observation date
            # off the cleaned frames, so the latency surfaces and the recency
            # verdict below read one number.
            latest = _latest_observation_date(cleaned, key)
            clock.observed(latest.date() if latest is not None else None)

            # A partial result (FetchResult.partial) reaches here with rows
            # *and* status='failed'. Its rows are saved above like any
            # other — but the verdict is the failure, so last_success does
            # not advance off a run where some keys never answered.
            if result.status == "failed":
                logger.error("[%s] %s partial: %s", label, desc, result.error)
                _mark_incomplete(key, rows_fetched=result.total_rows)
                return False

            if not _check_layer_recency(key, cleaned, rows_fetched=result.total_rows):
                return False

            save_freshness(key, result.total_rows)
            logger.info("[%s] %s: %d rows saved", label, key, result.total_rows)
            return True

        if empty_fails or result.status == "failed":
            logger.error("[%s] %s failed: %s", label, desc, result.error)
            _mark_failed(key)
        else:
            logger.warning("[%s] %s empty: %s", label, desc, result.error)
            _mark_empty(key)
        return False
    except Exception:
        logger.exception("[%s] %s failed — see error above", label, desc)
        _mark_failed(key)
        return False


def _build_dict_layers(history_period: str = DEFAULT_HISTORY_PERIOD) -> list[DictLayer]:
    """The Layer 1-13 table: uniform dict-of-frames layers.

    Module-level rather than inline in run() so tests can inspect the
    wiring — DictLayer flags like empty_fails change behaviour and are
    otherwise only reachable by executing the whole pipeline.

    Every fetch/save/clean is a lambda, so main.<fetcher> is resolved
    from module globals at call time and monkeypatching still works
    regardless of when this table is built.

    ``history_period`` is threaded into the two yfinance layers so the fast
    refresh can pull a short window instead of fifteen years — the single
    change that makes the price path cheap (see config.FAST_REFRESH_*). It is
    a parameter of the *table*, not of the fast path, so the fast path stays
    the same code as the daily build with one argument different rather than
    a second pipeline that can drift from it. In particular the settlement
    guard, the cleaners and the LAYER_MIN_KEYS floor are unchanged and
    unbypassable on this route.
    """
    return [
        DictLayer(
            "prices", "Layer 1", "commodity futures prices",
            fetch=lambda: fetch_prices(period=history_period),
            save=lambda n, d: save_price_data(n, d),
            clean=lambda n, d: clean_ohlcv(d, label=n),
        ),
        # Key-gated like Layers 10, 13 and 30 (#424): an unset key is
        # "never ran" — no freshness row, nothing in _HARD_FAILURES, no
        # ci-alert issue. Before this the fetcher returned nothing and the
        # empty result graded as `failed`, the collapse invariant 1 forbids.
        DictLayer(
            "usda", "Layer 2", "USDA soybean data",
            fetch=lambda: fetch_soybean_overview(),
            save=lambda n, d: save_usda_data(d, n),
            run_if=usda_configured,
            skip_msg="USDA soybean data skipped (USDA_API_KEY not set)",
        ),
        DictLayer(
            "crop_progress", "Layer 2b", "USDA crop progress/condition",
            fetch=lambda: fetch_all_crop_progress(),
            save=lambda n, d: save_crop_progress(n, d),
            run_if=usda_configured,
            skip_msg="USDA crop progress skipped (USDA_API_KEY not set)",
        ),
        DictLayer(
            "fred", "Layer 3", "FRED economic indicators",
            fetch=lambda: fetch_all_series(),
            save=lambda n, d: save_fred_data(n, d),
            clean=lambda n, d: clean_fred_series(d),
            run_if=fred_configured,
            skip_msg="FRED skipped (FRED_API_KEY not set)",
        ),
        DictLayer(
            "cot", "Layer 4", "CFTC Commitment of Traders data",
            fetch=lambda: fetch_cot_recent(),
            save=lambda n, d: save_cot_data(n, d),
            clean=lambda n, d: clean_cot(d),
        ),
        DictLayer(
            "weather", "Layer 5", "weather for growing regions",
            fetch=lambda: fetch_all_regions(),
            save=lambda n, d: save_weather_data(n, d),
            clean=lambda n, d: clean_weather(d),
        ),
        # River stage sits next to weather because that is what it is: water
        # is the freight leg of a cash bid, and both layers date rows the same
        # way and carry forecast rows the recency gate must exclude. Two run
        # units rather than one because the providers fail independently —
        # a quiet Argentine endpoint must not take the Mississippi leg down.
        DictLayer(
            "river_us", "Layer 27", "Mississippi river stage (NOAA NWPS)",
            fetch=lambda: fetch_nwps_gauges(),
            save=lambda n, d: save_river_levels(n, d),
            clean=lambda n, d: clean_river_levels(d),
        ),
        DictLayer(
            "river_ar", "Layer 28", "Paraná river stage at Rosario (INA)",
            fetch=lambda: fetch_ina_gauges(),
            save=lambda n, d: save_river_levels(n, d),
            clean=lambda n, d: clean_river_levels(d),
            # One gauge, so no LAYER_MIN_KEYS floor to derive from. INA serves
            # this series back to 1884 and a river has a level every day —
            # an empty return means the request or the parse broke, never
            # "nothing to report today".
            empty_fails=True,
        ),
        # Storm wind is tradeable weather for the river's reason. Two run units
        # on the 27/28 precedent: the agencies fail independently, and a JTWC
        # outage must not turn the US Gulf reading `failed`. A source that
        # answered always yields a one-row `status` frame — "asked, none
        # active" is the answer a clear port depends on, so it passes the shape
        # gate and stamps last_success. An empty dict is therefore never a
        # quiet basin. No LAYER_MAX_DATA_AGE_DAYS: the status row is dated
        # today by construction, so a day budget would prove nothing; each
        # advisory's age is graded in hours by the assessment instead.
        DictLayer(
            "cyclones_nhc", "Layer 34", "tropical-cyclone forecasts (NOAA NHC)",
            fetch=lambda: fetch_nhc_storms(),
            save=lambda n, d: save_cyclone_frame("NHC", n, d),
            clean=lambda n, d: clean_cyclone_frame(n, d),
            empty_fails=True,
        ),
        DictLayer(
            "cyclones_jtwc", "Layer 35", "tropical-cyclone forecasts (JTWC)",
            fetch=lambda: fetch_jtwc_storms(),
            save=lambda n, d: save_cyclone_frame("JTWC", n, d),
            clean=lambda n, d: clean_cyclone_frame(n, d),
            empty_fails=True,
        ),
        DictLayer(
            "psd", "Layer 6", "USDA FAS PSD global data",
            fetch=lambda: fetch_psd_all(),
            save=lambda n, d: save_psd_data(n, d),
            clean=lambda n, d: clean_psd(d),
        ),
        DictLayer(
            "currencies", "Layer 7", "currency pairs",
            fetch=lambda: fetch_currencies(period=history_period),
            save=lambda n, d: save_currency_data(n, d),
            clean=lambda n, d: clean_ohlcv(d, label=n),
        ),
        DictLayer(
            "worldbank", "Layer 8", "World Bank Pink Sheet prices",
            fetch=lambda: fetch_worldbank_prices(),
            save=lambda n, d: save_worldbank_data(n, d),
            clean=lambda n, d: clean_worldbank(d),
            empty_fails=True,
        ),
        DictLayer(
            "ec_oilseeds", "Layer 22", "EC weekly EU rapeseed (Moselle) FOB",
            fetch=lambda: fetch_ec_oilseed_prices(),
            save=lambda n, d: save_ec_oilseed_prices(n, d),
            clean=lambda n, d: clean_ec_oilseeds(d),
            # Single series, so no LAYER_MIN_KEYS floor to derive from. The
            # workbook carries ~400 weekly rows of history on every fetch and
            # has not missed a Wednesday since 2018 — an empty return means
            # the download, the parse, or the stale-file guard broke, never
            # "the Commission published nothing this week".
            empty_fails=True,
        ),
        DictLayer(
            "comexstat", "Layer 31", "MDIC Comex Stat Brazil soy-complex exports",
            fetch=lambda: fetch_brazil_exports(),
            save=lambda n, d: save_brazil_exports(n, d),
            clean=lambda n, d: clean_brazil_exports(d),
            # No empty_fails override: the LAYER_MIN_KEYS floor of 3 already
            # derives it — zero products back is an outage, never a month
            # MDIC skipped. The not-yet-released month is handled upstream of
            # grading: the fetcher bounds the data at MDIC's declared month.
        ),
        DictLayer(
            "nass_fats_oils", "Layer 39", "USDA NASS Fats & Oils US soybean crush",
            fetch=lambda: fetch_nass_fats_oils(),
            save=lambda n, d: save_nass_fats_oils(n, d),
            clean=lambda n, d: clean_nass_fats_oils(d),
            # No empty_fails override: the LAYER_MIN_KEYS floor of 4 derives
            # it. All four items come out of one table in one zip, so a
            # missing item is a parse fault, and the parser raises first.
        ),
        DictLayer(
            "gtr_ocean_freight", "Layer 26", "AMS GTR ocean freight to Japan",
            fetch=lambda: fetch_gtr_ocean_freight(),
            save=lambda n, d: save_ocean_freight(n, d),
            clean=lambda n, d: clean_ocean_freight(d),
        ),
        DictLayer(
            "gtr_vessels", "Layer 26b", "AMS GTR grain vessel lineups",
            fetch=lambda: fetch_gtr_vessel_activity(),
            save=lambda n, d: save_port_vessel_activity(n, d),
            clean=lambda n, d: clean_port_vessel_activity(d),
        ),
        DictLayer(
            "us_processor_cash", "Layer 30", "AMS 3511 US processor cash oil and meal",
            fetch=lambda: fetch_processor_cash(),
            save=lambda n, d: save_processor_cash(n, d),
            # Key-gated like Layers 10 and 13: no MARS_API_KEY is "never ran",
            # recorded as such, never a failure and never an empty success.
            run_if=processor_cash_configured,
            skip_msg="US processor cash skipped (MARS_API_KEY not set)",
            # One frame, so no LAYER_MIN_KEYS floor to derive from. The archive
            # carries 230+ weeks on every pull — empty means the pull, the
            # mapping or the reconciliation broke, never "nothing published".
            empty_fails=True,
        ),
        DictLayer(
            "dce", "Layer 9", "DCE futures (AKShare)",
            # Continuous series plus the named months behind them (B29 #503,
            # #746), each product its own catalog key so a missing product is a
            # named gap. captured_dce_contracts is read at fetch time, so an
            # expired month already stored (seed or earlier run) is not re-asked.
            fetch=lambda: {**fetch_dce_futures(),
                           **fetch_dce_named_months(stored=captured_dce_contracts())},
            save=lambda n, d: (
                save_dce_contract_bars(DCE_NAMED_MONTH_KEYS[n], d)
                if n in DCE_NAMED_MONTH_KEYS else save_dce_futures_data(n, d)
            ),
            clean=lambda n, d: clean_dce_futures(d),
        ),
        DictLayer(
            "export_sales", "Layer 10", "USDA export sales",
            fetch=lambda: fetch_all_export_sales(),
            save=lambda n, d: save_export_sales(n, d),
            clean=lambda n, d: clean_export_sales(d),
            run_if=export_sales_configured,
            skip_msg="Export sales skipped (FAS_API_KEY not set)",
        ),
        DictLayer(
            "forward_curve", "Layer 11", "forward curves",
            fetch=lambda: fetch_all_forward_curves(),
            save=lambda n, d: save_forward_curve(n, d),
            clean=lambda n, d: clean_forward_curve(d),
        ),
        DictLayer(
            "contract_bars", "Layer 11b", "named-contract daily bars",
            # captured_contract_tickers is read at fetch time, after
            # import_history() has seeded the ephemeral CI database — an
            # expired contract captured on any earlier day is therefore
            # never re-probed.
            fetch=lambda: fetch_all_contract_bars(captured_contract_tickers()),
            save=lambda n, d: save_contract_bars(n, d),
            clean=lambda n, d: clean_contract_bars(d),
        ),
        DictLayer(
            "wasde", "Layer 12", "WASDE monthly estimates",
            fetch=lambda: fetch_wasde_estimates(),
            save=lambda n, d: save_wasde(n, d),
            clean=lambda n, d: clean_wasde(d),
            # No LAYER_MIN_KEYS floor to derive from, and every monthly
            # workbook carries 12+ months — empty means the download or
            # parse broke, never "nothing published".
            empty_fails=True,
        ),
        DictLayer(
            "eia", "Layer 13", "EIA energy/biofuel data",
            fetch=lambda: fetch_all_eia(),
            save=lambda n, d: save_eia_data(n, d),
            clean=lambda n, d: clean_eia(d),
            run_if=eia_configured,
            skip_msg="EIA skipped (EIA_API_KEY not set)",
        ),
        DictLayer(
            "epa_rfs", "Layer 29", "EPA RFS (RIN generation, RIN prices, RVOs)",
            fetch=lambda: fetch_epa_rfs(),
            save=lambda n, d: save_epa_rfs(n, d),
            clean=lambda n, d: clean_epa_rfs(n, d),
        ),
    ]


def _run_custom_layers(results: dict[str, bool]) -> None:
    """Layers 14-25: the sources that do not fit the DictLayer shape.

    Lifted out of run() unchanged so that selecting a subset of layers is a
    predicate at one call site rather than a conditional wrapped around a
    hundred lines. The fast refresh path (config.FAST_REFRESH_LAYERS) is
    entirely dict layers, so it simply does not call this.
    """
    # ── Layer 14: USDA Crush/Processing + Export Inspections ──────
    # Custom: two sources (QuickStats CRUSHED + AMS text report) sharing
    # one freshness key, with a per-commodity save split.
    try:
        logger.info("[Layer 14] Fetching USDA crush data + export inspections ...")
        total_14 = 0

        # Crush data (same USDA API, stat_category=CRUSHED). Only this half
        # needs the key (#424): with USDA_API_KEY unset the call is skipped
        # outright and the layer is still graded on the keyless inspections
        # report below, so the layer runs degraded (no crush frame), never
        # failed-for-want-of-a-key. The catalog lists it under `degrades`
        # for that reason — it is not a run_if skip.
        if usda_configured():
            crush_df = fetch_crush_data()
            if not crush_df.empty:
                save_usda_data(crush_df, "CRUSHED")
                total_14 += len(crush_df)
        else:
            logger.info("[Layer 14] Crush call skipped (USDA_API_KEY not set); grading on inspections only")
            crush_df = pd.DataFrame()

        # Export inspections (AMS text report)
        insp_result = fetch_export_inspections()
        insp_df = insp_result.data.get("inspections")
        if insp_df is not None and not insp_df.empty:
            insp_df = clean_inspections(insp_df)
            for commodity in insp_df["commodity"].unique():
                subset = insp_df[insp_df["commodity"] == commodity]
                save_inspections(commodity, subset)
            total_14 += len(insp_df)

        # Port-area breakdown (Table C of the same report)
        flows_df = insp_result.data.get("port_flows")
        if flows_df is not None and not flows_df.empty:
            save_port_flows(flows_df)
            total_14 += len(flows_df)

        # Destination-country breakdown (same report)
        dest_df = insp_result.data.get("destinations")
        if dest_df is not None and not dest_df.empty:
            save_inspection_destinations(dest_df)
            total_14 += len(dest_df)

        if total_14 > 0:
            # Same shape → recency gates as every dict layer: the report is
            # weekly and a frozen PDF link would otherwise stamp success
            # forever (A3 #300 §7 made the budget universal).
            # The inspections tables are the dated leg (week_ending); the
            # annual crush frame has no date and rides along undated, so a
            # run with crush rows but no inspections report cannot certify
            # recency and grades failed rather than fresh.
            frames = {
                "crush": crush_df, "inspections": insp_df,
                "port_flows": flows_df, "destinations": dest_df,
            }
            results["crush_inspections"] = _finalize_layer(
                "crush_inspections",
                {k: (v if v is not None else pd.DataFrame()) for k, v in frames.items()},
                empty_fails=False,
            )
        elif insp_result.status == "failed":
            logger.error("[Layer 14] Inspections failed: %s", insp_result.error)
            _mark_failed("crush_inspections")
        else:
            logger.warning("[Layer 14] Crush/inspections returned no data")
            _mark_empty("crush_inspections")
    except Exception:
        logger.exception("[Layer 14] Crush/inspections failed — see error above")
        _mark_failed("crush_inspections")

    # ── Layer 15: CONAB Brazil Crop Estimates ─────────────────────
    # Custom: single national DataFrame, not a dict of frames.
    try:
        logger.info("[Layer 15] Fetching CONAB Brazil estimates ...")
        conab_result = fetch_conab_estimates()

        if conab_result.status == "ok":
            conab_df = clean_conab(conab_result.data["national"])
            save_brazil_estimates(conab_df)
            # report_date is the file's publication date, so the universal
            # recency gate (A3 #300 §7) is what notices a survey that stops.
            results["conab"] = _finalize_layer("conab", {"national": conab_df}, empty_fails=True)
        else:
            # CONAB's file carries the whole survey history every fetch, so
            # no national frame means the download or the UF aggregation
            # broke — not "no estimate published" (#175). The fetcher's
            # reason is the line that says which (#613).
            logger.error(
                "[Layer 15] CONAB failed: %s — recording as failed",
                conab_result.error or f"fetch status {conab_result.status!r}, no reason given",
            )
            _mark_failed("conab")
    except Exception:
        logger.exception("[Layer 15] CONAB failed — see error above")
        _mark_failed("conab")

    # ── Layer 15b: CONAB weekly farmgate prices ───────────────────
    # Paraná producer-price series — cross-checks the CEPEA/ESALQ Paraná
    # wholesale indicator (Layer 17). Own commodity key; never spliced.
    results["conab_precos"] = _run_scraper_layer(
        "conab_precos", "Layer 15b", "CONAB weekly farmgate prices",
        fetch=lambda: fetch_conab_farmgate(),
        save=lambda n, d: save_brazil_spot(n, d),
        clean=lambda d: clean_brazil_spot(d),
    )

    # ── Layer 16: India Domestic Soy Prices ───────────────────────
    # Two publishers since 2026-11-17, never pooled: NCDEX's polled Indore
    # spot (headline) and MSAMB's Maharashtra mandi median. Agmarknet's
    # report API demands a captcha since 2026-10-09 (#449), so
    # fetchers/mandi.py is dormant. Each run re-reads both trailing windows
    # of completed days, and both publish every trading day, so empty is
    # never a closed-mandi day.
    results["india_domestic"] = _run_scraper_layer(
        "india_domestic", "Layer 16", "India soy prices (NCDEX Indore spot · MSAMB)",
        fetch=lambda: fetch_india_domestic(),
        save=lambda n, d: save_india_domestic(n, d),
        clean=lambda d: clean_india_domestic(d),
        empty_fails=True,
    )

    # ── Layers 17-20: FetchResult scraper layers ──────────────────
    # Layer 17: CEPEA/ESALQ indicators read from cepea.org.br itself
    # (2026-11-16). Notícias Agrícolas, the 2026-07-30 → 11-08 source,
    # now serves a Cloudflare challenge to every client.
    results["cepea"] = _run_scraper_layer(
        "cepea", "Layer 17", "CEPEA/ESALQ soy indicators",
        fetch=lambda: fetch_cepea(),
        save=lambda n, d: save_brazil_spot(n, d),
        clean=lambda d: clean_brazil_spot(d),
    )
    results["safex"] = _run_scraper_layer(
        "safex", "Layer 18", "JSE SAFEX South Africa soy prices",
        fetch=lambda: fetch_safex(),
        save=lambda n, d: save_safex(n, d),
        clean=lambda d: clean_safex(d),
        empty_fails=False,
    )
    # Layer 18b: the JSE's own MTM file (#706) — what the South Africa page
    # reads. Layer 18 above stays as the fallback source. The fetcher returns
    # rows on a JSE holiday (the previous session, under its own date), so an
    # empty result is never a normal outcome here.
    results["jse_mtm"] = _run_scraper_layer(
        "jse_mtm", "Layer 18b", "JSE MTM file (SAFEX soy and sunflower)",
        fetch=lambda: fetch_jse_mtm(),
        save=lambda n, d: save_jse_mtm(n, d),
        # A JSE holiday (or a late file) publishes nothing: no_publication.
        empty_fails=False,
    )
    results["agrural"] = _run_scraper_layer(
        "agrural", "Layer 19", "AgRural Paranaguá port soy bid",
        fetch=lambda: fetch_agrural(),
        save=lambda n, d: save_brazil_spot(n, d),
        clean=lambda d: clean_brazil_spot(d),
    )
    results["gulf_bids"] = _run_scraper_layer(
        "gulf_bids", "Layer 20", "AMS Gulf export bids",
        fetch=lambda: fetch_gulf_bids(),
        save=lambda n, d: save_gulf_bids(d),
    )
    # Layer 21: walks back over weekends/holidays itself, so an empty
    # result genuinely means the source is broken → empty_fails stays on.
    results["magyp_fob"] = _run_scraper_layer(
        "magyp_fob", "Layer 21", "Argentina MAGyP official FOB prices",
        fetch=lambda: fetch_magyp_fob(),
        save=lambda n, d: save_argentina_fob(d),
    )
    # Layer 23: South Africa's physical flow leg. The DT-SWP export carries
    # every season in one file, so it is never legitimately empty — an empty
    # return means the source broke, and empty_fails stays on (the default).
    # Layer 22 is reserved for the Nigeria AFEX leg (PR #166, in flight).
    results["sagis"] = _run_scraper_layer(
        "sagis", "Layer 23", "SAGIS South Africa weekly producer deliveries",
        fetch=lambda: fetch_sagis_deliveries(),
        save=lambda n, d: save_sagis_deliveries(n, d),
        clean=lambda d: clean_sagis_deliveries(d),
    )
    # Layer 24: the same reporter's monthly balance sheet — SA soybean
    # imports, exports, crush volume and stocks. SA2 (#203) was filed for
    # SAGIS's *weekly* trade flow and its 8-week forward intentions; those
    # are published for maize and wheat only, so no soy trade series exists
    # at weekly cadence (verified live 2026-08-12). The season workbook
    # always carries at least one reported month, so empty_fails stays on.
    results["sagis_smd"] = _run_scraper_layer(
        "sagis_smd", "Layer 24", "SAGIS South Africa monthly soybean S&D",
        fetch=lambda: fetch_sagis_supply_demand(),
        save=lambda n, d: save_sagis_smd(n, d),
        clean=lambda d: clean_sagis_smd(d),
    )
    # Layer 25: South Africa's official crop estimate. The layer re-reads
    # every release in its parse window each run, so an empty return means
    # the listing page or the report layout changed — empty_fails stays on.
    results["cec"] = _run_scraper_layer(
        "cec", "Layer 25", "CEC South Africa official crop estimates",
        fetch=lambda: fetch_cec_estimates(),
        save=lambda n, d: save_cec_estimates(n, d),
    )
    # Layer 32: SEA India's weekly rate sheet — meal FAS Kandla and degum CIF
    # Mumbai, the India legs no other source carries. Published while
    # config.SEA_PUBLISH is True (owner decision 2026-10-21): exported to
    # data/history/ and rendered on the headline's India panel through
    # analysis/india_parity.py. SEA has published weekly since 2018 and every run re-reads a
    # trailing quarter, so an empty return is a broken listing (empty_fails).
    results["sea_india"] = _run_scraper_layer(
        "sea_india", "Layer 32", "SEA India weekly rate sheet",
        fetch=lambda: fetch_sea_rates(),
        save=lambda n, d: save_sea_india_rates(n, d),
    )
    # Layer 33: SOPA's state-wise kharif estimate, the only state-level
    # Indian soybean crop figure in the stack. Published while
    # config.SOPA_PUBLISH is True (owner decision 2026-10-21): exported to
    # data/history/ and rendered through analysis/india_crop.py.
    # The next kharif's page is empty until the Soy Conclave in mid-October,
    # so a run that finds no table for any year asked is no_publication,
    # not a failure (empty_fails off); a table that will not parse still is.
    results["sopa_crop"] = _run_scraper_layer(
        "sopa_crop", "Layer 33", "SOPA India state-wise crop estimate",
        fetch=lambda: fetch_sopa_estimates(),
        save=lambda n, d: save_sopa_crop_estimates(n, d),
        empty_fails=False,
    )
    # Layer 36: AFEX serves the whole SSBS history on every call, so an
    # empty result means the feed is broken rather than merely quiet →
    # empty_fails stays on. Published by owner decision 2026-11-05
    # (config.AFEX_PUBLISH_RAW); the history export rides on the same flag.
    results["afex"] = _run_scraper_layer(
        "afex", "Layer 36", "AFEX Nigeria soybean reference price",
        fetch=lambda: fetch_afex(),
        save=lambda n, d: save_nigeria_spot(n, d),
        clean=lambda d: clean_nigeria_spot(d),
    )
    # Layer 37: Euronext MATIF rapeseed delayed trades. Public since
    # 2026-12-01 (owner decision): runs everywhere, CI included, and its
    # table rides the history export (config.MATIF_PUBLISH). A 404 on both
    # delayed files is a closed venue, not an outage (empty_fails off).
    results["matif"] = _run_scraper_layer(
        "matif", "Layer 37", "Euronext MATIF rapeseed (ECO) delayed trades",
        fetch=lambda: fetch_matif_trades(known=read_matif_instruments()),
        save=lambda n, d: save_matif_futures(n, d),
        clean=lambda d: clean_matif(d),
        empty_fails=False,
    )
    # Layer 38: ANEC weekly Brazil port shipments and line-up (#707). The
    # listing always names at least the newest weekly article, and an
    # unchanged article is carried from the table rather than re-read, so an
    # empty return is a broken listing (empty_fails).
    results["anec"] = _run_scraper_layer(
        "anec", "Layer 38", "ANEC Brazil port shipments and line-up",
        fetch=lambda: fetch_anec_port_flows(
            stored=read_brazil_port_flows(),
            stored_projections=read_brazil_export_projections(),
            stored_shipments=read_brazil_monthly_shipments(),
        ),
        save=_save_anec,
    )


def _save_anec(name: str, df: pd.DataFrame) -> None:
    """Layer 38's three frames to their three tables: the port flows (shipped
    and scheduled), the monthly projections (a forecast, never shipments) and
    ANEC's shipped month totals."""
    savers = {
        anec.FRAME: save_brazil_port_flows,
        anec.PROJECTION_FRAME: save_brazil_export_projections,
        anec.SHIPMENT_FRAME: save_brazil_monthly_shipments,
    }
    if name not in savers:
        raise ValueError(f"Layer 38: no table for frame {name!r}")
    savers[name](name, df)


# Scraper layers gated like the key-gated DictLayers: the doctor catalog's
# `skips` must name a gate here or a DictLayer.run_if (tests/test_doctor.py).
# Empty since Layer 37 went public (2026-12-01); the mechanism stays.
SCRAPER_LAYER_RUN_IF: dict[str, Callable[[], bool]] = {}


def run(
    layer_keys: tuple[str, ...] | None = None,
    history_period: str = DEFAULT_HISTORY_PERIOD,
) -> int:
    """Fetch, clean and store the data layers; return a process exit code.

    ``layer_keys`` restricts the run to a subset — the fast refresh path
    passes ``config.FAST_REFRESH_LAYERS``. ``None`` runs everything, which is
    the daily build.

    A restricted run is a *different question*, not a partial answer to the
    same one, and the summary says so: ``results`` is keyed on the selected
    layers only, so a fast refresh does not report twenty-four untouched
    layers as failures and ``scripts/ci_layer_alert.py`` does not open an
    outage issue for every source it deliberately did not ask.

    What a restricted run does NOT skip is the history round-trip. The
    snapshot-only tables (forward_curve among them) exist only as the
    committed CSVs on a fresh runner, so a fast refresh that skipped the
    import would generate a site with no curve history and the export would
    then refuse the shrink — a correct refusal, of a hole we created.
    """
    setup_logging()
    # Say up front which layers cannot fetch. Each one also logs its own skip
    # later, but scattered across a full run those read as ordinary noise;
    # the reason a run is degraded belongs at the top of it.
    for name, layers in missing_api_keys().items():
        if API_KEY_CATALOG[name].skips or API_KEY_CATALOG[name].degrades:
            logger.warning("%s is not set — %s will run degraded or skip", name, layers)
        else:
            # A route, not a gate (#637): the layer runs in full, on its fallback.
            logger.warning("%s is not set — %s runs on its fallback route", name, layers)
    _HARD_FAILURES.clear()
    _NO_PUBLICATION.clear()
    _STALE_LAST_KNOWN_GOOD.clear()
    _INCOMPLETE_KEY_COVERAGE.clear()
    _RATE_LIMITED.clear()
    quarantine.reset()
    run_clock.reset()

    selected = tuple(layer_keys) if layer_keys is not None else PRODUCTION_LAYER_KEYS
    unknown = [key for key in selected if key not in PRODUCTION_LAYER_KEYS]
    if unknown:
        # Hard-fail rather than silently running fewer layers than asked: a
        # typo'd layer key would otherwise read as a healthy short run.
        raise ValueError(
            f"unknown layer key(s): {', '.join(sorted(unknown))}. "
            f"Known: {', '.join(PRODUCTION_LAYER_KEYS)}"
        )
    restricted = layer_keys is not None
    mode = "fast" if restricted else "full"
    run_evidence = layer_runs.build_run_evidence(datetime.now(timezone.utc), PRODUCTION_LAYER_KEYS)
    _write_run_evidence(run_evidence)

    logger.info("=" * 60)
    logger.info("  Mirror Market — Data Pipeline (%s)", mode)
    if restricted:
        logger.info("  layers: %s | history period: %s", ", ".join(selected), history_period)
    logger.info("=" * 60)

    # Track which layers succeeded vs failed
    results = dict.fromkeys(selected, False)
    # Layers intentionally short-circuited (upstream anti-bot walls) —
    # reported separately so the Failed list only carries real outages.
    disabled = sorted(DISABLED_LAYERS & set(selected))

    # ── Initialise database schema ─────────────────────────────────
    init_database()

    # ── Seed snapshot-only history from git-committed CSVs ─────────
    # Must hard-fail: exporting later from a DB that failed to seed
    # would overwrite the committed CSVs with today-only data.
    try:
        import_history()
    except HistoryImportError:
        logger.exception("History import failed — aborting before any export can clobber it")
        return 1

    # ── Layers 1-13: uniform dict-of-frames layers ────────────────
    dict_layers = _build_dict_layers(history_period=history_period)
    for layer in dict_layers:
        if layer.key not in results:
            continue
        results[layer.key] = _run_dict_layer(layer)

    if not restricted:
        _run_custom_layers(results)

    # ── Correct curve legs stored before their bar was final (B47 #622) ──
    # Before the export, so the deploy workflow commits the corrected rows.
    # A failure leaves the stored legs as captured — the state before this
    # step existed — so the run goes on, but the outcome is a {state, reason}
    # envelope in the run summary that scripts/ci_layer_alert.py relays: the
    # log alone would bury it under the repair's own per-run WARNINGs.
    curve_repair: dict[str, object]
    try:
        repaired = repair_forward_curve()
        curve_repair = {"state": "ok", "reason": None, "repaired": repaired}
        if repaired:
            logger.info("forward_curve repair: %s", ", ".join(f"{c} {n}" for c, n in sorted(repaired.items())))
    except Exception as exc:
        logger.exception("forward_curve repair failed — stored legs left as captured")
        curve_repair = {"state": "failed", "reason": f"{type(exc).__name__}: {exc}", "repaired": {}}

    # ── Export snapshot-only history back to git-committed CSVs ──
    # Failure exits non-zero so the workflow's commit step never runs
    # against half-written files (writes are atomic per table anyway).
    try:
        export_history()
    except Exception:
        logger.exception("History export failed — pipeline exiting with status 1")
        return 1

    # ── Update per-commodity freshness tracking ─────────────────
    try:
        update_commodity_freshness()
    except Exception:
        logger.exception("Per-commodity freshness update failed")

    # ── Run data health check ─────────────────────────────────
    try:
        from analysis.health import run_health_check
        health = run_health_check()
        if health["issues"]:
            logger.info("\n%s", health["summary"])
        else:
            logger.info("DATA HEALTH: All systems green")
    except Exception:
        logger.exception("Health check failed")

    # ── Verify ───────────────────────────────────────────────────
    logger.info("=" * 60)
    logger.info("  Verification Summary")
    logger.info("=" * 60)

    all_prices = read_prices()
    if all_prices.empty:
        logger.warning("  No price data in database!")
    else:
        for commodity in all_prices["commodity"].unique():
            subset = all_prices[all_prices["commodity"] == commodity]
            latest = subset.sort_values("Date").iloc[-1]
            logger.info(
                "  %15s  |  rows: %4d  |  latest close: %10.2f  |  date: %s",
                commodity, len(subset), latest["Close"], latest["Date"].date(),
            )

    # ── Final summary ────────────────────────────────────────────
    usable_partial = sorted(_USABLE_PARTIAL)
    # Green is full success only (A3 #300 §5); usable_partial is its own tally.
    succeeded = [name for name, ok in results.items() if ok and name not in _USABLE_PARTIAL]
    no_publication = sorted(_NO_PUBLICATION)
    outcome = _outcome_classes()
    stale_last_known_good = outcome["stale_last_known_good"]
    incomplete_key_coverage = outcome["incomplete_key_coverage"]
    upstream_failures = outcome["upstream_failure"]
    rate_limited = outcome["rate_limited"]
    degraded = outcome["degraded"]

    logger.info("-" * 60)
    if succeeded:
        logger.info("Succeeded (%d/%d): %s", len(succeeded), len(results), ", ".join(succeeded))
    if usable_partial:
        logger.warning(
            "Usable partial (%d/%d): %s", len(usable_partial), len(results), ", ".join(usable_partial),
        )
    if disabled:
        logger.info("Disabled (%d/%d): %s", len(disabled), len(results), ", ".join(disabled))
    if no_publication:
        logger.info("No publication (%d/%d): %s", len(no_publication), len(results), ", ".join(no_publication))
    if upstream_failures:
        logger.warning(
            "Upstream/ingest failure (%d/%d): %s",
            len(upstream_failures), len(results), ", ".join(upstream_failures),
        )
    if rate_limited:
        logger.warning(
            "Rate-limited by upstream quota (%d/%d): %s",
            len(rate_limited), len(results), ", ".join(rate_limited),
        )
    if stale_last_known_good:
        logger.warning(
            "Stale last-known-good (%d/%d): %s",
            len(stale_last_known_good), len(results), ", ".join(stale_last_known_good),
        )
    if incomplete_key_coverage:
        logger.warning(
            "Incomplete key coverage (%d/%d): %s",
            len(incomplete_key_coverage), len(results), ", ".join(incomplete_key_coverage),
        )
    quarantine_summary = quarantine.summary()
    if quarantine_summary["held"] or quarantine_summary["released"]:
        logger.warning(quarantine.describe(quarantine_summary))
    logger.info("Database saved to: data/storage/mirror_market.db")

    # ── Machine-readable run summary ─────────────────────────────
    # Consumed by scripts/ci_layer_alert.py in CI: distinct degradation
    # classes open/update a GitHub issue instead of vanishing into the logs.
    # Scoped to the layers this run actually asked for. A fast refresh does
    # not fetch FRED, and `results.get("fred")` returning None there would
    # read as "the critical FRED layer failed" and exit 1 on every single
    # fast run — a run that was never wrong, judged against a question it was
    # never asked.
    critical_failures = [
        name for name in CRITICAL_LAYERS if name in results and not results[name]
    ]
    # The streak save_freshness advanced this run, read back so the alerter
    # sees one number: which partials have persisted long enough to be
    # catalog drift (A3 #300 §6), and which keys each is missing.
    streaks = read_partial_streaks()
    usable_partial_detail = {
        name: {
            "missing_keys": streaks[name].missing_keys,
            "consecutive_runs": streaks[name].consecutive_runs,
        }
        for name in usable_partial if name in streaks
    }
    catalog_drift = sorted(
        name for name in usable_partial
        if name in streaks and streaks[name].escalates(USABLE_PARTIAL_ESCALATION_RUNS)
    )
    _write_pipeline_status({
        "mode": mode,
        "layers_requested": list(selected),
        "succeeded": succeeded,
        "failed": degraded,
        "disabled": disabled,
        "hard_failures": sorted(_HARD_FAILURES - DISABLED_LAYERS),
        "critical_failures": critical_failures,
        "operational_layer_count": len(results),
        "classifications": {
            "upstream_failure": upstream_failures,
            "no_publication": no_publication,
            "stale_last_known_good": stale_last_known_good,
            "incomplete_key_coverage": incomplete_key_coverage,
            "rate_limited": rate_limited,
            "usable_partial": usable_partial,
            "catalog_drift": catalog_drift,
        },
        # Held / released revisions this run (A2 #299): the store's verdicts,
        # tallied by pipeline.quarantine for the CI alert and the briefing.
        "quarantine": quarantine_summary,
        # The B47 (#622) forward_curve repair's outcome, relayed by the CI
        # alerter when it failed.
        "forward_curve_repair": curve_repair,
        "usable_partial_detail": usable_partial_detail,
        # The upstream's own refusal text, per rate-limited layer (#637).
        "rate_limited_detail": outcome["rate_limited_detail"],
        # What the record step files this run under (B38 #535): this run's
        # roster and per-key configured booleans, never the checkout's or the
        # record step's own env.
        layer_runs.RUN_EVIDENCE_KEY: run_evidence,
    })

    # ── Exit code ────────────────────────────────────────────────
    # Non-critical layer failures are logged but do not fail the run.
    # If a critical layer (prices or FRED economic) failed, exit 1 so
    # CI/deploy workflows can react.
    if critical_failures:
        logger.error(
            "Critical layer(s) failed: %s — pipeline exiting with status 1",
            ", ".join(critical_failures),
        )
        return 1

    # Systemic-outage backstop: no single non-critical layer fails the run,
    # but a broad sweep of upstream or data-quality failures means the
    # environment itself is broken and the deploy should not look green.
    active_failures = sorted(_HARD_FAILURES - DISABLED_LAYERS)
    if len(active_failures) > MAX_FAILED_LAYERS:
        logger.error(
            "%d active layers failed (threshold %d): %s — pipeline exiting with status 1",
            len(active_failures), MAX_FAILED_LAYERS, ", ".join(active_failures),
        )
        return 1
    return 0


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Run the Mirror Market data pipeline.")
    parser.add_argument(
        "--fast",
        action="store_true",
        # The layer count is read from the catalog, never written here: a
        # literal would be wrong the next time a layer is added, and this
        # string is the one place a reader learns what --fast gives up.
        help=(
            f"price-only refresh: fetch {', '.join(FAST_REFRESH_LAYERS)} over a "
            f"{FAST_REFRESH_HISTORY_PERIOD} window instead of all "
            f"{len(PRODUCTION_LAYER_KEYS)} layers over {DEFAULT_HISTORY_PERIOD}. "
            "Everything else about the run is identical — same settlement guard, "
            "same cleaners, same freshness grading."
        ),
    )
    parser.add_argument(
        "--doctor",
        action="store_true",
        help=(
            "setup check only: report every API key as set or missing (never its "
            "value) and the layers a missing one skips or degrades, then exit 1 if a "
            "CI-required key is missing. Fetches nothing, writes nothing."
        ),
    )
    parser.add_argument(
        "--history-period",
        choices=(DEFAULT_HISTORY_PERIOD, FAST_REFRESH_HISTORY_PERIOD),
        default=DEFAULT_HISTORY_PERIOD,
        help=(
            f"yfinance history window for the price and FX layers (default "
            f"{DEFAULT_HISTORY_PERIOD}). {FAST_REFRESH_HISTORY_PERIOD} is for a run "
            "started from a restored R2 seed (scripts/db_snapshot.py pull grants it) "
            "and is refused on a database without older price history."
        ),
    )
    args = parser.parse_args(argv)
    if args.fast and args.history_period != DEFAULT_HISTORY_PERIOD:
        parser.error("--history-period cannot be combined with --fast (it fixes its own window)")
    if args.doctor:
        # Imported here, not at the top: the doctor is the one entry point
        # that must work before anything else does, and main's import graph
        # is the thing a broken install trips over.
        from pipeline.doctor import run_doctor

        return run_doctor()
    if args.fast:
        return run(
            layer_keys=FAST_REFRESH_LAYERS,
            history_period=FAST_REFRESH_HISTORY_PERIOD,
        )
    if args.history_period != DEFAULT_HISTORY_PERIOD:
        import config
        from pipeline.db_snapshot import SnapshotError, assert_short_window_safe

        try:
            assert_short_window_safe(Path(config.DB_PATH), datetime.now(timezone.utc).date())
        except SnapshotError as exc:
            logger.error("Refusing --history-period %s: %s", args.history_period, exc)
            return 1
        logger.info("History window: %s (started from a restored seed)", args.history_period)
    return run(history_period=args.history_period)


if __name__ == "__main__":
    sys.exit(main())
