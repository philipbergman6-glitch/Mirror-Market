"""
Soy Complex Analytics Team.

This module is the "analytics desk" for a professional soy complex trader.
Each function represents an analyst who processes raw data into tradeable
intelligence across Soybeans (ZS=F), Soybean Oil (ZL=F), and Soybean Meal (ZM=F).

The analysts:
    1. Command Center   — snapshot of all 3 legs + crush + key metrics
    2. Supply Analyst    — WASDE balance sheet, CONAB vs USDA, PSD global stocks
    3. Demand Analyst    — China buying pace, crush volumes, biodiesel pull, inspections
    4. Technicals Analyst — technicals + signals for all 3 soy legs
    5. Relative Value    — soy oil vs palm oil, crush margin, inter-leg ratios
    6. Risk Analyst      — BRL/USD, COT crowding, weather threats
    7. Seasonal Analyst  — current vs historical norms for all 3 legs
    8. Forward Curve     — term structure for all 3 soy contracts

Key concepts for learning:
    - Each analyst returns a dict of structured data (not display strings)
    - The dashboard renders the data; the analyst just computes it
    - This separation means you could use the same analysts for
      email reports, Slack bots, or algorithmic signals
"""

import logging
import sqlite3
from datetime import date
from typing import Any

import pandas as pd

import config
from analysis import weather_alerts
from analysis.crop_year import psd_year_for_crop_year, psd_year_label
from analysis.futures.domain import contracts_from
from analysis.loaders import (
    PCT_WITHHELD_ATTR,
    adjusted_commodities,
    load_currencies,
    load_prices,
    named_lookback_move,
)
from analysis.nass_crush import latest_crush
from analysis.seasonal import current_vs_seasonal, monthly_seasonal
from analysis.signals import detect_all_signals, is_near_roll, suppress_near_roll_signals
from analysis.spreads import (
    compute_brazil_basis,
    compute_crush_spread,
    compute_domestic_basis,
    fx_close_on,
    strike_cross_venue_spread,
)
from analysis.stocks_to_use import compute_stocks_to_use, detect_tight_supply
from analysis.thin_day import rule_from_spec, thin_day
from config import (
    CEC_ATTRIBUTION,
    CEC_PSD_COUNTERPARTS,
    CEC_PSD_YEAR_OFFSET,
    CONAB_FARMGATE_SERIES,
    CRUSH_MEAL_FACTOR,
    CRUSH_OIL_FACTOR,
    INDIA_SOYBEAN_MSP,
    MANDI_SERIES_MH,
    MARKETS,
    NCDEX_SPOT_SERIES,
    SAGIS_ATTRIBUTION,
)
from pipeline.query import (
    read_brazil_estimates,
    read_brazil_spot,
    read_cec_estimates,
    read_cot,
    read_crop_progress,
    read_dce_futures,
    read_economic,
    read_eia_data,
    read_export_sales,
    read_freshness,
    read_india_domestic,
    read_inspections,
    read_jse_mtm,
    read_jse_mtm_curve,
    read_psd,
    read_sagis_deliveries,
    read_sagis_supply_demand,
    read_wasde,
    read_weather,
)
from pipeline.units import (
    convert_df_to_mt,
    mt_label,
    thousand_metric_tons_to_metric_tons,
    to_metric_tons,
)

logger = logging.getLogger(__name__)

# The 3 soy legs — everything in this module focuses on these
SOY_LEGS = ["Soybeans", "Soybean Oil", "Soybean Meal"]

# Minimum observations before 1Y basis distribution stats are reported.
_BASIS_STATS_MIN_OBS = 20

# Key growing regions for soy — the soy subset of config.GROWING_REGIONS,
# which also holds rapeseed, sunflower, canola and palm pins (M14 #207). A
# test pins every name here to a live region.
SOY_WEATHER_REGIONS = [
    "US Midwest (Iowa)", "US Illinois", "US Nebraska",
    "Brazil Mato Grosso", "Brazil Parana", "Brazil Rio Grande do Sul",
    "Argentina Pampas", "Argentina Cordoba",
    "Paraguay Alto Parana",
    "India Madhya Pradesh", "India Maharashtra",
    "China Heilongjiang",
    "South Africa Free State", "South Africa Mpumalanga",
    "Nigeria Benue", "Nigeria Kaduna",
]

# Key currencies for soy trade
SOY_CURRENCIES = ["BRL/USD", "CNY/USD", "ARS/USD", "ZAR/USD", "NGN/USD", "INR/USD"]

# Emerging market countries for deep dive
EMERGING_MARKET_COUNTRIES = ["South Africa", "India", "Nigeria", "Brazil"]
EMERGING_MARKET_CURRENCIES = {
    "South Africa": "ZAR/USD",
    "India": "INR/USD",
    "Nigeria": "NGN/USD",
    "Brazil": "BRL/USD",
}
EMERGING_MARKET_WEATHER = {
    "South Africa": ["South Africa Free State", "South Africa Mpumalanga"],
    "India": ["India Madhya Pradesh", "India Maharashtra"],
    "Nigeria": ["Nigeria Benue", "Nigeria Kaduna"],
    "Brazil": ["Brazil Mato Grosso", "Brazil Parana", "Brazil Rio Grande do Sul"],
}


# ---------------------------------------------------------------------------
# Helper: filter the shared loaders down to the soy-relevant subset.
# ---------------------------------------------------------------------------

_SOY_PRICE_TARGETS = SOY_LEGS + ["Palm Oil (CME)", "Corn"]


def _load_soy_prices() -> dict[str, pd.DataFrame]:
    """Soy-relevant slice of `load_prices(with_technicals=True)`."""
    all_prices = load_prices(with_technicals=True)
    return {c: all_prices[c] for c in _SOY_PRICE_TARGETS if c in all_prices and not all_prices[c].empty}


def _load_currency_data() -> dict[str, pd.DataFrame]:
    """Soy-relevant slice of `load_currencies()`."""
    all_currencies = load_currencies()
    return {p: all_currencies[p] for p in SOY_CURRENCIES if p in all_currencies and not all_currencies[p].empty}


# Session-count conventions for percentage changes: iloc[-1] vs
# iloc[-1 - sessions], so 5 sessions ≈ one trading week, 21 ≈ one month.
_WEEKLY_SESSIONS = 5
_MONTHLY_SESSIONS = 21


def _frame_weekly(frame: pd.DataFrame) -> tuple[float | None, str | None]:
    """A loader frame's latest weekly % (``enrich_with_technicals``), or None with why (#738)."""
    weekly = frame.get("weekly_pct_change")
    if weekly is not None and len(weekly) and pd.notna(weekly.iloc[-1]):
        return float(weekly.iloc[-1]), None
    return None, frame.attrs.get(PCT_WITHHELD_ATTR) or "weekly change not computed on this series"


def _asof(ts) -> str | None:
    """ISO date string for an observation timestamp (F15 as-of), or None.

    Every trader-facing figure carries the date it was observed so a stale
    print can never masquerade as today's market.
    """
    if ts is None or pd.isna(ts):
        return None
    return str(pd.Timestamp(ts).date())


def _pct_chg(series: pd.Series, sessions: int) -> float | None:
    """% change over the last `sessions` trading sessions, or None if the
    series is too short (or the base value is zero)."""
    if len(series) <= sessions:
        return None
    prev = series.iloc[-1 - sessions]
    if pd.isna(prev) or prev == 0:
        return None
    return float((series.iloc[-1] - prev) / prev * 100)


def _pct_chg_calendar_days(rows: pd.DataFrame, days: int) -> float | None:
    """% change of the last ``Close`` against the last print on or before
    ``days`` calendar days earlier, or None if there is none.

    For series that print on weekends (India mandis), where a session count
    is not a calendar span."""
    if rows.empty:
        return None
    dates = pd.to_datetime(rows["Date"])
    base = rows[dates <= dates.iloc[-1] - pd.Timedelta(days=days)]
    if base.empty:
        return None
    prev = base["Close"].iloc[-1]
    if pd.isna(prev) or prev == 0:
        return None
    return float((rows["Close"].iloc[-1] - prev) / prev * 100)


def _india_msp_on(day: date) -> tuple[float, str] | None:
    """(MSP INR/MT, season) in force on ``day``, or None before the schedule."""
    in_force = [entry for entry in INDIA_SOYBEAN_MSP if entry[0] <= day]
    if not in_force:
        return None
    _, inr_mt, season, _source = max(in_force, key=lambda entry: entry[0])
    return inr_mt, season


def _complete_days(rows: pd.DataFrame) -> pd.DataFrame:
    """Rows whose day was complete when read (#621): ``filling`` 0 or NULL.

    ``filling = 1`` marks a day read while its publisher was still filling it
    (MSAMB gains APMC lots through all of D+1); the row is stored, never shown
    as the latest day. NULL — or no column, a frame from before #621 — is
    "never learned" and stays, as in ``app.block_builders._complete_clause``.
    """
    if "filling" not in rows.columns:
        return rows
    return rows[rows["filling"].ne(1)]


def _mh_thin_day(complete: pd.DataFrame) -> str | None:
    """#370: the newest complete MH day's thin-day label, or None.

    The rule is the India price descriptor's own (``config.MARKETS``), parsed
    by the same ``analysis.thin_day.rule_from_spec`` the market registry uses.
    """
    spec = (config.MARKETS["india"]["price"].get("thin_day") or {})
    if MANDI_SERIES_MH not in (spec.get("keys") or ()):
        return None
    rule = rule_from_spec(spec)
    if rule.count_column not in complete.columns:
        return None  # a frame without counts has learned none — no claim
    days = pd.to_datetime(complete["Date"]).dt.date
    counts = [
        (day, None if pd.isna(n) else float(n))
        for day, n in zip(days, complete[rule.count_column], strict=True)
    ]
    label = thin_day(counts, days.iloc[-1], rule)
    return label.text if label is not None else None


_ARRIVALS_WINDOW_DAYS = 7


def _mandi_arrivals_pace(
    rows: pd.DataFrame, *, every_day: bool = False,
) -> dict[str, Any] | None:
    """Seven-day mandi arrivals (MT) and their change on the seven before.

    The window ends the day *before* the newest stored date: that day is
    still filling with late uploads (MH 2026-10-05 was first stored from 83
    lots and from 122 a day later), and a short last day would read as a
    slowdown. A calendar day inside the window with no row is zero tonnes —
    the lookback re-read stores every date the report carries. A stored row
    with NULL arrivals (it predates the column) withholds the whole figure:
    a sum around it would understate the week. So do days before the first
    stored row: they are unknown, not zero.

    ``every_day=True`` is for a source whose re-read window is too short to
    prove a missing day was a closure (MSAMB serves ~8 days): there a
    calendar day with no row is unknown, and withholds its window.
    """
    if rows.empty or "arrivals_mt" not in rows.columns:
        return None
    dates = pd.to_datetime(rows["Date"])
    end = dates.max() - pd.Timedelta(days=1)
    span = pd.Timedelta(days=_ARRIVALS_WINDOW_DAYS)

    def window(stop: pd.Timestamp) -> pd.Series | None:
        if dates.min() > stop - span + pd.Timedelta(days=1):
            return None
        mask = (dates > stop - span) & (dates <= stop)
        inside = rows.loc[mask, "arrivals_mt"]
        if inside.empty or inside.isna().any():
            return None
        if every_day and dates[mask].dt.normalize().nunique() < _ARRIVALS_WINDOW_DAYS:
            return None
        return inside

    current = window(end)
    if current is None:
        return None
    pace: dict[str, Any] = {
        "arrivals_7d_mt": round(float(current.sum()), 1),
        "arrivals_7d_end": str(end.date()),
    }
    prior = window(end - span)
    if prior is not None and prior.sum() > 0:
        pace["arrivals_7d_chg_pct"] = round(
            float((current.sum() - prior.sum()) / prior.sum() * 100), 1
        )
    return pace


_SAGIS_YOY_AVERAGE_SEASONS = 3


def _sagis_delivery_pace(df: pd.DataFrame) -> dict[str, Any]:
    """Season-to-date delivery pace for one SAGIS commodity.

    Comparisons are made **at the same week number**, which is SAGIS's own
    convention and the only honest one here: a season's week 1 can start in
    late February or early March, so the calendar dates behind week 12 differ
    by up to a week between seasons. Matching on dates would compare
    different points of the same harvest.

    Returns {} when the frame is empty or carries no active season. Every
    figure is a component or a ratio of components — the progressive total
    is summed here rather than stored, since the source's own `Prog. Total`
    column is derived and Layer 23 keeps components only.
    """
    if df is None or df.empty:
        return {}

    frame = df.dropna(subset=["week_total"]).copy()
    if frame.empty:
        return {}

    frame["season_year"] = frame["season_year"].astype(int)
    frame["week_number"] = frame["week_number"].astype(int)

    current_season = int(frame["season_year"].max())
    current = frame[frame["season_year"] == current_season].sort_values("week_number")
    if current.empty:
        return {}

    latest = current.iloc[-1]
    week = int(latest["week_number"])
    progressive = float(current["week_total"].sum())

    out: dict[str, Any] = {
        "season_year": current_season,
        "season_label": f"{current_season}/{current_season + 1}",
        "season_status": str(latest.get("season_status") or ""),
        "week_number": week,
        "week_end": _asof(latest.get("week_end")),
        "week_total_mt": round(float(latest["week_total"]), 1),
        "week_first_published_mt": (
            round(float(latest["first_published"]), 1)
            if pd.notna(latest.get("first_published")) else None
        ),
        "week_adjustments_mt": (
            round(float(latest["adjustments"]), 1)
            if pd.notna(latest.get("adjustments")) else None
        ),
        "progressive_mt": round(progressive, 1),
    }

    # Progressive total of each prior season, truncated at the same week.
    prior = frame[
        (frame["season_year"] < current_season) & (frame["week_number"] <= week)
    ]
    by_season = prior.groupby("season_year")["week_total"].sum()

    last_season = current_season - 1
    if last_season in by_season.index and by_season[last_season] != 0:
        last_prog = float(by_season[last_season])
        out["prev_season_progressive_mt"] = round(last_prog, 1)
        out["yoy_pct"] = round((progressive - last_prog) / abs(last_prog) * 100, 1)

    recent = by_season.tail(_SAGIS_YOY_AVERAGE_SEASONS)
    if len(recent) == _SAGIS_YOY_AVERAGE_SEASONS and recent.mean() != 0:
        avg = float(recent.mean())
        out["avg3_progressive_mt"] = round(avg, 1)
        out["vs_avg3_pct"] = round((progressive - avg) / abs(avg) * 100, 1)
        out["avg3_seasons"] = [int(s) for s in recent.index]

    return out


def _sagis_smd_pace(df: pd.DataFrame) -> dict[str, Any]:
    """Latest reported month and season-to-date pace from SAGIS's SMD.

    Comparisons run at the same **month position in the season** (1 = March),
    for the reason Layer 23 compares at the same week number: the source
    frames a March–February marketing season, and a season-to-date total is
    only comparable against the same number of months of the season before.

    Three quantities, one row each in the briefing:
      * crush — `processed_oil_oilcake`, tonnes of beans crushed for oil and
        oilcake. A *volume*, never a margin: M7 established South Africa has
        no honest crush margin (SAFEX is seed-only, the JSE meal/oil
        contracts are cash-settled CBOT).
      * trade — imports and whole-bean exports, the series SA2 was filed to
        find, at the only cadence they exist for soybeans.
      * stock — closing stock and the processors' share of it.

    Returns {} when the frame is empty. Season-to-date totals are summed here
    rather than stored; the layer keeps components only.
    """
    if df is None or df.empty:
        return {}

    frame = df.dropna(subset=["month_end"]).copy()
    if frame.empty:
        return {}

    frame["season_year"] = frame["season_year"].astype(int)
    frame["month_number"] = frame["month_number"].astype(int)

    current_season = int(frame["season_year"].max())
    current = frame[frame["season_year"] == current_season].sort_values("month_number")
    if current.empty:
        return {}

    latest = current.iloc[-1]
    position = int(latest["month_number"])
    month_end = pd.Timestamp(latest["month_end"])

    def _value(row, column: str) -> float | None:
        value = row.get(column)
        return round(float(value), 1) if pd.notna(value) else None

    out: dict[str, Any] = {
        "season_year": current_season,
        "season_label": f"{current_season}/{current_season + 1}",
        "month_number": position,
        "month_end": str(month_end.date()),
        "month_label": month_end.strftime("%b %Y"),
        "report_month": (
            pd.Timestamp(latest["report_month"]).strftime("%Y-%m")
            if pd.notna(latest.get("report_month")) else None
        ),
        "crush_mt": _value(latest, "processed_oil_oilcake"),
        "processed_total_mt": _value(latest, "processed_total"),
        "imports_mt": _value(latest, "imports"),
        "exports_whole_mt": _value(latest, "exports_whole"),
        "exports_harbours_mt": _value(latest, "exports_harbours"),
        "exports_border_posts_mt": _value(latest, "exports_border_posts"),
        "closing_stock_mt": _value(latest, "unutilised_stock"),
        "stock_processors_mt": _value(latest, "stock_processors"),
    }

    stock = out["closing_stock_mt"]
    processors = out["stock_processors_mt"]
    if stock and processors is not None:
        out["stock_processors_share_pct"] = round(processors / stock * 100, 1)

    # Season-to-date, and the same months of the prior season.
    prior = frame[
        (frame["season_year"] == current_season - 1)
        & (frame["month_number"] <= position)
    ]
    for column, name in (
        ("processed_oil_oilcake", "crush"),
        ("imports", "imports"),
        ("exports_whole", "exports_whole"),
    ):
        season_to_date = float(current[column].sum())
        out[f"{name}_season_to_date_mt"] = round(season_to_date, 1)
        if len(prior) == position and prior[column].notna().all():
            previous = float(prior[column].sum())
            out[f"{name}_prev_season_mt"] = round(previous, 1)
            if previous:
                out[f"{name}_yoy_pct"] = round(
                    (season_to_date - previous) / abs(previous) * 100, 1
                )

    return out


# The CEC's own ordering of a season's releases: intentions and the
# preliminary area estimate come before any production number, and the CELC's
# recalculated final crop supersedes November's final estimate.
_CEC_FINAL_KINDS = ("final_crop", "final_estimate")


def _cec_estimate_view(df: pd.DataFrame, psd: pd.DataFrame | None) -> dict[str, Any]:
    """Latest CEC estimate for one commodity, with its revision context.

    Three comparisons, each against a different thing:

      * **vs the previous release** — the in-season revision, which is what a
        monthly forecast series is for. Computed from the stored history
        rather than from the report's own change column, so it is a
        like-for-like production-to-production step.
      * **vs the prior season's final** — the year-on-year crop.
      * **vs USDA's PSD** — a *lag* check, not a divergence: USDA carries the
        CEC's final figure verbatim once a season closes (#204), so a gap
        here means PSD has not caught up with the newest forecast yet, never
        that two agencies disagree. Rendered as such, or not at all.

    Yield is derived here (`production / area`) and never stored. Returns {}
    when the frame holds no estimate at all.
    """
    if df is None or df.empty:
        return {}

    frame = df.copy()
    frame["season_year"] = frame["season_year"].astype(int)
    frame = frame.sort_values(["season_year", "release_date"])

    season = int(frame["season_year"].max())
    season_rows = frame[frame["season_year"] == season]
    latest = season_rows.iloc[-1]

    out: dict[str, Any] = {
        "season_year": season,
        "release_date": _asof(latest["release_date"]),
        "estimate_kind": str(latest["estimate_kind"]),
        "forecast_label": str(latest.get("forecast_label") or ""),
        "forecast_seq": (
            int(latest["forecast_seq"]) if pd.notna(latest.get("forecast_seq")) else None
        ),
        "area_ha": (
            round(float(latest["area_ha"]), 0) if pd.notna(latest.get("area_ha")) else None
        ),
        "production_t": (
            round(float(latest["production_t"]), 0)
            if pd.notna(latest.get("production_t")) else None
        ),
    }
    if out["area_ha"] and out["production_t"]:
        out["yield_t_ha"] = round(out["production_t"] / out["area_ha"], 2)

    # Revision against the previous release that carried a production number.
    priced = season_rows[season_rows["production_t"].notna()]
    if out["production_t"] is not None and len(priced) >= 2:
        previous = priced.iloc[-2]
        prev_value = float(previous["production_t"])
        out["prev_release_date"] = _asof(previous["release_date"])
        out["prev_production_t"] = round(prev_value, 0)
        if prev_value:
            out["revision_pct"] = round(
                (out["production_t"] - prev_value) / abs(prev_value) * 100, 2
            )

    # Prior season's final crop, preferring the CELC recalculation.
    prior_rows = frame[
        (frame["season_year"] == season - 1) & frame["production_t"].notna()
    ]
    finals = prior_rows[prior_rows["estimate_kind"].isin(_CEC_FINAL_KINDS)]
    prior = (finals if not finals.empty else prior_rows)
    if not prior.empty:
        prior_row = prior.iloc[-1]
        prior_value = float(prior_row["production_t"])
        out["prior_season_year"] = season - 1
        out["prior_season_t"] = round(prior_value, 0)
        out["prior_season_kind"] = str(prior_row["estimate_kind"])
        if out["production_t"] is not None and prior_value:
            out["yoy_pct"] = round(
                (out["production_t"] - prior_value) / abs(prior_value) * 100, 1
            )

    if psd is not None and not psd.empty and out["production_t"] is not None:
        psd_year = season + CEC_PSD_YEAR_OFFSET
        rows = psd[
            (psd["country"] == "South Africa")
            & (psd["attribute"] == "Production")
            & (psd["year"].astype(int) == psd_year)
        ]
        if not rows.empty:
            # PSD publishes in 1000 MT; the CEC in tons.
            usda_t = thousand_metric_tons_to_metric_tons(float(rows.iloc[-1]["value"]))
            out["usda_psd_year"] = psd_year
            out["usda_psd_t"] = round(usda_t, 0)
            if usda_t:
                out["vs_usda_pct"] = round(
                    (out["production_t"] - usda_t) / abs(usda_t) * 100, 1
                )

    return out


def _official_estimate_vs_psd(
    market: dict[str, Any],
    estimates: pd.DataFrame,
    psd: pd.DataFrame,
    freshness: pd.DataFrame | None = None,
    commodity: str = "Soybeans",
) -> dict[str, Any]:
    """A national agency's production estimate against USDA's PSD, one crop.

    Generic over the market descriptor's ``crop_estimates`` entry (#403,
    invariant 5): the agency, its table and the crop-year → PSD Market_Year
    offset are registry data. The agency's newest crop year is mapped to
    its PSD year and the comparison is struck **only** on that row. When
    PSD has no row for it, the gap is withheld with a reason — in the
    months after the agency's first survey PSD still carries the previous
    crop, which is a lag, not a disagreement. Both vintages (crop-year
    labels, the agency's report date, PSD's fetch stamp) ride along so the
    page can say which crop each number is.

    Returns {} when the agency has no production row for ``commodity``.
    """
    desc = market.get("crop_estimates")
    if not desc:
        return {}
    if estimates is None or estimates.empty:
        return {}
    rows = estimates[
        (estimates["commodity"] == commodity) & (estimates["attribute"] == "Production")
    ]
    rows = rows[rows["value"].notna()]
    if rows.empty:
        return {}

    agency = str(desc["agency"])
    crop_year = str(rows["crop_year"].max())
    latest = rows[rows["crop_year"] == crop_year].sort_values("report_date").iloc[-1]
    psd_year = psd_year_for_crop_year(crop_year, int(desc["psd_year_offset"]))
    out: dict[str, Any] = {
        "agency": agency,
        "conab_production": float(latest["value"]),
        # ``crop_year`` is the pre-#403 key; kept for existing readers.
        "crop_year": crop_year,
        "conab_crop_year": crop_year,
        "conab_report_date": _asof(latest.get("report_date")),
        "usda_psd_year": psd_year,
        "usda_psd_year_label": psd_year_label(psd_year),
    }

    psd_country = market.get("psd_country")
    usda_rows = pd.DataFrame()
    if psd is not None and not psd.empty and psd_country:
        usda_rows = psd[
            (psd["commodity"] == commodity)
            & (psd["country"] == psd_country)
            & (psd["attribute"] == "Production")
            & psd["value"].notna()
        ]
    if not usda_rows.empty:
        out["usda_psd_newest_year"] = int(usda_rows["year"].max())
    if freshness is not None and not freshness.empty and "layer_name" in freshness.columns:
        stamp = freshness.loc[freshness["layer_name"] == "psd", "last_success"]
        if not stamp.empty and pd.notna(stamp.iloc[0]) and str(stamp.iloc[0]):
            # PSD rows carry no publication date of their own; the fetch
            # stamp is the only vintage this stack holds for them.
            out["usda_psd_fetched_at"] = str(stamp.iloc[0])

    mapped = usda_rows[usda_rows["year"].astype(int) == psd_year] if not usda_rows.empty else usda_rows
    if mapped.empty:
        out["gap_withheld_reason"] = (
            f"USDA PSD has not published {out['usda_psd_year_label']} "
            f"(PSD MY{psd_year}) yet — {agency}'s {crop_year} estimate has no "
            "USDA counterpart to compare against; a lag, not a disagreement"
        )
        return out

    usda_value = float(mapped.iloc[-1]["value"])
    out["usda_production"] = usda_value
    out["gap"] = out["conab_production"] - usda_value
    return out


# ---------------------------------------------------------------------------
# Analyst 1: Command Center — the top-level snapshot
# ---------------------------------------------------------------------------

_CRUSH_LEGS = ("Soybeans", "Soybean Meal", "Soybean Oil")


def front_month_crush(
    beans: pd.DataFrame, oil: pd.DataFrame, meal: pd.DataFrame
) -> dict[str, Any]:
    """The continuous front-month board crush, with the months it is struck on.

    All three legs are one session (``compute_crush_spread`` inner-joins on
    date). They are not always one *delivery month*: beans list no October or
    December, so from mid-September to mid-December ZS=F is a different month
    from ZM=F/ZL=F and the number embeds a calendar spread. The figure and its
    session date stay — the site promotion probe reads that date — but the
    profitable/negative verdict is withheld whenever the months differ or any
    leg is within three sessions of its roll, where the continuous series may
    not yet have moved to the month the calendar says.
    """
    spread = compute_crush_spread(beans, oil, meal)
    if spread.empty:
        return {"available": False}
    latest_cents = spread.iloc[-1]["crush_spread"]
    struck_raw = spread.iloc[-1].get("Date")
    if struck_raw is None or pd.isna(struck_raw):
        # The months are read off the strike date; without it they cannot be.
        raise ValueError("crush spread's latest row carries no Date")
    struck = pd.Timestamp(struck_raw)
    contracts = {
        leg: contracts_from(leg, struck.date(), count=1)[0].symbol for leg in _CRUSH_LEGS
    }
    months_aligned = len({symbol[2:] for symbol in contracts.values()}) == 1
    near_roll = any(is_near_roll(struck, leg) for leg in _CRUSH_LEGS)

    withheld = ""
    if not months_aligned:
        withheld = (
            "mixed delivery months ("
            + " / ".join(contracts[leg] for leg in _CRUSH_LEGS)
            + ") — the figure embeds a calendar spread, so no margin verdict"
        )
    elif near_roll:
        withheld = "within three sessions of a contract roll — the front month is uncertain"

    info: dict[str, Any] = {
        "available": True,
        "as_of": _asof(spread.iloc[-1].get("Date")),
        # Crush spread is in cents/bu; same conversion as soybeans.
        "value_usd_mt": to_metric_tons(latest_cents, "Soybeans"),
        "value_dollars_bu": latest_cents / 100,
        "contracts": contracts,
        "months_aligned": months_aligned,
        "profitable": None if withheld else bool(latest_cents > 0),
        "verdict_withheld": withheld,
        "spread_series": spread,
    }
    if len(spread) >= 6:
        prev_cents = spread.iloc[-6]["crush_spread"]
        info["trend"] = "widening" if latest_cents > prev_cents else "narrowing"
        info["weekly_chg"] = latest_cents - prev_cents
    return info


def command_center() -> dict:
    """
    Build the command center snapshot — everything a trader glances at first.

    Returns dict with:
        legs: list of dicts, one per soy leg with price/change/RSI/MACD/vol
        crush: dict with current spread, trend, profitability
        signals: list of active signals across all 3 legs
        key_metrics: dict of headline numbers (BRL, China exports, etc.)
    """
    prices = _load_soy_prices()
    currencies = _load_currency_data()

    # --- Leg summaries ---
    legs = []
    all_signals = []

    for leg in SOY_LEGS:
        df = prices.get(leg)
        if df is None or df.empty:
            legs.append({"name": leg, "available": False})
            continue

        latest = df.iloc[-1]

        # Convert prices to USD/MT for display
        close_mt = to_metric_tons(latest["Close"], leg)
        ma_50_mt = to_metric_tons(latest.get("MA_50", 0), leg) if pd.notna(latest.get("MA_50")) else None
        ma_200_mt = to_metric_tons(latest.get("MA_200", 0), leg) if pd.notna(latest.get("MA_200")) else None
        bb_upper_mt = to_metric_tons(latest.get("BB_Upper", 0), leg) if pd.notna(latest.get("BB_Upper")) else None
        bb_lower_mt = to_metric_tons(latest.get("BB_Lower", 0), leg) if pd.notna(latest.get("BB_Lower")) else None

        leg_info = {
            "name": leg,
            "available": True,
            "as_of": _asof(df.index[-1]),
            "close": close_mt,
            "close_native": latest["Close"],
            "unit": mt_label(leg),
            # #738: blank (never 0) where the series' % change is withheld.
            "daily_chg": None if pd.isna(latest.get("daily_pct_change")) else latest["daily_pct_change"],
            "weekly_chg": None if pd.isna(latest.get("weekly_pct_change")) else latest["weekly_pct_change"],
            "rsi": latest.get("RSI"),
            "macd_hist": latest.get("MACD_Histogram"),
            "ma_50": ma_50_mt,
            "ma_200": ma_200_mt,
            "hv_20": latest.get("HV_20"),
            "bb_upper": bb_upper_mt,
            "bb_lower": bb_lower_mt,
            "volume": latest.get("Volume"),
        }

        # Trend assessment — compare in native units (Close vs the raw MA
        # columns); mixing the native Close with the MT-converted MA made
        # the verdict a unit artifact, not a trend.
        if pd.notna(latest.get("MA_200")):
            leg_info["trend"] = "Bullish" if latest["Close"] > latest["MA_200"] else "Bearish"
        elif pd.notna(latest.get("MA_50")):
            leg_info["trend"] = "Bullish" if latest["Close"] > latest["MA_50"] else "Bearish"
        else:
            leg_info["trend"] = "N/A"

        legs.append(leg_info)

        # Collect signals for this leg
        signals = detect_all_signals(df, leg)
        all_signals.extend(signals)

    # --- Crush spread ---
    crush_info: dict[str, Any] = {"available": False}
    beans = prices.get("Soybeans")
    oil = prices.get("Soybean Oil")
    meal = prices.get("Soybean Meal")

    if (
        beans is not None and oil is not None and meal is not None
        and not beans.empty and not oil.empty and not meal.empty
    ):
        try:
            crush_info = front_month_crush(beans, oil, meal)
        except Exception:
            logger.warning("Command-center crush computation failed", exc_info=True)

    # --- Key metrics ---
    key_metrics = {}

    # BRL/USD
    if "BRL/USD" in currencies and not currencies["BRL/USD"].empty:
        brl = currencies["BRL/USD"]
        key_metrics["brl_usd"] = brl["Close"].iloc[-1]
        key_metrics["brl_usd_date"] = _asof(brl.index[-1])
        brl_weekly = _pct_chg(brl["Close"], _WEEKLY_SESSIONS)
        if brl_weekly is not None:
            key_metrics["brl_weekly_chg"] = brl_weekly

    # CNY/USD
    if "CNY/USD" in currencies and not currencies["CNY/USD"].empty:
        cny = currencies["CNY/USD"]
        key_metrics["cny_usd"] = cny["Close"].iloc[-1]
        key_metrics["cny_usd_date"] = _asof(cny.index[-1])

    # The DCE board crush that used to be computed here for the key-metrics
    # grid is gone with its tile (M16 #208). Dalian's margin is on the crush
    # board now, struck by the same engine as its market page's block 03 —
    # while this was a fifth surface computing its own, off the continuous
    # main-contract series. B29 #503 retired `compute_dce_crush_margin` too:
    # every surface now strikes one delivery month via
    # `analysis.futures.crush.month_board_crush`.

    # Dollar index
    econ = read_economic()
    if not econ.empty:
        dollar = econ[econ["series_name"] == "US Dollar Index"].sort_values("Date")
        if not dollar.empty:
            key_metrics["dollar_index"] = dollar.iloc[-1]["value"]
            key_metrics["dollar_index_date"] = _asof(dollar.iloc[-1]["Date"])

    # Sort signals by severity
    all_signals = suppress_near_roll_signals(
        all_signals, adjusted_commodities=adjusted_commodities(prices)
    )
    severity_order = {"alert": 0, "warning": 1, "info": 2}
    all_signals.sort(key=lambda s: severity_order.get(s.get("severity", "info"), 3))

    return {
        "legs": legs,
        "crush": crush_info,
        "signals": all_signals,
        "key_metrics": key_metrics,
    }


# ---------------------------------------------------------------------------
# Analyst 2: Supply — balance sheet and production
# ---------------------------------------------------------------------------

def supply_analysis() -> dict:
    """
    Build the supply-side picture: WASDE, CONAB, PSD, crop progress.

    Returns dict with:
        wasde: dict per commodity with latest estimates + MoM revisions
        conab_vs_usda: comparison of Brazil soy production estimates
        psd_highlights: key global supply numbers
        crop_progress: latest US crop condition/progress
    """
    # --- WASDE ---
    wasde_data = read_wasde()
    wasde_summary = {}

    if not wasde_data.empty:
        for commodity in wasde_data["commodity"].unique():
            subset = wasde_data[wasde_data["commodity"] == commodity]
            attrs = {}
            for attribute in subset["attribute"].unique():
                attr_rows = subset[subset["attribute"] == attribute]
                if attr_rows.empty:
                    continue
                # WASDE rows include multiple marketing years per release (e.g. 2024/25
                # Est. and 2025/26 Proj. in the same April report). Pin to the latest
                # MY so the MoM revision math compares like with like.
                latest_my = attr_rows["year"].max()
                attr_rows = attr_rows[attr_rows["year"] == latest_my]
                attr_rows = attr_rows.sort_values("reference_period")
                latest = attr_rows.iloc[-1]
                entry: dict[str, Any] = {
                    "value": latest.get("value"),
                    "unit": latest.get("unit", ""),
                    "period": latest.get("reference_period", ""),
                    "marketing_year": latest_my,
                }
                if len(attr_rows) >= 2:
                    prev = attr_rows.iloc[-2]
                    if pd.notna(prev.get("value")) and pd.notna(latest.get("value")):
                        entry["revision"] = latest["value"] - prev["value"]
                        entry["prev_value"] = prev["value"]
                attrs[attribute] = entry
            if attrs:
                wasde_summary[commodity] = attrs

    # --- CONAB vs USDA (#403: one mapped crop year, never two maxima) ---
    psd = read_psd()
    conab_vs_usda = _official_estimate_vs_psd(
        MARKETS["brazil"], read_brazil_estimates(), psd, read_freshness()
    )

    # --- PSD global highlights ---
    psd_highlights = []
    if not psd.empty:
        key_rows = [
            ("Soybeans", "Brazil", "Production"),
            ("Soybeans", "United States", "Production"),
            ("Soybeans", "Argentina", "Production"),
            ("Soybeans", "China", "Imports"),
            ("Soybeans", "China", "Crush"),
            ("Soybeans", "United States", "Ending Stocks"),
            ("Soybean Oil", "United States", "Production"),
            ("Soybean Meal", "United States", "Production"),
            # Argentina — #1 soymeal/oil exporter.
            ("Soybean Meal", "Argentina", "Production"),
            ("Soybean Meal", "Argentina", "Exports"),
            ("Soybean Oil", "Argentina", "Production"),
            ("Soybean Oil", "Argentina", "Exports"),
        ]
        latest_year = psd["year"].max()
        for commodity, country, attribute in key_rows:
            match = psd[
                (psd["commodity"] == commodity) &
                (psd["country"] == country) &
                (psd["attribute"] == attribute) &
                (psd["year"] == latest_year)
            ]
            if not match.empty:
                psd_highlights.append({
                    "commodity": commodity,
                    "country": country,
                    "attribute": attribute,
                    "value": match.iloc[0]["value"],
                    "unit": match.iloc[0].get("unit", "1000 MT"),
                    "year": latest_year,
                })

    # --- Stocks-to-use ratio (US, from PSD) ---
    stu_summary: dict[str, dict[str, Any]] = {}
    if not psd.empty:
        stu_df = compute_stocks_to_use(psd, country="United States")
        # WASDE row crops + the soy product balance sheets (PSD-only).
        wasde_psd_names = ("Soybeans", "Corn", "Wheat", "Cotton", "Soybean Meal", "Soybean Oil")
        tight = {
            s["commodity"]
            for s in detect_tight_supply(stu_df, commodities=list(wasde_psd_names))
        }
        for name in wasde_psd_names:
            rows = stu_df[stu_df["commodity"] == name].sort_values("year")
            if rows.empty:
                continue
            current = rows.iloc[-1]
            history = rows.iloc[-6:-1]  # prior 5 marketing years
            entry = {
                "marketing_year": int(current["year"]),
                "ending_stocks": float(current["ending_stocks"]),
                "total_use": float(current["total_use"]),
                # Cotton's levels are 1000 480-lb bales, the rest 1000 MT (#238).
                "unit": str(current["unit"]),
                "current_ratio": float(current["ratio"]),
                "is_tight": name in tight,
            }
            if len(history) >= 3:
                entry["prior_low"] = float(history["ratio"].min())
                entry["prior_high"] = float(history["ratio"].max())
            stu_summary[name] = entry

    # --- Crop progress ---
    crop_data = read_crop_progress()
    crop_summary: dict[str, Any] = {}
    if not crop_data.empty:
        soy_crop = crop_data[crop_data["commodity"] == "SOYBEANS"]
        if not soy_crop.empty:
            # Latest condition
            condition = soy_crop[soy_crop["stat_category"] == "CONDITION"]
            if not condition.empty:
                latest_week = condition["week_ending"].max()
                latest_cond = condition[condition["week_ending"] == latest_week]
                crop_summary["condition_week"] = _asof(latest_week)
                crop_summary["condition"] = []
                for _, row in latest_cond.iterrows():
                    desc = str(row.get("short_desc", ""))
                    val = row.get("Value", "")
                    if any(kw in desc.upper() for kw in ["GOOD", "EXCELLENT", "POOR", "VERY POOR"]):
                        crop_summary["condition"].append({"desc": desc, "value": val})

            # Latest progress
            progress = soy_crop[soy_crop["stat_category"] == "PROGRESS"]
            if not progress.empty:
                latest_week = progress["week_ending"].max()
                latest_prog = progress[progress["week_ending"] == latest_week]
                crop_summary["progress_week"] = _asof(latest_week)
                crop_summary["progress"] = []
                for _, row in latest_prog.iterrows():
                    desc = str(row.get("short_desc", ""))
                    val = row.get("Value", "")
                    if val:
                        crop_summary["progress"].append({"desc": desc, "value": val})

    return {
        "wasde": wasde_summary,
        "stocks_to_use": stu_summary,
        "conab_vs_usda": conab_vs_usda,
        "psd_highlights": psd_highlights,
        "crop_progress": crop_summary,
    }


# ---------------------------------------------------------------------------
# Analyst 3: Demand — who's buying, crushing, and burning soy
# ---------------------------------------------------------------------------

def demand_analysis() -> dict:
    """
    Build the demand-side picture: export sales, inspections, crush, biodiesel.

    Returns dict with:
        export_sales: latest weekly export sales for soy complex
        inspections: latest weekly actual shipments
        china_buying: China-specific demand signal
        biofuel: EIA biodiesel/ethanol data (soy oil demand driver)
        dce_prices: DCE Chinese futures vs CBOT
    """
    # --- Export sales ---
    es = read_export_sales()
    export_summary = {}
    china_buying = {}

    if not es.empty:
        for commodity in ["Soybeans", "Soybean Oil", "Soybean Meal"]:
            subset = es[es["commodity"] == commodity]
            if subset.empty:
                continue

            latest_week = subset["week_ending"].max()
            week_data = subset[subset["week_ending"] == latest_week]

            total_net = week_data["net_sales"].sum() if "net_sales" in week_data.columns else 0
            total_exports = week_data["weekly_exports"].sum() if "weekly_exports" in week_data.columns else 0

            # Top 3 buyers
            top = week_data.nlargest(3, "net_sales") if "net_sales" in week_data.columns else pd.DataFrame()
            buyers = []
            for _, row in top.iterrows():
                if pd.notna(row.get("net_sales")) and row["net_sales"] != 0:
                    buyers.append({"country": row.get("country", ""), "mt": row["net_sales"]})

            export_summary[commodity] = {
                "week_ending": latest_week,
                "net_sales": total_net,
                "exports": total_exports,
                "top_buyers": buyers,
            }

            # China-specific
            china = week_data[week_data["country"].str.contains("China", case=False, na=False)]
            if not china.empty and "net_sales" in china.columns:
                china_net = china["net_sales"].sum()
                china_pct = (china_net / total_net * 100) if total_net > 0 else 0
                china_buying[commodity] = {
                    "net_sales": china_net,
                    "pct_of_total": china_pct,
                }

    # --- Inspections ---
    insp = read_inspections()
    inspection_summary = {}
    if not insp.empty:
        for commodity in ["Soybeans", "Corn", "Wheat"]:
            subset = insp[insp["commodity"] == commodity].sort_values("week_ending")
            if subset.empty:
                continue
            latest = subset.iloc[-1]
            inspection_summary[commodity] = {
                "week_ending": latest["week_ending"],
                "volume_mt": latest.get("inspections_mt", 0),
            }

    # --- NASS actual crush (monthly, soybeans processed into meal/oil) ---
    crush_summary: dict[str, Any] = {}
    try:
        crush = latest_crush()
        if crush:
            crush_summary = crush
    except Exception as exc:
        logger.debug("NASS crush summary failed: %s", exc)

    # --- Biofuel (EIA) ---
    eia = read_eia_data()
    biofuel = {}
    if not eia.empty:
        for series in ["Ethanol Production", "Biodiesel Production", "Diesel Retail Price"]:
            subset = eia[eia["series_name"] == series].sort_values("Date")
            if len(subset) >= 2:
                latest = subset.iloc[-1]
                prev = subset.iloc[-2]
                chg = 0
                if pd.notna(prev["value"]) and prev["value"] != 0:
                    chg = ((latest["value"] - prev["value"]) / prev["value"]) * 100
                biofuel[series] = {
                    "value": latest["value"],
                    "unit": latest.get("unit", ""),
                    "date": latest["Date"],
                    "chg_pct": chg,
                }

    # --- DCE vs CBOT ---
    dce = read_dce_futures()
    dce_comparison = {}
    prices = _load_soy_prices()

    # No.2 (B0) is the imported/GMO crush bean — the import-parity counterpart
    # to CBOT. No.1 (A0) is the domestic non-GMO food bean and is deliberately
    # left unmapped: its premium over CBOT is a food-grade spread (#152).
    dce_map = {
        "DCE Soybean No.2": "Soybeans",
        "DCE Soybean Meal": "Soybean Meal",
        "DCE Soybean Oil": "Soybean Oil",
    }

    if not dce.empty:
        for dce_name, cbot_name in dce_map.items():
            dce_sub = dce[dce["commodity"] == dce_name].sort_values("Date")
            if dce_sub.empty:
                continue
            latest_dce = dce_sub.iloc[-1]
            entry = {"dce_close": latest_dce["Close"], "dce_date": latest_dce["Date"]}
            if cbot_name in prices and not prices[cbot_name].empty:
                entry["cbot_close"] = prices[cbot_name]["Close"].iloc[-1]
            dce_comparison[dce_name] = entry

    return {
        "export_sales": export_summary,
        "inspections": inspection_summary,
        "china_buying": china_buying,
        "crush": crush_summary,
        "biofuel": biofuel,
        "dce_comparison": dce_comparison,
    }


# ---------------------------------------------------------------------------
# Analyst 4: Technicals — price action on all 3 legs
# ---------------------------------------------------------------------------

def technicals_analysis() -> dict:
    """
    Full technical analysis for all 3 soy legs.

    Returns dict with:
        per_leg: dict of DataFrames with full technicals computed
        signals: list of all detected signals
    """
    prices = _load_soy_prices()

    per_leg = {}
    per_leg_mt = {}
    all_signals = []

    for leg in SOY_LEGS:
        df = prices.get(leg)
        if df is None or df.empty:
            continue
        per_leg[leg] = df
        per_leg_mt[leg] = convert_df_to_mt(df, leg)
        signals = detect_all_signals(df, leg)
        all_signals.extend(signals)

    all_signals = suppress_near_roll_signals(
        all_signals, adjusted_commodities=adjusted_commodities(prices)
    )
    severity_order = {"alert": 0, "warning": 1, "info": 2}
    all_signals.sort(key=lambda s: severity_order.get(s.get("severity", "info"), 3))

    return {
        "per_leg": per_leg,
        "per_leg_mt": per_leg_mt,
        "signals": all_signals,
    }


# ---------------------------------------------------------------------------
# Analyst 5: Relative Value — inter-leg and cross-commodity
# ---------------------------------------------------------------------------

def _fx_aligned(
    fx: pd.DataFrame, when: pd.Timestamp, pair: str
) -> tuple[float, pd.Timestamp] | None:
    """The ``pair`` close for ``when`` under A1 (#298) — see :func:`analysis.spreads.fx_close_on`."""
    return fx_close_on(fx, when, pair)


def _cross_venue_oil_spread(
    *,
    own: pd.Series,
    own_commodity: str,
    other: pd.Series,
    other_label: str,
    fx: pd.DataFrame,
    fx_pair: str,
) -> dict[str, Any] | None:
    """CBOT oil (native units) vs a home-currency oil leg, USD/MT, one session.

    Display legs are each leg's own latest print; the spread is struck on the
    latest session both printed, no more than
    ``CROSS_VENUE_SPREAD_MAX_SESSION_LAG_DAYS`` behind the newer leg, at that
    session's A1-aligned FX. Otherwise ``spread_usd_mt`` is None and
    ``spread_reason`` says why — a gap, never a wrong number (invariant 11).
    """
    if own.empty or other.empty:
        return None
    own_last_on = pd.Timestamp(own.index[-1])
    other_last_on = pd.Timestamp(other.index[-1])
    own_latest = to_metric_tons(float(own.iloc[-1]), own_commodity)

    # The displayed home-currency leg converts at its own date's rate (A1),
    # not at whatever rate happens to be newest.
    other_fx = _fx_aligned(fx, other_last_on, fx_pair)
    other_native = float(other.iloc[-1])
    entry: dict[str, Any] = {
        "soy_oil": own_latest,
        "soy_oil_as_of": _asof(own_last_on),
        "rapeseed_oil": other_native * other_fx[0] if other_fx else None,
        "rapeseed_oil_cny": other_native,
        "rapeseed_oil_as_of": _asof(other_last_on),
        "cny_usd": other_fx[0] if other_fx else None,
        "spread_usd_mt": None,
        "struck_on": None,
        "spread_fx_observed_on": None,
        "spread_reason_code": None,
        "spread_reason": None,
    }

    strike = strike_cross_venue_spread(
        own=own, own_commodity=own_commodity, own_label="soy oil",
        other=other, other_label=other_label, fx=fx, fx_pair=fx_pair,
    )
    entry["spread_usd_mt"] = strike.spread_usd_mt
    entry["struck_on"] = _asof(strike.struck_on) if strike.struck_on is not None else None
    entry["spread_fx_observed_on"] = (
        _asof(strike.fx_observed_on) if strike.fx_observed_on is not None else None
    )
    entry["spread_reason_code"] = strike.reason_code
    entry["spread_reason"] = strike.reason
    return entry


def relative_value_analysis() -> dict:
    """
    Relative value analysis: crush margin, oil/meal ratio, soy oil vs palm oil.

    Returns dict with:
        crush: full crush spread DataFrame + current value
        basis: dict with keys primary (str), sources (per-source stats dict),
            and wedge_usd_mt (Paranaguá port bid − CEPEA Paraná in USD/MT, None if
            only one source is available).
        oil_meal_ratio: soy oil / soy meal price ratio (tracks protein vs oil demand)
        oil_vs_palm: soybean oil vs palm oil comparison
        oil_vs_rapeseed: CBOT soy oil vs CZCE rapeseed oil, both USD/MT
            (CZCE leg is CNY/MT converted at CNY/USD spot — ICE canola
            RS=F is dead on yfinance, so CZCE is the daily rapeseed leg)
        bean_corn_ratio: soybean/corn ratio (acreage competition signal)
        soy_oil_share: soy oil as % of total crush value
    """
    prices = _load_soy_prices()
    currencies = _load_currency_data()

    beans = prices.get("Soybeans")
    oil = prices.get("Soybean Oil")
    meal = prices.get("Soybean Meal")
    palm = prices.get("Palm Oil (CME)")
    corn = prices.get("Corn")

    result: dict[str, Any] = {}

    # --- Crush spread ---
    if (
        beans is not None and oil is not None and meal is not None
        and not beans.empty and not oil.empty and not meal.empty
    ):
        try:
            spread = compute_crush_spread(beans, oil, meal)
            if not spread.empty:
                # Convert crush spread (cents/bu) to USD/MT
                crush_mt = spread["crush_spread"].apply(lambda x: to_metric_tons(x, "Soybeans"))
                last_252 = crush_mt.iloc[-252:] if len(crush_mt) >= 252 else crush_mt
                result["crush"] = {
                    "series": spread,
                    "as_of": _asof(spread.iloc[-1].get("Date")),
                    "current_usd_mt": crush_mt.iloc[-1],
                    "current_dollars_bu": spread.iloc[-1]["crush_spread"] / 100,
                    "profitable": spread.iloc[-1]["crush_spread"] > 0,
                    "avg_1y": last_252.mean(),
                    "min_1y": last_252.min(),
                    "max_1y": last_252.max(),
                }
        except Exception:
            logger.warning("Relative-value crush computation failed", exc_info=True)

    # --- Brazil basis: AgRural Paranaguá port bid (primary) + CEPEA Paraná (secondary) ---
    # The Paranaguá port bid ("sobre rodas", not FOB vessel — B21 #483) is the
    # export-relevant number; CEPEA Paraná farm-gate is the widely-cited reference.
    # When both are available, the difference reveals how much margin the export
    # chain is capturing between farm and port.
    brl_usd = currencies.get("BRL/USD")
    if (
        beans is not None and not beans.empty
        and brl_usd is not None and not brl_usd.empty
    ):
        sources: dict[str, dict[str, Any]] = {}
        for label, commodity in (
            ("Paranaguá port bid", "Soybean (AgRural Paranaguá FOB)"),
            ("CEPEA Paraná", "Soybean (CEPEA)"),
        ):
            try:
                spot = read_brazil_spot(commodity)
            except Exception as exc:
                logger.debug("Brazil spot read failed for %s: %s", commodity, exc)
                continue
            if spot.empty:
                continue
            try:
                basis_df = compute_brazil_basis(beans, spot, brl_usd)
            except Exception as exc:
                logger.debug("Brazil basis computation failed for %s: %s", commodity, exc)
                continue
            if basis_df.empty:
                continue
            basis_series = basis_df["basis_usd_mt"]
            last_252 = basis_series.iloc[-252:] if len(basis_series) >= 252 else basis_series
            current = float(basis_series.iloc[-1])
            entry: dict[str, Any] = {
                "series": basis_df,
                "as_of": _asof(basis_df["Date"].iloc[-1]),
                "current_usd_mt": current,
                "direction": "discount" if current < 0 else "premium",
                "n_obs": int(len(last_252)),
                "avg_1y": None,
                "min_1y": None,
                "max_1y": None,
                "percentile_1y": None,
            }
            # Distributional stats need real history — computed over a
            # handful of rows they read as context ("1Y avg", "0th pctile")
            # while actually restating the current print.
            if len(last_252) >= _BASIS_STATS_MIN_OBS:
                rank_count = (last_252 < current).sum()
                entry["avg_1y"] = float(last_252.mean())
                entry["min_1y"] = float(last_252.min())
                entry["max_1y"] = float(last_252.max())
                entry["percentile_1y"] = float(rank_count / len(last_252) * 100)
            sources[label] = entry

        if sources:
            primary = "Paranaguá port bid" if "Paranaguá port bid" in sources else "CEPEA Paraná"
            wedge = None
            if "Paranaguá port bid" in sources and "CEPEA Paraná" in sources:
                wedge = (
                    sources["Paranaguá port bid"]["current_usd_mt"]
                    - sources["CEPEA Paraná"]["current_usd_mt"]
                )
            result["basis"] = {
                "primary": primary,
                "sources": sources,
                "wedge_usd_mt": wedge,
            }

    # --- Oil/Meal ratio ---
    if oil is not None and meal is not None and not oil.empty and not meal.empty:
        combined = pd.DataFrame({
            "oil": oil["Close"],
            "meal": meal["Close"],
        }).dropna()
        if not combined.empty:
            combined["ratio"] = combined["oil"] / combined["meal"]
            last_252 = combined["ratio"].iloc[-252:] if len(combined) >= 252 else combined["ratio"]
            result["oil_meal_ratio"] = {
                "series": combined["ratio"],
                "as_of": _asof(combined.index[-1]),
                "current": combined["ratio"].iloc[-1],
                "avg_60d": combined["ratio"].iloc[-60:].mean() if len(combined) >= 60 else combined["ratio"].mean(),
                "min_1y": last_252.min(),
                "max_1y": last_252.max(),
            }

    # --- Soy oil vs Palm oil ---
    if oil is not None and palm is not None and not oil.empty and not palm.empty:
        oil_latest = oil["Close"].iloc[-1]
        palm_latest = palm["Close"].iloc[-1]
        result["oil_vs_palm"] = {
            "soy_oil": to_metric_tons(oil_latest, "Soybean Oil"),
            "soy_oil_unit": mt_label("Soybean Oil"),
            "soy_oil_as_of": _asof(oil.index[-1]),
            "palm_oil": to_metric_tons(palm_latest, "Palm Oil (CME)"),
            "palm_oil_unit": mt_label("Palm Oil (CME)"),
            "palm_oil_as_of": _asof(palm.index[-1]),
        }
        # #738: each leg's weekly % is its loader frame's own column — the
        # named adjusted series' change, or withheld, with the reason, on a
        # provider front-month series (CME palm has no named-contract series).
        for prefix, frame in (("soy_oil", oil), ("palm_oil", palm)):
            chg, note = _frame_weekly(frame)
            result["oil_vs_palm"][f"{prefix}_weekly_chg"] = chg
            result["oil_vs_palm"][f"{prefix}_weekly_note"] = note

    # --- Soy oil vs CZCE rapeseed oil (cross-oilseed, USD/MT) ---
    # ICE canola (RS=F) has no usable yfinance feed, so the daily rapeseed
    # leg is the CZCE Rapeseed Oil continuous (CNY/MT) at CNY/USD.
    #
    # B8 #402: each leg displays its *own* latest print, but the spread is
    # struck on the latest session BOTH legs printed (invariant 8) and its FX
    # on that session follows A1 #298 — never three independent `iloc[-1]`s.
    # A spread subtracted across dates reads a calendar gap as a market move.
    cny_usd = currencies.get("CNY/USD")
    if (
        oil is not None and not oil.empty
        and cny_usd is not None and not cny_usd.empty
    ):
        rapeseed = pd.DataFrame()
        try:
            rapeseed = read_dce_futures("CZCE Rapeseed Oil")
        except Exception:
            logger.warning("CZCE rapeseed oil read failed", exc_info=True)
        if not rapeseed.empty:
            rapeseed = rapeseed.sort_values("Date")
            rapeseed_closes = pd.Series(
                rapeseed["Close"].to_numpy(dtype=float),
                index=pd.DatetimeIndex(pd.to_datetime(rapeseed["Date"])).normalize(),
            ).dropna()
            oil_closes = pd.Series(
                oil["Close"].to_numpy(dtype=float),
                index=pd.DatetimeIndex(oil.index).normalize(),
            ).dropna()
            rapeseed_entry = _cross_venue_oil_spread(
                own=oil_closes,
                own_commodity="Soybean Oil",
                other=rapeseed_closes,
                other_label="CZCE rapeseed oil",
                fx=cny_usd,
                fx_pair="CNY/USD",
            )
            if rapeseed_entry is not None:
                chg, note = _frame_weekly(oil)
                rapeseed_entry["soy_oil_weekly_chg"] = chg
                rapeseed_entry["soy_oil_weekly_note"] = note
                # #738: CZCE's main-contract series rolls unannounced; the
                # weekly move is one named contract's, or withheld.
                move = named_lookback_move("dce_futures", "CZCE Rapeseed Oil", _WEEKLY_SESSIONS)
                rapeseed_entry["rapeseed_oil_weekly_chg"] = move["pct"]
                rapeseed_entry["rapeseed_oil_weekly_note"] = move["reason"] or move["note"]
                result["oil_vs_rapeseed"] = rapeseed_entry

    # --- Bean/Corn ratio ---
    if beans is not None and corn is not None and not beans.empty and not corn.empty:
        combined = pd.DataFrame({
            "beans": beans["Close"],
            "corn": corn["Close"],
        }).dropna()
        if not combined.empty:
            combined["ratio"] = combined["beans"] / combined["corn"]
            last_252 = combined["ratio"].iloc[-252:] if len(combined) >= 252 else combined["ratio"]
            result["bean_corn_ratio"] = {
                "series": combined["ratio"],
                "as_of": _asof(combined.index[-1]),
                "current": combined["ratio"].iloc[-1],
                "avg_1y": last_252.mean(),
                "min_1y": last_252.min(),
                "max_1y": last_252.max(),
            }

    # --- Soy oil share of crush value ---
    if (
        oil is not None and meal is not None and beans is not None
        and not oil.empty and not meal.empty
    ):
        oil_val = oil["Close"].iloc[-1] * CRUSH_OIL_FACTOR
        meal_val = meal["Close"].iloc[-1] * CRUSH_MEAL_FACTOR
        total_product = oil_val + meal_val
        if total_product > 0:
            result["soy_oil_share"] = (oil_val / total_product) * 100
            result["soy_oil_share_as_of"] = _asof(
                min(oil.index[-1], meal.index[-1])
            )

    return result


# ---------------------------------------------------------------------------
# Analyst 6: Risk Monitor — threats and positioning
# ---------------------------------------------------------------------------

def risk_analysis() -> dict:
    """
    Risk factors: BRL/USD, COT extremes, weather threats.

    Returns dict with:
        currencies: BRL, CNY, ARS latest + changes
        cot: COT positioning for soy complex
        weather_alerts: active weather threats in soy regions
    """
    # --- Currencies ---
    currencies_data = _load_currency_data()
    currency_summary = {}
    for pair, df in currencies_data.items():
        if df.empty:
            continue
        latest = df.iloc[-1]
        entry = {"close": latest["Close"], "as_of": _asof(df.index[-1])}
        if len(df) >= 6:
            entry["weekly_chg"] = (
                (df["Close"].iloc[-1] - df["Close"].iloc[-6]) / df["Close"].iloc[-6]
            ) * 100
        if len(df) >= 22:
            entry["monthly_chg"] = (
                (df["Close"].iloc[-1] - df["Close"].iloc[-22]) / df["Close"].iloc[-22]
            ) * 100
        currency_summary[pair] = entry

    # --- COT ---
    cot = read_cot()
    cot_summary = {}
    if not cot.empty:
        for leg in SOY_LEGS:
            subset = cot[cot["commodity"] == leg].sort_values("Date")
            if subset.empty:
                continue
            latest = subset.iloc[-1]
            entry = {
                "date": latest["Date"],
                "commercial_net": latest.get("commercial_net"),
                "spec_net": latest.get("noncommercial_net"),
                "total_oi": latest.get("total_open_interest"),
            }
            # Week-over-week change in spec positioning
            if len(subset) >= 2:
                prev = subset.iloc[-2]
                if pd.notna(latest.get("noncommercial_net")) and pd.notna(prev.get("noncommercial_net")):
                    entry["spec_net_chg"] = latest["noncommercial_net"] - prev["noncommercial_net"]
            cot_summary[leg] = entry

    # --- Weather --- one rule set with the briefing and block 06 (#355).
    weather = read_weather()
    alerts: list[dict[str, Any]] = []
    withheld: list[weather_alerts.Withheld] = []
    if not weather.empty:
        for region in SOY_WEATHER_REGIONS:
            assessed = weather_alerts.assess_region(region, weather[weather["region"] == region])
            if assessed is None:
                continue
            withheld.extend(assessed.withheld)
            for alert in assessed.alerts:
                alerts.append({
                    **alert.as_dict(),
                    "temp_max": assessed.temp_max,
                    "temp_min": assessed.temp_min,
                    "precip": assessed.precip,
                    "date": assessed.as_of.isoformat(),
                })

    return {
        "currencies": currency_summary,
        "cot": cot_summary,
        "weather_alerts": alerts,
        "weather_withheld": weather_alerts.group_withheld(withheld),
    }


# ---------------------------------------------------------------------------
# Analyst 7: Seasonal — where are we vs history
# ---------------------------------------------------------------------------

def seasonal_analysis() -> dict:
    """
    Seasonal patterns for all 3 soy legs.

    Returns dict per leg with:
        monthly_avg: DataFrame of avg/min/max by month
        current_vs_avg: deviation from seasonal norm
    """
    # The raw provider closes (15y), not the technicals frame. Since the
    # named ratio-adjusted series switched on, `_load_soy_prices()` serves
    # ~4 years of *adjusted* levels — under SEASONAL_MIN_YEARS_PER_MONTH in
    # every month, and scaled non-prices before the last roll besides — so
    # every leg's seasonal norm came back empty. A month's average level is
    # a level a human reads; it is read off real closes, the same series the
    # briefing's seasonal line uses (analysis/briefing/orchestrator.py).
    all_prices = load_prices()
    prices = {c: all_prices[c] for c in _SOY_PRICE_TARGETS
              if c in all_prices and not all_prices[c].empty}
    result = {}

    for leg in SOY_LEGS:
        df = prices.get(leg)
        if df is None or df.empty:
            continue

        # Compute seasonal on MT-converted data
        df_mt = convert_df_to_mt(df, leg)
        monthly = monthly_seasonal(df_mt)
        vs_seasonal = current_vs_seasonal(df_mt)

        result[leg] = {
            "monthly": monthly,
            "vs_seasonal": vs_seasonal,
            "unit": mt_label(leg),
            "as_of": _asof(df.index[-1]),
        }

    return result


# ---------------------------------------------------------------------------
# Analyst 8: Forward Curve — term structure for soy complex
# ---------------------------------------------------------------------------

def forward_curve_analysis() -> dict:
    """The stored curve for each soy leg, read by named pairs (#671).

    Returns per leg ``{"curve": CurveAnalysis, "unit": ..., "as_of": ...}``:
    the same :mod:`analysis.futures.curve` reading the workstation and the
    briefing print, so the headline block, the desk page and the morning
    briefing cannot give three different Jan–Mar answers. ``as_of`` is the
    session the legs printed, not the run date.
    """
    from analysis.futures.stored_curves import read_stored_curves

    result: dict[str, Any] = {}
    for leg, analysis in read_stored_curves(SOY_LEGS).items():
        if len(analysis.legs) < 2:
            continue
        result[leg] = {
            "curve": analysis,
            "unit": mt_label(leg),
            "as_of": analysis.observation_date.isoformat() if analysis.observation_date else None,
        }
    return result


# ---------------------------------------------------------------------------
# Analyst 9: Emerging Markets — SA, India, Nigeria deep dive
# ---------------------------------------------------------------------------

def _latest_aligned_usd(
    domestic_df: pd.DataFrame | None,
    fx_df: pd.DataFrame | None,
    price_col: str = "Close",
) -> tuple[float, pd.Timestamp] | None:
    """Latest date-aligned local→USD conversion.

    Inner-joins the domestic price series with the FX series on Date and
    returns (usd_per_mt, date) for the last common row, or None. Used as
    the display fallback when the full three-leg basis join (which also
    needs CBOT) has no common date.
    """
    if domestic_df is None or fx_df is None or domestic_df.empty or fx_df.empty:
        return None
    dom = domestic_df.copy()
    if "Date" in dom.columns:
        dom["Date"] = pd.to_datetime(dom["Date"])
        dom = dom.set_index("Date")
    joined = pd.DataFrame({
        "local": pd.to_numeric(dom[price_col], errors="coerce").dropna(),
        "fx": pd.to_numeric(fx_df["Close"], errors="coerce").dropna(),
    }).dropna()
    joined = joined[joined["fx"] > 0]
    if joined.empty:
        return None
    last = joined.iloc[-1]
    return float(last["local"] * last["fx"]), joined.index[-1]


def _latest_aligned_basis(
    soybeans_df: pd.DataFrame | None,
    domestic_df: pd.DataFrame | None,
    fx_df: pd.DataFrame | None,
    price_col: str = "Close",
) -> pd.Series | None:
    """Last row of the date-aligned domestic-vs-CBOT basis, or None.

    All emerging-markets basis math routes through here (F1): the three
    legs — CBOT close, domestic price, FX — are inner-joined on Date by
    `compute_domestic_basis`, the same engine behind the briefing's
    `compute_brazil_basis`, so the briefing and the EM card can never
    print different basis numbers for the same day.
    """
    if soybeans_df is None or domestic_df is None or fx_df is None:
        return None
    if soybeans_df.empty or domestic_df.empty or fx_df.empty:
        return None
    basis_df = compute_domestic_basis(
        soybeans_df, domestic_df, fx_df, price_col=price_col
    )
    if basis_df.empty:
        return None
    return basis_df.iloc[-1]


def _india_sea_and_crop(today: date) -> dict[str, Any]:
    """SEA's sheet + parity (Layer 32) and SOPA's kharif read (Layer 33).

    Each lands as its envelope's ``data`` under ``india_sea``/``india_crop``,
    or as the envelope's reason under ``*_withheld`` so the page says why it
    is missing (invariant 2). A layer whose publish gate is closed adds
    nothing. A read that raises — a stored unit the sheet does not state —
    is withheld with the error rather than dropped, so it shows on the page.
    """
    import config
    from analysis.india_crop import india_crop
    from analysis.india_parity import india_parity
    from pipeline.connection import get_connection, managed_connection

    reads = (
        ("india_sea", config.SEA_PUBLISH, india_parity),
        ("india_crop", config.SOPA_PUBLISH, india_crop),
    )
    out: dict[str, Any] = {}
    with managed_connection(get_connection()) as conn:
        for key, published, read in reads:
            if not published:
                continue
            try:
                envelope = read(conn, today=today)
            except (ValueError, sqlite3.Error) as exc:
                logger.error("%s read failed: %s", key, exc)
                out[f"{key}_withheld"] = f"the read failed ({exc})"
                continue
            if envelope["state"] == "ok":
                out[key] = envelope["data"]
            else:
                out[f"{key}_withheld"] = envelope["reason"]
    return out


def emerging_markets_analysis() -> dict:
    """
    Deep dive on emerging soybean markets: South Africa, India, Nigeria.

    Returns dict with:
        countries: dict per country with PSD production/stocks/trade,
                   currency trends, and weather alerts
    """
    psd = read_psd()
    weather = read_weather()
    # Shared cached loaders (Date-indexed, sorted) — one DB read for the
    # whole function instead of one per country block.
    prices = load_prices()
    currencies = load_currencies()

    countries: dict[str, dict[str, Any]] = {}

    for country in EMERGING_MARKET_COUNTRIES:
        entry: dict[str, Any] = {"name": country}

        # --- PSD production data ---
        if not psd.empty:
            country_psd = psd[
                (psd["commodity"] == "Soybeans") & (psd["country"] == country)
            ]
            if not country_psd.empty:
                latest_year = country_psd["year"].max()
                latest = country_psd[country_psd["year"] == latest_year]

                psd_data: dict[str, dict[str, Any]] = {}
                for _, row in latest.iterrows():
                    attr = row.get("attribute", "")
                    val = row.get("value")
                    if pd.notna(val):
                        psd_data[attr] = {
                            "value": val,
                            "unit": row.get("unit", "1000 MT"),
                        }

                # YoY comparison
                if latest_year > 0:
                    prev_year = latest_year - 1
                    prev = country_psd[country_psd["year"] == prev_year]
                    for attr in psd_data:
                        prev_match = prev[prev["attribute"] == attr]
                        if not prev_match.empty:
                            prev_val = prev_match.iloc[0].get("value")
                            if pd.notna(prev_val) and prev_val != 0:
                                psd_data[attr]["yoy_pct"] = (
                                    (psd_data[attr]["value"] - prev_val) / prev_val
                                ) * 100

                entry["psd"] = psd_data
                entry["psd_year"] = latest_year

        # --- Currency ---
        pair = EMERGING_MARKET_CURRENCIES.get(country)
        pair_df = currencies.get(pair) if pair else None
        if pair_df is not None and not pair_df.empty:
            currency_info: dict[str, Any] = {"pair": pair, "close": pair_df["Close"].iloc[-1]}
            weekly = _pct_chg(pair_df["Close"], _WEEKLY_SESSIONS)
            if weekly is not None:
                currency_info["weekly_chg"] = weekly
            monthly = _pct_chg(pair_df["Close"], _MONTHLY_SESSIONS)
            if monthly is not None:
                currency_info["monthly_chg"] = monthly
            entry["currency"] = currency_info

        # --- Weather --- one rule set with the briefing and block 06 (#355).
        regions = EMERGING_MARKET_WEATHER.get(country, [])
        region_weather: list[dict[str, Any]] = []
        weather_withheld: list[weather_alerts.Withheld] = []
        if not weather.empty:
            for region in regions:
                assessed = weather_alerts.assess_region(
                    region, weather[weather["region"] == region]
                )
                if assessed is None:
                    continue
                region_weather.append({
                    "region": region,
                    "temp_max": assessed.temp_max,
                    "temp_min": assessed.temp_min,
                    "precip": assessed.precip,
                    "date": assessed.as_of.isoformat(),
                    "alerts": [alert.as_dict() for alert in assessed.alerts],
                })
                weather_withheld.extend(assessed.withheld)

        entry["weather"] = region_weather
        entry["weather_withheld"] = weather_alerts.group_withheld(weather_withheld)

        # --- India domestic bean price + CBOT bean premium ---
        # Bean-only. Headline = NCDEX's polled Indore spot since 2026-11-17
        # (Agmarknet's MP median is captcha-gated, #449); Maharashtra =
        # MSAMB's mandi median, which also carries the arrivals.
        if country == "India":
            india_domestic_entry: dict[str, Any] = {}
            try:
                inr_df = read_india_domestic(NCDEX_SPOT_SERIES)
                inr_rows = currencies.get("INR/USD")

                if not inr_df.empty:
                    spot_rows = inr_df.sort_values("Date")
                    latest_close = float(spot_rows["Close"].iloc[-1])
                    india_domestic_entry["soybean_spot_inr"] = latest_close
                    india_domestic_entry["soybean_spot_date"] = _asof(
                        spot_rows["Date"].iloc[-1]
                    )

                    # India bean vs CBOT bean premium (USD/MT) — spot,
                    # INR/USD and CBOT joined on a common date (F1).
                    soy_rows = prices.get("Soybeans", pd.DataFrame())
                    basis_row = _latest_aligned_basis(soy_rows, spot_rows, inr_rows)
                    if basis_row is not None:
                        india_domestic_entry["soybean_spot_usd"] = round(
                            float(basis_row["domestic_usd_mt"]), 2
                        )
                        india_domestic_entry["cbot_bean_usd"] = round(
                            float(basis_row["cbot_usd_mt"]), 2
                        )
                        india_domestic_entry["bean_premium_usd"] = round(
                            float(basis_row["basis_usd_mt"]), 2
                        )
                        india_domestic_entry["basis_date"] = str(
                            pd.Timestamp(basis_row["Date"]).date()
                        )
                    else:
                        aligned = _latest_aligned_usd(spot_rows, inr_rows)
                        if aligned is not None:
                            india_domestic_entry["soybean_spot_usd"] = round(
                                aligned[0], 2
                            )

                    # A week is 7 calendar days (spot polls skip weekends).
                    weekly = _pct_chg_calendar_days(spot_rows, 7)
                    if weekly is not None:
                        india_domestic_entry["weekly_chg_pct"] = round(weekly, 2)

                    msp = _india_msp_on(pd.Timestamp(spot_rows["Date"].iloc[-1]).date())
                    if msp is not None:
                        india_domestic_entry["msp_inr"] = msp[0]
                        india_domestic_entry["msp_season"] = msp[1]
                        india_domestic_entry["spot_vs_msp_pct"] = round(
                            (latest_close / msp[0] - 1) * 100, 2
                        )


                # Maharashtra — #1 producing state since 2025-26; secondary
                # series alongside the MP (Indore hub) headline benchmark.
                mh_df = read_india_domestic(MANDI_SERIES_MH)
                # #621: a row read while MSAMB was still filling its day is
                # stored but never the card's latest — the pace below keeps
                # every row, its window already ends the day before the newest.
                mh_complete = _complete_days(mh_df)
                if not mh_complete.empty:
                    mh_rows = mh_complete.sort_values("Date")
                    india_domestic_entry["soybean_mandi_mh_inr"] = float(
                        mh_rows["Close"].iloc[-1]
                    )
                    india_domestic_entry["soybean_mandi_mh_date"] = _asof(
                        mh_rows["Date"].iloc[-1]
                    )
                    aligned = _latest_aligned_usd(mh_rows, inr_rows)
                    if aligned is not None:
                        india_domestic_entry["soybean_mandi_mh_usd"] = round(
                            aligned[0], 2
                        )
                    # #370: the shown day, labelled when few lots stand behind
                    # its median. Same rule and baseline as block 01 and the
                    # ledger leg, over the same complete days.
                    thin = _mh_thin_day(mh_rows)
                    if thin is not None:
                        india_domestic_entry["soybean_mandi_mh_thin"] = thin
                    pace = _mandi_arrivals_pace(mh_df.sort_values("Date"), every_day=True)
                    if pace is not None:
                        india_domestic_entry.update(pace)

            except Exception as exc:
                logger.warning("India domestic analytics failed: %s", exc)

            if india_domestic_entry:
                entry["india_domestic"] = india_domestic_entry

            # SEA's weekly sheet (Layer 32) and SOPA's kharif read (Layer 33),
            # each behind its own publish gate.
            entry.update(_india_sea_and_crop(date.today()))

        # --- Brazil CEPEA domestic price + CBOT basis ---
        if country == "Brazil":
            brazil_domestic_entry: dict[str, Any] = {}
            try:
                brl_df = read_brazil_spot()
                brl_rows = currencies.get("BRL/USD")
                soy_rows = prices.get("Soybeans", pd.DataFrame())

                if not brl_df.empty:
                    cepea_rows = brl_df[brl_df["commodity"] == "Soybean (CEPEA)"].sort_values("Date")
                    if not cepea_rows.empty:
                        latest_brl = float(cepea_rows["price_brl"].iloc[-1])
                        brazil_domestic_entry["cepea_soy_brl"] = round(latest_brl, 2)
                        brazil_domestic_entry["cepea_soy_date"] = _asof(
                            cepea_rows["Date"].iloc[-1]
                        )

                        # CEPEA vs CBOT — three legs joined on a common
                        # date (F1). Same engine as the briefing's BRAZIL
                        # BASIS section (`compute_brazil_basis` delegates
                        # to it), so the two pages cannot print different
                        # basis numbers.
                        basis_row = _latest_aligned_basis(
                            soy_rows, cepea_rows, brl_rows, price_col="price_brl"
                        )
                        if basis_row is not None:
                            brazil_domestic_entry["cepea_soy_usd"] = round(
                                float(basis_row["domestic_usd_mt"]), 2
                            )
                            brazil_domestic_entry["cbot_usd"] = round(
                                float(basis_row["cbot_usd_mt"]), 2
                            )
                            brazil_domestic_entry["brazil_cbot_basis_usd"] = round(
                                float(basis_row["basis_usd_mt"]), 2
                            )
                            brazil_domestic_entry["basis_date"] = str(
                                pd.Timestamp(basis_row["Date"]).date()
                            )
                        else:
                            aligned = _latest_aligned_usd(
                                cepea_rows, brl_rows, price_col="price_brl"
                            )
                            if aligned is not None:
                                brazil_domestic_entry["cepea_soy_usd"] = round(
                                    aligned[0], 2
                                )

                        # Weekly % change
                        weekly = _pct_chg(cepea_rows["price_brl"], _WEEKLY_SESSIONS)
                        if weekly is not None:
                            brazil_domestic_entry["weekly_chg_pct"] = round(weekly, 2)

                    # CONAB weekly PR farmgate — sanity cross-check for the
                    # CEPEA wholesale indicator; a ~10-14% wholesale premium
                    # over farmgate is the expected band.
                    farmgate_rows = brl_df[
                        brl_df["commodity"] == CONAB_FARMGATE_SERIES
                    ].sort_values("Date")
                    if not farmgate_rows.empty:
                        farmgate_brl = float(farmgate_rows["price_brl"].iloc[-1])
                        brazil_domestic_entry["conab_farmgate_brl"] = round(farmgate_brl, 2)
                        brazil_domestic_entry["conab_farmgate_date"] = _asof(
                            farmgate_rows["Date"].iloc[-1]
                        )
                        cepea_brl = brazil_domestic_entry.get("cepea_soy_brl")
                        if cepea_brl and farmgate_brl > 0:
                            brazil_domestic_entry["cepea_vs_farmgate_pct"] = round(
                                (cepea_brl - farmgate_brl) / farmgate_brl * 100, 1
                            )

                    # AgRural Paranaguá port bid — the raw BRL/MT quote (its own
                    # latest print) beside the FX-aligned USD/MT basis.
                    agrural_rows = brl_df[
                        brl_df["commodity"] == "Soybean (AgRural Paranaguá FOB)"
                    ].sort_values("Date")
                    if not agrural_rows.empty:
                        brazil_domestic_entry["agrural_soy_brl"] = round(
                            float(agrural_rows["price_brl"].iloc[-1]), 2
                        )
                        brazil_domestic_entry["agrural_soy_date"] = _asof(
                            agrural_rows["Date"].iloc[-1]
                        )
                        # AgRural vs CBOT — same date-aligned join (F1).
                        agrural_row = _latest_aligned_basis(
                            soy_rows, agrural_rows, brl_rows, price_col="price_brl"
                        )
                        if agrural_row is not None:
                            brazil_domestic_entry["agrural_soy_usd"] = round(
                                float(agrural_row["domestic_usd_mt"]), 2
                            )
                            brazil_domestic_entry["agrural_cbot_basis_usd"] = round(
                                float(agrural_row["basis_usd_mt"]), 2
                            )
                            brazil_domestic_entry["agrural_basis_date"] = str(
                                pd.Timestamp(agrural_row["Date"]).date()
                            )
                        else:
                            aligned = _latest_aligned_usd(
                                agrural_rows, brl_rows, price_col="price_brl"
                            )
                            if aligned is not None:
                                brazil_domestic_entry["agrural_soy_usd"] = round(
                                    aligned[0], 2
                                )

            except Exception as exc:
                logger.warning("Brazil domestic analytics failed: %s", exc)

            if brazil_domestic_entry:
                entry["brazil_domestic"] = brazil_domestic_entry

        # --- South Africa SAFEX domestic price + CBOT basis ---
        # The JSE's own MTM file (Layer 18b, #706): the largest-open-interest
        # month's mark, never a settlement. Grain SA's last-traded table
        # (Layer 18) is the fallback source and is not read here.
        if country == "South Africa":
            sa_domestic_entry: dict[str, Any] = {}
            try:
                safex_df = read_jse_mtm()
                zar_rows = currencies.get("ZAR/USD")
                cbot_rows = prices.get("Soybeans", pd.DataFrame())

                if not safex_df.empty:
                    soy_rows = safex_df[safex_df["commodity"] == "Soybean (SAFEX)"].sort_values("Date")
                    sun_rows = safex_df[safex_df["commodity"] == "Sunflower (SAFEX)"].sort_values("Date")

                    if not soy_rows.empty:
                        latest_zar = float(soy_rows["Close"].iloc[-1])
                        sa_domestic_entry["soybean_safex_zar"] = round(latest_zar, 2)
                        sa_domestic_entry["soybean_safex_date"] = _asof(
                            soy_rows["Date"].iloc[-1]
                        )
                        sa_domestic_entry["soybean_safex_contract"] = str(
                            soy_rows["contract"].iloc[-1]
                        )

                        # SAFEX vs CBOT — SAFEX, ZAR/USD and CBOT joined
                        # on a common date (F1).
                        basis_row = _latest_aligned_basis(cbot_rows, soy_rows, zar_rows)
                        if basis_row is not None:
                            sa_domestic_entry["soybean_safex_usd"] = round(
                                float(basis_row["domestic_usd_mt"]), 2
                            )
                            sa_domestic_entry["cbot_usd"] = round(
                                float(basis_row["cbot_usd_mt"]), 2
                            )
                            sa_domestic_entry["safex_cbot_basis_usd"] = round(
                                float(basis_row["basis_usd_mt"]), 2
                            )
                            sa_domestic_entry["basis_date"] = str(
                                pd.Timestamp(basis_row["Date"]).date()
                            )
                        else:
                            aligned = _latest_aligned_usd(soy_rows, zar_rows)
                            if aligned is not None:
                                sa_domestic_entry["soybean_safex_usd"] = round(
                                    aligned[0], 2
                                )

                        # On the headline month's OWN marks: the headline can
                        # roll to another month as open interest moves, and a
                        # change across that roll would compare two contracts.
                        contract = str(soy_rows["contract"].iloc[-1])
                        own = read_jse_mtm_curve("Soybean (SAFEX)")
                        own = own[own["contract"] == contract].sort_values("Date")
                        weekly = _pct_chg(own["mtm"], _WEEKLY_SESSIONS) if not own.empty else None
                        if weekly is not None:
                            sa_domestic_entry["weekly_chg_pct"] = round(weekly, 2)

                    if not sun_rows.empty:
                        sa_domestic_entry["sunflower_safex_zar"] = round(
                            float(sun_rows["Close"].iloc[-1]), 2
                        )
                        sa_domestic_entry["sunflower_safex_date"] = _asof(
                            sun_rows["Date"].iloc[-1]
                        )

            except Exception as exc:
                logger.warning("South Africa SAFEX analytics failed: %s", exc)

            # --- SAGIS weekly producer deliveries (physical flow) ---
            # Independent of the SAFEX block above and deliberately outside
            # its try: the price leg is an exchange mark and can be absent,
            # but the flow leg is what the SA page is actually built on
            # (#202), so one must not take the other down.
            try:
                sagis_df = read_sagis_deliveries()
                if not sagis_df.empty:
                    sagis_entry: dict[str, Any] = {}
                    for key, label in (
                        ("Soybeans (SAGIS)", "soybeans"),
                        ("Sunflower Seed (SAGIS)", "sunflower"),
                    ):
                        pace = _sagis_delivery_pace(
                            sagis_df[sagis_df["commodity"] == key]
                        )
                        if pace:
                            sagis_entry[label] = pace
                    if sagis_entry:
                        sagis_entry["attribution"] = SAGIS_ATTRIBUTION
                        entry["south_africa_deliveries"] = sagis_entry
            except Exception as exc:
                logger.warning("South Africa SAGIS deliveries analytics failed: %s", exc)

            # --- SAGIS monthly supply & demand (crush, trade, stocks) ---
            # Separate try for the same reason as the block above: a monthly
            # balance sheet and a weekly flow fail independently, and the SA
            # page loses only the block whose source broke.
            try:
                smd_df = read_sagis_supply_demand("Soybeans (SAGIS)")
                pace = _sagis_smd_pace(smd_df)
                if pace:
                    pace["attribution"] = SAGIS_ATTRIBUTION
                    entry["south_africa_supply_demand"] = pace
            except Exception as exc:
                logger.warning("South Africa SAGIS S&D analytics failed: %s", exc)

            # --- CEC official crop estimates (Layer 25) ---
            # Its own try for the same reason as the flow block above: the
            # official estimate stands on its own even if a price or flow
            # leg is dark.
            try:
                cec_df = read_cec_estimates()
                if not cec_df.empty:
                    psd_soy = read_psd("Soybeans")
                    cec_entry: dict[str, Any] = {}
                    for key, label in (
                        ("Soybeans (CEC)", "soybeans"),
                        ("Sunflower Seed (CEC)", "sunflower"),
                    ):
                        view = _cec_estimate_view(
                            cec_df[cec_df["commodity"] == key],
                            psd_soy if CEC_PSD_COUNTERPARTS.get(key) else None,
                        )
                        if view:
                            cec_entry[label] = view
                    if cec_entry:
                        cec_entry["attribution"] = CEC_ATTRIBUTION
                        entry["south_africa_estimates"] = cec_entry
            except Exception as exc:
                logger.warning("South Africa CEC estimates analytics failed: %s", exc)

            if sa_domestic_entry:
                entry["south_africa_domestic"] = sa_domestic_entry

        countries[country] = entry

    return {"countries": countries}
