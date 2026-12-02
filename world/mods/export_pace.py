"""Mirror World mod: pace. US soybean export sales pace vs USDA, for the China stop.

Run from the Mirror-Market repo root:
    .venv/bin/python <worktree>/mods/export_pace.py

Every number comes from the repo's own functions:
  - commitments (accumulated exports + outstanding sales) via
    market_drivers._committed_mt (the strict one: a NULL leg withholds, never zero)
  - the WASDE US export forecast via export_sales.wasde_soy_export_forecast and
    market_drivers._wasde_export_forecast_mt (the repo's unit check + conversion)
  - the marketing year via export_sales.soy_marketing_year (Sep 1 start) and
    crop_year.psd_year_label for the prior year's label
  - the year-ago week via market_drivers._year_ago_week (364 d, 10 d tolerance)
  - the China pace rule via market_drivers.assess_china_pace, and the briefing's
    own driver text via market_drivers._export_sales_drivers
The exporter only selects rows and takes downstream ratios (snapshot.py:
"commitments % stays derived downstream"). It never converts a unit. Where it
must restate a repo intermediate (the trailing China mean and multiple), it
asserts the repo's own text carries the same figures, so a divergence fails
the export. Every null figure carries a reason in `why`.
"""
from __future__ import annotations

import sys
from datetime import date
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent))
import _edition as E  # noqa: E402
import pandas as pd  # noqa: E402

import config  # noqa: E402
from analysis.briefing.sections import export_sales as ES  # noqa: E402
from analysis.briefing.sections import market_drivers as MD  # noqa: E402
from analysis.crop_year import psd_year_label  # noqa: E402
from pipeline.query import read_export_sales, read_wasde  # noqa: E402

COMMODITY = "Soybeans"
ESR_UNIT = "Metric Tons"
EDITION = date.today()
# Kind labels for non-price observations, kept here so the page holds no vocabulary of its own.
KINDS = {"sales": "USDA reported", "forecast": "USDA forecast", "rule": "pace rule"}
NULL_LEG = "a destination's accumulated or outstanding figure is not stored for this week"


def na(reason: str) -> dict:
    return {"state": "n/a", "reason": reason}


def is_china(frame: pd.DataFrame) -> pd.Series:
    """The repo's China match (assess_china_pace, snapshot, destination lines)."""
    return frame["country"].astype(str).str.contains("china", case=False, na=False)


def ratio_pct(part: float | None, whole: float | None) -> float | None:
    """part / whole in %; None only when an input is missing or the whole is not positive. 0 stays 0."""
    if part is None or whole is None or whole <= 0:
        return None
    return 100 * part / whole


def forecast_for(wasde: pd.DataFrame, my: str) -> dict:
    """The latest stored WASDE export row for `my`: raw value, unit, MT, reference month."""
    raw = ES.wasde_soy_export_forecast(my)
    mt = MD._wasde_export_forecast_mt(wasde, my)
    if mt is None:
        why = (f"no WASDE US soybean export forecast stored for MY {my}" if raw["raw_value"] is None
               else f"WASDE export forecast for MY {my} is stored in {raw['unit']!r}, "
                    "not million bushels; no % computed")
        return {"marketing_year": my, "value_mt": None, "raw_value": raw["raw_value"], "unit": raw["unit"],
                "reason": why}
    # _wasde_export_forecast_mt returns only the value; the same row selection is read here for its month.
    rows = wasde[(wasde["attribute"].astype(str).str.strip().str.lower() == "exports")
                 & (wasde["year"].astype(str) == my)].sort_values("reference_period")
    if raw["value_mt"] != mt:
        raise SystemExit(f"WASDE forecast disagreement for {my}: {raw['value_mt']} vs {mt}")
    return {"marketing_year": my, "value_mt": mt, "raw_value": raw["raw_value"], "unit": raw["unit"],
            "reference_period": str(rows.iloc[-1]["reference_period"])}


def week_figures(subset: pd.DataFrame, week: pd.Timestamp) -> dict:
    wk = subset[subset["week_ending"] == week]
    cn = wk[is_china(wk)]
    leg = lambda f, col: float(f[col].sum()) if (not f.empty and f[col].notna().all()) else None  # noqa: E731
    committed = MD._committed_mt(wk)
    out = {
        "week_ending": week.date().isoformat(),
        "marketing_year": ES.soy_marketing_year(week),
        "accumulated_mt": leg(wk, "accumulated_exports"), "outstanding_mt": leg(wk, "outstanding_sales"),
        "committed_mt": committed,
        "china_reported": not cn.empty,
        "china_committed_mt": MD._committed_mt(cn) if not cn.empty else None,
        "china_outstanding_mt": leg(cn, "outstanding_sales"),
    }
    out["china_share_committed_pct"] = ratio_pct(out["china_committed_mt"], committed)
    out["china_share_outstanding_pct"] = ratio_pct(out["china_outstanding_mt"], out["outstanding_mt"])
    no_cn = f"no China row in the week to {week.date()}"
    out["why"] = {k: (no_cn if k.startswith("china") and cn.empty else NULL_LEG)
                  for k, v in out.items() if v is None}
    return out


def series(subset: pd.DataFrame, wasde: pd.DataFrame, my_label: str) -> dict:
    """Commitments by week for one MY, against that MY's latest stored estimate."""
    f = forecast_for(wasde, my_label)
    start = pd.Timestamp(int(my_label[:4]), 9, 1)  # soy_marketing_year's Sep 1 start, asserted both sides
    if ES.soy_marketing_year(start) != my_label or ES.soy_marketing_year(start - pd.Timedelta(days=1)) == my_label:
        raise SystemExit(f"marketing-year boundary for {my_label} disagrees with soy_marketing_year")
    pts = []
    for w in sorted(pd.Timestamp(x) for x in subset["week_ending"].dropna().unique()):
        if ES.soy_marketing_year(w) != my_label:
            continue
        c = MD._committed_mt(subset[subset["week_ending"] == w])
        pts.append({"w": w.date().isoformat(), "day": (w - start).days, "committed_mt": c,
                    "pct": ratio_pct(c, f["value_mt"])})
    return {"marketing_year": my_label, "my_start": start.date().isoformat(), "forecast": f, "points": pts}


def china_week(subset: pd.DataFrame, latest: pd.Timestamp) -> dict:
    wk = subset[subset["week_ending"] == latest]
    cn_wk = wk[is_china(wk)]
    if cn_wk.empty or cn_wk["net_sales"].isna().all():
        return na(f"no China net sales row in the week to {latest.date()}")
    china_net = float(cn_wk["net_sales"].sum())  # as _export_sales_drivers does
    passed, reason = MD.assess_china_pace(COMMODITY, subset, latest, china_net)
    # Restated for display only; tripwired against the repo's reason text below.
    weekly = subset[is_china(subset)].groupby("week_ending")["net_sales"].sum(min_count=1).dropna().sort_index()
    prior = weekly[weekly.index < latest].tail(config.CHINA_PACE_LOOKBACK_WEEKS)
    enough = len(prior) >= config.CHINA_PACE_MIN_WEEKS
    mean = float(prior.mean()) if enough else None
    multiple = china_net / mean if (mean is not None and mean > 0) else None
    if (multiple is not None
            and f"{multiple:.1f}× the trailing {len(prior)}-wk China mean ({mean:,.0f} MT)" not in reason):
        raise SystemExit(f"trailing mean/multiple {multiple:.1f}x {mean:,.0f} not in the repo's pace reason: "
                         f"{reason!r}")
    if mean is not None and multiple is None and f"China mean {mean:,.0f} MT, not positive" not in reason:
        raise SystemExit(f"non-positive trailing mean {mean:,.0f} not in the repo's pace reason: {reason!r}")
    driver = next((d for d in MD._export_sales_drivers() if d.observation.startswith(f"{COMMODITY} China")), None)
    why = {}
    if mean is None:
        why["trailing_mean_mt"] = (f"{len(prior)} prior week(s) of China net sales, "
                                   f"rule needs {config.CHINA_PACE_MIN_WEEKS}")
    elif multiple is None:
        why["multiple"] = f"trailing mean {mean:,.0f} MT is not positive"
    return {
        "state": "ok", "week_ending": latest.date().isoformat(), "net_sales_mt": china_net,
        "trailing_mean_mt": mean, "trailing_weeks": int(len(prior)), "multiple": multiple,
        "prior": [{"w": pd.Timestamp(i).date().isoformat(), "mt": float(v)} for i, v in prior.items()],
        "why": why,
        "rule": {"passed": passed, "reason": reason, "lookback_weeks": config.CHINA_PACE_LOOKBACK_WEEKS,
                 "strong_multiple": config.CHINA_PACE_STRONG_MULTIPLE},
        # The briefing's own driver for this week, kept for audit beside the rendered figures.
        "briefing": {"observation": driver.observation, "not_interpreted": driver.not_interpreted,
                     "interpretation": driver.interpretation, "falsifier": driver.falsifier} if driver else None,
    }


def main() -> None:
    es = read_export_sales()
    if es.empty or "net_sales" not in es.columns:
        E.write("pace", na("no US export sales stored in this edition"))
        return
    subset = es[es["commodity"] == COMMODITY].copy()
    if subset.empty:
        E.write("pace", na("no US soybean export sales stored in this edition"))
        return
    units = set(subset["unit"].dropna().astype(str))
    if units != {ESR_UNIT}:
        raise SystemExit(f"export_sales soybean unit is {units}, expected {{{ESR_UNIT!r}}}: refusing to label")
    wasde = read_wasde("SOYBEANS")

    latest = pd.Timestamp(subset["week_ending"].max())
    my = ES.soy_marketing_year(latest)
    prev_my = psd_year_label(int(my[:4]) - 1)
    now = week_figures(subset, latest)
    fc = forecast_for(wasde, my)
    now["pct_of_forecast"] = ratio_pct(now["committed_mt"], fc["value_mt"])
    if now["pct_of_forecast"] is None:
        now["why"]["pct_of_forecast"] = fc.get("reason") or now["why"].get("committed_mt", NULL_LEG)

    ya_week = MD._year_ago_week(subset, latest)
    if ya_week is None:
        year_ago = na(f"no year-ago week within {MD._YR_AGO_TOLERANCE_DAYS} days of "
                      f"{(latest - pd.Timedelta(days=364)).date()} stored")
    else:
        year_ago = {"state": "ok", **week_figures(subset, ya_week)}
        year_ago["forecast"] = forecast_for(wasde, year_ago["marketing_year"])
        year_ago["pct_of_forecast"] = ratio_pct(year_ago["committed_mt"], year_ago["forecast"]["value_mt"])
        if year_ago["pct_of_forecast"] is None:
            year_ago["why"]["pct_of_forecast"] = (year_ago["forecast"].get("reason")
                                                  or year_ago["why"].get("committed_mt", NULL_LEG))

    # The briefing's own lines for the same week; our figures must agree with them.
    repo_lines = [s.strip() for s in ES._soybean_pace_lines(subset, latest)
                  + ES._soybean_destination_lines(subset, latest)]
    blob = " ".join(repo_lines)
    if now["committed_mt"] is not None and f"{now['committed_mt'] / 1e6:,.2f} MMT committed" not in blob:
        raise SystemExit(f"committed {now['committed_mt']} disagrees with the briefing: {blob!r}")
    if now["china_share_committed_pct"] is not None and f"{now['china_share_committed_pct']:.1f}%" not in blob:
        raise SystemExit(f"China share disagrees with the briefing: {blob!r}")

    E.write("pace", {
        "state": "ok",
        "edition_date": EDITION.isoformat(),
        "commodity": COMMODITY,
        "unit": ESR_UNIT,
        "kinds": KINDS,
        "week_ending": latest.date().isoformat(),
        "age_days": (EDITION - latest.date()).days,
        "age_budget_days": config.LAYER_MAX_DATA_AGE_DAYS["export_sales"],
        "wasde_age_exempt": config.LAYER_AGE_BUDGET_EXEMPT["wasde"],
        "marketing_year": my,
        "now": now,
        "forecast": fc,
        "year_ago": year_ago,
        "china_week": china_week(subset, latest),
        "series": {"this": series(subset, wasde, my), "last": series(subset, wasde, prev_my)},
        "briefing_lines": repo_lines,
    })


if __name__ == "__main__":
    main()
