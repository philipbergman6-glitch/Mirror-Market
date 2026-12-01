"""Mirror World mod exporter: spreads and substitutes for the Hedge desk.

Run from the Mirror-Market repo root:
    cd ~/Documents/Coding_Projects/Mirror-Market && .venv/bin/python <worktree>/mods/export_spreads.py

Every number comes from a repo builder; this file only selects and labels.
  calendar spreads   analysis.futures.curve.analyse_curve / build_spread over
                     analysis.futures.providers.open_provider (named contracts, one session,
                     build_spread refuses across sessions itself)
  spread history     analysis.futures.curve.build_histories (via analyse_curve(history=...))
  oil share          analysis.futures.crush.named_board_crush(...).oil_value_share
  palm vs soy oil    analysis.soy_analytics.relative_value_analysis()["oil_vs_palm"]
                     (both legs to USD/MT through pipeline.units.to_metric_tons inside the builder)
  soy/corn ratio     relative_value_analysis()["bean_corn_ratio"] (same-date join inside the builder);
                     new-crop named pair checked on the stored curve
  MATIF rapeseed     analysis.matif_curve.latest_curve (Layer 37, refreshed into this copy through
                     E.refresh("matif"), which runs main._run_scraper_layer with main.py's own arguments; EUR/t only, the builder
                     prints no USD/MT)
  dollar index       pipeline.query.read_economic() "US Dollar Index" (FRED DTWEXBGS), change
                     as in analysis.briefing.sections.market_drivers._dollar_driver
No unit is converted here. A spread or ratio is only published when every leg shares one session.
"""
from __future__ import annotations

import sys
from datetime import date
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent))
import _edition as E  # noqa: E402

from analysis.futures.crush import CrushWithheld, named_board_crush  # noqa: E402
from analysis.futures.curve import analyse_curve, build_spread  # noqa: E402
from analysis.futures.domain import MONTH_ABBR, named_contract  # noqa: E402
from analysis.futures.providers import open_provider  # noqa: E402
from analysis.soy_analytics import relative_value_analysis  # noqa: E402
from config import CURVE_STEEP_CARRY_ANNUALISED_PCT, FORWARD_CURVE_CONTRACTS, FRED_SERIES  # noqa: E402
from analysis.loaders import load_prices  # noqa: E402
from pipeline.units import to_metric_tons  # noqa: E402
from pipeline.connection import managed_connection  # noqa: E402
from pipeline.query import get_connection, read_economic  # noqa: E402
from pipeline.units import unit_key_label  # noqa: E402
from pricing.semantics import quote_kind_label  # noqa: E402

def _edition_date() -> date:
    """The edition this export describes: ``--edition YYYY-MM-DD``, else the newest layer
    ``last_success`` in the edition DB copy, read before this exporter refreshes anything."""
    if "--edition" in sys.argv:
        return date.fromisoformat(sys.argv[sys.argv.index("--edition") + 1])
    import sqlite3

    with sqlite3.connect(E.DB) as conn:
        row = conn.execute("SELECT MAX(substr(last_success, 1, 10)) FROM data_freshness").fetchone()
    if not row or not row[0]:
        raise SystemExit(f"cannot derive the edition date: no last_success in {E.DB}; pass --edition")
    return date.fromisoformat(row[0])


EDITION = _edition_date()
BOARD_KIND = quote_kind_label("board")  # "board · delayed close"

# The pairs a physical desk names, by delivery month (near, far). Years come from the stored strip.
PAIRS: dict[str, list[tuple[int, int, str]]] = {
    "Soybeans": [(1, 3, ""), (3, 5, ""), (7, 11, "old crop / new crop")],
    "Soybean Meal": [(12, 1, ""), (1, 3, ""), (3, 5, "")],
    "Soybean Oil": [(12, 1, ""), (1, 3, ""), (3, 5, "")],
}


def _symbol_for(commodity: str, year: int, month: int) -> str:
    spec = FORWARD_CURVE_CONTRACTS[commodity]
    return f"{spec['root']}{'FGHJKMNQUVXZ'[month - 1]}{year % 100:02d}"


def _pair(analysis, commodity: str, near_m: int, far_m: int, note: str) -> dict:
    name = f"{MONTH_ABBR[near_m]}/{MONTH_ABBR[far_m]}"
    legs = {(leg.contract.year, leg.contract.month): leg for leg in analysis.legs}
    near_leg = next((leg for leg in analysis.legs if leg.contract.month == near_m), None)
    row = {"name": name, "note": note}
    if near_leg is None:
        row.update(state="absent", near=None, far=None,
                   reason=f"no {MONTH_ABBR[near_m]} contract is in the stored {commodity.lower()} strip")
        return row
    far_year = near_leg.contract.year + (1 if far_m <= near_m else 0)
    far_symbol = _symbol_for(commodity, far_year, far_m)
    row["near"] = near_leg.contract.symbol
    row["far"] = far_symbol
    far_leg = legs.get((far_year, far_m))
    if far_leg is None:
        row.update(state="absent", reason=f"{MONTH_ABBR[far_m]} {far_year} ({far_symbol}) not stored")
        return row
    spread = analysis.spread(near_leg.contract.symbol, far_symbol) or build_spread(near_leg.quote, far_leg.quote)
    d = spread.to_dict()
    row.update(
        near_label=d["near_label"], far_label=d["far_label"],
        near_price=d["near_price"], far_price=d["far_price"],
        near_session=near_leg.quote.observation_date.isoformat(),
        far_session=far_leg.quote.observation_date.isoformat(),
        value=d["value"], usd_per_mt=d["usd_per_mt"], session=d["observation_date"],
        direction=spread.direction, sentence=d["sentence"],
        # analysis.futures.curve: the carry as % of the near price per annum; the briefing calls a
        # carry steep at config.CURVE_STEEP_CARRY_ANNUALISED_PCT and above.
        annualised_pct=d.get("annualised_pct"), steep_pct=CURVE_STEEP_CARRY_ANNUALISED_PCT,
    )
    if d["value"] is None:
        row.update(state="withheld", reason=(
            f"legs are not one session: {row['near']} {row['near_session']}, "
            f"{row['far']} {row['far_session']}; no cross-day spread is struck"))
    else:
        row["state"] = "ok"
    return row


def _one_value_per_session(hist: dict | None) -> dict | None:
    """The builder's history, one point per session, for the sparkline.

    build_histories reads curve_history snapshots per fetch, so a session fetched twice
    contributes two points (sometimes two different closes for one session). A session with
    one distinct value is kept once; a session with conflicting stored values is dropped
    (a gap, never a guess). The builder's percentile counts every fetch, so it is withheld here.
    """
    if not hist:
        return hist
    by_day: dict[str, set] = {}
    for day, value in hist["points"]:
        by_day.setdefault(day, set()).add(value)
    conflicts = sorted(d for d, v in by_day.items() if len(v) > 1)
    repeats = sorted(d for d, v in by_day.items() if len(v) == 1 and
                     sum(1 for x, _ in hist["points"] if x == d) > 1)
    points = [(d, next(iter(v))) for d, v in sorted(by_day.items()) if len(v) == 1]
    out = {k: hist[k] for k in ("symbols", "current", "sample_size", "withheld_reason")}
    out.update(
        points=points, sessions=len(points), conflicting_sessions=conflicts, repeated_sessions=repeats,
        builder_percentile=hist["percentile"],
        percentile_withheld=(
            f"the stored history holds {hist['sample_size']} observations for {len(by_day)} sessions "
            f"({len(conflicts) + len(repeats)} sessions fetched twice, {len(conflicts)} with two different "
            "closes), so a rank over it would weight those sessions twice"
        ) if (conflicts or repeats) else "",
    )
    return out


def calendar(provider) -> dict:
    out = {}
    for commodity, pairs in PAIRS.items():
        obs = provider.curve(commodity, as_of=EDITION)
        hist = provider.curve_history(commodity, as_of=EDITION, sessions=120)
        a = analyse_curve(obs, as_of=EDITION, history=hist)
        if a.is_empty:
            out[commodity] = {"state": "absent", "reason": f"no named {commodity.lower()} curve is stored"}
            continue
        native = a.legs[0].contract.spec.native_unit.value
        front = a.legs[0].quote
        entry = {
            "state": "ok",
            "unit": unit_key_label(native),  # the repo's one label site (pipeline.units)
            "kind_label": BOARD_KIND,
            "price_label": front.to_dict()["price_label"],
            "observation_date": a.observation_date.isoformat() if a.observation_date else None,
            "age_days": a.age_days,
            "coherent": a.coherent,
            "coherence_note": a.coherence_note,
            "dropped_legs": list(a.dropped_legs),
            "structure": a.structure.value,
            "implication": a.structure.implication,
            "reading": a.reading,
            "provider_note": a.provider_note,
            "pairs": [_pair(a, commodity, n, f, note) for n, f, note in pairs],
        }
        if commodity == "Soybeans":
            head = entry["pairs"][0]
            hist_d = next((h.to_dict() for h in a.histories
                           if h.symbols == f"{head.get('near')}-{head.get('far')}"), None)
            entry["history"] = _one_value_per_session(hist_d)
        out[commodity] = entry
    return out


def oil_share(provider) -> dict:
    c = named_board_crush(provider, as_of=EDITION)
    if isinstance(c, CrushWithheld):
        return {"state": "withheld", "reason": c.reason}
    d = c.to_dict()
    return {
        "state": "ok" if d["oil_value_share"] is not None else "withheld",
        "reason": "" if d["oil_value_share"] is not None else "crush revenue is zero",
        "share": d["oil_value_share"],
        "margin_usd_mt": d["margin_usd_mt"],
        "contracts": [leg.symbol for leg in c.legs],
        "period_label": d["period_label"],
        "session": d["observation_date"],
        "age_days": (EDITION - c.observation_date).days,
        "kind_label": BOARD_KIND,
        "definition": "oil leg's contribution / (oil + meal contributions), USD/MT, "
                      "analysis.futures.crush.NamedCrush.oil_value_share",
        "yields": d["yields"],
    }


_PRICES: dict | None = None


def _named_leg(commodity: str, as_of: str, expected: float | None, unit_mt: bool) -> dict:
    """Which contract a relative_value_analysis leg is: the same loader the builder reads
    (analysis.loaders.load_prices(with_technicals=True), the named ratio-adjusted series whose
    newest bars are the front contract's own closes, each naming its contract). The bar on
    `as_of` must reproduce the builder's figure (when given), else hard-fail. A provider front-month series
    (no contract column) is reported as such."""
    global _PRICES
    if _PRICES is None:
        _PRICES = load_prices(with_technicals=True)
    df = _PRICES.get(commodity)
    if df is None or df.empty:
        raise SystemExit(f"{commodity}: the builder's loader returned no series")
    rows = df[df.index.strftime("%Y-%m-%d") == as_of]
    if len(rows) != 1:
        raise SystemExit(f"{commodity}: {len(rows)} bars on {as_of} in the builder's series")
    close = float(rows["Close"].iloc[0])
    got = to_metric_tons(close, commodity) if unit_mt else close
    if expected is not None and abs(got - expected) > 1e-6 * max(1.0, abs(expected)):
        raise SystemExit(f"{commodity} {as_of}: loader bar {got} does not reproduce the builder's {expected}")
    if "contract" not in df.columns or not isinstance(rows["contract"].iloc[0], str):
        return {"symbol": None, "label": None, "close": close}
    sym = rows["contract"].iloc[0].split(".")[0]  # 'ZLZ26.CBT' -> 'ZLZ26'
    m, yy = sym[-3], sym[-2:]
    if m not in "FGHJKMNQUVXZ" or not yy.isdigit():
        raise SystemExit(f"{commodity}: contract {sym!r} is not ROOT+month+YY")
    return {"symbol": sym, "label": f"{MONTH_ABBR['FGHJKMNQUVXZ'.index(m) + 1]} 20{yy}", "close": close}


def _palm_volume(session: str) -> float | None:
    """The stored Volume on the palm print's own session (prices table, as fetched)."""
    with managed_connection(get_connection()) as conn:
        row = conn.execute("SELECT Volume FROM prices WHERE commodity = 'Palm Oil (CME)' "
                           "AND substr(Date, 1, 10) = ?", (session,)).fetchone()
    return None if row is None else row[0]


def palm_soy(rv: dict) -> dict:
    p = rv.get("oil_vs_palm")
    if not p:
        return {"state": "absent", "reason": "relative_value_analysis returned no oil_vs_palm entry"}
    soy = _named_leg("Soybean Oil", p["soy_oil_as_of"], p["soy_oil"], unit_mt=True)
    palm = _named_leg("Palm Oil (CME)", p["palm_oil_as_of"], p["palm_oil"], unit_mt=True)
    out = {
        "soy_oil_usd_mt": p["soy_oil"], "soy_oil_as_of": p["soy_oil_as_of"],
        "soy_oil_contract": soy["symbol"], "soy_oil_contract_label": soy["label"],
        "soy_oil_close": soy["close"],
        "palm_usd_mt": p["palm_oil"], "palm_as_of": p["palm_oil_as_of"],
        "palm_contract": palm["symbol"], "palm_ticker": "CPO=F",
        "unit": p["soy_oil_unit"],
        "legs": f"CBOT soybean oil {soy['symbol'] or 'front month'} (cents/lb in the venue) vs CME palm oil "
                f"{palm['symbol'] or 'CPO=F front month'} (USD/MT)",
        "conversion": "both legs in USD/MT by the builder (pipeline.units.to_metric_tons)",
    }
    if p["soy_oil_unit"] != p["palm_oil_unit"]:
        out.update(state="withheld", gap_usd_mt=None,
                   reason=f"the builder returned different units: {p['soy_oil_unit']} vs {p['palm_oil_unit']}")
    elif p["soy_oil_as_of"] != p["palm_oil_as_of"]:
        out.update(state="withheld", gap_usd_mt=None, reason=(
            f"legs are not one session: soy oil {p['soy_oil_as_of']}, palm {p['palm_oil_as_of']}; "
            "no cross-day spread is struck"))
    else:
        out.update(state="ok", reason="", session=p["soy_oil_as_of"],
                   palm_volume=_palm_volume(p["palm_oil_as_of"]),
                   gap_usd_mt=p["soy_oil"] - p["palm_oil"],
                   age_days=(EDITION - date.fromisoformat(p["soy_oil_as_of"])).days)
    return out


def soy_corn(provider, rv: dict) -> dict:
    # New crop: Nov soybeans over Dec corn of the same year, on the stored named strip.
    beans = provider.curve("Soybeans", as_of=EDITION)
    corn = provider.curve("Corn", as_of=EDITION)
    # New crop is this year's Nov/Dec pair until that Nov soybean contract stops trading
    # (its own last-trade rule in analysis.futures.domain), then next year's.
    this_nov = named_contract("Soybeans", EDITION.year, 11)
    expired = this_nov.is_expired(EDITION)
    if expired is None:
        raise SystemExit(f"{this_nov.symbol} has no encoded expiry rule: cannot pick the new-crop year")
    y = EDITION.year + 1 if expired else EDITION.year
    sx, cz = _symbol_for("Soybeans", y, 11), _symbol_for("Corn", y, 12)
    bq, cq = beans.leg(sx), corn.leg(cz)
    new_crop = {"near": sx, "far": cz, "crop_year": y}
    if bq is None or cq is None:
        missing = [f"{MONTH_ABBR[m]} {y} ({s})" for s, q, m in ((sx, bq, 11), (cz, cq, 12)) if q is None]
        new_crop.update(state="absent", reason=f"{' and '.join(missing)} not stored")
    elif bq.observation_date != cq.observation_date:
        new_crop.update(state="withheld", reason=(
            f"legs are not one session: {sx} {bq.observation_date}, {cz} {cq.observation_date}"))
    else:
        # Both legs are ¢/bu on one session: a ratio of like units, no conversion.
        new_crop.update(state="ok", ratio=bq.price / cq.price, session=bq.observation_date.isoformat(),
                        near_price=bq.price, far_price=cq.price)
    front = rv.get("bean_corn_ratio")
    if not front:
        front_d = {"state": "absent", "reason": "relative_value_analysis returned no bean_corn_ratio"}
    else:
        # The builder joins the two series on date; name each leg's contract on that one session.
        bl = _named_leg("Soybeans", front["as_of"], None, unit_mt=False)
        cl = _named_leg("Corn", front["as_of"], None, unit_mt=False)
        if abs(bl["close"] / cl["close"] - front["current"]) > 1e-9:
            raise SystemExit(f"soy/corn: {bl['close']}/{cl['close']} does not reproduce the builder's {front['current']}")
        front_d = {
            "state": "ok", "ratio": front["current"], "session": front["as_of"],
            "min_1y": front["min_1y"], "max_1y": front["max_1y"], "avg_1y": front["avg_1y"],
            "age_days": (EDITION - date.fromisoformat(front["as_of"])).days,
            "near": bl["symbol"], "near_label": bl["label"], "near_price": bl["close"],
            "far": cl["symbol"], "far_label": cl["label"], "far_price": cl["close"],
            "legs": f"{bl['symbol']} / {cl['symbol']}, both cents/bu, one session (joined on date by the builder)",
            "note": "nearby contracts, not the new-crop pair: context, not the acreage signal",
        }
    return {"new_crop": new_crop, "front": front_d}


def _freshness(layer: str) -> dict | None:
    with managed_connection(get_connection()) as conn:
        row = conn.execute("SELECT last_success, last_attempt, status, observed_at FROM data_freshness "
                           "WHERE layer_name = ?", (layer,)).fetchone()
    return None if row is None else dict(zip(("last_success", "last_attempt", "status", "observed_at"), row))


def dollar(refresh: dict) -> dict:
    econ = read_economic()
    series_id = FRED_SERIES.get("US Dollar Index")
    rows = econ[econ["series_name"] == "US Dollar Index"].sort_values("Date").dropna(subset=["value"])
    if rows.empty:
        return {"state": "absent", "reason": "no US Dollar Index rows are stored"}
    last, prev = rows.iloc[-1], (rows.iloc[-2] if len(rows) > 1 else None)
    last_d = str(last["Date"])[:10]
    out = {
        "state": "ok", "series_id": series_id, "level": float(last["value"]), "date": last_d,
        "age_days": (EDITION - date.fromisoformat(last_d)).days,
        "label": "trade-weighted broad dollar index (FRED), not the ICE DXY",
    }
    fr = _freshness("fred")
    parts = []
    if fr is None:
        parts.append("no FRED freshness row is stored")
    else:
        parts.append(f"the FRED layer last succeeded {str(fr['last_success'])[:10]} (status {fr['status']})"
                     if fr["last_success"] else f"the FRED layer has no recorded success (status {fr['status']})")
    parts.append(f"its newest {series_id} observation is {last_d}")
    if not refresh.get("ok"):
        parts.append(refresh.get("reason") or "the refresh for this export did not succeed")
    out["stale_reason"] = "; ".join(parts)
    out["freshness"] = fr
    if prev is not None and prev["value"]:
        out.update(prev_level=float(prev["value"]), prev_date=str(prev["Date"])[:10],
                   change=float(last["value"]) - float(prev["value"]),
                   change_pct=(float(last["value"]) - float(prev["value"])) / float(prev["value"]) * 100)
    return out


def refresh_layer(key: str, label: str) -> dict:
    """One layer into THIS copy through E.refresh; a failure is a reason to show, not a crash."""
    try:
        ok = E.refresh(key)[key]
    except (Exception, SystemExit) as exc:
        return {"ok": False, "reason": f"{label} refresh failed: {exc}"}
    return {"ok": bool(ok), "reason": "" if ok else f"{label} refresh did not complete"}


def refresh_matif() -> dict:
    """Layer 37 into THIS copy through E.refresh (its scraper-layer branch)."""
    try:
        ok = E.refresh("matif")["matif"]
    except (Exception, SystemExit) as exc:  # the refresh failing is a reason to show, not a crash
        return {"ok": False, "reason": f"Layer 37 refresh failed: {exc}"}
    return {"ok": bool(ok), "reason": "" if ok else "Layer 37 refresh returned no new session"}


def matif(refresh: dict) -> dict:
    from analysis.matif_curve import latest_curve

    with managed_connection(get_connection()) as conn:
        env = latest_curve(conn, today=EDITION)
    if env["state"] != "ok":
        reason = env["reason"] + (f"; {refresh['reason']}" if refresh.get("reason") else "")
        return {"state": env["state"], "reason": reason}
    d = env["data"]
    months = d["months"][:3]  # front month and the next two
    wanted = {m["contract_month"] for m in months}
    return {
        "state": "ok",
        "contract": d["contract"], "unit": d["unit"], "unit_note": d["unit_note"],
        "kind_label": quote_kind_label(d["quote_kind"]),
        "curve_session": d["curve_session"], "age_days": d["age_days"],
        "source": "Euronext delayed trades (MiFIR Art. 13) via analysis.matif_curve; ESMA FIRDS instrument map",
        "refresh": refresh,
        "months": [{k: m[k] for k in ("contract_month", "session", "stale", "last", "vwap", "lots", "expiry_date")}
                   for m in months],
        # Spreads only as the builder struck them: same session, consecutive months.
        "spreads": [sp for sp in d["calendar_spreads"] if sp["near"] in wanted and sp["far"] in wanted],
        "usd_per_mt": None,
        "usd_reason": "no USD/EUR series is stored, so no repo builder converts it",
    }


def _recorded_refreshes() -> tuple[dict, dict]:
    """--no-refresh: keep the edition DB frozen and carry the refresh outcomes recorded when this
    edition's spreads were built (the committed data/spreads.json), rather than fetch again."""
    import json

    old = json.loads((E.BUILD / "data" / "spreads.json").read_text())
    if old.get("edition") != EDITION.isoformat():
        raise SystemExit(f"--no-refresh: data/spreads.json is edition {old.get('edition')}, not {EDITION}")
    m = (old.get("matif") or {}).get("refresh")
    f = old.get("fred_refresh")
    if m is None:
        raise SystemExit("--no-refresh: no recorded MATIF refresh in data/spreads.json")
    if f is None:  # older payloads: the FRED outcome is carried inside the dollar block's reason
        f = {"ok": "refresh" not in (old.get("dollar") or {}).get("stale_reason", ""), "reason": ""}
    return m, f


def main() -> None:
    if "--no-refresh" in sys.argv:
        matif_refresh, fred_refresh = _recorded_refreshes()
    else:
        matif_refresh = refresh_matif()
        fred_refresh = refresh_layer("fred", "FRED")
    with managed_connection(get_connection()) as conn:
        provider = open_provider(conn)
        cal = calendar(provider)
        share = oil_share(provider)
        rv = relative_value_analysis()
        sc = soy_corn(provider, rv)
    payload = {
        "edition": EDITION.isoformat(),
        "calendar": cal,
        "oil_share": share,
        "palm_soy": palm_soy(rv),
        "soy_corn": sc,
        "dollar": dollar(fred_refresh),
        "matif": matif(matif_refresh),
        "fred_refresh": fred_refresh,
        "notes": {
            "spreads": "far minus near, in the venue's unit, struck only where both legs printed on one session "
                       "(analysis.futures.curve.build_spread). Delayed close via Yahoo, not a settlement.",
        },
    }
    E.write("spreads", payload)


if __name__ == "__main__":
    main()
