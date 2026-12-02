"""Mirror World mod exporter: overnight → data/overnight.json ("what changed overnight").

Run from the Mirror-Market repo root with its venv:
    cd ~/Documents/Coding_Projects/Mirror-Market && .venv/bin/python <worktree>/mods/export_overnight.py

Every number is the repo's own:
- price moves: `app.block_builders.price_block` legs (`chg_1_pct` is `_usd_move`, the same
  number the headline ledger prints). The prior print is `SiteContext.series`, and its USD/MT
  figure is `Source.to_usd_mt` at that print's own FX date (`SiteContext.fx_on`), the exact
  inputs `_usd_move` uses. The exporter asserts the two agree before it writes a USD/MT delta.
- crush moves: `analysis.futures.crush.named_board_crush` (CBOT) and `month_board_crush`
  (Dalian), each struck on ONE session, at the latest and the prior session. A move is withheld
  when the contracts differ between the two sessions.
- signals: `analysis.briefing.orchestrator.generate_briefing_data(archive=False)`; the
  near-roll suppression (`suppress_near_roll_signals`) has already run there.
- flows and the prior edition: `analysis.briefing.snapshot.build_snapshot` for today, against
  the archived `briefings` row of the previous edition date.
- data health: the committed `data_freshness.csv` through `pipeline.public_view.public_freshness`
  (the same record the Arrival ledger shows), graded with the briefing freshness rule
  (`config.freshness_limit_days`).
- MATIF rapeseed (`--matif`): the pipeline's Layer 37 call (`fetch_matif_trades`, `clean_matif`,
  `save_matif_futures`) into this copy, read back through `analysis.matif_curve.latest_curve`.
Nothing converts units here. Hard-fails on anything ambiguous.
"""
from __future__ import annotations

import csv
import json
import math
import sqlite3
import sys
from datetime import date, datetime
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent))
import _edition as E  # noqa: E402

import app.markets as _am  # noqa: E402
import config  # noqa: E402

if hasattr(_am, "DB_PATH"):
    _am.DB_PATH = str(E.DB)

from app.block_builders import SiteContext, price_block  # noqa: E402
from app.markets import load_markets  # noqa: E402

WORLD = json.loads((E.DATA / "world.json").read_text())
EDITION = datetime.fromisoformat(WORLD["generated_at"])
TODAY = EDITION.date()
SOY = {"Soybeans", "Soybean Oil", "Soybean Meal"}
# Carried because soy buyers price against them (Mirror-Market CLAUDE.md mission).
COMPETING = {"Palm Oil (CME)", "Corn", "Wheat", "Canola", "Rapeseed"}


def iso_d(v) -> str | None:
    if v is None:
        return None
    if isinstance(v, (date, datetime)):
        return v.isoformat()[:10]
    return str(v)[:10]


# ── prior edition (the archived briefing of the previous edition date) ────────
def editions(conn) -> tuple[dict, dict]:
    rows = conn.execute(
        "SELECT briefing_date, generated_at, signals_json, snapshot_json FROM briefings "
        "WHERE briefing_date <= ? ORDER BY briefing_date DESC LIMIT 2", (TODAY.isoformat(),)
    ).fetchall()
    if not rows or rows[0][0] != TODAY.isoformat():
        raise SystemExit(f"no archived briefing for the edition date {TODAY}: cannot say what changed")
    if len(rows) < 2:
        raise SystemExit("no prior archived briefing: cannot say what changed")
    def one(r):
        return {"date": r[0], "generated_at": r[1], "signals": json.loads(r[2] or "[]"),
                "snapshot": json.loads(r[3] or "{}")}
    return one(rows[0]), one(rows[1])


# ── named contract of a continuous leg ───────────────────────────────────────
# A continuous futures leg (CBOT `prices`, Dalian `dce_futures`, SAFEX `safex_prices`) can switch
# contracts between two prints. Each table has its own named-contract record:
#   prices        -> Layer 11 `contract_bars` (ticker, contract_month, Close)
#   dce_futures   -> `dce_contract_bars` (contract e.g. Y2705, delivery_month YYYY-MM, Close)
#   safex_prices  -> the row's own `contract` column (JSE MMMYY code); no other contract is stored.
#   jse_mtm_prices -> the row's own `contract` (the headline month); every month's own MTM is in
#                    `jse_mtm_curve`, so a roll is measured on the new month's own prior mark.
MON = ["Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"]
FUTURES_TABLES = ("prices", "dce_futures", "safex_prices", "jse_mtm_prices")
# Tables that store the contract code on the price row itself (JSE MMMYY).
_ROW_CONTRACT_TABLES = ("safex_prices", "jse_mtm_prices")


def contract_label(month_iso: str) -> str:
    """'2027-05[-01]' -> 'May 2027' (the page's contract wording)."""
    return f"{MON[int(month_iso[5:7]) - 1]} {month_iso[:4]}"


def _jse_month(code: str) -> str:
    """JSE 'MAR27' -> '2027-03'. Anything else is ambiguous: hard-fail."""
    m = code.strip().upper()
    if len(m) != 5 or m[:3].title() not in MON or not m[3:].isdigit():
        raise SystemExit(f"SAFEX contract code {code!r} is not MMMYY")
    return f"20{m[3:]}-{MON.index(m[:3].title()) + 1:02d}"


def leg_contract(c: sqlite3.Connection, table: str, key: str, day: str, close: float) -> dict:
    """Which listed contract the continuous leg printed on `day`. CBOT and Dalian: the one named
    contract whose own close equals the continuous close (zero or several matches is reported,
    never guessed). SAFEX (Grain SA or the JSE MTM headline): the contract code stored on the same row."""
    if table in _ROW_CONTRACT_TABLES:
        r = c.execute(f"SELECT contract, Close FROM {table} WHERE commodity=? AND Date=?", (key, day)).fetchone()
        if r is None or not r[0]:
            return {"ticker": None, "month": None, "contract": None,
                    "reason": "contract not identified (no contract code stored), so a roll cannot be ruled out"}
        if r[1] is None or abs(r[1] - close) > 1e-6:
            raise SystemExit(f"{table} {key} {day}: stored close {r[1]} != continuous close {close}")
        month = _jse_month(r[0])
        return {"ticker": r[0].upper(), "month": month, "contract": contract_label(month)}
    if table == "prices":
        rows = c.execute("SELECT ticker, contract_month, Close FROM contract_bars "
                         "WHERE commodity=? AND Date=? ORDER BY contract_month", (key, day)).fetchall()
    elif table == "dce_futures":
        rows = c.execute("SELECT contract, delivery_month, Close FROM dce_contract_bars "
                         "WHERE commodity=? AND Date=? ORDER BY delivery_month", (key, day)).fetchall()
    else:
        raise SystemExit(f"leg_contract: no named-contract record for table {table!r}")
    hits = [r for r in rows if abs(r[2] - close) < 1e-6]
    if len(hits) == 1:
        return {"ticker": hits[0][0], "month": hits[0][1][:7], "contract": contract_label(hits[0][1])}
    why = ("no named-contract bar stored" if not rows else
           "no listed contract closed at the same price" if not hits else
           f"{len(hits)} contracts closed at the same price")
    return {"ticker": None, "month": None, "contract": None,
            "reason": f"contract not identified ({why}), so a roll cannot be ruled out"}


def own_close(c: sqlite3.Connection, table: str, ticker: str, day: str, key: str) -> float | None:
    """The named contract's own close on `day`, or None when it is not stored. `key` is the
    commodity: a JSE code (MAR27) names soybeans and sunflower alike."""
    if table == "jse_mtm_prices":
        r = c.execute("SELECT mtm FROM jse_mtm_curve WHERE commodity=? AND contract=? AND Date=?",
                      (key, ticker, day)).fetchone()
    elif table == "prices":
        r = c.execute("SELECT Close FROM contract_bars WHERE ticker=? AND Date=?", (ticker, day)).fetchone()
    elif table == "dce_futures":
        r = c.execute("SELECT Close FROM dce_contract_bars WHERE contract=? AND Date=?", (ticker, day)).fetchone()
    else:  # safex_prices keeps one contract per commodity per day: another contract is never stored.
        r = None
    return r[0] if r else None


def same_contract(c, m, ctx, row: dict) -> None:
    """A continuous front leg rolls between listed contracts, so its two prints can be two
    different contracts. Name the contract on each date; when they differ, measure the latest
    contract against its OWN prior close (converted by the same registry call), or withhold
    with the reason."""
    table = m.price.table
    now = leg_contract(c, table, row["key"], row["as_of"], row["home_value"])
    row["contract"] = now["contract"]
    row["contract_code"] = now["ticker"]
    if now["contract"] is None:
        row["contract_reason"] = now["reason"]
    if row["prior_as_of"] is None or row["chg_pct"] is None:
        return
    was = leg_contract(c, table, row["key"], row["prior_as_of"], row["prior_home_value"])
    if now["contract"] is None or was["contract"] is None:
        row.update(chg_pct=None, home_chg_pct=None, usd_chg=None, prior_usd_mt=None,
                   reason=now.get("reason") or was.get("reason"))
        return
    if now["ticker"] == was["ticker"]:
        return
    rolled = f"rolled from {was['contract']} to {now['contract']}"
    prior_close = own_close(c, table, now["ticker"], row["prior_as_of"], row["key"])
    if prior_close is None:
        row.update(chg_pct=None, home_chg_pct=None, usd_chg=None, prior_usd_mt=None,
                   reason=f"no like-for-like session move: {rolled} and no {now['contract']} close "
                          f"is stored for {row['prior_as_of']}")
        return
    prior_usd = m.price.to_usd_mt(prior_close, row["key"],
                                  ctx.fx_on(m.currency_pair, date.fromisoformat(row["prior_as_of"])).rate)
    if prior_usd is None or row["usd_mt"] is None:
        raise SystemExit(f"{row['slug']}/{row['key']}: {now['contract']} prior close has no USD/MT figure")
    row.update(prior_home_value=prior_close, prior_usd_mt=prior_usd, usd_chg=row["usd_mt"] - prior_usd,
               chg_pct=(row["usd_mt"] - prior_usd) / abs(prior_usd) * 100.0,
               home_chg_pct=(row["home_value"] - prior_close) / abs(prior_close) * 100.0,
               move_notes=row["move_notes"] + [f"{rolled}: move measured on {now['contract']} both days"])


# ── price moves ──────────────────────────────────────────────────────────────
def price_moves(markets, ctx) -> tuple[list[dict], list[dict]]:
    moves, venues = [], []
    bars = sqlite3.connect(f"file:{E.DB}?mode=ro", uri=True)
    for slug, m in markets.items():
        wm = WORLD["markets"][slug]
        if m.price is None:
            venues.append({"slug": slug, "state": "absent", "reason": "no price source"})
            continue
        state, reason, data = price_block(m, ctx)
        pb = wm["blocks"]["price"]
        venues.append({"slug": slug, "state": state, "reason": reason})
        if state != "ok":
            continue
        series = ctx.series(m.price)
        for leg in data["legs"]:
            rows = series.get(leg["key"]) or []
            if not rows or iso_d(rows[-1][0]) != leg["as_of"]:
                raise SystemExit(f"{slug}/{leg['key']}: series and price block disagree on the latest print")
            prior = rows[-2] if len(rows) > 1 else None
            row = {
                "slug": slug, "iso": wm["iso"], "market": wm["name"], "venue": wm["venue"],
                "key": leg["key"], "label": leg["label"],
                "kind": pb["kind"], "kind_label": pb["kind_label"],
                "usd_mt": leg["usd_mt"], "as_of": leg["as_of"], "age_days": leg["age_days"],
                "home_value": leg["home_value"], "home_unit": leg["home_unit"],
                "has_home_quote": leg["has_home_quote"],
                "chg_pct": leg["chg_1_pct"], "home_chg_pct": leg["home_chg_1_pct"],
                "fx_label": leg.get("fx_label"), "fx_reason": leg.get("fx_reason"),
                "move_notes": [n for n in leg["move_notes"] if n.startswith("session move")],
                "withheld_note": leg.get("withheld_note"),
                "prior_as_of": None, "prior_home_value": None, "prior_usd_mt": None, "usd_chg": None,
                "reason": None,
            }
            if prior is None:
                row["reason"] = "only one print stored: no prior session to compare"
            elif leg["chg_1_pct"] is None:
                row["reason"] = row["move_notes"][0] if row["move_notes"] else (
                    "no USD move: one of the two prints has no FX rate inside the cap")
                row["prior_as_of"] = iso_d(prior[0])
            else:
                pdate, pval = prior[0], prior[1]
                # The same two inputs `_usd_move` converts, by the same registry call.
                was = m.price.to_usd_mt(pval, leg["key"], ctx.fx_on(m.currency_pair, pdate).rate)
                if was is None or leg["usd_mt"] is None:
                    raise SystemExit(f"{slug}/{leg['key']}: chg_1_pct present but a USD figure is missing")
                check = (leg["usd_mt"] - was) / abs(was) * 100.0
                if not math.isclose(check, leg["chg_1_pct"], rel_tol=1e-9, abs_tol=1e-9):
                    raise SystemExit(f"{slug}/{leg['key']}: prior print does not reproduce chg_1_pct "
                                     f"({check} vs {leg['chg_1_pct']})")
                row.update(prior_as_of=iso_d(pdate), prior_home_value=pval, prior_usd_mt=was,
                           usd_chg=leg["usd_mt"] - was)
            row["contract"] = None
            # Continuous futures legs (the provider's front, contract not published) name their
            # contract and are re-measured on one contract across a roll.
            if m.price.table in FUTURES_TABLES:
                same_contract(bars, m, ctx, row)
            # export_world's stale-close guard is the one judge: a leg it withheld is withheld here too.
            wleg = next((x for x in (pb.get("data") or {}).get("legs") or [] if x.get("key") == leg["key"]), None)
            if wleg and wleg.get("usd_mt") is None and "stale close" in (wleg.get("withheld_note") or ""):
                row.update(usd_mt=None, home_value=None, chg_pct=None, home_chg_pct=None, usd_chg=None,
                           prior_usd_mt=None, prior_home_value=None, reason=wleg["withheld_note"])
            moves.append(row)
    bars.close()
    moves.sort(key=lambda r: (r["chg_pct"] is None, -abs(r["chg_pct"] or 0)))
    return moves, venues


# ── crush moves (each side one session; no cross-day arithmetic inside a crush) ──
def crush_moves(moves: list[dict]) -> list[dict]:
    from analysis.futures.crush import CrushWithheld, MonthTable, month_board_crush, named_board_crush
    from analysis.futures.providers import open_provider
    from analysis.spreads import CRUSH_MEAL_YIELD_MT, CRUSH_OIL_YIELD_MT
    from pipeline.connection import managed_connection
    from pipeline.query import get_connection

    board = {r["market_slug"]: r for r in WORLD["crush_board"]["data"]["rows"]}
    out = []

    def prior_session(slug: str, key: str) -> date | None:
        r = next((x for x in moves if x["slug"] == slug and x["key"] == key), None)
        return date.fromisoformat(r["prior_as_of"]) if r and r["prior_as_of"] else None

    # CBOT: named-contract board crush, USD/MT.
    b = board.get("cbot")
    if b and b["state"] == "ok":
        with managed_connection(get_connection()) as conn:
            prov = open_provider(conn)
            now = named_board_crush(prov, as_of=TODAY)
            ps = prior_session("cbot", "Soybeans")
            # The settlement guard keeps a session's bar out until the day after it
            # (as_of=D strikes D-1), so the prior session is asked for one day later.
            was = named_board_crush(prov, as_of=date.fromordinal(ps.toordinal() + 1)) if ps else None
        row = {"slug": "cbot", "iso": "US", "market": "CBOT", "kind_label": b["kind_label"],
               "unit": "USD/MT", "as_of": b["as_of"], "value": b["margin_usd_mt"],
               "prior_as_of": None, "prior_value": None, "chg": None, "contracts": None, "reason": None}
        if isinstance(now, CrushWithheld):
            raise SystemExit(f"CBOT crush withheld now but the crush board shows it: {now.reason}")
        if not math.isclose(now.margin_usd_mt, b["margin_usd_mt"], rel_tol=1e-6):
            raise SystemExit(f"CBOT crush {now.margin_usd_mt} != crush board {b['margin_usd_mt']}")
        row["contracts"] = [leg.symbol for leg in now.legs]
        if was is None:
            row["reason"] = "no prior session stored"
        elif isinstance(was, CrushWithheld):
            row["reason"] = f"prior session withheld: {was.reason}"
        elif [leg.symbol for leg in was.legs] != row["contracts"]:
            row["reason"] = "the crush months changed between the two sessions: no like-for-like move"
        elif was.observation_date >= now.observation_date:
            row["reason"] = "no earlier session than the latest one"
        else:
            row.update(prior_as_of=was.observation_date.isoformat(), prior_value=was.margin_usd_mt,
                       chg=now.margin_usd_mt - was.margin_usd_mt)
        out.append(row)

    # Dalian: one named delivery month, in the venue's own unit (CNY/MT). No FX conversion here.
    b = board.get("dalian")
    if b and b["state"] == "ok":
        spec = MonthTable.from_descriptor(config.MARKETS["dalian"]["crush"])
        yields = {"oil": CRUSH_OIL_YIELD_MT, "meal": CRUSH_MEAL_YIELD_MT}
        with managed_connection(get_connection()) as conn:
            now = month_board_crush(conn, spec, today=TODAY)
            if isinstance(now, CrushWithheld):
                raise SystemExit(f"Dalian crush withheld now but the crush board shows it: {now.reason}")
            was = month_board_crush(conn, spec, today=date.fromordinal(now.session.toordinal() - 1))
        v_now = now.margin(yields)
        if b.get("margin_home") is None or not math.isclose(v_now, b["margin_home"], rel_tol=1e-6):
            raise SystemExit(f"Dalian crush {v_now} != crush board margin_home {b.get('margin_home')}")
        contracts = [now.legs[r].contract for r in ("bean", "oil", "meal")]
        row = {"slug": "dalian", "iso": "CN", "market": "Dalian", "kind_label": b["kind_label"],
               "unit": "CNY/MT", "as_of": now.session.isoformat(), "value": v_now,
               "usd_value": b["margin_usd_mt"], "prior_as_of": None, "prior_value": None, "chg": None,
               "contracts": contracts, "label": now.label, "reason": None}
        if isinstance(was, CrushWithheld):
            row["reason"] = f"prior session withheld: {was.reason}"
        elif [was.legs[r].contract for r in ("bean", "oil", "meal")] != contracts:
            row["reason"] = "the crush month changed between the two sessions: no like-for-like move"
        else:
            row.update(prior_as_of=was.session.isoformat(), prior_value=was.margin(yields),
                       chg=v_now - was.margin(yields))
        out.append(row)
    return out


# ── signals ──────────────────────────────────────────────────────────────────
def signals(briefing, prior: dict) -> dict:
    from analysis.briefing.sections import prices as prices_section

    def ident(s):
        return (s.get("commodity"), s.get("signal_type"), iso_d(s.get("date")))

    before = {ident(s) for s in prior["signals"]}
    # Raw (pre-suppression) technical list, only to state HOW MANY were suppressed near a roll.
    _, raw, _ = prices_section.format(briefing.price_data)
    kept = briefing.signals
    rows = []
    for s in kept:
        c = s.get("commodity")
        rows.append({
            "commodity": c, "signal_type": s.get("signal_type"), "severity": s.get("severity"),
            "description": s.get("description"), "date": iso_d(s.get("date")),
            "scope": "soy" if c in SOY else "competing" if c in COMPETING else "other",
            "standing": ident(s) in before,
        })
    order = {"alert": 0, "warning": 1, "info": 2}
    rows.sort(key=lambda r: ({"soy": 0, "competing": 1, "other": 2}[r["scope"]], order.get(r["severity"], 3)))
    raw_tech = [s for s in raw if s.get("signal_type")]
    kept_ids = {ident(s) for s in kept}
    suppressed = [s for s in raw_tech if ident(s) not in kept_ids]
    return {"rows": rows, "suppressed_near_roll": len(suppressed),
            "suppressed_commodities": sorted({s["commodity"] for s in suppressed})}


# ── flows news: a new USDA week since the prior edition? ─────────────────────
def flows_news(snap_now: dict, prior: dict) -> list[dict]:
    snap_was = prior["snapshot"]
    out = []
    ins_now = (snap_now.get("inspections") or {}).get("Soybeans")
    ins_was = (snap_was.get("inspections") or {}).get("Soybeans")
    if ins_now:
        out.append({"id": "inspections", "label": "US soybean export inspections (USDA)",
                    "week_ending": ins_now["week_ending"], "mt": ins_now["inspections_mt"],
                    "prior_week_ending": ins_was["week_ending"] if ins_was else None,
                    "new": bool(ins_was is None or ins_now["week_ending"] > ins_was["week_ending"])})
    es_now = (snap_now.get("export_sales") or {}).get("Soybeans")
    es_was = (snap_was.get("export_sales") or {}).get("Soybeans")
    if es_now:
        out.append({"id": "export_sales", "label": "US soybean export sales (USDA)",
                    "week_ending": es_now["week_ending"], "mt": es_now["total_net_sales_mt"],
                    "china_mt": es_now.get("china_net_sales_mt"),
                    "outstanding_mt": es_now.get("outstanding_sales_mt"),
                    "marketing_year": es_now.get("marketing_year"),
                    "prior_week_ending": es_was["week_ending"] if es_was else None,
                    "new": bool(es_was is None or es_now["week_ending"] > es_was["week_ending"])})
    return out


def board_session(snap_now: dict, prior: dict) -> dict:
    """Did the prior edition already carry this board session? From the two archived snapshots."""
    now = (snap_now.get("prices") or {}).get("Soybeans") or {}
    was = (prior["snapshot"].get("prices") or {}).get("Soybeans") or {}
    if now.get("close") is None or was.get("close") is None:
        return {"same_as_prior": None, "reason": "a snapshot has no CBOT soybean close"}
    same = now.get("close") == was.get("close") and now.get("daily_pct_change") == was.get("daily_pct_change")
    return {"same_as_prior": same}


# ── data health ──────────────────────────────────────────────────────────────
def health() -> list[dict]:
    from pipeline.public_view import public_freshness

    now = EDITION.replace(tzinfo=None)
    with open(E.REPO / "data" / "history" / "data_freshness.csv", newline="") as fh:
        rows = sorted(csv.DictReader(fh), key=lambda r: r["layer_name"])
    out = []
    for r in rows:
        r = {k: (v if v != "" else None) for k, v in r.items()}
        if r["layer_name"] in getattr(config, "PRIVATE_LAYERS", ()):
            continue
        pub = public_freshness(r["layer_name"], r)
        if pub is None:
            continue
        pub = E.plain(pub)
        status = pub.get("status") or "success"
        last = pub.get("last_success")
        age = (now - datetime.fromisoformat(last)).days if last else None
        limit = config.freshness_limit_days(pub["layer_name"])
        # The briefing freshness rule (analysis/briefing/sections/freshness.py), verbatim in effect.
        if status == "disabled":
            continue
        if status in {"failed", "stale", "incomplete"}:
            verdict = status
        elif status == "no_publication":
            verdict = "no_publication"
        elif last is None:
            verdict = "never"
        elif age is not None and age > limit:
            verdict = "past_budget"
        else:
            continue
        out.append({"layer": pub["layer_name"], "verdict": verdict, "status": status,
                    "last_success": last, "last_attempt": pub.get("last_attempt"),
                    "observed_at": pub.get("observed_at"), "fetch_age_days": age, "budget_days": limit})
    rank = {"failed": 0, "stale": 1, "incomplete": 2, "never": 3, "past_budget": 4, "no_publication": 5}
    out.sort(key=lambda x: rank[x["verdict"]])
    return out


# ── MATIF rapeseed (Layer 37) ──
def refresh_matif() -> bool:
    """Run the pipeline's own Layer 37 call into this copy's DB, through E.refresh (one call site)."""
    return bool(E.refresh("matif")["matif"])


def matif_move() -> dict:
    """Front ECO month: latest session against the prior stored session of the SAME contract month."""
    from analysis.matif_curve import latest_curve

    conn = sqlite3.connect(f"file:{E.DB}?mode=ro", uri=True)
    env = latest_curve(conn, today=TODAY)
    if env["state"] != "ok":
        conn.close()
        return {"state": env["state"], "reason": env["reason"]}
    d = env["data"]
    live = [m for m in d["months"] if not m["stale"] and m["last"] is not None and (m["lots"] or 0) > 0]
    if not live:
        conn.close()
        return {"state": "empty", "reason": "no ECO month traded on the newest session"}
    front = live[0]
    prev = conn.execute(
        "SELECT Date, last FROM matif_futures WHERE contract_month = ? AND Date < ? AND last IS NOT NULL "
        "ORDER BY Date DESC LIMIT 1", (front["contract_month"], front["session"])).fetchone()
    conn.close()
    out = {"state": "ok", "contract": d["contract"], "contract_month": front["contract_month"],
           "firds_name": front["firds_name"], "as_of": front["session"], "age_days": d["age_days"],
           "value": front["last"], "unit": d["unit"], "lots": front["lots"], "vwap": front["vwap"],
           "quote_kind": d["quote_kind"], "unit_note": d["unit_note"],
           # USD/MT at the ECB EUR/USD of the same session only (analysis.matif_curve; QA M10).
           "usd_mt": front["usd_mt"], "eur_usd": front["eur_usd"], "usd_reason": front["usd_reason"],
           "prior_as_of": None, "prior_value": None, "chg": None, "chg_pct": None, "reason": None}
    if prev is None:
        out["reason"] = ("only one ECO session stored in this copy: Euronext keeps its delayed trades "
                         "file about 24 hours, so the prior session was never captured")
    else:
        out.update(prior_as_of=prev[0], prior_value=prev[1], chg=front["last"] - prev[1],
                   chg_pct=(front["last"] - prev[1]) / abs(prev[1]) * 100.0)
    return out


def main() -> None:
    from analysis.briefing.orchestrator import generate_briefing_data
    from analysis.briefing.snapshot import build_snapshot

    if "--matif" in sys.argv:
        if E.NO_REFRESH:
            raise SystemExit("--matif re-fetches Layer 37 and --no-refresh forbids it: say which")
        print(f"refresh matif: {'ok' if refresh_matif() else 'NOT ok (see log)'}", file=sys.stderr)
    markets = load_markets(today=TODAY)
    ctx = SiteContext.open(today=TODAY, now=EDITION)
    moves, venues = price_moves(markets, ctx)
    crush = crush_moves(moves)

    conn = sqlite3.connect(f"file:{E.DB}?mode=ro", uri=True)
    this_ed, prior = editions(conn)
    conn.close()

    briefing = generate_briefing_data(archive=False)
    snap = build_snapshot(briefing)
    payload = {
        "edition": {"date": TODAY.isoformat(), "generated_at": WORLD["generated_at"],
                    "prior_date": prior["date"], "prior_generated_at": prior["generated_at"]},
        "board_session": board_session(snap, prior),
        "prices": moves,
        "venues": venues,
        "matif": matif_move(),
        "crush": crush,
        "signals": signals(briefing, prior),
        "flows": flows_news(snap, prior),
        "health": health(),
        "failed_snapshot_blocks": snap.get("failed_blocks") or {},
        # Layer 7: most pairs are a Yahoo daily snapshot (not an official fix); these are an official
        # fix, each with whose (config.FX_REFERENCE_PAIRS: the ECB, the BCB PTAX).
        "fx_sources": {"reference_pairs": dict(sorted(config.FX_REFERENCE_PAIRS.items()))},
        "notes": {
            "keyless": "Built locally without the repo .env: layers that need an API key run in their "
                       "degraded mode. Nothing here was fetched with a key.",
            "prices": "Each venue's latest print against its own prior print (the repo's session move). "
                      "Ranked by the size of the USD/MT move.",
        },
    }
    E.write("overnight", payload)


if __name__ == "__main__":
    main()
