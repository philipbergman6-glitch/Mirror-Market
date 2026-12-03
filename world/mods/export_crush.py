"""Mirror World mod exporter: crush (US crush volumes and the oil share of crush value).

Run from the Mirror-Market repo root with its venv:
    cd ~/Documents/Coding_Projects/Mirror-Market && .venv/bin/python <worktree>/mods/export_crush.py

Writes data/crush.json with three blocks, each ok or withheld with its reason:

  nass       USDA NASS Fats & Oils (Layer 14's source), via the QuickStats API with the repo's
             USDA_API_KEY (soybeans crushed, crude soybean oil produced, soybean cake and meal
             produced), latest month vs prior month and the same month a year earlier. Fetched
             live (Layer 14 stores only the crushed tonnage, and one row per year).
  nopa       NOPA members' monthly crush. NOPA posts no public release (nopa.org/news carries
             none); the figure reaches the public through press reprints, two of which are read
             and must agree. Each new month needs its reprint URLs added to NOPA_REPRINTS.
  oil_share  Oil value / (oil + meal value) on one session's legs. CBOT: the repo's
             analysis.futures.crush.NamedCrush.oil_value_share on the named crush set, with the
             same three contracts' 1-year range (every session all three traded). Dalian: the same
             definition on analysis.futures.crush.month_board_crush's one-month legs, with that
             month's own history (month_crush_history). Native units: the ratio needs no FX.

Units: quantities go to metric tonnes only through pipeline/units.py (MT_PER_SHORT_TON,
POUNDS_PER_MT, million_bushels_60lb_to_metric_tons). Every value keeps its native figure too.
"""
from __future__ import annotations

import html
import re
import sys
from dataclasses import replace
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent))
import json  # noqa: E402

import _edition as E  # noqa: E402
import requests  # noqa: E402

import config  # noqa: E402
from analysis.futures.crush import (  # noqa: E402
    CrushWithheld,
    MonthTable,
    NamedCrushLeg,
    month_board_crush,
    month_crush_history,
    named_board_crush,
)
from analysis.futures.providers import open_provider  # noqa: E402
from analysis.origins.crush import YIELD_SETS  # noqa: E402
from pipeline.connection import managed_connection  # noqa: E402
from pipeline.query import get_connection  # noqa: E402
from pipeline.units import MT_PER_SHORT_TON, POUNDS_PER_MT, million_bushels_60lb_to_metric_tons  # noqa: E402
from pricing.semantics import quote_kind_label  # noqa: E402

UA = {"User-Agent": "Mozilla/5.0 (Macintosh) mirror-world-export/1.0"}
TODAY = datetime.now(timezone.utc).date()
NOW = datetime.now(timezone.utc).isoformat(timespec="seconds")


def _edition() -> date:
    """The page's edition date: world.json generated_at (the masthead's MW.edition.date)."""
    w = json.loads((E.DATA / "world.json").read_text())
    return date.fromisoformat(w["generated_at"][:10])


EDITION = _edition()
BOARD_KIND = quote_kind_label("board")  # "board · delayed close"

# Age budgets (days). A monthly figure is aged from its month's last day.
NASS_BUDGET_DAYS = 70    # NASS prints month M around the 1st business day of M+2
NOPA_BUDGET_DAYS = 50    # NOPA prints month M around the 15th of M+1
BOARD_BUDGET_DAYS = 4    # a board session older than this is withheld (weekend + holiday)
RANGE_DAYS = 365

MONTHS = ["JAN", "FEB", "MAR", "APR", "MAY", "JUN", "JUL", "AUG", "SEP", "OCT", "NOV", "DEC"]


def na(reason: str, **extra) -> dict:
    return {"state": "withheld", "reason": reason, **extra}


def month_end(ym: str) -> date:
    y, m = map(int, ym.split("-"))
    return (date(y + (m == 12), m % 12 + 1, 1) - timedelta(days=1))


def ym_shift(ym: str, months: int) -> str:
    y, m = map(int, ym.split("-"))
    k = y * 12 + (m - 1) + months
    return f"{k // 12}-{k % 12 + 1:02d}"


def pct(a, b):
    return None if a is None or b in (None, 0) else (a / b - 1) * 100


# ── 1. NASS Fats & Oils, monthly ──────────────────────────────────────────────
NASS_SERIES = {
    # key: (short_desc, native unit label, to metric tonnes via pipeline/units.py)
    "beans_crushed": ("SOYBEANS - CRUSHED, MEASURED IN TONS", "short tons", lambda v: v * MT_PER_SHORT_TON),
    "oil_produced": ("OIL, SOYBEAN, CRUDE - PRODUCTION, MEASURED IN LB", "lb", lambda v: v / POUNDS_PER_MT),
    "meal_produced": ("CAKE & MEAL, SOYBEAN - PRODUCTION, MEASURED IN TONS", "short tons",
                      lambda v: v * MT_PER_SHORT_TON),
}
NASS_PAGE = "https://quickstats.nass.usda.gov/"
NASS_REPORT = "https://usda.library.cornell.edu/concern/publications/zp38wc71k"  # Fats & Oils: Oilseed Crushings


def nass() -> dict:
    if not config.USDA_API_KEY:
        return na("USDA_API_KEY is not set in the repo config, so NASS QuickStats cannot be asked")
    series = {}
    for key, (short_desc, _unit, _) in NASS_SERIES.items():
        r = requests.get(config.USDA_BASE_URL, params={
            "key": config.USDA_API_KEY, "short_desc": short_desc, "agg_level_desc": "NATIONAL",
            "freq_desc": "MONTHLY", "year__GE": str(TODAY.year - 2), "format": "JSON"}, timeout=60)
        if r.status_code != 200:
            return na(f"NASS QuickStats answered HTTP {r.status_code} for {short_desc}")
        rows = r.json().get("data", [])
        out = {}
        for x in rows:
            if x.get("reference_period_desc") not in MONTHS:
                continue
            raw = str(x["Value"]).replace(",", "").strip()
            try:
                v = float(raw)
            except ValueError:
                continue  # (D) withheld, (NA): never a zero
            if x.get("unit_desc") not in ("TONS", "LB"):
                raise SystemExit(f"NASS {short_desc}: unexpected unit {x.get('unit_desc')!r}")
            ym = f"{int(x['year'])}-{MONTHS.index(x['reference_period_desc']) + 1:02d}"
            out[ym] = {"v": v, "raw": x["Value"], "loaded": str(x.get("load_time", ""))[:10]}
        if not out:
            return na(f"NASS QuickStats returned no monthly rows for {short_desc}")
        series[key] = out
    common = sorted(set.intersection(*(set(s) for s in series.values())))
    if not common:
        return na("the three NASS series share no month")
    latest = common[-1]
    age = (TODAY - month_end(latest)).days
    ed_age = (EDITION - month_end(latest)).days
    if age > NASS_BUDGET_DAYS:
        return na(f"newest NASS month is {latest}, {age} days past its month end; budget {NASS_BUDGET_DAYS} days")
    prior, year_ago = ym_shift(latest, -1), ym_shift(latest, -12)
    rows = {}
    for key, (short_desc, unit, to_mt) in NASS_SERIES.items():
        s = series[key]
        get = lambda ym, s=s: s[ym]["v"] if ym in s else None  # noqa: E731
        now, pm, ya = get(latest), get(prior), get(year_ago)
        rows[key] = {
            "native": now, "native_unit": unit, "t": to_mt(now),
            "prior_t": None if pm is None else to_mt(pm), "year_ago_t": None if ya is None else to_mt(ya),
            "mom_pct": pct(now, pm), "yoy_pct": pct(now, ya),
            "snippet": f"{short_desc} | US TOTAL | {latest[:4]} {MONTHS[int(latest[5:]) - 1]} | {s[latest]['raw']}",
        }
    months13 = [ym for ym in common if ym >= ym_shift(latest, -12)]
    history = [{"m": ym, "beans_t": NASS_SERIES["beans_crushed"][2](series["beans_crushed"][ym]["v"])}
               for ym in months13]
    return {
        "state": "ok", "kind": "official statistic", "month": latest, "prior_month": prior, "year_ago_month": year_ago,
        "released": series["beans_crushed"][latest]["loaded"], "age_days": ed_age, "budget_days": NASS_BUDGET_DAYS,
        "rows": rows, "history": history,
        "source": {"name": "USDA NASS, Fats & Oils: Oilseed Crushings, Production, Consumption and Stocks "
                           "(QuickStats API)",
                   "url": NASS_PAGE, "report": NASS_REPORT, "retrieved_at": NOW},
        "note": "NASS counts every US crushing plant; NOPA counts its members only, so the two differ.",
    }


# ── 2. NOPA monthly crush, from press reprints ───────────────────────────────
# NOPA publishes no public release. Each month: the reprint that carries the numbers, and an
# independent one that must agree on the headline figure. Withheld once past NOPA_BUDGET_DAYS.
NOPA_REPRINTS = [
    {
        "month": "2026-10",
        "released": "2026-11-16",
        "main": "https://ukragroconsult.com/en/news/us-soybean-crush-rises-19-month-on-month-to-a-new-record/",
        "main_name": "UkrAgroConsult (citing Reuters), 17 Nov 2026",
        "patterns": {
            "crush_mbu": r"crushed ([\d.]+) mln bushels of soybeans",
            "prior_mbu": r"when US processors crushed ([\d.]+) mln bushels",
            "year_ago_mbu": r"same month of 2025, when soybean processing reached ([\d.]+) mln bushels",
        },
        "check": "https://brownfieldagnews.com/news/nopa-reports-record-october-soybean-crush/",
        "check_name": "Brownfield Ag News, 25 Nov 2026",
        "check_pattern": r"“?(\d+) million bushels processed in the U\.S\. in that month",
    },
]


def _page_text(url: str) -> str:
    r = requests.get(url, headers=UA, timeout=45)
    if r.status_code != 200:
        raise RuntimeError(f"HTTP {r.status_code}")
    t = re.sub(r"<script.*?</script>|<style.*?</style>", " ", r.text, flags=re.S)
    return re.sub(r"\s+", " ", html.unescape(re.sub(r"<[^>]+>", " ", t)))


def _around(text: str, m: re.Match, pad: int = 70) -> str:
    return text[max(0, m.start() - pad): m.end() + 20].strip()


def nopa() -> dict:
    page = "https://www.nopa.org/news"
    if not NOPA_REPRINTS:
        return na("no NOPA reprint is registered")
    e = max(NOPA_REPRINTS, key=lambda r: r["month"])
    age = (TODAY - month_end(e["month"])).days
    if age > NOPA_BUDGET_DAYS:
        return na(f"newest registered NOPA month is {e['month']}, {age} days past its month end; budget "
                  f"{NOPA_BUDGET_DAYS} days. NOPA posts no public release; add the new month's reprints")
    try:
        text = _page_text(e["main"])
    except Exception as exc:  # one source down: withhold, never guess
        return na(f"the NOPA reprint did not load ({exc})")
    vals, snippets = {}, []
    for k, pat in e["patterns"].items():
        m = re.search(pat, text)
        if not m:
            return na(f"the NOPA reprint no longer carries the {k.replace('_', ' ')} figure (pattern changed)")
        vals[k] = float(m.group(1))
        snippets.append(_around(text, m))
    try:
        ctext = _page_text(e["check"])
        cm = re.search(e["check_pattern"], ctext)
    except Exception as exc:
        cm, ctext = None, f"did not load ({exc})"
    if not cm:
        return na("the second reprint could not confirm the NOPA crush figure, so it is withheld")
    if abs(float(cm.group(1)) - vals["crush_mbu"]) > 1.0:
        return na(f"the two reprints disagree on the NOPA crush ({vals['crush_mbu']} vs {cm.group(1)} million bushels)")
    t = {k.replace("_mbu", "_t"): float(million_bushels_60lb_to_metric_tons(v)) for k, v in vals.items()}
    return {
        "state": "ok", "kind": "industry association, via press reprint", "month": e["month"],
        "released": e["released"],
        "prior_month": ym_shift(e["month"], -1), "year_ago_month": ym_shift(e["month"], -12),
        "age_days": (EDITION - month_end(e["month"])).days, "budget_days": NOPA_BUDGET_DAYS,
        "crush_mbu": vals["crush_mbu"], "prior_mbu": vals["prior_mbu"], "year_ago_mbu": vals["year_ago_mbu"],
        "crush_t": t["crush_t"], "prior_t": t["prior_t"], "year_ago_t": t["year_ago_t"],
        "mom_pct": pct(vals["crush_mbu"], vals["prior_mbu"]), "yoy_pct": pct(vals["crush_mbu"], vals["year_ago_mbu"]),
        "sources": [
            {"name": e["main_name"], "url": e["main"], "retrieved_at": NOW, "snippet": " … ".join(snippets)},
            {"name": e["check_name"], "url": e["check"], "retrieved_at": NOW, "snippet": _around(ctext, cm)},
        ],
        "why_reprint": f"NOPA publishes its monthly report to members; {page} carries no crush release "
                       f"(checked {TODAY}).",
        "note": "NOPA members only, in million 60 lb bushels; tonnes via the repo's bushel factor.",
    }


# ── 3. Oil share of crush value ──────────────────────────────────────────────
def cbot_share(provider) -> dict:
    c = named_board_crush(provider, as_of=EDITION)
    if isinstance(c, CrushWithheld):
        return na(c.reason)
    if c.oil_value_share is None:
        return na("crush revenue is zero")
    age = (EDITION - c.observation_date).days
    if age > BOARD_BUDGET_DAYS:
        return na(f"newest common session is {c.observation_date}, {age} days before the edition; "
                  f"budget {BOARD_BUDGET_DAYS} days")
    since = EDITION - timedelta(days=RANGE_DAYS)
    hist = {}
    for leg in c.legs:
        for q in provider.close_history(leg.contract, as_of=EDITION, sessions=400):
            # Trade proof (#157): zero volume proves no trade and the session
            # goes; NULL proves nothing and stays. NULL is how a volume Yahoo
            # has not finished is stored (#681) — on the newest session nearly
            # always — and this share is struck on closes, like the headline.
            if q.observation_date >= since and (q.volume is None or q.volume > 0):
                hist.setdefault(q.observation_date, {})[leg.role] = q
    pts = []
    for d, qs in sorted(hist.items()):
        if len(qs) != 3:
            continue
        legs = {role: NamedCrushLeg(role=role, quote=qs[role], yield_mt=getattr(c, role).yield_mt) for role in qs}
        nc = replace(c, bean=legs["bean"], meal=legs["meal"], oil=legs["oil"], observation_date=d, as_of=d)
        if nc.oil_value_share is not None:
            pts.append((d.isoformat(), nc.oil_value_share))
    rng = None
    if len(pts) >= 20:
        lo, hi = min(pts, key=lambda p: p[1]), max(pts, key=lambda p: p[1])
        last = pts[-1]
        if last[0] == c.observation_date.isoformat() and abs(last[1] - c.oil_value_share) > 1e-6:
            raise SystemExit(f"CBOT oil share: stored-bar share {last[1]} disagrees with the curve's "
                             f"{c.oil_value_share} on {last[0]}")
        rng = {"n": len(pts), "start": pts[0][0], "end": pts[-1][0], "low": lo[1], "low_on": lo[0],
               "high": hi[1], "high_on": hi[0],
               "points": [[d, round(v, 5)] for d, v in pts]}
    return {
        "state": "ok", "kind_label": BOARD_KIND, "share": c.oil_value_share, "session": c.observation_date.isoformat(),
        "age_days": age, "contracts": [leg.symbol for leg in c.legs], "period_label": c.contracts.label,
        "range": rng,
        "range_reason": "" if rng else "fewer than 20 sessions where all three contracts traded in the last year",
        "range_rule": ("the same three contracts, every session none of the three printed zero volume "
                       "(a volume not yet final does not exclude its close), last 365 days"),
        "method": "analysis.futures.crush.NamedCrush.oil_value_share: oil leg's USD/MT x yield over oil plus meal",
        "yields": dict(c.yields),
    }


def dalian_share(conn) -> dict:
    desc = config.MARKETS["dalian"]["crush"]
    spec = MonthTable.from_descriptor(desc)
    if spec is None:
        return na("the Dalian crush descriptor names no delivery month column")
    y = YIELD_SETS[desc.get("yield_set", "soy_board")]
    share = lambda cl: (cl["oil"] * y["oil"]) / (cl["oil"] * y["oil"] + cl["meal"] * y["meal"])  # noqa: E731
    out = month_board_crush(conn, spec, today=EDITION)
    if isinstance(out, CrushWithheld):
        return na(out.reason)
    age = (EDITION - out.session).days
    if age > BOARD_BUDGET_DAYS:
        return na(f"newest common session is {out.session}, {age} days before the edition; "
                  f"budget {BOARD_BUDGET_DAYS} days")
    hist = month_crush_history(conn, spec, out.month, since=EDITION - timedelta(days=RANGE_DAYS), until=EDITION)
    pts = [(h.session.isoformat(), share(h.closes)) for h in hist]
    rng = None
    if len(pts) >= 20:
        lo, hi = min(pts, key=lambda p: p[1]), max(pts, key=lambda p: p[1])
        rng = {"n": len(pts), "start": pts[0][0], "end": pts[-1][0], "low": lo[1], "low_on": lo[0],
               "high": hi[1], "high_on": hi[0],
               "points": [[d, round(v, 5)] for d, v in pts]}
    return {
        "state": "ok", "kind_label": BOARD_KIND, "share": share(out.closes), "session": out.session.isoformat(),
        "age_days": age,
        "contracts": [out.legs[r].contract for r in ("bean", "meal", "oil")], "period_label": out.label,
        "closes_cny_mt": out.closes, "range": rng,
        "range_reason": "" if rng else "fewer than 20 sessions of this month's three contracts in the last year",
        "range_rule": f"{out.month} contracts only, every session all three traded, since the month listed or 365 days",
        "method": "same definition as CBOT (oil close x yield over oil plus meal) on one session's CNY/MT closes; "
                  "no FX needed for a ratio of one session's legs",
        "yields": dict(y),
    }


def main() -> None:
    with managed_connection(get_connection()) as conn:
        provider = open_provider(conn)
        shares = {"cbot": cbot_share(provider), "dalian": dalian_share(conn)}
    # export_world's stale-close guard is the one judge: a Dalian crush it withheld is withheld here too.
    _w = json.loads((E.DATA / "world.json").read_text())
    _cr = _w["markets"]["dalian"]["blocks"]["crush"]
    if _cr["state"] != "ok" and "stale close" in (_cr.get("reason") or ""):
        shares["dalian"] = na(_cr["reason"])
    payload = {
        "edition": EDITION.isoformat(),
        "retrieved": TODAY.isoformat(),
        "nass": nass(),
        "nopa": nopa(),
        "oil_share": shares,
    }
    E.write("crush", payload)


if __name__ == "__main__":
    main()
