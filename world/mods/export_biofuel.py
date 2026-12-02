"""Mirror World mod exporter: biofuel (US soybean oil demand from biofuels).

Run from the Mirror-Market repo root with its venv:
    cd ~/Documents/Coding_Projects/Mirror-Market && .venv/bin/python <worktree>/mods/export_biofuel.py [--refresh]

`--refresh` first re-runs Layer 29 (epa_rfs) into this worktree's edition DB copy (never the repo DB),
so the D4 price and generation are the newest EPA has posted.

Writes data/biofuel.json:

  feedstock  EIA Monthly Biofuels Capacity and Feedstocks Update, via EIA API v2 route
             petroleum/pnp/feedbiofuel with the repo's EIA_API_KEY (Layer 13's key; Layer 13 does
             not store this route). Soybean oil inputs to biofuels, total and split by biodiesel vs
             renewable diesel plants, million lb; latest month vs the same month a year earlier.
  rin        Layer 29's D4 (and D6) weekly RIN price and D4 generation pace, through the repo's own
             analysis.rfs.rfs_policy_analysis. USD per RIN, never converted.
  rvo        The final 2026/2027 biomass-based diesel obligation (Layer 29's rfs_rvo, from
             config.EPA_RFS_RVO_REFERENCE) plus the newest EPA RFS action on the Federal Register
             API, so a pending proposal is shown as pending and a newer final rule withholds the
             stored obligation instead of letting it stand.
"""
from __future__ import annotations

import re
import sys
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent))
import json  # noqa: E402

import _edition as E  # noqa: E402
import requests  # noqa: E402

import config  # noqa: E402
from pipeline.units import POUNDS_PER_MT  # noqa: E402

TODAY = datetime.now(timezone.utc).date()
NOW = datetime.now(timezone.utc).isoformat(timespec="seconds")
EDITION = date.fromisoformat(json.loads((E.DATA / "world.json").read_text())["generated_at"][:10])

# Age budgets (days).
FEED_BUDGET_DAYS = 100   # EIA posts month M near the end of M+2: ~60 days on arrival, ~90 before the next
RIN_PRICE_BUDGET_DAYS = config.EPA_RFS_KEY_MAX_AGE_DAYS["rin_prices"]       # 75, the repo's own
RIN_GEN_BUDGET_DAYS = config.EPA_RFS_KEY_MAX_AGE_DAYS["rin_generation"]     # 100, the repo's own
FR_BUDGET_DAYS = 3       # the Federal Register check must be this run's

EIA_ROUTE = "petroleum/pnp/feedbiofuel"
EIA_SERIES = {
    "total": "M_EPOOBDSO_YIFBP_NUS_MMLB",
    "renewable_diesel": "M_EPOOBDSOR_YIFBP_NUS_MMLB",
    "biodiesel": "M_EPOOBDSOD_YIFBP_NUS_MMLB",
}
EIA_PAGE = "https://www.eia.gov/biofuels/update/"
FR_API = "https://www.federalregister.gov/api/v1/documents.json"


def na(reason: str, **extra) -> dict:
    return {"state": "withheld", "reason": reason, **extra}


def month_end(ym: str) -> date:
    y, m = map(int, ym.split("-"))
    return date(y + (m == 12), m % 12 + 1, 1) - timedelta(days=1)


def ym_shift(ym: str, months: int) -> str:
    y, m = map(int, ym.split("-"))
    k = y * 12 + (m - 1) + months
    return f"{k // 12}-{k % 12 + 1:02d}"


def pct(a, b):
    return None if a is None or b in (None, 0) else (a / b - 1) * 100


# ── 1. EIA feedstock ─────────────────────────────────────────────────────────
def feedstock() -> dict:
    key = config.EIA_API_KEY
    if not key:
        return na("EIA_API_KEY is not set in the repo config")
    r = requests.get(f"{config.EIA_BASE_URL}{EIA_ROUTE}/data/", params={
        "api_key": key, "frequency": "monthly", "data[0]": "value",
        "facets[series][]": list(EIA_SERIES.values()), "start": f"{TODAY.year - 2}-01",
        "sort[0][column]": "period", "sort[0][direction]": "desc", "length": 500}, timeout=60)
    if r.status_code != 200:
        return na(f"EIA API answered HTTP {r.status_code}")
    rows = r.json().get("response", {}).get("data", [])
    by = {k: {} for k in EIA_SERIES}
    desc = {}
    for x in rows:
        k = next((k for k, s in EIA_SERIES.items() if s == x["series"]), None)
        if k is None or x.get("value") in (None, ""):
            continue
        if x.get("units") != "MMLB":
            raise SystemExit(f"EIA {x['series']}: unit {x.get('units')!r}, expected MMLB")
        by[k][x["period"]] = float(x["value"])
        desc[k] = x.get("series-description")
    if not by["total"]:
        return na("EIA returned no soybean oil feedstock rows")
    latest = max(by["total"])
    age = (TODAY - month_end(latest)).days
    if age > FEED_BUDGET_DAYS:
        return na(f"newest EIA month is {latest}, {age} days past its month end; budget {FEED_BUDGET_DAYS} days")
    ya = ym_shift(latest, -12)
    out = {}
    for k in EIA_SERIES:
        now, then = by[k].get(latest), by[k].get(ya)
        out[k] = {"mmlb": now, "year_ago_mmlb": then, "yoy_pct": pct(now, then),
                  "t": None if now is None else now * 1e6 / POUNDS_PER_MT,
                  "year_ago_t": None if then is None else then * 1e6 / POUNDS_PER_MT}
    return {
        "state": "ok", "kind": "official statistic", "month": latest, "year_ago_month": ya,
        "age_days": (EDITION - month_end(latest)).days, "budget_days": FEED_BUDGET_DAYS,
        "series": out,
        "history": [[m, by["total"][m], by["total"][m] * 1e6 / POUNDS_PER_MT] for m in sorted(by["total"])
                    if m >= ym_shift(latest, -12)],
        "source": {"name": "EIA, Monthly Biofuels Capacity and Feedstocks Update (API v2, petroleum/pnp/feedbiofuel)",
                   "url": EIA_PAGE, "api_route": EIA_ROUTE, "retrieved_at": NOW,
                   "snippet": f"{EIA_SERIES['total']} | {desc.get('total')} | {latest} | {by['total'][latest]:g}"},
    }


# ── 2. RINs and pace (repo analysis) ─────────────────────────────────────────
def rin_and_pace() -> tuple[dict, dict]:
    from analysis.rfs import rfs_policy_analysis

    a = rfs_policy_analysis()
    if a is None:
        return na("Layer 29 (EPA RFS) has never landed in this edition DB"), na("Layer 29 has never landed")
    p, g = a.get("prices"), a.get("generation")
    if p is None:
        price = na("no week where both D4 and D6 RIN prices printed")
    else:
        week = date.fromisoformat(p["week"])
        age = (TODAY - week).days
        if age > RIN_PRICE_BUDGET_DAYS:
            price = na(f"newest D4 RIN week is {p['week']}, {age} days old; budget {RIN_PRICE_BUDGET_DAYS} days")
        else:
            price = {
                "state": "ok", "kind": "official statistic", "week": p["week"], "age_days": (EDITION - week).days,
                "budget_days": RIN_PRICE_BUDGET_DAYS, "d4": p["d4"], "d6": p["d6"], "spread": p["spread"],
                "d4_chg": p["d4_chg"], "lookback_weeks": p["lookback_weeks"], "unit": "USD per RIN",
                "series": [[d.strftime("%Y-%m-%d"), round(float(v), 4)] for d, v in p["series"]["D4"].tail(52).items()],
                "note": "Weekly volume-weighted average price of separated RINs (EPA's own chart measure), "
                        "Monday-dated transfer weeks. EPA reloads the app about monthly, so the newest week is "
                        "weeks old on arrival.",
                "source": {"name": "US EPA, RFS public data, RIN prices (EMTS, Qlik app)",
                           "url": f"{config.EPA_RFS_QLIK_BASE}/",
                           "via": "Layer 29 rin_prices, analysis.rfs.rfs_policy_analysis"},
            }
    if g is None:
        pace = na("no D4 generation stored")
    else:
        through = datetime.strptime(g["through"], "%b %Y").date()
        age = (TODAY - through).days
        if age > RIN_GEN_BUDGET_DAYS:
            pace = na(f"newest D4 generation month starts {through}, {age} days old; budget {RIN_GEN_BUDGET_DAYS} days")
        else:
            pace = {"state": "ok" if g["pace_pct"] is not None else "withheld", "reason": g["pace_reason"],
                    "kind": "official statistic", **{k: g[k] for k in ("year", "through", "months", "latest_month_rins",
                    "latest_month_yoy_pct", "latest_preliminary", "ytd_rins", "obligation_rins", "pace_rins",
                    "pace_pct", "citation")},
                    "rule": ("our straight-line yardstick (obligation x months / 12), not EPA's; "
                             "RINs are not generated evenly")}
    return price, {"pace": pace, "rows": a.get("rvo", [])}


# ── 3. RVO status ────────────────────────────────────────────────────────────
VOLUME_RULE = re.compile(r"standards for 20\d\d|reallocation|volume|set 2|renewable fuel standard \(rfs\) program",
                         re.I)


def rvo(rows: list[dict], pace: dict) -> dict:
    rule = config.EPA_RFS_RVO_RULE
    r = requests.get(FR_API, params={
        "conditions[agencies][]": "environmental-protection-agency", "conditions[term]": '"renewable fuel standard"',
        "order": "newest", "per_page": 20,
        "fields[]": ["title", "type", "publication_date", "citation", "comments_close_on", "html_url",
                     "effective_on"]}, timeout=40)
    if r.status_code != 200:
        return na(f"Federal Register API answered HTTP {r.status_code}, so the RVO status cannot be confirmed",
                  rows=rows, pace=pace)
    docs = r.json().get("results", [])
    after = [d for d in docs if d["publication_date"] > rule["published"]]
    newer_final = [d for d in after if d["type"] == "Rule" and VOLUME_RULE.search(d["title"])
                   and not re.search(r"deadline|extension", d["title"], re.I)]
    pending = [d for d in after if d["type"] == "Proposed Rule"]
    bbd = {x["year"]: x for x in rows if x["category"] == "Biomass-based diesel"}
    pick = lambda d: {k: d.get(k) for k in ("title", "type", "publication_date", "citation",  # noqa: E731
                                            "comments_close_on", "html_url")}
    if newer_final:
        return na(f"a newer final EPA RFS rule ({newer_final[0]['citation']}, "
                  f"{newer_final[0]['publication_date']}) postdates "
                  f"the stored {rule['citation']}; the obligation is withheld until the repo enters it",
                  newer=[pick(d) for d in newer_final], rows=rows, pace=pace)
    return {
        "state": "ok", "kind": "official text",
        "rule": {**rule, "url": "https://www.federalregister.gov/citation/91-FR-16388"},
        "bbd": {y: {"total_bn": v["total_bn"], "base_bn": v["base_bn"], "realloc_bn": v["realloc_bn"]}
                for y, v in sorted(bbd.items())},
        "pending": [pick(d) for d in pending],
        "checked_at": NOW,
        "budget_days": FR_BUDGET_DAYS,
        "source": {"name": "Federal Register API, EPA documents with the term \"renewable fuel standard\"",
                   "url": FR_API,
                   "retrieved_at": NOW,
                   "snippet": " | ".join(f"{d['type']} {d['citation']} {d['publication_date']}: {d['title']}"
                                          for d in docs[:3])},
        "rows": rows, "pace": pace,
    }


def main() -> None:
    refreshed = None
    if "--refresh" in sys.argv:
        if E.NO_REFRESH:
            raise SystemExit("--refresh and --no-refresh together: say which")
        refreshed = E.refresh("epa_rfs")
    price, rv = rin_and_pace()
    payload = {
        "edition": EDITION.isoformat(),
        "retrieved": TODAY.isoformat(),
        "refreshed": refreshed,
        "feedstock": feedstock(),
        "rin": price,
        "rvo": rvo(rv["rows"], rv["pace"]),
    }
    E.write("biofuel", payload)


if __name__ == "__main__":
    main()
