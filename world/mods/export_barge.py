"""Mirror World mod: barge. US downbound grain barge freight: the latest week against the 4-week average.

Run from the Mirror-Market repo root:
    .venv/bin/python <worktree>/mods/export_barge.py

Source: USDA AMS Grain Transportation Report (GTR) Table 9, as published on AgTransport (Socrata):
  - deqi-uken  "Downbound Grain Barge Rates"            percent of the 1976 tariff benchmark, weekly
  - 7spn-fbua  "Mississippi River System Downbound Grain Barge Per Ton Rates"  USD per ton, weekly
The logistics mod already shows this week's spot and forwards. This mod adds what it lacks: the latest
week against the average of the four weeks before it, and the per-ton rate in USD/MT.

Rules kept here:
  - The ton: AgTransport does not name it. The GTR Glossary of Terms does: "1976 benchmark tariff rates
    per short ton" (fetched and quoted in the payload). USD/short ton -> USD/MT goes through the repo's
    one unit site, pipeline.units.usd_per_short_ton_to_usd_mt.
  - The 4-week average is the plain mean of the four weekly records dated 7, 14, 21 and 28 days before
    the latest week. A missing week withholds the average with the reason (never a 3-week mean).
  - A source that does not answer is n/a with the reason; a source that answers in an unknown shape
    raises (hard fail).
"""
from __future__ import annotations

import re
import subprocess
import sys
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent))
import _edition as E  # noqa: E402
import requests  # noqa: E402

from pipeline.units import usd_per_short_ton_to_usd_mt  # noqa: E402
from pricing.semantics import QUOTE_KIND_LABELS  # noqa: E402

UA = {"User-Agent": "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 "
                    "(KHTML, like Gecko) Chrome/130.0 Safari/537.36"}
TODAY = datetime.now(timezone.utc).date()
SOC = "https://agtransport.usda.gov/resource/{}.json"
PCT_SET, TON_SET = "deqi-uken", "7spn-fbua"
GLOSSARY = "https://www.ams.usda.gov/sites/default/files/media/GTRGlossaryofTerms.pdf"
AGE_BUDGET_DAYS = 8
# Location (deqi-uken) -> the one per-ton segment whose base rate GTR names for it. GTR 11-26-26, Table 9
# note: "The per ton rate on the Illinois River assumes a base rate of $4.64 (Havana, IL, to Hardin, IL).
# ... Mid-Mississippi assumes a base rate of $5.32 (Savanna, IL, to Keithsburg, IL) ... St. Louis assumes
# a base rate of $3.99 (Grafton, IL, to Cape Girardeau, MO)."
LOCATIONS = [
    ("St. Louis", "Cape Girardeau –Grafton", "St. Louis (Grafton to Cape Girardeau)"),
    ("Lower Illinois", "Hardin – Havana", "Illinois River (Havana to Hardin)"),
    ("Mid-Mississippi", "Keithsburg – Savanna", "Mid-Mississippi (Savanna to Keithsburg)"),
]


class FormatChanged(RuntimeError):
    pass


def need(cond: bool, what: str) -> None:
    if not cond:
        raise FormatChanged(what)


def stamp() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def soc(ds: str, where: str, n: int = 40) -> tuple[list[dict], str]:
    r = requests.get(SOC.format(ds), params={"$where": where, "$order": "date DESC", "$limit": n}, headers=UA,
                     timeout=60)
    r.raise_for_status()
    data = r.json()
    need(isinstance(data, list) and bool(data) and "date" in data[0], f"Socrata {ds}: empty or no date")
    return data, r.text


def short_ton_proof() -> dict:
    """The GTR glossary sentence that names the ton (the AgTransport datasets do not)."""
    r = requests.get(GLOSSARY, headers=UA, timeout=60)
    r.raise_for_status()
    need(r.content.startswith(b"%PDF"), "GTR glossary: not a PDF")
    txt = subprocess.run(["pdftotext", "-", "-"], input=r.content, capture_output=True, check=True).stdout.decode()
    flat = re.sub(r"\s+", " ", txt)
    m = re.search(r"To calculate the barge rate per short ton,[^.]+\.", flat)
    need(m is not None, "GTR glossary: the per-short-ton sentence is gone")
    return {"url": GLOSSARY, "retrieved_at": stamp(), "snippet": m.group(0)}


def week_list(rows: list[dict], key: str, val: str) -> dict[str, dict[date, float | None]]:
    out: dict[str, dict[date, float | None]] = {}
    for r in rows:
        d = date.fromisoformat(r["date"][:10])
        out.setdefault(r[key], {})[d] = float(r[val]) if val in r else None
    return out


def build() -> dict:
    at = stamp()
    names = ",".join(f"'{loc}'" for loc, _, _ in LOCATIONS)
    pct_rows, pct_raw = soc(PCT_SET, f"location in({names})")
    segs = ",".join(f"'{s}'" for _, s, _ in LOCATIONS)
    ton_rows, _ = soc(TON_SET, f"river_system_location in({segs})")
    pct = week_list(pct_rows, "location", "rate")
    ton = week_list(ton_rows, "river_system_location", "price_per_ton")
    need(set(pct) == {loc for loc, _, _ in LOCATIONS}, f"barge %: locations {sorted(pct)}")
    need(set(ton) == {s for _, s, _ in LOCATIONS}, f"barge per ton: segments {sorted(ton)}")
    latest = max(max(v) for v in pct.values())
    prior = [latest - timedelta(days=7 * k) for k in (1, 2, 3, 4)]
    out = []
    for loc, seg, label in LOCATIONS:
        p, t = pct[loc], ton[seg]
        cur = p.get(latest)
        hist = [p.get(d) for d in prior]
        missing = [d.isoformat() for d, v in zip(prior, hist, strict=False) if v is None]
        avg = round(sum(hist) / 4, 4) if not missing else None
        tcur = t.get(latest)
        thist = [t.get(d) for d in prior]
        tmissing = [d.isoformat() for d, v in zip(prior, thist, strict=False) if v is None]
        tavg = sum(thist) / 4 if not tmissing else None
        out.append({
            "location": loc, "label": label, "segment": seg,
            "pct": cur, "pct_why": None if cur is not None else "no rate record for that week at that location",
            "pct_avg4": avg,
            "pct_avg4_why": None if avg is not None else f"no record for the week(s) {', '.join(missing)}",
            "pct_vs_avg4": round(cur - avg, 4) if cur is not None and avg is not None else None,
            "usd_short_ton": tcur, "usd_short_ton_avg4": round(tavg, 4) if tavg is not None else None,
            "usd_mt": round(usd_per_short_ton_to_usd_mt(tcur), 4) if tcur is not None else None,
            "usd_mt_avg4": round(usd_per_short_ton_to_usd_mt(tavg), 4) if tavg is not None else None,
            "ton_why": None if tcur is not None else f"segment {seg!r} has no per-ton record for that week",
            "ton_avg4_why": None if tavg is not None else f"no per-ton record for the week(s) {', '.join(tmissing)}",
            "weeks": [{"week": d.isoformat(), "pct": p.get(d), "usd_short_ton": t.get(d)} for d in [latest, *prior]],
        })
    m = re.search(r'\{[^{}]*"location"\s*:\s*"St\. Louis"[^{}]*\}', pct_raw)
    need(m is not None, "barge %: no St. Louis object in the raw response")
    age = (TODAY - latest).days
    payload = {
        "state": "ok", "week_ending": latest.isoformat(), "avg_weeks": [d.isoformat() for d in prior],
        "age_days": age, "age_budget_days": AGE_BUDGET_DAYS,
        "kind": QUOTE_KIND_LABELS["weekly_assessment"],
        "rows": out,
        "source": {"url": SOC.format(PCT_SET), "retrieved_at": at, "snippet": m.group(0)},
        "sources": {"pct": SOC.format(PCT_SET), "per_ton": SOC.format(TON_SET)},
        "ton": short_ton_proof(),
        "unit_pct": "% of the 1976 tariff benchmark",
        "unit_ton": "USD/short ton",
        "how": ("4-week average: the mean of the four weekly records dated 7 to 28 days before the latest week. "
                "USD/short ton is AgTransport's per-ton rate for the segment GTR names as the location's base; "
                "USD/MT through the repo's pipeline.units.usd_per_short_ton_to_usd_mt."),
    }
    if age > AGE_BUDGET_DAYS:
        return {"state": "stale", "week_ending": latest.isoformat(), "age_days": age,
                "age_budget_days": AGE_BUDGET_DAYS,
                "reason": (f"the newest week ({latest.isoformat()}) is {age} days old, "
                           f"past the {AGE_BUDGET_DAYS}-day budget"),
                "source": payload["source"]}
    return payload


def main() -> None:
    try:
        barge = build()
    except requests.RequestException as exc:
        barge = {"state": "n/a", "reason": f"AgTransport did not answer this run ({type(exc).__name__})"}
    print(f"  barge: {barge['state']}", file=sys.stderr)
    E.write("barge", {"barge": barge})


if __name__ == "__main__":
    main()
