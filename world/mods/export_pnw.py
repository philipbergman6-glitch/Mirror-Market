"""Mirror World mod: pnw. US Pacific Northwest soybean export bid, or the measured reason there is none.

Run from the Mirror-Market repo root:
    .venv/bin/python <worktree>/mods/export_pnw.py

The USDA source for a Portland/PNW export bid is AMS report 3148 "Portland Daily Grain Bids" (MARS API,
`MARS_API_KEY` loaded through the repo's config, never printed). Probed 2026-12-01: the report carries
wheat, white oats, barley and corn, and no soybean row in any issue back to 2025-01. AgTransport's
"Grain Basis" dataset (v85y-3hep, GTR Figure 2 data) last holds a Portland soybean row on 2020-11-20, and
the GTR 26 Nov 2026 grain bid map prints "Sybn NA" for Portland. So USDA publishes no PNW soybean bid.

Each run re-checks both, so the day USDA prints soybeans again this export notices:
  - 3148 soybean rows present -> FormatChanged (hard fail): the parser for them is not written yet, and
    a guessed mapping would be a silent wrong number. Build it then (basis vs the named contract, flat
    price via pipeline.units on that contract's same-session close).
  - none -> state "withheld" with the measured reason and the evidence.
The one alternative public source tried (DTN's free "Basis Comments" prose, which quotes "PNW basis") has
no listing page to find the newest note from; the newest found by search was 2 Nov 2026, far past the
3-business-day budget. Not used.
"""
from __future__ import annotations

import sys
from collections import Counter
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent))
import _edition as E  # noqa: E402
import requests  # noqa: E402

import config  # noqa: E402

TODAY = datetime.now(timezone.utc).date()
REPORT = "3148"
AGT = "https://agtransport.usda.gov/resource/v85y-3hep.json"
LOOKBACK_DAYS = 45


class FormatChanged(RuntimeError):
    pass


def long(iso: str) -> str:
    """'2020-11-20' -> '20 Nov 2020'.

    The page's tidy() drops the year from ISO dates in prose; a 2020 date must keep it."""
    return date.fromisoformat(iso).strftime("%-d %b %Y")


def stamp() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def mars_3148() -> dict:
    if not config.MARS_API_KEY:
        return {"state": "n/a", "reason": "MARS_API_KEY is not set, so AMS 3148 was not read this run"}
    start = (TODAY - timedelta(days=LOOKBACK_DAYS)).strftime("%m/%d/%Y")
    url = f"{config.MARS_BASE_URL}/{REPORT}/Report Detail"
    r = requests.get(url, params={"q": f"report_begin_date={start}:{TODAY.strftime('%m/%d/%Y')}"},
                     auth=(config.MARS_API_KEY, ""), timeout=120)
    r.raise_for_status()
    res = r.json().get("results")
    if not isinstance(res, list) or not res:
        raise FormatChanged("AMS 3148: no results in the lookback window")
    titles = {x.get("report_title") for x in res}
    if titles != {"Portland Daily Grain Bids"}:
        raise FormatChanged(f"AMS 3148: report title {titles}")
    soy = [x for x in res if "soy" in str(x.get("commodity", "")).lower()]
    if soy:
        raise FormatChanged(f"AMS 3148 now carries {len(soy)} soybean rows (first {soy[0].get('report_date')}): "
                            "write the parser before showing them")
    dates = sorted({datetime.strptime(x["report_date"], "%m/%d/%Y").date() for x in res})
    return {"state": "no_soybeans", "report": "AMS 3148 Portland Daily Grain Bids",
            "url": f"https://marsapi.ams.usda.gov/services/v1.2/reports/{REPORT}",
            "public_pdf": "https://www.ams.usda.gov/mnreports/ams_3148.pdf",
            "retrieved_at": stamp(), "window": [dates[0].isoformat(), dates[-1].isoformat()],
            "issues": len(dates), "commodities": dict(Counter(x["commodity"] for x in res))}


def agtransport() -> dict:
    r = requests.get(AGT, params={"$select": "max(date)", "$where": "market_name='Portland' AND commodity='Soybeans'"},
                     timeout=60)
    r.raise_for_status()
    last = (r.json() or [{}])[0].get("max_date")
    return {"url": AGT, "retrieved_at": stamp(), "last_portland_soybean_row": last[:10] if last else None,
            "snippet": r.text.strip()[:200]}


def main() -> None:
    try:
        ams, agt = mars_3148(), agtransport()
    except requests.RequestException as exc:
        E.write("pnw", {"pnw": {"state": "n/a", "reason": f"USDA did not answer this run ({type(exc).__name__})"}})
        return
    if ams["state"] == "n/a":
        out = {"state": "n/a", "reason": ams["reason"], "agtransport": agt}
    else:
        last = agt["last_portland_soybean_row"]
        out = {
            "state": "withheld",
            "reason": (f"USDA publishes no PNW soybean bid: the Portland daily report (AMS 3148) quotes "
                       f"{', '.join(sorted(ams['commodities']))} and no soybeans in its {ams['issues']} issues "
                       f"{long(ams['window'][0])} to {long(ams['window'][1])}, and USDA's grain-basis series "
                       "last carries a "
                       f"Portland soybean bid on {long(last) if last else 'no date (none at all)'}."),
            "ams": ams, "agtransport": agt,
            "gtr_map": {"url": "https://www.ams.usda.gov/sites/default/files/media/GTR11262026.pdf",
                        "where": "GTR 26 Nov 2026, page 8, Figure 2 grain bid summary", "reads": "Portland: Sybn NA"},
            "alternative": {"tried": "DTN Basis Comments (dtnpf.com), free daily prose quoting \"PNW basis\"",
                            "why_not": "no listing page to find the newest note from; the newest found was dated "
                                       "2 Nov 2026, past the 3-business-day budget"},
            "budget": "3 business days",
        }
    print(f"  pnw: {out['state']}", file=sys.stderr)
    E.write("pnw", {"pnw": out})


if __name__ == "__main__":
    main()
