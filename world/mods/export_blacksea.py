"""Mirror World mod: blacksea. Ukraine soybeans, weekly FOB (European Commission), for the Ukraine room.

Run from the Mirror-Market repo root:
    .venv/bin/python <worktree>/mods/export_blacksea.py

Source: the European Commission Oilseeds Market Observatory "World oilseed prices" workbook, through the
repo's own fetcher (fetchers.ec_oilseeds: _resolve_world_prices_url resolves the rotating link from the
landing page each run, _download_world_prices, _parse_world_prices). The repo ingests only the EU Moselle
rapeseed column; here its parser is pointed at the soybean columns in this process only (the landed
exporter does the same). The EC prints USD/t, so no conversion happens.

What the EC column is: "Soyabeans - Ukraine", one weekly figure, dated a Wednesday. It names no port and
no shipment month. Kind: weekly assessment (pricing.semantics "weekly_assessment").

Rules kept here:
  - Age budget: config.LAYER_MAX_DATA_AGE_DAYS["ec_oilseeds"] (the layer's own). Past it, the value is
    withheld with the reason. Age is counted from the Wednesday the row is dated.
  - The differences to the other EC origins are same-week differences of one publication (one session).
  - Format drift raises (hard fail); a source that does not answer is n/a with the reason.
"""
from __future__ import annotations

import io
import sys
from datetime import datetime, timezone
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent))
import _edition as E  # noqa: E402
import openpyxl  # noqa: E402

import config  # noqa: E402
import fetchers.ec_oilseeds as EC  # noqa: E402
from pricing.semantics import QUOTE_KIND_LABELS  # noqa: E402

TODAY = datetime.now(timezone.utc).date()
USD_BLOCK = "Soyabeans prices - $/t"
UA_COL = "Soyabeans - Ukraine"
OTHERS = {"Soyabeans - US Gulf": "US Gulf", "Soyabeans - Brazil, Paranagua": "Paranaguá",
          "Soyabeans - Argentina, Up River": "Argentina Up-River"}
HISTORY_WEEKS = 8
WARN_DAYS = config.FRESHNESS_WARNING_DAYS_BY_LAYER["ec_oilseeds"]
BUDGET_DAYS = config.LAYER_MAX_DATA_AGE_DAYS["ec_oilseeds"]


class FormatChanged(RuntimeError):
    pass


def build() -> dict:
    url = EC._resolve_world_prices_url()
    raw = EC._download_world_prices()
    if not raw:
        return {"state": "n/a", "reason": "the EC world-prices workbook did not download this run"}
    at = datetime.now(timezone.utc).isoformat(timespec="seconds")
    wb = openpyxl.load_workbook(io.BytesIO(raw), read_only=True, data_only=True)
    # The header row is found by what it names (#834: an empty row 1 moved it); the block titles are the row above.
    head = list(wb["Data"].iter_rows(min_row=1, max_row=EC.HEADER_SCAN_ROWS, values_only=True))
    i = EC.locate_header_row(head, (UA_COL, *OTHERS))
    first_block = next((c for c in head[i - 1] if c), None) if i else None
    if first_block != USD_BLOCK:
        raise FormatChanged(f"EC Data sheet: first block {first_block!r}, expected {USD_BLOCK!r}")
    for col in (UA_COL, *OTHERS):
        if col not in head[i]:
            raise FormatChanged(f"EC Data sheet: column {col!r} missing")
    update = None
    for row in wb["Graphs"].iter_rows(min_row=1, max_row=4, values_only=True):
        vals = [c for c in row if c is not None]
        if vals and vals[0] == "Update:" and isinstance(vals[1], datetime):
            update = vals[1].date()
    if update is None:
        raise FormatChanged("EC Graphs sheet: 'Update:' stamp missing")
    EC.EC_OILSEEDS_SERIES = {c: c for c in (UA_COL, *OTHERS)}
    parsed = EC._parse_world_prices(raw)
    if UA_COL not in parsed:
        raise FormatChanged(f"EC parse returned no rows for {UA_COL!r}")
    ua = parsed[UA_COL].sort_values("Date")
    week = ua["Date"].max().date()
    latest = float(ua["price_usd"].iloc[-1])
    prev = ua.iloc[-2] if len(ua) > 1 else None
    tail = list(ua.tail(HISTORY_WEEKS + 1).itertuples())
    hist = [{"week": r.Date.date().isoformat(), "usd_t": float(r.price_usd),
             "chg": round(float(r.price_usd) - float(p.price_usd), 2) if (r.Date - p.Date).days == 7 else None,
             "chg_vs": p.Date.date().isoformat()}
            for p, r in zip(tail, tail[1:], strict=False)]
    others = []
    for col, name in OTHERS.items():
        df = parsed.get(col)
        hit = df[df["Date"].dt.date == week] if df is not None else None
        v = float(hit["price_usd"].iloc[0]) if hit is not None and len(hit) else None
        others.append({"origin": name, "column": col, "usd_t": v,
                       "ua_minus": round(latest - v, 2) if v is not None else None,
                       "why": None if v is not None else f"not quoted for the week of {week.isoformat()}"})
    age = (TODAY - week).days
    snippet = f"Data sheet, {USD_BLOCK}, {week.isoformat()}: {UA_COL} {latest:g}" + "".join(
        f" | {o['column']} {o['usd_t']:g}" for o in others if o["usd_t"] is not None)
    src = {"url": url, "retrieved_at": at, "snippet": snippet,
           "publisher": "European Commission, Oilseeds Market Observatory, World oilseed prices (FOB)"}
    if age > BUDGET_DAYS:
        return {"state": "stale", "week": week.isoformat(), "age_days": age, "age_budget_days": BUDGET_DAYS,
                "reason": f"the newest EC week ({week.isoformat()}) is {age} days old, "
                          f"past the {BUDGET_DAYS}-day budget",
                "source": src}
    return {
        "state": "ok", "week": week.isoformat(), "published": update.isoformat(),
        "usd_t": latest, "unit": "USD/MT", "incoterm": "FOB",
        "prev_week": prev.Date.date().isoformat() if prev is not None else None,
        "prev_usd_t": float(prev.price_usd) if prev is not None else None,
        "chg": round(latest - float(prev.price_usd), 2) if prev is not None else None,
        "kind": QUOTE_KIND_LABELS["weekly_assessment"],
        "age_days": age, "age_warn_days": WARN_DAYS, "age_budget_days": BUDGET_DAYS,
        "history": hist, "others": others, "source": src,
        "caveats": ["The EC column reads \"Soyabeans - Ukraine\" and names no port and no shipment month.",
                    "One figure a week, dated the Wednesday it describes."],
    }


def main() -> None:
    try:
        ua = build()
    except OSError as exc:  # requests' exceptions subclass OSError
        ua = {"state": "n/a", "reason": f"the EC did not answer this run ({type(exc).__name__})"}
    print(f"  ukraine: {ua['state']}", file=sys.stderr)
    E.write("blacksea", {"ukraine": ua})


if __name__ == "__main__":
    main()
