"""Stale-close guard for the DCE legs of data/world.json (a wrong number is worse than a gap).

What a bad feed row looks like, and what it does not:
- 1 Dec 2026: Dalian soybean oil Y2705 closed at 8347 on 27 Nov, 30 Nov and 1 Dec. Sina's daily and
  1-minute bars confirm it: the last trade printed 8347 each day, while open, high, low, volume,
  settle and open interest all moved. A repeated close inside a moving bar is a real price.
- A frozen feed re-serves the WHOLE bar: open, high, low, close and volume identical session after
  session. A broken close sits outside the day's own low-high range.

Rule: withhold a close only when the whole bar (open, high, low, close, volume) is identical on
STALE_RUN sessions, or when the close is outside that day's [low, high]. Otherwise publish it.
Every reason contains MARKER: export_overnight and export_crush follow a leg withheld here by it.
"""
from __future__ import annotations

STALE_RUN = 3
MARKER = "withheld by the stale close guard"
BAR = ("Open", "High", "Low", "Close", "Volume")


def withheld_reason(conn, table: str, col: str, val: str, as_of: str) -> str | None:
    """Plain-English reason to withhold the `as_of` close of `val`, or None to publish it."""
    rows = conn.execute(f"SELECT Date, {', '.join(BAR)} FROM {table} WHERE {col} = ? AND Date <= ? "
                        "ORDER BY Date DESC LIMIT ?", (val, as_of[:10], STALE_RUN)).fetchall()
    if not rows or rows[0][0] != as_of[:10]:
        return None
    day, o, h, lo, c, v = rows[0]
    if c is not None and h is not None and lo is not None and not (lo <= c <= h):
        return (f"the close ({c:,.0f}) on {day} is outside that day's range ({lo:,.0f} to {h:,.0f}): "
                f"a broken close from the feed, {MARKER}")
    if len(rows) == STALE_RUN and len({r[1:] for r in rows}) == 1:
        return (f"the whole bar (open {o:,.0f}, high {h:,.0f}, low {lo:,.0f}, close {c:,.0f}, volume {v:,.0f}) "
                f"is identical on {STALE_RUN} sessions to {day}: a frozen feed row, {MARKER}")
    return None


def stale_close_guard(payload: dict, conn) -> list[str]:
    """Apply the rule to every DCE price leg and Dalian crush leg in `payload`, in place.

    A withheld price leg loses its values and carries the reason as `withheld_note`; a withheld crush
    leg makes that market's crush (and its crush-board row) absent with the reason. Returns the hits.
    """
    hits: list[str] = []
    for slug, m in payload["markets"].items():
        pb = m["blocks"].get("price", {})
        for leg in (pb.get("data") or {}).get("legs") or []:
            key, as_of = leg.get("key"), leg.get("as_of")
            if not (key and as_of and str(key).startswith("DCE ")):
                continue
            why = withheld_reason(conn, "dce_futures", "commodity", key, as_of)
            if why:
                for k in list(leg):
                    if k in ("home_value", "usd_mt", "session_move") or k.endswith("_pct"):
                        leg[k] = None
                leg["withheld_note"] = why
                hits.append(f"{slug}:{key}")
        cr = m["blocks"].get("crush", {})
        for leg in ((cr.get("data") or {}).get("legs") or {}).values():
            if cr.get("state") == "ok" and isinstance(leg, dict) and str(leg.get("commodity", "")).startswith("DCE "):
                why = withheld_reason(conn, "dce_contract_bars", "contract", leg.get("key", ""),
                                      (cr["data"].get("as_of") or ""))
                if why:
                    cr["state"], cr["reason"] = "absent", f"{leg['key']}: {why}"
                    hits.append(f"{slug}:crush:{leg['key']}")
                    for row in (payload.get("crush_board", {}).get("data") or {}).get("rows") or []:
                        if row.get("market_slug") == slug:
                            row.update(state="absent", reason=cr["reason"], margin_usd_mt=None, margin_home=None,
                                       profitable=None)
                    break
    return hits
