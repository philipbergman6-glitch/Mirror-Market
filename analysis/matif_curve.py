"""The latest MATIF rapeseed (ECO) curve off Layer 37.

What a buyer asks of the Euronext board, answered from the newest stored
session per contract month:

* **Where did each delivery month last trade?** The last on-book print,
  the session's VWAP, range and lots, in EUR/t as Euronext quotes it.
* **Is the curve one session's number?** Every month is reported with its
  own session date; a month whose newest session is older than the curve's
  newest session is flagged ``stale`` rather than silently mixed in
  (invariant 8 in spirit: a spread between two months is only offered when
  both printed on the same session).

What it does not do:

* It prints USD/MT only at the ECB EUR/USD reference rate of the month's own
  session (Layer 7 stores it since QA M10, 2026-12-01), never another day's:
  no rate for that date, no USD figure, with the reason. The arithmetic is
  ``pipeline.units.home_per_mt_to_usd_mt`` (invariant 7). Same day is not
  simultaneous: the ECB fixes at ~14:10 CET, the last trade prints later.
* It never calls anything a settlement: ``last`` is the last on-book trade
  (``board_last_traded``). The DSP is not fetched.
* It answers only while ``config.MATIF_PUBLISH`` is True (public since the
  owner decision of 2026-12-01) and withholds if the flag is flipped back.
* ``--write`` is a local print: it goes to ``data/workspace/`` through
  ``assert_private_path``, never under ``docs/`` (the site builders own that).

Read it locally: ``python -m analysis.matif_curve`` (``--write`` for a
Markdown copy in data/workspace/matif_curve.md).
"""

from __future__ import annotations

import argparse
import sqlite3
from datetime import date
from pathlib import Path
from typing import Any

import config
from analysis.futures.privacy import assert_private_path, private_output_dir
from pipeline.units import home_per_mt_to_usd_mt

STATE_OK = "ok"
STATE_EMPTY = "empty"
STATE_WITHHELD = "withheld"

_LAYER = "matif"
_ATTRIBUTION = "Euronext delayed trade data (MiFIR Art. 13); ESMA FIRDS for the instrument map"
_UNIT_NOTE = ("EUR/t as quoted on Euronext; USD/MT at the ECB EUR/USD reference rate of the same day only, "
              "same day but not simultaneous (the ECB fixes at ~14:10 CET)")
_EUR_USD = "EUR/USD"
_FX_SOURCE = "ECB reference rate"


def latest_curve(conn: sqlite3.Connection | None, *, today: date) -> dict[str, Any]:
    """``{state, reason, data}`` — the newest session per contract month."""
    if conn is None:
        return {"state": STATE_WITHHELD, "reason": "no database connection", "data": None}
    if not config.MATIF_PUBLISH:
        return {
            "state": STATE_WITHHELD,
            "reason": "config.MATIF_PUBLISH is False: Layer 37 is withheld",
            "data": None,
        }
    try:
        rows = conn.execute(
            "SELECT Date, contract_month, isin, firds_name, expiry_date, open, high, low, last, vwap, "
            "lots, trade_count, last_trade_at, off_book_trades, quote_kind "
            "FROM matif_futures ORDER BY contract_month, Date"
        ).fetchall()
    except sqlite3.OperationalError as exc:
        return {"state": STATE_WITHHELD, "reason": f"matif_futures unreadable: {exc}", "data": None}
    if not rows:
        return {
            "state": STATE_EMPTY,
            "reason": "no ECO session stored — Layer 37 has not run on this database",
            "data": None,
        }

    try:
        eur_usd = dict(conn.execute("SELECT Date, Close FROM currencies WHERE pair = ?", (_EUR_USD,)).fetchall())
        fx_missing = None
    except sqlite3.OperationalError as exc:
        eur_usd, fx_missing = {}, f"the currencies table is unreadable ({exc})"

    def usd(session: date, last: float | None) -> dict[str, Any]:
        rate = eur_usd.get(session.isoformat())
        if last is None:
            return {"usd_mt": None, "eur_usd": None, "usd_reason": "no last trade to convert"}
        if rate is None:
            why = fx_missing or f"no ECB EUR/USD reference rate is stored for {session.isoformat()}"
            return {"usd_mt": None, "eur_usd": None,
                    "usd_reason": f"{why}; another day's rate is never used (invariant 7)"}
        return {"usd_mt": home_per_mt_to_usd_mt(float(last), float(rate)),
                "eur_usd": {"usd_per_eur": float(rate), "observed_on": session.isoformat(), "source": _FX_SOURCE},
                "usd_reason": None}

    newest_by_month: dict[str, tuple] = {}
    for row in rows:
        newest_by_month[row[1]] = row  # ordered by Date within month: last wins
    curve_session = max(date.fromisoformat(r[0]) for r in newest_by_month.values())
    months = []
    for month, r in sorted(newest_by_month.items()):
        session = date.fromisoformat(r[0])
        months.append({
            "contract_month": month,
            "session": session.isoformat(),
            "stale": session < curve_session,
            "isin": r[2],
            "firds_name": r[3],
            "expiry_date": r[4],
            "open": r[5], "high": r[6], "low": r[7], "last": r[8], "vwap": r[9],
            "lots": r[10], "trade_count": r[11], "last_trade_at": r[12],
            "off_book_trades": r[13],
            "quote_kind": r[14],
            **usd(session, r[8]),
        })
    same_session = [m for m in months if not m["stale"]]
    spreads = [
        {
            "near": a["contract_month"], "far": b["contract_month"],
            "far_minus_near": round(float(b["last"]) - float(a["last"]), 2),
            "session": curve_session.isoformat(),
        }
        for a, b in zip(same_session, same_session[1:], strict=False)
    ]
    return {
        "state": STATE_OK,
        "reason": None,
        "data": {
            "contract": config.MATIF_CONTRACT,
            "curve_session": curve_session.isoformat(),
            "age_days": (today - curve_session).days,
            "unit": "EUR/t",
            "unit_note": _UNIT_NOTE,
            "quote_kind": config.MATIF_QUOTE_KIND,
            "attribution": _ATTRIBUTION,
            "months": months,
            "calendar_spreads": spreads,
        },
    }


def render_markdown(envelope: dict[str, Any]) -> str:
    """The desk print as Markdown — the same text ``main`` prints."""
    if envelope["state"] != STATE_OK:
        return f"MATIF {config.MATIF_CONTRACT}: withheld — {envelope['reason']}\n"
    d = envelope["data"]
    lines = [
        f"# MATIF {d['contract']} rapeseed — last traded, session {d['curve_session']} ({d['age_days']} days ago)",
        "",
        f"{d['attribution']}. Not a settlement: every price is the last on-book trade.",
        f"Unit: {d['unit_note']}.",
        "",
        "| Delivery | Session | Last | USD/MT | VWAP | Low–High | Lots | Trades | Last print (UTC) | Note |",
        "|---|---|---:|---:|---:|---|---:|---:|---|---|",
    ]
    for m in d["months"]:
        note = "; ".join(n for n in ("stale: older session" if m["stale"] else "", m["usd_reason"] or "") if n)
        vwap = f"{m['vwap']:.2f}" if m["vwap"] is not None else "—"
        usd_mt = f"{m['usd_mt']:.2f}" if m["usd_mt"] is not None else "—"
        lines.append(
            f"| {m['contract_month']} | {m['session']} | {m['last']:.2f} | {usd_mt} | {vwap} | "
            f"{m['low']:.2f}–{m['high']:.2f} | {m['lots']:.0f} | {m['trade_count']} | {m['last_trade_at']} | {note} |"
        )
    if d["calendar_spreads"]:
        lines += ["", "Calendar spreads (far − near, same session, EUR/t):"]
        lines += [f"- {s['near']} → {s['far']}: {s['far_minus_near']:+.2f}" for s in d["calendar_spreads"]]
    return "\n".join(lines) + "\n"


def curve_print_target(directory: str | Path | None = None) -> Path:
    """Where ``--write`` lands: data/workspace/matif_curve.md, proven outside docs/."""
    root = Path(directory) if directory is not None else private_output_dir()
    assert_private_path(root, where="MATIF curve print")
    return assert_private_path(root / "matif_curve.md", where="MATIF curve print")


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--write", action="store_true", help="also write data/workspace/matif_curve.md")
    args = parser.parse_args(argv)

    from pipeline.connection import get_connection, managed_connection

    with managed_connection(get_connection()) as conn:
        envelope = latest_curve(conn, today=date.today())
    text = render_markdown(envelope)
    print(text, end="")
    if args.write:
        target = curve_print_target()
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_text(text, encoding="utf-8")
        print(f"written: {target}")
    return 0 if envelope["state"] == STATE_OK else 1


if __name__ == "__main__":
    raise SystemExit(main())
