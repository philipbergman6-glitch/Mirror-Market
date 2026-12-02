"""Mirror World mod: intraday. The edition side of the delayed board strip.

Run from the Mirror-Market repo root with the repo venv:
    cd ~/Documents/Coding_Projects/Mirror-Market && .venv/bin/python <worktree>/mods/export_intraday.py

This file answers one question per instrument: "what is the edition's own stored daily close,
and which contract is it?" `mods/intraday_feed.py` imports `baseline()` and lays Yahoo's
15-minute bars over it. Run on its own, it writes data/intraday.json in the honest
"feed not running" state (no intraday number at all).

Nothing here writes to a database: the edition DB is opened read-only (sqlite `mode=ro`).
Units are never converted; each leg keeps the venue unit from `pipeline.units.native_label`.
"""
from __future__ import annotations

import sqlite3
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent))
import _edition as E  # noqa: E402

from pipeline.units import native_label  # noqa: E402
from pricing.semantics import PriceType  # noqa: E402

# key: the repo's own name (config.COMMODITY_TICKERS / config.CURRENCY_TICKERS key).
INSTRUMENTS = [
    {"key": "Soybeans", "short": "beans", "label": "CBOT soybeans", "venue": "CBOT", "kind": "future"},
    {"key": "Soybean Meal", "short": "meal", "label": "CBOT soybean meal", "venue": "CBOT", "kind": "future"},
    {"key": "Soybean Oil", "short": "oil", "label": "CBOT soybean oil", "venue": "CBOT", "kind": "future"},
    {"key": "Corn", "short": "corn", "label": "CBOT corn", "venue": "CBOT", "kind": "future"},
    {"key": "Palm Oil (CME)", "short": "palm", "label": "CME palm oil swap", "venue": "CME", "kind": "future"},
    {"key": "BRL/USD", "short": "BRL", "label": "Brazilian real", "venue": "FX", "kind": "fx"},
    {"key": "CNY/USD", "short": "CNY", "label": "Chinese yuan", "venue": "FX", "kind": "fx"},
]
MON = ["Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"]

# Spot FX has no "unit" in pipeline.units; this is the venue's own quote direction, as stored
# (Yahoo XXXUSD=X = US dollars per one unit of XXX). It is a label, not a conversion.
FX_UNIT = {"BRL/USD": "USD per BRL", "CNY/USD": "USD per CNY"}


def ro() -> sqlite3.Connection:
    """The edition DB, read-only. A write raises sqlite3.OperationalError."""
    c = sqlite3.connect(f"file:{E.DB}?mode=ro", uri=True)
    c.row_factory = sqlite3.Row
    return c


def contract_label(month_iso: str | None) -> str | None:
    if not month_iso:
        return None
    y, m = month_iso[:4], int(month_iso[5:7])
    return f"{MON[m - 1]}-{y}"


def stored_closes(c: sqlite3.Connection, inst: dict) -> list[dict]:
    """The edition's own daily rows for this leg, newest first (Layer 1 `prices` / Layer 7 `currencies`)."""
    if inst["kind"] == "fx":
        rows = c.execute("SELECT Date, Close FROM currencies WHERE pair=? AND Close IS NOT NULL "
                         "ORDER BY Date DESC LIMIT 10", (inst["key"],)).fetchall()
    else:
        rows = c.execute("SELECT Date, Close FROM prices WHERE commodity=? AND Close IS NOT NULL "
                         "ORDER BY Date DESC LIMIT 10", (inst["key"],)).fetchall()
    return [{"date": r["Date"][:10], "close": r["Close"]} for r in rows]


def leg_contract(c: sqlite3.Connection, inst: dict, day: str, close: float) -> dict:
    """Which listed contract the edition's continuous leg was on `day`.

    The edition stores the provider's continuous front (`ZS=F`, label "provider front-month,
    contract not published"). Layer 11 `contract_bars` stores each listed contract's own bar,
    so the contract whose same-day close equals the continuous close is the one the edition
    printed. Zero or several matches is reported, never guessed.
    """
    rows = c.execute("SELECT ticker, contract_month, Close FROM contract_bars "
                     "WHERE commodity=? AND Date=? ORDER BY contract_month", (inst["key"], day)).fetchall()
    hits = [r for r in rows if abs(r["Close"] - close) < 1e-6]
    if len(hits) == 1:
        h = hits[0]
        return {"state": "ok", "ticker": h["ticker"], "contract_month": h["contract_month"][:10],
                "contract": contract_label(h["contract_month"]), "reason": ""}
    why = ("no stored contract bar on that date" if not rows else
           "no listed contract closed at the same price" if not hits else
           f"{len(hits)} contracts closed at the same price")
    return {"state": "unknown", "ticker": None, "contract_month": None, "contract": None,
            "reason": f"edition leg contract not identified for {day}: {why}"}


def contract_history(c: sqlite3.Connection, inst: dict, month_iso: str) -> list[dict]:
    """One listed contract's own stored daily closes (Layer 11 `contract_bars`), newest first."""
    rows = c.execute("SELECT ticker, Date, Close FROM contract_bars WHERE commodity=? AND contract_month LIKE ? "
                     "ORDER BY Date DESC LIMIT 10", (inst["key"], month_iso[:7] + "%")).fetchall()
    return [{"ticker": r["ticker"], "date": r["Date"][:10], "close": r["Close"]} for r in rows]


def baseline() -> dict:
    """Edition side of every instrument. Pure read of the edition DB."""
    import config

    with ro() as c:
        out = []
        for inst in INSTRUMENTS:
            is_fx = inst["kind"] == "fx"
            ticker = (config.CURRENCY_TICKERS if is_fx else config.COMMODITY_TICKERS)[inst["key"]]
            unit = FX_UNIT[inst["key"]] if is_fx else native_label(inst["key"])
            if not unit:
                raise SystemExit(f"no venue unit label for {inst['key']}")
            closes = stored_closes(c, inst)
            row = {**inst, "ticker": ticker, "unit": unit, "closes": closes}
            if is_fx:
                # config.FX_REFERENCE_PAIRS: the stored close is an official fix (CNY/EUR the ECB, B25
                # #495; BRL the BCB PTAX, #701), not Yahoo. A change between the fix and a Yahoo
                # intraday bar is two sources, not a move, so the feed withholds it.
                reference = config.FX_REFERENCE_PAIRS.get(inst["key"])
                row["edition_source"] = reference or f"Yahoo {ticker} daily bar (London day)"
                row["same_source"] = reference is None
                row["leg"] = None
            else:
                row["edition_source"] = f"Yahoo {ticker} continuous front, Layer 1 prices"
                row["same_source"] = True
                row["leg"] = leg_contract(c, inst, closes[0]["date"], closes[0]["close"]) if closes else {
                    "state": "unknown", "reason": "no stored daily close"}
            out.append(row)
    lt = PriceType.LAST_TRADE
    return {
        "edition_db": "edition snapshot of 2026-11-29 (this worktree's .cache/mirror_market.db, read-only)",
        "kind": lt.value, "kind_label": lt.label,
        "caveat": ("Unfinished 15-minute intraday bars from Yahoo Finance, an unofficial consumer endpoint, "
                   "delayed. Not a close and not settled. The daily edition is unchanged."),
        "instruments": out,
    }


if __name__ == "__main__":
    b = baseline()
    E.write("intraday", {**b, "feed": {"state": "not_running",
                                       "reason": "written by export_intraday.py: no intraday fetch has run"},
                         "instruments": [{**i, "state": "not_running", "reason": "feed not running"}
                                         for i in b["instruments"]]})
