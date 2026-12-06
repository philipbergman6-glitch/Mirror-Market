"""The named contract behind a continuous futures leg, and its move on ONE contract (#701, #737).

A continuous front-month series (CBOT `prices`, Dalian `dce_futures`, SAFEX, the JSE MTM headline)
switches contracts on a roll, so its two latest prints can be two different contracts. Subtracting them
is cross-contract arithmetic (invariant 8). `session_move` names the contract on each session and, across
a roll, returns the newer contract's own prior close, or withholds with the reason. Pure reads on a
sqlite connection: no unit conversion here (the caller converts with the registry's `Source.to_usd_mt`).

The one site of this rule: app.block_builders.price_block strikes every lookback move of such a leg through
`session_move` (the site's market pages, the scan, world.json's price legs and the globe's masthead read
that block), and so does the headline ledger's board leg; world/mods/export_overnight reads it too.
The JSE MTM headline names its month on its own row, and a roll is measured on the new month's own prior
mark from `jse_mtm_curve`. Tested in tests/test_contract_roll.py, tests/test_price_block_named_moves.py,
tests/test_price_block_jse_roll.py and world/tests/test_jse_mtm_room.py (the globe, through the block).
"""
from __future__ import annotations

import sqlite3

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
        raise ValueError(f"SAFEX contract code {code!r} is not MMMYY")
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
            raise ValueError(f"{table} {key} {day}: stored close {r[1]} != continuous close {close}")
        month = _jse_month(r[0])
        return {"ticker": r[0].upper(), "month": month, "contract": contract_label(month)}
    if table == "prices":
        rows = c.execute("SELECT ticker, contract_month, Close FROM contract_bars "
                         "WHERE commodity=? AND Date=? ORDER BY contract_month", (key, day)).fetchall()
    elif table == "dce_futures":
        rows = c.execute("SELECT contract, delivery_month, Close FROM dce_contract_bars "
                         "WHERE commodity=? AND Date=? ORDER BY delivery_month", (key, day)).fetchall()
    else:
        raise ValueError(f"leg_contract: no named-contract record for table {table!r}")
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


def session_move(c: sqlite3.Connection, table: str, key: str, as_of: str, close: float,
                 prior_as_of: str, prior_close: float) -> dict:
    """The one-session move of continuous leg `key` from `prior_as_of` to `as_of`, on ONE contract.

    Returns the latest session's contract (`contract`, `contract_code`), and `prior_close`: the prior
    session's close OF THAT CONTRACT (the continuous prior close when no roll happened; the new contract's
    own stored close across a roll, with `rolled` saying so), or None with `reason` when no like-for-like
    move exists (a contract cannot be named, or the new contract's prior close is not stored)."""
    now = leg_contract(c, table, key, as_of, close)
    out = {"contract": now["contract"], "contract_code": now["ticker"], "prior_as_of": prior_as_of,
           "prior_close": None, "rolled": None, "reason": None}
    if now["contract"] is None:
        out["reason"] = now["reason"]
        return out
    was = leg_contract(c, table, key, prior_as_of, prior_close)
    if was["contract"] is None:
        out["reason"] = was["reason"]
        return out
    if now["ticker"] == was["ticker"]:
        out["prior_close"] = prior_close
        return out
    out["rolled"] = f"rolled from {was['contract']} to {now['contract']}"
    own = own_close(c, table, now["ticker"], prior_as_of, key)
    if own is None:
        out["reason"] = (f"no like-for-like session move: {out['rolled']} and no {now['contract']} close "
                         f"is stored for {prior_as_of}")
        return out
    out["prior_close"] = own
    return out

