"""Name the listed contract behind every continuous-series price leg in data/world.json.

    cd ~/Documents/Coding_Projects/Mirror-Market && .venv/bin/python <worktree>/mods/export_contracts.py

For each market price leg (markets.*.blocks.price.data.legs) it looks for the one listed contract
that printed exactly that close on the leg's as_of date, in the edition DB (opened read-only):
  CBOT  -> contract_bars      (commodity, ticker, contract_month, Date, Close)
  DCE   -> dce_contract_bars  (commodity, contract, delivery_month, Date, Close)
  SAFEX -> jse_mtm_prices     (Date, commodity, Close, contract) — the JSE MTM headline month (Layer 18b);
           safex_prices (Grain SA last traded, Layer 18) stays mapped as the fallback table
Exactly one match names the contract. Zero or several matches give contract null with the reason:
the leg is never guessed onto a month. Legs that are not exchange futures are listed as not_listed.
"""
from __future__ import annotations

import json
import sqlite3
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent))
import _edition as E  # noqa: E402

MON = ["Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"]
JSE = {m.upper(): i + 1 for i, m in enumerate(MON)}

# Which stored contract table backs each market's legs. Markets absent here quote no listed contract.
SOURCE = {"cbot": "cbot", "dalian": "dce", "south_africa": "jse_mtm"}


def label_ym(year: int, month: int) -> str:
    return f"{MON[month - 1]}-{year % 100:02d}"


def cbot(con, leg):
    rows = con.execute(
        "SELECT ticker, contract_month FROM contract_bars WHERE commodity = ? AND substr(Date, 1, 10) = ? "
        "AND Close = ?",
        (leg["key"], leg["as_of"], leg["home_value"]),
    ).fetchall()
    return [{"code": t.split(".")[0], "label": label_ym(int(m[:4]), int(m[5:7])), "month": m[:7]} for t, m in rows]


def dce(con, leg):
    rows = con.execute(
        "SELECT contract, delivery_month FROM dce_contract_bars WHERE commodity = ? AND substr(Date, 1, 10) = ? "
        "AND Close = ?",
        (leg["key"], leg["as_of"], leg["home_value"]),
    ).fetchall()
    return [{"code": c, "label": label_ym(int(m[:4]), int(m[5:7])), "month": m[:7]} for c, m in rows]


def _jse_coded(table, con, leg):
    """Tables that store the JSE MMMYY contract code on the price row itself."""
    rows = con.execute(
        f"SELECT contract FROM {table} WHERE commodity = ? AND substr(Date, 1, 10) = ? AND Close = ?",
        (leg["key"], leg["as_of"], leg["home_value"]),
    ).fetchall()
    out = []
    for (c,) in rows:
        if not c or len(c) != 5 or c[:3].upper() not in JSE or not c[3:].isdigit():
            raise ValueError(f"SAFEX contract code not in JSE MMMYY form: {c!r} ({leg['key']} {leg['as_of']})")
        y, m = 2000 + int(c[3:]), JSE[c[:3].upper()]
        out.append({"code": c, "label": label_ym(y, m), "month": f"{y}-{m:02d}"})
    return out


def safex(con, leg):
    return _jse_coded("safex_prices", con, leg)


def jse_mtm(con, leg):
    return _jse_coded("jse_mtm_prices", con, leg)


TABLE = {"cbot": ("contract_bars", cbot), "dce": ("dce_contract_bars", dce), "safex": ("safex_prices", safex),
         "jse_mtm": ("jse_mtm_prices", jse_mtm)}


def main() -> None:
    world = json.loads((E.DATA / "world.json").read_text())
    con = sqlite3.connect(f"file:{E.DB}?mode=ro", uri=True)
    have = {r[0] for r in con.execute("SELECT name FROM sqlite_master WHERE type = 'table'")}
    legs_out: dict[str, dict] = {}
    for slug, market in world["markets"].items():
        pb = market["blocks"]["price"]
        if pb.get("state") != "ok":
            continue
        src = SOURCE.get(slug)
        per = {}
        for leg in pb["data"]["legs"]:
            key = leg["key"]
            if src is None:
                per[key] = {"status": "not_listed", "contract": None,
                            "reason": "not an exchange futures price: no listed contract behind it"}
                continue
            table, find = TABLE[src]
            if table not in have:
                raise SystemExit(f"edition DB has no {table} table")
            if leg.get("home_value") is None or not leg.get("as_of"):
                per[key] = {"status": "unmatched", "contract": None,
                            "reason": "leg has no home close or no date to match"}
                continue
            hits = find(con, leg)
            base = {"table": table, "as_of": leg["as_of"], "close": leg["home_value"]}
            if len(hits) == 1:
                per[key] = {"status": "matched", "contract": hits[0], **base}
            elif not hits:
                known = con.execute(f"SELECT COUNT(*) FROM {table} WHERE commodity = ?", (key,)).fetchone()[0]
                why = (f"no listed {key} contract closed at {leg['home_value']} on {leg['as_of']}" if known
                       else f"no named-contract history is stored for {key}")
                per[key] = {"status": "unmatched", "contract": None, "reason": why, **base}
            else:
                per[key] = {"status": "unmatched", "contract": None,
                            "reason": f"{len(hits)} contracts closed at {leg['home_value']} on {leg['as_of']} "
                                      f"({', '.join(h['code'] for h in hits)}): not guessed", **base}
        legs_out[slug] = per
    con.close()
    E.write("contracts", {
        "edition_generated_at": world["generated_at"],
        "rule": "A leg names a contract only when exactly one listed contract printed that exact close "
                "on the leg's own date.",
        "markets": legs_out,
    })


if __name__ == "__main__":
    main()
