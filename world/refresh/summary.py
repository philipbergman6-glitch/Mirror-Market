"""Before/after facts of an edition refresh: python3 refresh/summary.py <before-data-dir> <after-data-dir>

Reads only the published JSON files. Prints the edition date, the CBOT soybean close and session, the
landed freight issue and expiry, and every data file's generated_at. Never computes a market number.
"""
from __future__ import annotations

import json
import sys
from pathlib import Path


def load(d: Path, name: str) -> dict:
    p = d / f"{name}.json"
    return json.loads(p.read_text()) if p.exists() else {}


def facts(d: Path) -> dict:
    w = load(d, "world")
    head = (((w.get("markets") or {}).get("cbot") or {}).get("blocks") or {}).get("price", {}).get("data", {}) or {}
    head = head.get("headline") or {}
    fr = load(d, "landed").get("freight") or {}
    ov = load(d, "overnight").get("edition") or {}
    cal = load(d, "calendar")
    return {
        "edition (world generated_at)": w.get("generated_at"),
        "CBOT soybeans close": (f"{head.get('home_value')} {head.get('home_unit')} "
                                f"({head.get('usd_mt') and round(head['usd_mt'], 2)} USD/MT)"),
        "CBOT session": head.get("as_of"),
        "landed freight issue": fr.get("issue_date"),
        "landed freight window": f"{fr.get('window_start')} to {fr.get('window_end')}",
        "landed freight expires": fr.get("expires_on"),
        "overnight compares": f"{ov.get('date')} vs {ov.get('prior_date')}",
        "calendar as of": cal.get("as_of"),
    }


def gens(d: Path) -> dict:
    out = {}
    for p in sorted(d.glob("*.json")):
        try:
            out[p.stem] = (json.loads(p.read_text()) or {}).get("generated_at")
        except json.JSONDecodeError:
            out[p.stem] = "UNPARSEABLE"
    return out


before, after = Path(sys.argv[1]), Path(sys.argv[2])
fb, fa = facts(before), facts(after)
w = max(len(k) for k in fb)
print(f"{'':{w}}  {'BEFORE':34}  AFTER")
for k in fb:
    print(f"{k:{w}}  {str(fb[k]):34}  {fa[k]}")
gb, ga = gens(before), gens(after)
print("\ndata file generated_at (before -> after)")
for k in sorted(set(gb) | set(ga)):
    mark = "" if gb.get(k) != ga.get(k) else "   (unchanged)"
    print(f"  {k:16} {str(gb.get(k))[:19]:19} -> {str(ga.get(k))[:19]}{mark}")
