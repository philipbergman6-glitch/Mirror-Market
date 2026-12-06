"""South Africa room on the JSE MTM (#706, #737): the globe's price move reads the price block, which
names the month from `jse_mtm_prices` and measures a roll on the new month's own prior mark from
`jse_mtm_curve`, never another month's. Without that mark the move is withheld with the reason.

Exporters are imported in their own interpreter (they rebind config at import), the same way
test_prior_state.py does it.
"""
from __future__ import annotations

import json
import os
import sqlite3
import subprocess
import sys
from pathlib import Path

from pipeline import schema

REPO = Path(__file__).resolve().parents[2]
MODS = REPO / "world" / "mods"
SOY = "Soybean (SAFEX)"
SUN = "Sunflower (SAFEX)"
ZAR_USD = 0.0575
CURVE = [
    ("2026-11-30", SOY, "DEC26", 9180.0),
    ("2026-11-30", SOY, "MAR27", 9299.0),
    ("2026-11-30", SUN, "MAR27", 9400.0),  # same code, other commodity: never read for soy
    ("2026-12-01", SOY, "MAR27", 9269.0),
]


def _db(path: Path, curve=CURVE) -> None:
    con = sqlite3.connect(path)
    for ddl in (schema._CREATE_CURRENCIES, schema._CREATE_JSE_MTM_PRICES, schema._CREATE_JSE_MTM_CURVE):
        con.execute(ddl)
    for day in ("2026-11-30", "2026-12-01"):
        con.execute("INSERT INTO currencies (pair, Date, Close) VALUES ('ZAR/USD', ?, ?)", (day, ZAR_USD))
    con.executemany("INSERT INTO jse_mtm_prices (Date, commodity, Close, Volume, open_interest, contract) "
                    "VALUES (?,?,?,1,1,?)", [
                        ("2026-11-30", SOY, 9180.0, "DEC26"),
                        ("2026-12-01", SOY, 9269.0, "MAR27"),
                    ])
    con.executemany("INSERT INTO jse_mtm_curve (Date, commodity, contract, contract_month, mtm, volume, "
                    "open_interest, section) VALUES (?,?,?,'',?,1,1,'test')", curve)
    con.commit()
    con.close()


def _soy_move(db: Path, tmp: Path) -> dict:
    """export_overnight.price_moves for the South Africa room, the soybean row."""
    code = f"""
import sys, json, sqlite3
sys.path.insert(0, {str(MODS)!r})
import export_overnight as M
from app.block_builders import SiteContext
m = M.load_markets(today=M.TODAY)["south_africa"]
moves, venues = M.price_moves({{"south_africa": m}}, SiteContext(conn=sqlite3.connect({str(db)!r}), today=M.TODAY))
print(json.dumps({{"venues": venues, "soy": next(r for r in moves if r["key"] == {SOY!r})}}))
"""
    clean = {k: v for k, v in os.environ.items() if not k.startswith("MW_")}
    (tmp / "out" / "data").mkdir(parents=True)
    edition = {"generated_at": "2026-12-02T06:00:00Z", "markets": {"south_africa": {
        "iso": "ZAF", "name": "South Africa", "venue": "JSE",
        "blocks": {"price": {"kind": "board_mtm", "kind_label": "JSE MTM", "data": {"legs": []}}},
    }}}
    (tmp / "out" / "data" / "world.json").write_text(json.dumps(edition))
    env = {**clean, "MW_DB": str(db), "MW_OUT": str(tmp / "out"), "MW_WORK": str(tmp / "work")}
    r = subprocess.run([sys.executable, "-c", code], cwd=REPO, env=env,
                       capture_output=True, text=True, timeout=180)
    assert r.returncode == 0, r.stderr[-2000:]
    got = json.loads(r.stdout.strip().splitlines()[-1])
    assert [v["state"] for v in got["venues"]] == ["ok"], got["venues"]
    return got["soy"]


def test_the_globe_names_the_headline_month_and_moves_on_that_months_own_prior_mark(tmp_path):
    db = tmp_path / "e.db"
    _db(db)
    soy = _soy_move(db, tmp_path)
    assert (soy["contract"], soy["contract_code"]) == ("Mar 2027", "MAR27")
    # MAR27 soy's own mark on 30 Nov (9,299), not the Dec-26 headline (9,180) nor sunflower's 9,400.
    assert (soy["prior_as_of"], soy["prior_home_value"]) == ("2026-11-30", 9299.0)
    assert soy["home_chg_pct"] == (9269 - 9299) / 9299 * 100
    assert abs(soy["usd_chg"] - (9269 - 9299) * ZAR_USD) < 1e-9
    assert soy["move_notes"] == ["session move: rolled from Dec 2026 to Mar 2027, measured on Mar 2027 both days"]
    assert soy["reason"] is None


def test_without_the_new_months_prior_mark_the_globe_withholds_the_move_with_the_reason(tmp_path):
    db = tmp_path / "e.db"
    _db(db, curve=[r for r in CURVE if r[:3] != ("2026-11-30", SOY, "MAR27")])
    soy = _soy_move(db, tmp_path)
    assert soy["chg_pct"] is None and soy["usd_chg"] is None
    assert soy["reason"] == ("no like-for-like session move: rolled from Dec 2026 to Mar 2027 and no "
                             "Mar 2027 close is stored for 2026-11-30")
