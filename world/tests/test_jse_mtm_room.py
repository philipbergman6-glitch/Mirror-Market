"""South Africa room on the JSE MTM (#706): the leg names its month from `jse_mtm_prices`, and a
roll is measured on the new month's own prior mark from `jse_mtm_curve`, never another month's.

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

REPO = Path(__file__).resolve().parents[2]
MODS = REPO / "world" / "mods"
SOY = "Soybean (SAFEX)"
SUN = "Sunflower (SAFEX)"


def _db(path: Path) -> None:
    con = sqlite3.connect(path)
    con.execute("CREATE TABLE jse_mtm_prices (Date TEXT, commodity TEXT, Close REAL, Volume REAL, "
                "open_interest REAL, contract TEXT)")
    con.execute("CREATE TABLE jse_mtm_curve (Date TEXT, commodity TEXT, contract TEXT, mtm REAL)")
    con.executemany("INSERT INTO jse_mtm_prices VALUES (?,?,?,?,?,?)", [
        ("2026-11-30", SOY, 9180.0, 900.0, 5000.0, "DEC26"),
        ("2026-12-01", SOY, 9269.0, 1986.0, 5490.0, "MAR27"),
    ])
    con.executemany("INSERT INTO jse_mtm_curve VALUES (?,?,?,?)", [
        ("2026-11-30", SOY, "DEC26", 9180.0),
        ("2026-11-30", SOY, "MAR27", 9299.0),
        ("2026-11-30", SUN, "MAR27", 9400.0),  # same code, other commodity: never read for soy
        ("2026-12-01", SOY, "MAR27", 9269.0),
    ])
    con.commit()
    con.close()


def _run(code: str, db: Path, tmp: Path) -> dict:
    prelude = f"import sys, json, sqlite3; sys.path.insert(0, {str(MODS)!r}); import export_overnight as M\n"
    clean = {k: v for k, v in os.environ.items() if not k.startswith("MW_")}
    (tmp / "out" / "data").mkdir(parents=True)
    # The module reads the edition's world.json at import; these functions never use it.
    edition = {"generated_at": "2026-12-02T06:00:00Z", "markets": {}}
    (tmp / "out" / "data" / "world.json").write_text(json.dumps(edition))
    env = {**clean, "MW_DB": str(db), "MW_OUT": str(tmp / "out"), "MW_WORK": str(tmp / "work")}
    r = subprocess.run([sys.executable, "-c", prelude + code], cwd=REPO, env=env,
                       capture_output=True, text=True, timeout=180)
    assert r.returncode == 0, r.stderr[-2000:]
    return json.loads(r.stdout.strip().splitlines()[-1])


def test_the_leg_names_the_headline_month_and_a_roll_reads_that_months_own_prior_mark(tmp_path):
    db = tmp_path / "e.db"
    _db(db)
    got = _run(f"""
c = sqlite3.connect({str(db)!r})
print(json.dumps({{
    "tables": "jse_mtm_prices" in M.FUTURES_TABLES,
    "now": M.leg_contract(c, "jse_mtm_prices", {SOY!r}, "2026-12-01", 9269.0),
    "was": M.leg_contract(c, "jse_mtm_prices", {SOY!r}, "2026-11-30", 9180.0),
    "own": M.own_close(c, "jse_mtm_prices", "MAR27", "2026-11-30", {SOY!r}),
}}))
""", db, tmp_path)
    assert got["tables"]
    assert got["now"] == {"ticker": "MAR27", "month": "2027-03", "contract": "Mar 2027"}
    assert got["was"]["ticker"] == "DEC26"
    # MAR27 soy's own mark on 30 Nov (9,299), not the Dec-26 headline (9,180) nor sunflower's 9,400.
    assert got["own"] == 9299.0
