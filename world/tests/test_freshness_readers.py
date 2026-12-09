"""#775: the world exporters read data_freshness capped to the rows the edition DB holds.

The edition DB is an R2-restored seed under the committed CSVs, so a run that fails smoke can leave
a freshness row (run B) ahead of the rows the seed holds (run A) — #756's skew. Each case builds that
DB and imports the exporter in its own interpreter from the repo root, as world.build runs it.
Nothing here opens the network.
"""
from __future__ import annotations

import json
import os
import sqlite3
import subprocess
import sys
from pathlib import Path

import pytest

from pipeline import schema

REPO = Path(__file__).resolve().parents[2]
MODS = REPO / "world" / "mods"


@pytest.fixture
def env(tmp_path: Path) -> dict[str, str]:
    """An edition DB with run B's fred row (12-08) over seed A's FRED rows (through 12-01)."""
    db = tmp_path / "e.db"
    conn = sqlite3.connect(db)
    for ddl in schema.ALL_SCHEMAS:
        conn.execute(ddl)
    conn.executemany(
        "INSERT INTO economic (series_name, Date, value) VALUES ('US Dollar Index', ?, ?)",
        [("2026-11-30", 120.0), ("2026-12-01", 121.0)],
    )
    conn.execute(
        "INSERT INTO data_freshness (layer_name, last_success, last_attempt, rows_fetched, status, "
        "observed_at) VALUES ('fred', '2026-12-08 21:00:00', '2026-12-08 21:00:00', 2, 'success', "
        "'2026-12-08')"
    )
    conn.commit()
    conn.close()
    out = tmp_path / "out"
    (out / "data").mkdir(parents=True)
    (out / "data" / "world.json").write_text(json.dumps({"generated_at": "2026-12-09T06:00:00+00:00"}))
    return {"MW_DB": str(db), "MW_OUT": str(out), "MW_WORK": str(tmp_path / "work")}


def run(module: str, code: str, env: dict[str, str]) -> object:
    prelude = f"import sys, json; sys.path.insert(0, {str(MODS)!r}); import {module} as M\n"
    clean = {k: v for k, v in os.environ.items() if not k.startswith("MW_")}
    r = subprocess.run([sys.executable, "-c", prelude + code], cwd=REPO, env={**clean, **env},
                       capture_output=True, text=True, timeout=180)
    assert r.returncode == 0, r.stderr[-2000:]
    return json.loads(r.stdout.strip().splitlines()[-1])


def test_spreads_dates_its_edition_and_the_fred_layer_by_the_rows_held(env):
    """Before #775: edition 2026-12-08 and 'the FRED layer last succeeded 2026-12-08' over rows to 12-01."""
    got = run("export_spreads", "print(json.dumps([M.EDITION.isoformat(), M._freshness('fred')]))", env)

    assert got == ["2026-12-01", {
        "last_success": "2026-12-01", "last_attempt": "2026-12-08 21:00:00", "status": "success",
        "observed_at": "2026-12-01",
        "freshness_cap": "clipped: observed 2026-12-08 but the rows held end 2026-12-01",
    }]


def test_overnight_health_grades_the_capped_edition_row(env):
    """Before #775 it graded the committed CSV's row; now the edition DB's, capped.

    Capped to 12-01, FRED's last good is 8 days before the 12-09 edition, past its budget, so it is
    reported, not passed as fresh on run B's stamp.
    """
    got = run("export_overnight", "print(json.dumps(M.health()))", env)

    assert [(h["layer"], h["verdict"], h["last_success"], h["observed_at"]) for h in got] == [
        ("fred", "past_budget", "2026-12-01", "2026-12-01")]
