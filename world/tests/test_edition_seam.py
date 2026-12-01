"""mods/_edition.py under world.build: paths from MW_DB / MW_OUT / MW_WORK, and --no-refresh.

_edition rebinds config.DB_PATH at import, so each case runs in its own interpreter from the repo
root, exactly as world.build runs an exporter. Nothing here opens the network.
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


def run(code: str, env: dict[str, str], *argv: str) -> subprocess.CompletedProcess:
    prelude = f"import sys; sys.path.insert(0, {str(MODS)!r}); import _edition as E\n"
    clean = {k: v for k, v in os.environ.items() if not k.startswith("MW_")}
    return subprocess.run([sys.executable, "-c", prelude + code, *argv], cwd=REPO, env={**clean, **env},
                          capture_output=True, text=True, timeout=120)


def test_paths_come_from_the_environment_and_write_lands_in_out_data(tmp_path):
    db = tmp_path / "e.db"
    sqlite3.connect(db).close()
    env = {"MW_DB": str(db), "MW_OUT": str(tmp_path / "out"), "MW_WORK": str(tmp_path / "work")}
    r = run("import config, json\n"
            "E.write('probe', {'state': 'ok'})\n"
            "print(json.dumps([str(E.DB), config.DB_PATH, str(E.DATA), str(E.WORK)]))", env)
    assert r.returncode == 0, r.stderr
    assert json.loads(r.stdout.splitlines()[-1]) == [
        str(db.resolve()), str(db.resolve()), str((tmp_path / "out" / "data").resolve()),
        str((tmp_path / "work").resolve())]
    assert json.loads((tmp_path / "out" / "data" / "probe.json").read_text())["state"] == "ok"


def test_a_missing_edition_db_hard_fails_and_creates_nothing(tmp_path):
    db = tmp_path / "nope.db"
    r = run("print('imported')", {"MW_DB": str(db), "MW_OUT": str(tmp_path), "MW_WORK": str(tmp_path)})
    assert r.returncode != 0
    assert "no edition DB" in r.stderr
    assert not db.exists()


def test_refresh_under_no_refresh_raises_before_touching_the_db(tmp_path):
    db = tmp_path / "e.db"
    sqlite3.connect(db).close()
    r = run("E.refresh('prices')", {"MW_DB": str(db), "MW_OUT": str(tmp_path), "MW_WORK": str(tmp_path)},
            "--no-refresh")
    assert r.returncode != 0
    assert "under --no-refresh" in r.stderr


def test_half_a_build_environment_is_refused(tmp_path):
    db = tmp_path / "e.db"
    sqlite3.connect(db).close()
    r = run("print('imported')", {"MW_DB": str(db), "MW_OUT": str(tmp_path)})
    assert r.returncode != 0
    assert "set all of MW_DB, MW_OUT, MW_WORK or none" in r.stderr
