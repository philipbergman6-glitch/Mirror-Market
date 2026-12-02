"""Layer 37 (MATIF) runs ungated in Mirror World: no run_if, no environment switch, no licence text.

PR #703 made MATIF a public layer (owner rule: no licence gating). These fail if a gate comes back,
in the refresh path (E.refresh("matif")) or on the page (world/app.js).

The refresh runs in its own interpreter from the repo root, exactly as world.build runs an exporter
(_edition rebinds config.DB_PATH at import). main._run_scraper_layer is stubbed, so nothing fetches.
"""
from __future__ import annotations

import json
import os
import re
import sqlite3
import subprocess
import sys
from pathlib import Path

REPO = Path(__file__).resolve().parents[2]
MODS = REPO / "world" / "mods"

PROBE = """
import json, os, sys
sys.path.insert(0, {mods!r})
import _edition as E
import main
seen = {{}}
def stub(key, label, desc, **kw):
    seen.update(key=key, desc=desc, kwargs=sorted(kw), env=sorted(k for k in os.environ if "MATIF" in k))
    return True
main._run_scraper_layer = stub
before = sorted(k for k in os.environ if "MATIF" in k)
out = E.refresh("matif")
print(json.dumps({{"out": out, "seen": seen, "before": before}}))
"""


def test_the_matif_refresh_is_main_pys_call_with_no_gate(tmp_path):
    db = tmp_path / "e.db"
    sqlite3.connect(db).close()
    env = {k: v for k, v in os.environ.items() if not k.startswith("MW_") and "MATIF" not in k}
    env.update(MW_DB=str(db), MW_OUT=str(tmp_path / "out"), MW_WORK=str(tmp_path / "work"))
    r = subprocess.run([sys.executable, "-c", PROBE.format(mods=str(MODS))], cwd=REPO, env=env,
                       capture_output=True, text=True, timeout=120)
    assert r.returncode == 0, r.stderr
    got = json.loads(r.stdout.splitlines()[-1])
    assert got["out"] == {"matif": True}
    seen = got["seen"]
    assert seen["key"] == "matif"
    assert "run_if" not in seen["kwargs"] and "skip_msg" not in seen["kwargs"]
    assert seen["env"] == got["before"] == [], "a MATIF environment switch was set for the refresh"
    assert "private" not in seen["desc"].lower()


def test_main_names_no_gate_for_matif():
    import main

    assert "matif" not in main.SCRAPER_LAYER_RUN_IF


def test_no_world_source_reopens_or_mentions_a_matif_gate():
    pattern = re.compile(r"MATIF_FETCH_ENV|MATIF_PRIVATE_FETCH|matifGateOnly|MATIF delayed data is licensed")
    sources = [*sorted((REPO / "world").glob("*.py")), *sorted(MODS.glob("*.py")),
               REPO / "world" / "app.js", *sorted(MODS.glob("*.js"))]
    hits = [f"{p.relative_to(REPO)}:{n}" for p in sources
            for n, line in enumerate(p.read_text(encoding="utf-8").splitlines(), 1) if pattern.search(line)]
    assert hits == []
