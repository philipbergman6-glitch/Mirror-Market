"""BCR's weekly core-zone PDF link is found when BCR re-posts it with a _v<k> suffix.

4 Dec 2026 onward: the listing linked only gea_998_2026_12_03_v2.pdf, the old pattern required the name
to end in the date, and the argentina mod failed every world-edition run with "layout changed".

The exporter's pattern is read in its own interpreter (_edition rebinds config.DB_PATH at import).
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

HREFS = {
    "https://www.bcr.com.ar/sites/default/files/2026-12/gea_998_2026_12_03_v2.pdf": True,
    "https://www.bcr.com.ar/sites/default/files/2026-11/gea_997_2026_11_26.pdf": True,
    "/sites/default/files/2026-11/gea_996_2026_11_19_v12.pdf": True,
    "/sites/default/files/2026-12/gea_998_2026_12_03_v2.pdf.zip": False,
    "/sites/default/files/2026-12/gea_998_2026_12_03_final.pdf": False,
    "/sites/default/files/2026-12/informe_mensual_2026_12.pdf": False,
}


def test_weekly_pdf_pattern_accepts_a_reposted_version_and_nothing_else(tmp_path: Path):
    db = tmp_path / "e.db"
    sqlite3.connect(db).close()
    env = {**os.environ, "MW_DB": str(db), "MW_OUT": str(tmp_path / "out"), "MW_WORK": str(tmp_path / "work")}
    code = (
        f"import sys, json; sys.path.insert(0, {str(MODS)!r}); import export_argentina as m; "
        f"print(json.dumps({{h: bool(m.BCR_WK_PDF.search(h)) for h in {list(HREFS)!r}}}))"
    )
    out = subprocess.run([sys.executable, "-c", code], cwd=REPO, capture_output=True, text=True, check=True, env=env)
    assert json.loads(out.stdout.strip().splitlines()[-1]) == HREFS
