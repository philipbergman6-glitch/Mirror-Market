"""BCR's weekly core-zone PDF is found whatever re-post suffix BCR puts on its name, and proven by its own stamp.

4 Dec 2026: the listing linked only gea_998_2026_12_03_v2.pdf (#761). 10 Dec 2026: gea_999_2026_12_10_ok.pdf, and
the argentina mod failed every world-edition run with "layout changed" (#835). BCR's suffix is a free word, so it is
no longer whitelisted. What makes the file the weekly report is the name gea_<n>_<yyyy>_<mm>_<dd> and, once read,
the PDF's own "Semana al <date>" stamp equal to that date; anything else hard-fails.

Fixture: the live listing (fetched 13 Dec 2026), trimmed to its article intro block, verbatim. The stamp text is the
live gea_999 PDF's, as pypdf extracts it. The exporter runs in its own interpreter (_edition rebinds config.DB_PATH at
import); nothing here opens the network.
"""
from __future__ import annotations

import json
import os
import sqlite3
import subprocess
import sys
from pathlib import Path

import pytest

REPO = Path(__file__).resolve().parents[2]
MODS = REPO / "world" / "mods"
LISTING = Path(__file__).resolve().parent / "fixtures" / "bcr_weekly_2026-12-13.html"
STAMP_999 = "Semana al 10 de diciembre de 2026 – N° 999 AÑO XX"

HREFS = {
    "https://www.bcr.com.ar/sites/default/files/2026-12/gea_999_2026_12_10_ok.pdf": True,
    "https://www.bcr.com.ar/sites/default/files/2026-12/gea_998_2026_12_03_v2.pdf": True,
    "https://www.bcr.com.ar/sites/default/files/2026-11/gea_997_2026_11_26.pdf": True,
    "/sites/default/files/2026-11/gea_996_2026_11_19_v12.pdf": True,
    "/sites/default/files/2026-12/gea_998_2026_12_03_final.pdf": True,
    "/sites/default/files/2026-12/gea_998_2026_12_03_v2.pdf.zip": False,
    "/sites/default/files/2026-12/gea_998_2026_12_03_v2_ok.pdf": False,
    "/sites/default/files/2026-12/gea_998_2026_12_03_.pdf": False,
    "/sites/default/files/2026-12/gea_998_2026_12_03 copia.pdf": False,
    "/sites/default/files/2026-12/informe_mensual_2026_12.pdf": False,
}


@pytest.fixture
def run(tmp_path: Path):
    db = tmp_path / "e.db"
    sqlite3.connect(db).close()
    env = {**os.environ, "MW_DB": str(db), "MW_OUT": str(tmp_path / "out"), "MW_WORK": str(tmp_path / "work")}

    def _run(body: str) -> subprocess.CompletedProcess:
        code = f"import sys, json; sys.path.insert(0, {str(MODS)!r}); import export_argentina as M\n{body}"
        return subprocess.run([sys.executable, "-c", code], cwd=REPO, capture_output=True, text=True, env=env)

    return _run


def last_json(p: subprocess.CompletedProcess):
    assert p.returncode == 0, p.stderr
    return json.loads(p.stdout.strip().splitlines()[-1])


def test_weekly_pdf_pattern_accepts_one_repost_suffix_word_and_nothing_else(run):
    p = run(f"print(json.dumps({{h: bool(M.BCR_WK_PDF.search(h)) for h in {list(HREFS)!r}}}))")
    assert last_json(p) == HREFS


def test_live_listing_resolves_the_ok_suffixed_pdf_and_its_named_week(run):
    p = run(f"u, d = M.bcr_weekly_link(open({str(LISTING)!r}, 'rb').read()); print(json.dumps([u, d.isoformat()]))")
    assert last_json(p) == ["https://www.bcr.com.ar/sites/default/files/2026-12/gea_999_2026_12_10_ok.pdf",
                            "2026-12-10"]


def test_listing_with_no_weekly_pdf_link_hard_fails(run):
    p = run(f"M.bcr_weekly_link(open({str(LISTING)!r}, 'rb').read().replace(b'gea_999', b'resumen_999'))")
    assert p.returncode != 0
    assert "ScraperShapeError" in p.stderr and "layout changed" in p.stderr


def test_listing_with_two_different_weekly_pdfs_hard_fails(run):
    p = run(f"html = open({str(LISTING)!r}, 'rb').read(); "
            "extra = b'<a href=\"/sites/default/files/2026-12/gea_998_2026_12_03_v2.pdf\">x</a>'; "
            "M.bcr_weekly_link(html.replace(b'</body>', extra + b'</body>'))")
    assert p.returncode != 0
    assert "ScraperShapeError" in p.stderr and "2 different" in p.stderr


def test_pdf_stamp_equal_to_the_named_week_is_the_week(run):
    p = run(f"import datetime as dt; print(json.dumps(M.bcr_weekly_week({STAMP_999!r}, dt.date(2026, 12, 10))"
            ".isoformat()))")
    assert last_json(p) == "2026-12-10"


@pytest.mark.parametrize("text, why", [
    (STAMP_999.replace("10 de", "3 de"), "named 2026-12-10"),
    ("Informe mensual de diciembre", "no 'Semana al' stamp"),
])
def test_pdf_whose_stamp_is_missing_or_another_week_hard_fails(run, text, why):
    p = run(f"import datetime as dt; M.bcr_weekly_week({text!r}, dt.date(2026, 12, 10))")
    assert p.returncode != 0
    assert "ScraperShapeError" in p.stderr and why in p.stderr
