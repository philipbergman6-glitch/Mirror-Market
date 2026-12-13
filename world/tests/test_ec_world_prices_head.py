"""The EC world-prices workbook in the landed and blacksea mods (#834).

World-edition run 49110562356 (13 Dec 2026) failed both mods:

1. The Commission inserted an empty row 1 in the `Data` sheet: the block title `Soyabeans prices - $/t` moved
   to row 2 and the column headers to row 3. Both mods read fixed rows 1-2. The header row is now located by
   content (fetchers.ec_oilseeds.locate_header_row), hard-failing when it is absent or ambiguous.
2. The landing page answered 429: each mod resolved it, then the download resolved it again. The resolved
   link is now kept for the process, so one mod run reads the landing page once.

The workbook is built here in the live file's shape (rows 1-6 of `Data` and the `Graphs` update stamp as
downloaded from CIRCABC on 13 Dec 2026). Each mod runs in its own interpreter with `requests.get` stubbed.
"""
from __future__ import annotations

import io
import json
import os
import subprocess
import sys
from datetime import datetime
from pathlib import Path

import openpyxl
import pytest

REPO = Path(__file__).resolve().parents[2]
MODS = REPO / "world" / "mods"

GUID = "2ddd7dcd-dff1-41b5-94b9-6cd207181a3c"
LANDING_URL = ("https://agriculture.ec.europa.eu/data-and-analysis/markets/overviews/"
               "market-observatories/crops/oilseeds-and-protein-crops_en")
LANDING = (f'<p><a href="https://circabc.europa.eu/sd/a/{GUID}/oliseeds-world-prices.xlsx">'
           "World oilseed prices</a></p>")
DOWNLOAD = f"https://circabc.europa.eu/rest/download/{GUID}"

SOY = ["Soyabeans - Argentina, Up River", "Soyabeans - Brazil, Paranagua", "Soyabeans - US Gulf",
       "Soyabeans - Ukraine"]
REST = ["Rapeseed - Australia", "Rapeseed - Canada", "Rapeseed - EU Moselle", "Rapeseed - Ukraine",
        "Sunflowerseed - EU Bordeaux", "Sunflowerseed - Ukraine"]
BLOCKS = [(1, "Soyabeans prices - $/t"), (5, "Rapeseed prices - $/t"), (9, "Sunflowerseed prices - $/t"),
          (14, "Soyabeans prices - €/t"), (18, "Rapeseed prices - €/t"), (22, "Sunflowerseed - €/t")]
HEADER = ["Wednesday", *SOY, *REST, None, "Exchange rate: Spot, ECB reference - U.S. Dollar/Euro", None,
          *SOY, *REST]
ROWS = [  # USD block as published; the EUR block is USD / rate (the values are not under test here)
    (datetime(2026, 12, 9), [491.81, 493.28, 511.29, 415, 519.69, 583.91, 555.62, 525, 667.01, 445], 1.088),
    (datetime(2026, 12, 2), [494.29, 503.85, 512.67, 430, 524.09, 590.41, 586.67, 525, 675.46, 455], 1.0856),
    (datetime(2026, 11, 25), [486.49, 501.18, 500.82, 430, 521.94, 586.05, 587.88, 525, 699.88, 495], 1.0935),
]


def workbook(*, empty_rows: int = 1) -> bytes:
    """The live layout: `empty_rows` blank rows, the block-title row, the header row, then the weeks."""
    wb = openpyxl.Workbook()
    graphs = wb.active
    graphs.title = "Graphs"
    graphs.append(["World export prices FOB"])
    graphs.append(["Update:", datetime(2026, 12, 10)])
    data = wb.create_sheet("Data")
    for _ in range(empty_rows):
        data.append([None] * len(HEADER))
    blocks = [None] * len(HEADER)
    for i, title in BLOCKS:
        blocks[i] = title
    data.append(blocks)
    data.append(HEADER)
    for day, usd, rate in ROWS:
        data.append([day, *usd, None, rate, None, *(round(v / rate, 4) for v in usd)])
    buf = io.BytesIO()
    wb.save(buf)
    return buf.getvalue()


STUB = """
import json, sys
import requests as _rq
import fetchers.ec_oilseeds as EC
CALLS = []
class Resp:
    def __init__(self, body):
        self.status_code = 200
        self.text = body if isinstance(body, str) else ""
        self.content = body if isinstance(body, bytes) else body.encode()
        self.headers = {}
    def raise_for_status(self): pass
def get(url, **kw):
    CALLS.append(url)
    if url == EC.EC_OILSEEDS_LANDING_URL: return Resp(LANDING)
    if url == DOWNLOAD: return Resp(WORKBOOK)
    raise AssertionError(f"unexpected fetch {url}")
_rq.get = get
"""


def run_mod(tmp_path: Path, module: str, code: str, wb: bytes) -> dict:
    db = tmp_path / "e.db"
    db.touch()
    env = {k: v for k, v in os.environ.items() if not k.startswith("MW_")}
    env.update(MW_DB=str(db), MW_OUT=str(tmp_path / "out"), MW_WORK=str(tmp_path / "work"))
    (tmp_path / "wb.xlsx").write_bytes(wb)
    prelude = (f"import sys; sys.path.insert(0, {str(MODS)!r})\n"
               f"from pathlib import Path\nWORKBOOK = Path({str(tmp_path / 'wb.xlsx')!r}).read_bytes()\n"
               f"LANDING = {LANDING!r}; DOWNLOAD = {DOWNLOAD!r}\n"
               + STUB + f"import {module} as M\n")
    r = subprocess.run([sys.executable, "-c", prelude + code], cwd=REPO, env=env,
                       capture_output=True, text=True, timeout=120)
    assert r.returncode == 0, r.stderr[-3000:]
    return json.loads(r.stdout.strip().splitlines()[-1])


BLACKSEA = """
from datetime import date
M.TODAY = date(2026, 12, 13)
out = M.build()
print(json.dumps({"state": out["state"], "week": out.get("week"), "usd_t": out.get("usd_t"),
                  "url": out["source"]["url"], "calls": CALLS}))
"""

LANDED = """
ec = M.ec_fob()
print(json.dumps({"week": ec["week"].isoformat(), "update": ec["update"].isoformat(), "url": ec["url"],
                  "usd": {o: v["usd_t"] for o, v in ec["by_origin"].items()}, "calls": CALLS}))
"""


def test_blacksea_reads_the_live_layout_with_one_landing_read(tmp_path):
    got = run_mod(tmp_path, "export_blacksea", BLACKSEA, workbook())
    assert got["state"] == "ok", got
    assert (got["week"], got["usd_t"], got["url"]) == ("2026-12-09", 415, DOWNLOAD)
    assert got["calls"] == [LANDING_URL, DOWNLOAD]


def test_landed_reads_the_live_layout_with_one_landing_read(tmp_path):
    got = run_mod(tmp_path, "export_landed", LANDED, workbook())
    assert (got["week"], got["update"], got["url"]) == ("2026-12-09", "2026-12-10", DOWNLOAD)
    assert got["usd"] == {"us_gulf": 511.29, "ar_up_river": 491.81, "br_paranagua": 493.28, "ua": 415}
    assert got["calls"] == [LANDING_URL, DOWNLOAD]


@pytest.mark.parametrize("module,code", [("export_blacksea", BLACKSEA), ("export_landed", LANDED)])
def test_the_pre_13_dec_layout_still_reads(tmp_path, module, code):
    """The file as it was before 13 Dec (block titles on row 1, headers on row 2)."""
    got = run_mod(tmp_path, module, code, workbook(empty_rows=0))
    assert got["week"] == "2026-12-09"
