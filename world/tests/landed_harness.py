"""Runs the real landed exporter in its own interpreter with every network read answered from saved files.

The exporter is run from the repo root (mods/_edition.py requires it) with MW_* pointing at tmp dirs.
`requests.get` answers:
  - World Perspectives' listing page: `listing` (the real page of 3 Dec 2026 by default; None = unreachable),
  - an article page: the saved article for that URL (`articles`; a None file = unreachable), else 404,
  - a dated PDF URL: a PDF for the URLs in `wp_pdfs`, else 404. Its text is the issue date the URL
    names plus the real 19 Nov 2026 "Grain Vessel Market Indications" table,
  - the Shanghai CDFI endpoint: `cdfi` (the real 3 Dec 2026 JSON by default; None = unreachable).
The EC block is the real 25 Nov file's soy row; USGC, GTR, BPI and every DB read are stubbed. Nothing
opens the network.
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
FIX = Path(__file__).resolve().parent / "fixtures"
WP_PDF = "https://worldperspectives.com/storage/media/transportation-perspectives-{}.pdf"
WP_19NOV = WP_PDF.format("19nov2026")
LISTING = (FIX / "wp_transportation_listing_2026-12-03.html").read_text(encoding="utf-8")
CDFI = (FIX / "sse_cdfi_2026-12-03.json").read_text(encoding="utf-8")
ARTICLES = {
    "https://worldperspectives.com/articles/transportation-perspectives-12-november": "wp_article_12nov2026.html",
    "https://worldperspectives.com/articles/transportation-perspectives-19-november": "wp_article_19nov2026.html",
}

FAKE = """
import re as _re
from datetime import datetime as _dt
import requests as _rq
FIX = Path(FIX_DIR)
TABLE = (FIX / "wp_19nov2026_grain_vessel_table.txt").read_text(encoding="utf-8")
class Resp:
    def __init__(self, code, body=""):
        self.status_code = code
        self.text = body if isinstance(body, str) else body.decode()
        self.content = body if isinstance(body, bytes) else body.encode()
    def json(self): return json.loads(self.text)
    def raise_for_status(self):
        if self.status_code >= 400: raise _rq.HTTPError(f"{self.status_code} Client Error")
def get(url, **kw):
    if url == M.WP_LIST:
        if LISTING is None: raise _rq.ConnectionError("stub: listing unreachable")
        return Resp(200, LISTING)
    if url.startswith("https://worldperspectives.com/articles/"):
        if url in ARTICLES and ARTICLES[url] is None: raise _rq.ConnectionError("stub: article unreachable")
        name = ARTICLES.get(url)
        return Resp(200, (FIX / name).read_text(encoding="utf-8")) if name else Resp(404)
    if url.startswith("https://worldperspectives.com/storage/media/"):
        return Resp(200, b"%PDF-stub") if url in WP_PDFS else Resp(404)
    if url == M.CDFI_URL:
        if CDFI is None: raise _rq.ConnectionError("stub: CDFI unreachable")
        return Resp(200, CDFI)
    raise AssertionError(f"unexpected fetch {url}")
M.requests.get = get
def _pdf_text(content, url):
    m = _re.search(r"-(\\d{1,2})([a-z]{3})(\\d{4})(?:v\\d)?\\.pdf$", url)
    d = _dt.strptime(f"{m.group(1)} {m.group(2)} {m.group(3)}", "%d %b %Y").date()
    return f"Transportation Perspectives\\n{d.day} {d:%B} {d.year}\\n" + TABLE
M._pdf_text = _pdf_text
EC_URL = "https://circabc.europa.eu/sd/a/2ddd7dcd-dff1-41b5-94b9-6cd207181a3c/oliseeds-world-prices.xlsx"
def col(name, v):
    return {"column": f"Soyabeans - {name}", "usd_t": v, "reason": None, "prev_week": None, "prev_usd_t": None}
M.ec_fob = lambda: {"url": EC_URL, "retrieved_at": M.NOW, "update": date(2026, 11, 26), "week": date(2026, 11, 25),
    "snippet": "stub", "publisher": "European Commission", "max_age_days": 21,
    "by_origin": {"us_gulf": col("US Gulf", 500.82), "ar_up_river": col("Argentina, Up River", 486.49),
                  "br_paranagua": col("Brazil, Paranagua", 501.18), "ua": col("Ukraine", 430.0)}}
def usgc(issue_date, wp):
    if not USGC_OK: raise AssertionError("USGC compared against a withheld table")
    return {"state": "n/a", "reason": "stub"}
M.usgc_check = usgc
M.gtr_check = lambda: {"state": "n/a", "reason": "stub"}
M.bpi_check = lambda: {"retrieved_at": M.NOW, "reprints": []}
M.fob_checks = lambda conn, ec, window: []
M.dated_board = lambda conn, dest, window, assumptions, reg_by_id, unsourced: {"rows": [], "unavailable": []}
M.comex_china = lambda conn: {"state": "n/a", "reason": "stub"}
M.china_cnf_check = lambda conn: {"state": "n/a", "reason": "stub"}
"""


def run_raw(env: dict[str, str], code: str, today: str = "2026-12-03", *, wp_pdfs: tuple[str, ...] = (WP_19NOV,),
            listing: str | None = LISTING, cdfi: str | None = CDFI,
            articles: dict[str, str | None] | None = None,
            usgc_ok: bool = False) -> subprocess.CompletedProcess[str]:
    """Run `code` after the stubs, in the exporter's own interpreter."""
    prelude = ("from datetime import date\nfrom pathlib import Path\nimport sys, json\n"
               f"sys.path.insert(0, {str(MODS)!r}); import export_landed as M\n"
               f"M.TODAY = date.fromisoformat({today!r})\n"
               f"FIX_DIR = {str(FIX)!r}; WP_PDFS = {set(wp_pdfs)!r}; LISTING = {listing!r}; CDFI = {cdfi!r}\n"
               f"ARTICLES = {ARTICLES if articles is None else articles!r}; USGC_OK = {usgc_ok!r}\n")
    clean = {k: v for k, v in os.environ.items() if not k.startswith("MW_")}
    return subprocess.run([sys.executable, "-c", prelude + FAKE + code], cwd=REPO,
                          env={**clean, **env}, capture_output=True, text=True, timeout=120)


def run(code: str, env: dict[str, str], today: str, **kw) -> dict:
    """Run `code` after the stubs; it must exit 0 and print one JSON line last."""
    r = run_raw(env, code, today, **kw)
    assert r.returncode == 0, r.stderr[-3000:]
    return json.loads(r.stdout.strip().splitlines()[-1])


MAIN = "M.main(); print(open(M.E.DATA / 'landed.json', encoding='utf-8').read())"


def landed_env(tmp_path: Path) -> dict[str, str]:
    """MW_* for one exporter run: an empty edition DB (every DB read is stubbed) and tmp out/work dirs."""
    db = tmp_path / "e.db"
    sqlite3.connect(db).close()
    return {"MW_DB": str(db), "MW_OUT": str(tmp_path / "out"), "MW_WORK": str(tmp_path / "work")}
