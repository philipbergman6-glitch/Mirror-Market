"""CONAB's weekly plantio-e-colheita sheet is found when its link carries no .xlsx extension.

The 30/11-06/12/26 folder (fetched 8 Dec 2026) links `.../plantio-e-colheita-28-11-a-04-12` with no
extension; the week before it linked `...-21-11-a-27-11.xlsx`. The old pattern required `.xlsx` and the
brazil mod failed world-edition run 48017612827. Both forms serve
`application/vnd.openxmlformats-officedocument.spreadsheetml.sheet` and a zip body, so the download is
proven an xlsx from both, and anything else hard-fails.

Fixtures: the listing and folder pages (trimmed to their anchors, verbatim) and the real 92 KB sheet,
all fetched 8 Dec 2026. The exporter runs in its own interpreter (_edition rebinds config.DB_PATH at
import) with a fake `get`; nothing here opens the network.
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
FIX = Path(__file__).resolve().parent / "fixtures"
LISTING = FIX / "conab_listing_2026-12-08.html"
FOLDER = FIX / "conab_folder_2026-12-08.html"
SHEET = FIX / "conab_plantio_colheita_28-11_a_04-12.xlsx"
XLSX_MIME = "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet"
FOLDER_URL = ("https://www.gov.br/conab/pt-br/atuacao/informacoes-agropecuarias/safras/progresso-de-safra/"
              "acompanhamento-das-lavouras-30-11-a-06-12-26/")
SHEET_URL = FOLDER_URL + "plantio-e-colheita-28-11-a-04-12"

FAKE = """
class Resp:
    status_code = 200
    def __init__(self, content, ctype):
        self.content = content
        self.text = content.decode("utf-8", "replace")
        self.headers = {"Content-Type": ctype}
def fake_get(url, *a, **k):
    if url == M.CONAB_LIST:
        return Resp(open(LISTING, "rb").read(), "text/html;charset=utf-8")
    if url.endswith("acompanhamento-das-lavouras-30-11-a-06-12-26/acompanhamento-das-lavouras-30-11-a-06-12-26"):
        page = open(FOLDER, "rb").read().decode("utf-8").replace(OLD, NEW) if OLD else open(FOLDER, "rb").read()
        return Resp(page if isinstance(page, bytes) else page.encode("utf-8"), "text/html;charset=utf-8")
    if "plantio-e-colheita" in url:
        return Resp(SHEET_BODY, SHEET_CTYPE)
    raise AssertionError("unexpected URL " + url)
M.get = fake_get
"""


@pytest.fixture
def env(tmp_path: Path) -> dict[str, str]:
    db = tmp_path / "e.db"
    sqlite3.connect(db).close()
    return {**os.environ, "MW_DB": str(db), "MW_OUT": str(tmp_path / "out"), "MW_WORK": str(tmp_path / "work")}


def run(env: dict[str, str], *, body: str = "SHEET", ctype: str = XLSX_MIME, old: str = "",
        new: str = "") -> subprocess.CompletedProcess:
    sheet = f"open({str(SHEET)!r}, 'rb').read()" if body == "SHEET" else repr(body.encode())
    code = (f"import sys, json; sys.path.insert(0, {str(MODS)!r}); import export_brazil as M\n"
            f"LISTING, FOLDER, OLD, NEW = {str(LISTING)!r}, {str(FOLDER)!r}, {old!r}, {new!r}\n"
            f"SHEET_BODY, SHEET_CTYPE = {sheet}, {ctype!r}\n"
            + FAKE + "print(json.dumps(M.conab(), default=str))")
    return subprocess.run([sys.executable, "-c", code], cwd=REPO, env=env, capture_output=True, text=True)


def test_extensionless_link_is_followed_and_the_soy_block_matches_the_sheet(env):
    r = run(env)
    assert r.returncode == 0, r.stderr
    out = json.loads(r.stdout.strip().splitlines()[-1])
    assert out["state"] == "ok"
    assert out["source"]["url"] == SHEET_URL
    assert out["crop_year"] == "2026/27"                                   # B97 'Soja - Safra 2026/27'
    assert out["coverage"] == "13 states, 98% of the planted area"        # B98
    (sow,) = out["stages"]
    assert sow["stage"] == "planted"                                       # B99 'Semeadura'
    # C102:E102
    assert sow["dates"] == {"year_ago": "2025-12-05", "prior_week": "2026-11-27", "this_week": "2026-12-04"}
    assert out["as_of"] == "2026-12-04"
    nat = sow["national"]                                                  # B116:F116 '13 estados'
    assert (nat["name"], nat["year_ago"], nat["prior_week"], nat["this_week"], nat["avg5"]) == \
        ("13 estados", 88.8, 89.5, 92.0, 92.1)
    states = {s["name"]: (s["year_ago"], s["prior_week"], s["this_week"], s["avg5"]) for s in sow["states"]}
    assert len(states) == 13
    assert states["Rio Grande do Sul"] == (69.0, 78.0, 84.0, 78.4)        # C115:F115
    assert states["Mato Grosso"] == (100.0, 100.0, 100.0, 99.9)           # C108:F108
    assert states["Pará"] == (35.0, 34.0, 36.0, 35.5)                     # C103:F103
    assert states["Santa Catarina"] == (79.0, 74.0, 79.8, 84.7)           # C114:F114


def test_last_weeks_dot_xlsx_link_form_is_still_followed(env):
    r = run(env, old="plantio-e-colheita-28-11-a-04-12", new="plantio-e-colheita-28-11-a-04-12.xlsx")
    assert r.returncode == 0, r.stderr
    assert json.loads(r.stdout.strip().splitlines()[-1])["source"]["url"] == SHEET_URL + ".xlsx"


def test_an_html_page_behind_the_link_hard_fails_on_its_content_type(env):
    r = run(env, body="<html>Página não encontrada</html>", ctype="text/html;charset=utf-8")
    assert r.returncode != 0
    assert f"CONAB: {SHEET_URL} served Content-Type 'text/html', not an xlsx" in r.stderr


def test_an_xlsx_content_type_over_a_non_zip_body_hard_fails(env):
    r = run(env, body="<html>Página não encontrada</html>")
    assert r.returncode != 0
    assert f"CONAB: {SHEET_URL} claims xlsx but its body is not a zip" in r.stderr


@pytest.mark.parametrize("href", [
    FOLDER_URL + "plantio-e-colheita-28-11-a-04-12/view",
    FOLDER_URL + "plantio-e-colheita-28-11-a-04-12.pdf",
])
def test_a_sub_path_or_other_extension_is_not_taken_for_the_sheet(env, href):
    r = run(env, old=f'href="{SHEET_URL}"', new=f'href="{href}"')
    assert r.returncode != 0
    assert "CONAB: expected one plantio-e-colheita link" in r.stderr and "found none" in r.stderr
