"""Mirror World mod: argentina. Argentina origin depth for Origins/Argentina and the AR room.

Run from the Mirror-Market repo root:
    .venv/bin/python <worktree>/mods/export_argentina.py

Every source is public and needs no key. The MAGyP sources sit on the same host the repo
already fetches (fetchers/magyp_fob.py, Layer 21) and use the same transport policy:
config.MAX_RETRIES attempts, config.REQUEST_TIMEOUT, fetchers._backoff.retry_sleep between
attempts, and pipeline.results.ScraperShapeError for a changed format. The proven probes
this exporter productises are in sources/probes/fundamentals/:

  1. DJVE export registrations (ar_djve.py): MAGyP campaign statistics page, plus the
     row-level approved-DJVE files (latest day, this year to date, last year).
  2. Farmer selling pace (ar_compras.py): MAGyP "Compras y DJVE de Granos", Soja tab.
  3. Export duty (policy_ar_dex.py): Decreto 423/2026 Anexo II from the Boletin Oficial,
     the BORA daily index scan for newer DEX notices, and InfoLEG's amendment status.
  4. Crush (ar_molienda.py): MAGyP monthly oilseed crush xlsx and its revision stamp.
     Crop estimates (ar_bcr.py): BCR GEA national monthly page plus the weekly core-zone PDF.
     BCBA (ar_bcba.py) is attempted on its primary site only; news reprints are not used.

No unit is converted here. Tonnes stay tonnes ("t"), the Compras page stays in its own
"miles de t" (thousand t), duty rates stay "% of FOB" as the decree prints them. Every
source block keeps its URL, retrieval time and a verbatim snippet. A changed layout raises;
a value the source does not publish is null with a reason in `why`.
"""
from __future__ import annotations

import base64
import html as htmlmod
import io
import re
import sys
import time
import urllib.parse
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent))
import _edition as E  # noqa: E402
import pandas as pd  # noqa: E402
import pypdf  # noqa: E402
import requests  # noqa: E402
from bs4 import BeautifulSoup  # noqa: E402

from config import MAX_RETRIES, REQUEST_TIMEOUT  # noqa: E402
from fetchers._backoff import retry_sleep  # noqa: E402
from pipeline.results import ScraperShapeError  # noqa: E402

EDITION = date.today()
# The MAGyP xlsx files and the 6.5 MB granos pages outrun the 30 s daily-fetcher timeout;
# the probes needed 90 s. Same retry policy, longer per-attempt deadline.
TIMEOUT = max(REQUEST_TIMEOUT, 90)
UA = {"User-Agent": "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 "
                    "(KHTML, like Gecko) Chrome/130 Safari/537.36"}
S = requests.Session()
S.headers.update(UA)

MAGYP = "https://www.magyp.gob.ar/sitio/areas/ss_mercados_agropecuarios/"
DJVE_BASE = MAGYP + "djve/_archivos/"
DJVE_STATS = DJVE_BASE + urllib.parse.quote("000012_Estadísticas de las DJVE de Granos y Subproductos.php")
DJVE_DAY = DJVE_BASE + "_archivos_djve/DJVE-actual_aprobadas.xlsx"
DJVE_YEAR = DJVE_BASE + "_archivos_djve/DJVE-Granos-Acumuladas-Aprobadas-{y}.xlsx"
GRANOS = MAGYP + "areas/granos/"
COMPRAS = GRANOS + urllib.parse.quote("_archivos/000058_Estadísticas/000020_Compras y DJVE de Granos.php")
MOL_DIR = ("_archivos/000058_Estadísticas/000032_Evolucion de la Molienda (Cereales y Oleaginosas)/"
           "000002_Evolución de la Molienda Mensual - Oleaginosas/")
MOL_XLSX = GRANOS + urllib.parse.quote(MOL_DIR + "descarga_molienda_oleaginosas_historico.xlsx")
MOL_PAGE = GRANOS + urllib.parse.quote(MOL_DIR + "000002_Evolución de la Molienda Mensual - Oleaginosas.php")
BO = "https://www.boletinoficial.gob.ar"
DEX_AVISO = BO + "/detalleAviso/primera/342702/20260603"
DEX_ANNEX = {"seccion": "primera", "nroAnexo": "2", "idAnexo": "7670081", "fechaPublicacion": "20260603"}
INFOLEG = "https://servicios.infoleg.gob.ar/infolegInternet/verNorma.do?id=426351"
BCR_EST = "https://www.bcr.com.ar/es/mercados/gea/estimaciones-nacionales-de-produccion/estimaciones"
BCR_WK = "https://www.bcr.com.ar/es/mercados/gea/seguimiento-de-cultivos/informe-semanal-zona-nucleo"
# The weekly core-zone PDF: gea_<n>_<yyyy>_<mm>_<dd>.pdf, and BCR may re-post it with one free suffix word
# (gea_998_2026_12_03_v2.pdf 4 Dec 2026, gea_999_2026_12_10_ok.pdf 10 Dec 2026). The suffix is not whitelisted:
# the file is proven the week's report by its own "Semana al" stamp equal to the named date (bcr_weekly_week).
# Resolved from the listing each run.
BCR_WK_PDF = re.compile(r"gea_\d+_(\d{4})_(\d\d)_(\d\d)(?:_[A-Za-z0-9]+)?\.pdf$")
BCBA = "https://www.bolsadecereales.com/estimaciones-informes"
# MAGyP Estimaciones Agrícolas: the weekly report (Thursdays) lists its PDFs by month on this page.
# The PDF name carries the date and changes every week (rotating-URL trap): resolved from the listing each run.
MAGYP_EST_HOST = "https://www.magyp.gob.ar"
MAGYP_EST_LIST = MAGYP_EST_HOST + "/sitio/areas/estimaciones/estimaciones/informes/?mes={ym}"
MAGYP_WEEKLY = re.compile(r'href="([^"]*_\s*Informe Semanal al (\d\d)_(\d\d)_(\d{4})\.pdf)"')

# DJVE product names exactly as MAGyP writes them. SOJA DESACTIVADA (deactivated beans, a
# feed product) and the sunflower lines are other products and are left out.
DJVE_PRODUCTS = {"SUBPRODUCTOS DE SOJA": "meal", "ACEITE DE SOJA": "oil", "SOJA": "beans"}
STATS_PRODUCTS = {"SUBP. DE SOJA": "meal", "ACEITE DE SOJA": "oil", "SOJA": "beans"}
LABEL = {"meal": "Soybean meal and pellets", "oil": "Soybean oil", "beans": "Soybeans"}
KINDS = {"djve": "MAGyP registered", "compras": "MAGyP reported", "crush": "MAGyP provisional",
         "dex": "decree rate", "estimate": "exchange estimate"}
MESES = {m: i for i, m in enumerate(["enero", "febrero", "marzo", "abril", "mayo", "junio", "julio", "agosto",
                                     "septiembre", "octubre", "noviembre", "diciembre"], 1)}
MES3 = {m[:3]: i for m, i in MESES.items()}


def now_iso() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def get(url: str, *, post: dict | None = None, extra: dict | None = None, retry: bool = True) -> requests.Response:
    """GET (or POST) with the repo's retry policy. Raises after MAX_RETRIES (or one try for BORA)."""
    last = "no attempts made"
    tries = MAX_RETRIES if retry else 1
    for attempt in range(1, tries + 1):
        try:
            r = S.post(url, data=post, headers=extra, timeout=TIMEOUT) if post is not None else \
                S.get(url, headers=extra, timeout=TIMEOUT)
            if r.status_code == 200:
                return r
            last = f"HTTP {r.status_code}"
        except requests.RequestException as exc:
            last = str(exc)
        if attempt < tries:
            retry_sleep(attempt)
    raise requests.RequestException(f"{url}: failed after {tries} attempt(s) ({last})")


def src(url: str, snippet: str, **kw) -> dict:
    return {"url": url, "retrieved_at": now_iso(), "snippet": re.sub(r"\s+", " ", snippet).strip()[:600], **kw}


def page_text(content: bytes) -> tuple[str, BeautifulSoup]:
    s = BeautifulSoup(content, "lxml")
    for t in s.find_all(["script", "style"]):
        t.decompose()
    return re.sub(r"\s+", " ", s.get_text(" ", strip=True)), s


def num_ar(s: str) -> float | None:
    """'33.077,1' -> 33077.1. Blank cell -> None (the source printed nothing; not a zero)."""
    s = s.replace("(*)", "").replace("(", "").replace(")", "").strip()
    if not s:
        return None
    if not re.fullmatch(r"-?[\d.]+(,\d+)?", s):
        raise ScraperShapeError(f"unparseable Argentine number {s!r}")
    return float(s.replace(".", "").replace(",", "."))


def fecha_es(s: str) -> date:
    m = re.search(r"(\d{1,2}) de (\w+) de (\d{4})", s, re.I)
    if not m or m.group(2).lower() not in MESES:
        raise ScraperShapeError(f"unparseable Spanish date {s!r}")
    return date(int(m.group(3)), MESES[m.group(2).lower()], int(m.group(1)))


def na(reason: str, **kw) -> dict:
    return {"state": "n/a", "reason": reason, **kw}


# ── 1. DJVE ────────────────────────────────────────────────────────────────────
def djve_rows(content: bytes, where: str) -> pd.DataFrame:
    x = pd.read_excel(io.BytesIO(content))
    x.columns = [" ".join(str(c).split()) for c in x.columns]
    need = ["Nº DJVE SIM", "FECHA DE REGISTRO", "PRODUCTO", "TN", "FECHA DE INICIO PER.", "FECHA DE FIN PER.",
            "RAZON SOCIAL"]
    miss = [c for c in need if c not in x.columns]
    if miss:
        raise ScraperShapeError(f"DJVE {where}: columns changed, missing {miss} (have {list(x.columns)})")
    x = x[need].copy()
    x["PRODUCTO"] = x["PRODUCTO"].astype(str).str.strip()
    x["reg"] = pd.to_datetime(x["FECHA DE REGISTRO"]).dt.date
    x["ship"] = pd.to_datetime(x["FECHA DE INICIO PER."]).dt.strftime("%Y-%m")
    x["ship_end"] = pd.to_datetime(x["FECHA DE FIN PER."]).dt.strftime("%Y-%m")
    if x["TN"].isna().any() or x["reg"].isna().any():
        raise ScraperShapeError(f"DJVE {where}: blank TN or FECHA DE REGISTRO cells")
    return x


def xrow(df: pd.DataFrame) -> str:
    """The last soy-complex row of a DJVE file, cell by cell as read (verbatim)."""
    soy = df[df["PRODUCTO"].isin(DJVE_PRODUCTS)]
    r = (soy if len(soy) else df).iloc[-1]
    cols = ["Nº DJVE SIM", "FECHA DE REGISTRO", "PRODUCTO", "TN", "FECHA DE INICIO PER.", "FECHA DE FIN PER.",
            "RAZON SOCIAL"]
    return " | ".join(f"{c}: {r[c]}" for c in cols)


def djve_stats() -> dict:
    r = get(DJVE_STATS)
    text, soup = page_text(r.content)
    m = re.search(r"Registro de DJVE para granos y subproductos al (\d{1,2} de \w+ de \d{4})", text)
    if not m:
        raise ScraperShapeError("DJVE stats: no 'al <fecha>' stamp, layout changed")
    stamp = fecha_es(m.group(1))
    camps = {}
    keep = {f"{stamp.year + k - 1}/{stamp.year + k}" for k in (-1, 0, 1)}
    for t in soup.find_all("table"):
        rows = [[re.sub(r"\s+", " ", c.get_text(" ", strip=True)) for c in tr.find_all(["td", "th"])]
                for tr in t.find_all("tr")]
        if not rows or not rows[0] or not rows[0][0].startswith("PRODUCTO"):
            continue
        camp = rows[0][1].split("CAMPAÑA")[-1].strip()
        if camp not in keep:
            continue
        months = rows[1]
        prods = {}
        for row in rows[2:]:
            if row and row[0] in STATS_PRODUCTS:
                vals = [num_ar(v) for v in row[1:-1]]
                total = num_ar(row[-1])
                by = []
                if len(months) != len(vals):
                    raise ScraperShapeError(f"DJVE stats {camp}: {len(months)} month headers for {len(vals)} cells")
                for lab, v in zip(months, vals, strict=False):
                    mm = re.fullmatch(r"([a-z]{3})-(\d{4})", lab)
                    # A header that is not a known 'mmm-yyyy' month (e.g. 'Sep-2026') is a layout change: its
                    # tonnage would be kept with no shipment month, so the table refuses rather than guesses.
                    if not mm or mm.group(1) not in MES3:
                        raise ScraperShapeError(f"DJVE stats {camp}: unknown month header {lab!r}")
                    if v is None:
                        continue
                    by.append({"ship": f"{mm.group(2)}-{MES3[mm.group(1)]:02d}", "label": lab, "t": v})
                # publisher rounding
                if total is not None and abs(sum(b["t"] for b in by) - total) > max(5, 1e-5 * total):
                    raise ScraperShapeError(
                        f"DJVE stats {camp} {row[0]}: months sum {sum(b['t'] for b in by)} != TOTAL {total}")
                prods[STATS_PRODUCTS[row[0]]] = {"source_name": row[0], "total_t": total, "by_ship": by,
                                                 "raw": " | ".join(c for c in row if c)}
        if prods:
            camps[camp] = prods
    cur = f"{stamp.year - 1}/{stamp.year}"
    prev = f"{stamp.year - 2}/{stamp.year - 1}"
    if cur not in camps or set(camps[cur]) != set(STATS_PRODUCTS.values()):
        raise ScraperShapeError(f"DJVE stats: campaign {cur} soy rows not found (have {sorted(camps)})")
    snip = f"Registro de DJVE para granos y subproductos al {m.group(1)} ... CAMPAÑA {cur} ... " + " // ".join(
        camps[cur][k].pop("raw") for k in ("beans", "oil", "meal"))
    for c in camps.values():
        for v in c.values():
            v.pop("raw", None)
    # Soy campaign months: the prior campaign's soy rows span its full window (the page's headers also cover
    # other crops' months, so they are not used); the current campaign is the same months a year later, and
    # every current soy month must fall inside it.
    def shift(ym, k=12):
        y, m = int(ym[:4]), int(ym[5:]) + k
        return f"{y + (m - 1) // 12}-{(m - 1) % 12 + 1:02d}"
    pships = [b["ship"] for k in STATS_PRODUCTS.values() for b in camps.get(prev, {}).get(k, {}).get("by_ship", [])]
    wins = {}
    if pships:
        wins[prev] = [min(pships), max(pships)]
        wins[cur] = [shift(min(pships)), shift(max(pships))]
        cships = [b["ship"] for k in STATS_PRODUCTS.values() for b in camps[cur][k]["by_ship"]]
        if cships and (min(cships) < wins[cur][0] or max(cships) > wins[cur][1]):
            raise ScraperShapeError(f"DJVE stats {cur}: soy months {min(cships)}..{max(cships)} outside {wins[cur]}")
    return {"stamp": stamp.isoformat(), "current": cur, "previous": prev,
            "windows": wins,
            "campaigns": {k: camps[k] for k in (prev, cur, f"{stamp.year}/{stamp.year + 1}") if k in camps},
            "source": src(DJVE_STATS, snip, unit="t", note="Tonnes by shipment month within each commercial campaign. "
                          "Page footnote: Con la entrada en Vigencia de la Resolución 184/2025, "
                          "los volúmenes publicados pueden sufrir cambios "
                          "debido a la modificación del inicio de período de embarque.")}


def djve() -> dict:
    stats = djve_stats()
    year = date.fromisoformat(stats["stamp"]).year
    day_r = get(DJVE_DAY)
    year_r = get(DJVE_YEAR.format(y=year))
    prev_r = get(DJVE_YEAR.format(y=year - 1))
    day = djve_rows(day_r.content, "actual_aprobadas")
    cur = djve_rows(year_r.content, f"acumuladas {year}")
    prev = djve_rows(prev_r.content, f"acumuladas {year - 1}")
    # The prior campaign's forward registrations reach back into the year before last.
    prev2_r = get(DJVE_YEAR.format(y=year - 2))
    prev2 = djve_rows(prev2_r.content, f"acumuladas {year - 2}")
    # The YTD file lags the latest-day file by one registration day: union both, one row per DJVE.
    allc = pd.concat([cur, day]).drop_duplicates(subset=["Nº DJVE SIM"], keep="last")
    allc = allc[pd.to_datetime(allc["reg"]).dt.year == year]
    soy = allc[allc["PRODUCTO"].isin(DJVE_PRODUCTS)]
    last_reg = max(allc["reg"])
    days = sorted(allc["reg"].unique())[-7:]
    w = soy[soy["reg"].isin(days)]
    week = {}
    for name, key in DJVE_PRODUCTS.items():
        g = w[w["PRODUCTO"] == name]
        by = g.groupby("ship")["TN"].sum().sort_index()
        firms = g.groupby("RAZON SOCIAL")["TN"].sum().sort_values(ascending=False)
        week[key] = {"source_name": name, "t": float(g["TN"].sum()), "n": int(len(g)),
                     "by_ship": [{"ship": k, "t": float(v)} for k, v in by.items()],
                     "firms": [{"name": k, "t": float(v)} for k, v in firms.head(5).items()],
                     "n_firms": int(firms.size)}
    # Same-date year earlier, by registration date: 1 Jan to the last registration day, both years.
    try:
        ya_cut = last_reg.replace(year=year - 1)
    except ValueError:  # 29 Feb
        ya_cut = last_reg.replace(year=year - 1, day=28)
    prev_soy = prev[prev["PRODUCTO"].isin(DJVE_PRODUCTS)]
    ytd = {}
    for name, key in DJVE_PRODUCTS.items():
        a = soy[soy["PRODUCTO"] == name]["TN"].sum()
        b = prev_soy[(prev_soy["PRODUCTO"] == name) & (prev_soy["reg"] <= ya_cut)]["TN"].sum()
        ytd[key] = {"t": float(a), "t_year_ago": float(b)}
    if max(prev["reg"]) < ya_cut:
        raise ScraperShapeError(f"DJVE {year - 1} file ends {max(prev['reg'])}, before the comparison date {ya_cut}")
    latest_day = sorted(day["reg"].unique())
    # Campaign to date against the prior campaign to the same date: rows whose declared shipment window opens
    # inside each campaign's months (the stats page's own month headers), registered up to the cut.
    camp = None
    W = stats.get("windows", {})
    if stats["current"] in W and stats["previous"] in W:
        rows_all = pd.concat([prev2, prev, cur, day]).drop_duplicates(subset=["Nº DJVE SIM"], keep="last")
        rows_all = rows_all[rows_all["PRODUCTO"].isin(DJVE_PRODUCTS)]
        if min(rows_all["reg"]) > date(year - 2, 1, 15):
            raise ScraperShapeError(f"DJVE {year - 2} file starts {min(rows_all['reg'])}: "
                                    "the prior campaign's early registrations are missing")
        (ca, cb), (pa, pb) = W[stats["current"]], W[stats["previous"]]
        pc = {}
        for name, key in DJVE_PRODUCTS.items():
            g = rows_all[rows_all["PRODUCTO"] == name]
            a = g[(g["ship"] >= ca) & (g["ship"] <= cb) & (g["reg"] <= last_reg)]["TN"].sum()
            b = g[(g["ship"] >= pa) & (g["ship"] <= pb) & (g["reg"] <= ya_cut)]["TN"].sum()
            st_tot = stats["campaigns"][stats["current"]][key]["total_t"]
            pc[key] = {"t": float(a), "t_year_ago": float(b), "stats_total_t": st_tot,
                       "check_gap_t": None if st_tot is None else float(a - st_tot)}
        camp = {"state": "ok", "current": stats["current"], "previous": stats["previous"], "window": [ca, cb],
                "window_prev": [pa, pb],
                "to": last_reg.isoformat(), "year_ago_to": ya_cut.isoformat(), "products": pc,
                "method": "Row-level approved DJVE (files for three registration years plus the latest day), "
                          "shipment window opening inside each campaign's months, registered up to the same date. "
                          "check_gap_t is this sum less the campaign total on MAGyP's statistics page."}
    return {
        "state": "ok", "unit": "t",
        "stats": stats,
        "last_registration": last_reg.isoformat(),
        "week": {"from": days[0].isoformat(), "to": days[-1].isoformat(), "n_days": len(days), "products": week},
        "campaign": (camp if camp
                     else na("the statistics page gave no month headers for the current and prior campaign")),
        "ytd": {"from": date(year, 1, 1).isoformat(), "to": last_reg.isoformat(), "year_ago_to": ya_cut.isoformat(),
                "products": ytd},
        "latest_day": {"date": latest_day[-1].isoformat() if latest_day else None,
                       "soy_t": {DJVE_PRODUCTS[p]: float(day[day["PRODUCTO"] == p]["TN"].sum())
                                 for p in DJVE_PRODUCTS}},
        "sources": {
            "latest_day": src(DJVE_DAY, xrow(day), unit="t", rows=len(day)),
            "year": src(DJVE_YEAR.format(y=year), xrow(cur), unit="t", rows=len(cur)),
            "year_ago": src(DJVE_YEAR.format(y=year - 1), xrow(prev), unit="t", rows=len(prev)),
            "two_years_ago": src(DJVE_YEAR.format(y=year - 2), xrow(prev2), unit="t", rows=len(prev2)),
        },
        "method": "Row-level approved DJVE (one row per declaration), latest-day file and year-to-date file "
                  "unioned on Nº DJVE SIM. "
                  "Shipment window is the declared FECHA DE INICIO PER. month. Year-earlier figures use the same rows, "
                  "registered 1 Jan to the same day a year before.",
    }


# ── 2. Compras (farmer selling) ───────────────────────────────────────────────
COMPRAS_COLS = ["weekly", "bought", "priced", "to_fix", "fixed", "left_to_fix", "djve"]


def compras() -> dict:
    r = get(COMPRAS)
    soup = BeautifulSoup(r.content, "lxml")
    tabs = [x.get_text(strip=True) for x in soup.select(".TabbedPanelsTab")]
    tables = [t for t in soup.find_all("table") if t.find("tr")
              and "Compras y DJVE AL" in t.find("tr").get_text(" ", strip=True)]
    if len(tables) != 7 or len(tabs) < 6 or tabs[5] != "Soja":
        raise ScraperShapeError(f"Compras: expected 7 tables with Soja 6th (tabs={tabs}, tables={len(tables)})")
    rows = [[re.sub(r"\s+", " ", c.get_text(" ", strip=True)) for c in tr.find_all(["td", "th"])]
            for tr in tables[5].find_all("tr")]
    head = rows[0]
    exp_head = ["Cosecha", "Semanal", "Total Comprado (1)", "Total Precio Hecho (2)", "Total a Fijar (3)",
                "Total Fijado (4)", "Saldo a Fijar (5)", "DJVE Acumulado (6)"]
    if head[1:] != exp_head:
        raise ScraperShapeError(f"Compras Soja: header changed {head[1:]}")
    cut = re.search(r"AL (\d\d)/(\d\d)/(\d{4})", head[0])
    out, sector, cuts, revised, cur = {}, None, {}, [], None
    for row in rows[1:]:
        if not row:
            continue
        if row[0].startswith("("):
            if cur is None or len(row) != 7:
                raise ScraperShapeError(f"Compras Soja: stray year-ago row {row}")
            cur["year_ago"] = dict(zip(COMPRAS_COLS, (num_ar(v) for v in row), strict=False))
            cur["raw"] += " // " + " | ".join(row)
            continue
        if not re.fullmatch(r"\d\d/\d\d", row[0]):
            label = row[0]
            sector = "exporters" if label.startswith("Compras Sector Exportador") \
                else "industry" if label.startswith("Compras de la Industria") \
                else "total" if label == "Total" else None
            if sector is None:
                raise ScraperShapeError(f"Compras Soja: unknown sector {label!r}")
            c = re.search(r"AL (\d\d)/(\d\d)/(\d{4})", label)
            if c:
                cuts[sector] = f"{c.group(3)}-{c.group(2)}-{c.group(1)}"
            row = row[1:]
        if len(row) != 8:
            raise ScraperShapeError(f"Compras Soja: row width changed {row}")
        harvest = row[0]
        cur = {"now": dict(zip(COMPRAS_COLS, (num_ar(v) for v in row[1:]), strict=False)),
               "raw": f"{label} | " + " | ".join(row)}
        revised += [f"{sector} {harvest} {col}" for col, v in zip(COMPRAS_COLS, row[1:], strict=False) if "(*)" in v]
        out.setdefault(sector, {})[harvest] = cur
    if set(out) != {"exporters", "industry", "total"} or not cut:
        raise ScraperShapeError(f"Compras Soja: sectors {sorted(out)} / cut {head[0]!r}")
    cut_date = f"{cut.group(3)}-{cut.group(2)}-{cut.group(1)}"
    harvests = list(out["total"])
    # The marketing harvest is the middle one (old crop, current, new crop), e.g. 26/27, 25/26, 24/25.
    current = sorted(harvests)[1] if len(harvests) == 3 else None
    if current is None:
        raise ScraperShapeError(f"Compras Soja: expected 3 harvests, got {harvests}")
    t = out["total"][current]
    snip = f"Soja: {' | '.join(head)} // {t['raw']}"
    for sec in out.values():
        for h in sec.values():
            h.pop("raw", None)
    return {"state": "ok", "unit": "thousand t", "cut": cut_date, "sector_cuts": cuts, "current": current,
            "new_crop": sorted(harvests)[2], "old_crop": sorted(harvests)[0], "sectors": out, "revised_cells": revised,
            "age_days": (EDITION - date.fromisoformat(cut_date)).days,
            "source": src(COMPRAS, snip, unit="miles de t (thousand t)",
                          note="Weekly cut on Wednesday. Values in parentheses are the same date a year earlier. "
                               "(*) marks a revised cell. "
                               "Total Comprado = Precio Hecho + a Fijar; Saldo a Fijar = a Fijar not yet priced.")}


# ── 3. DEX, Decreto 423/2026 ──────────────────────────────────────────────────
NUMS = re.compile(r"(\d{1,2},\d\d)((?: \d{1,2},\d\d){11,12})\s*$")


def annex_columns(lines: list[str]) -> list[str]:
    """Column keys from the header: '2026' (the base column) then YYYY-MM for each monthly step."""
    end = next(i for i, ln in enumerate(lines) if re.match(r"\s*\d{4}\.\d\d\.\d\d", ln))
    head = " ".join(lines[:end])
    return (["2026"] if re.search(r"\(%\)\s+2026\b", head) else []) + \
        [f"{y}-{m}" for _d, m, y in re.findall(r"(\d\d)/(\d\d)/\s*(\d{4})", head)]


def annex_row(lines: list[str], key: str, must: tuple[str, ...]) -> tuple[list[float], str]:
    for j, line in enumerate(lines):
        if line.lstrip().startswith(key):
            label = []
            for k in range(j, min(j + 8, len(lines))):
                m = NUMS.search(lines[k])
                label.append(lines[k][: m.start()] if m else lines[k])
                if m:
                    lab = " ".join(label)
                    for code in must:
                        if code not in lab:
                            raise ScraperShapeError(f"Anexo II row {key}: {code} not in the row label {lab!r}")
                    return ([float(v.replace(",", ".")) for v in (m.group(1) + m.group(2)).split()],
                            re.sub(r"\s+", " ", lab + " " + m.group(0)).strip())
    raise ScraperShapeError(f"Anexo II: row {key} not found")


def dex() -> dict:
    # (a) the annex itself, from the BORA's own JSON endpoint.
    r = get(BO + "/pdf/download_anexo", post=DEX_ANNEX, extra={"X-Requested-With": "XMLHttpRequest"}, retry=False)
    pdf = base64.b64decode(r.json()["pdfBase64"])
    pages = [(p.extract_text() or "").splitlines() for p in pypdf.PdfReader(io.BytesIO(pdf)).pages]
    if not (pages[0] and pages[0][0].strip() == "ANEXO II" and any("Año 2028" in ln for ln in pages[2])):
        raise ScraperShapeError("DEX: annex layout is not Decreto 423/2026 Anexo II")
    rows = {}
    for key, name, must in (("1201.90.00", "beans", ()), ("1507.10.00", "meal_oil", ("2304.00.10", "2304.00.90"))):
        sched, snips = [], []
        for pg in (1, 3):
            cols = annex_columns(pages[pg])
            vals, snip = annex_row(pages[pg], key, must)
            if len(cols) != len(vals):
                raise ScraperShapeError(f"DEX: page {pg + 1} has {len(cols)} column headers "
                                        f"but {len(vals)} rates for {key}: {cols}")
            sched += [{"from": c, "pct": v} for c, v in zip(cols, vals, strict=False)]
            snips.append(snip)
        rows[name] = {"ncm": key, "schedule": sched, "snippet": " / ".join(snips)}
    for name in rows:
        if rows[name]["schedule"][0]["from"] != "2026":
            raise ScraperShapeError(f"DEX: first column for {name} is not the 2026 base")
    # Today's rate applies to a DJVE whose shipment starts now: the latest column at or before this month.
    ym = EDITION.strftime("%Y-%m")

    def at(name: str, when: str) -> dict:
        sch = rows[name]["schedule"]
        pick = sch[0]
        for s in sch[1:]:
            if s["from"] <= when:
                pick = s
        nxt = next((s for s in sch[1:] if s["from"] > when and s["pct"] != pick["pct"]), None)
        return {"pct": pick["pct"], "column": pick["from"], "next": nxt}

    # (b) amendment status at InfoLEG (Ministerio de Justicia).
    try:
        il = get(INFOLEG, retry=False)
        il_text = re.sub(r"\s+", " ", BeautifulSoup(il.content, "lxml").get_text(" ", strip=True))
        mm = re.search(r"Esta norma (no )?(es complementada|ha sido modificada|es modificada)[^.]*\.",
                       il_text) or re.search(r"[^.]{0,60}modificad[^.]{0,80}\.", il_text)
        infoleg = {"state": "ok", "unamended": bool(mm and "no es complementada ni modificada" in mm.group(0)),
                   "source": src(INFOLEG, mm.group(0) if mm else il_text[:200])}
    except requests.RequestException as exc:
        infoleg = na(f"InfoLEG status not checked: {exc}")
    # (c) BORA change detection: newer 'Derecho(s) de Exportación' notices in the last 10 business days.
    scan, d, hits, checked, why = [], EDITION, [], 0, None
    while checked < 10:
        d -= timedelta(days=1)
        if d.weekday() >= 5:
            continue
        checked += 1
        try:
            resp = S.get(f"{BO}/seccion/primera/{d:%Y%m%d}", timeout=TIMEOUT)
        except requests.RequestException as exc:
            why = f"BORA index for {d} unreachable ({exc})"
            break
        if resp.status_code != 200 or "Demasiadas solicitudes" in resp.text:
            why = f"BORA rate limit or HTTP {resp.status_code} on {d}"
            break
        n = 0
        for m in re.finditer(r'href="(/detalleAviso/primera/\d+/\d+)"[^>]*>(.*?)</a>', resp.text, re.S):
            n += 1
            t = re.sub(r"\s+", " ", htmlmod.unescape(re.sub(r"<[^>]+>", " ", m.group(2)))).strip()
            if re.search(r"Derechos? de Exportaci", t, re.I):
                hits.append({"date": d.isoformat(), "url": BO + m.group(1), "title": t[:200]})
        scan.append({"date": d.isoformat(), "avisos": n})
        time.sleep(1.5)  # the BORA blocks bursts
    bora = {"days": scan, "hits": hits, "complete": why is None, "reason": why, "retrieved_at": now_iso()}
    return {
        "state": "ok", "unit": "% of FOB",
        "decree": "Decreto 423/2026", "published": "2026-06-03", "aviso_url": DEX_AVISO,
        "basis": "Rate by the shipment start date declared in the DJVE (Art. 2). Levied on the official FOB.",
        "today": {"beans": at("beans", ym), "meal": at("meal_oil", ym), "oil": at("meal_oil", ym)},
        "rows": rows, "infoleg": infoleg, "bora_scan": bora,
        "source": src(BO + "/pdf/download_anexo",
                      rows["beans"]["snippet"][:180] + " | " + rows["meal_oil"]["snippet"][:200],
                      method="POST " + urllib.parse.urlencode(DEX_ANNEX), annex="Anexo II (IF-2026-53831692)"),
    }


# ── 4. Crush and crop estimates ───────────────────────────────────────────────
def molienda() -> dict:
    r = get(MOL_XLSX)
    x = pd.read_excel(io.BytesIO(r.content), header=None)
    hdr = [str(v) for v in x.iloc[4].tolist()]
    if hdr[:3] != ["AÑO", "MES", "SOJA"] or str(x.iloc[3, 9]) != "ACEITES" or str(x.iloc[3, 16]) != "PELLETS" \
            or str(x.iloc[4, 9]) != "AC. SOJA" or str(x.iloc[4, 16]) != "SOJA":
        raise ScraperShapeError(f"Molienda: header changed {hdr[:3]} / {x.iloc[3].tolist()[:17]}")
    d = x.iloc[5:, [0, 1, 2, 9, 16]].dropna()
    d.columns = ["year", "month", "crush_t", "oil_t", "meal_t"]
    d = d.astype(int)
    last = d.iloc[-1]
    ly, lm = int(last.year), int(last.month)
    ya = d[(d.year == ly - 1) & (d.month == lm)]
    ytd = d[(d.year == ly) & (d.month <= lm)]
    ytd_ya = d[(d.year == ly - 1) & (d.month <= lm)]
    if len(ytd) != lm or len(ytd_ya) != lm or ya.empty:
        raise ScraperShapeError(f"Molienda: incomplete months for {ly}-{lm:02d} comparison")
    page = get(MOL_PAGE)
    pt, _ = page_text(page.content)
    stamp = re.search(r"Datos corregidos al (\d\d)/(\d\d)/(\d{4})", pt)
    months = [{"m": f"{int(a.year)}-{int(a.month):02d}", "crush_t": int(a.crush_t), "oil_t": int(a.oil_t),
               "meal_t": int(a.meal_t)}
              for a in d.tail(25).itertuples()]
    return {"state": "ok", "unit": "t", "month": f"{ly}-{lm:02d}",
            "latest": {"crush_t": int(last.crush_t), "oil_t": int(last.oil_t), "meal_t": int(last.meal_t)},
            "year_ago": {"crush_t": int(ya.crush_t.iloc[0]), "oil_t": int(ya.oil_t.iloc[0]),
                         "meal_t": int(ya.meal_t.iloc[0])},
            "ytd": {"crush_t": int(ytd.crush_t.sum()), "crush_t_year_ago": int(ytd_ya.crush_t.sum()), "months": lm},
            "months": months,
            "revised": f"{stamp.group(3)}-{stamp.group(2)}-{stamp.group(1)}" if stamp else None,
            "why": {} if stamp else {"revised": "no 'Datos corregidos al' stamp on the MAGyP page"},
            "source": src(MOL_XLSX, " | ".join(f"{x.iloc[3, c] if c in (9, 16) else ''} {x.iloc[4, c]}: "
                                               f"{x.iloc[d.index[-1], c]}".strip() for c in (0, 1, 2, 9, 16))
                          + (f"; page: {stamp.group(0)}" if stamp else ""), unit="t", page=MOL_PAGE,
                          note="Cifras provisorias: MAGyP revises recent months.")}


BCR_HORIZON = re.compile(r"e ?l horizonte productivo nacional es de ([\d,]+) Mt")
OTHER_CROP = re.compile(r"\b(ma[ií]z|trigo|girasol|sorgo|cebada)\b", re.I)


def bcr_soy_horizon(page) -> tuple[re.Match | None, str | None]:
    """The production horizon read inside the soy paragraph only, never the page's first match.

    The soy paragraph is the one <p> that names soja and carries a horizon sentence. Inside it the horizon
    must follow the soja mention with no other crop named in between; a second soy paragraph is ambiguous
    and fails the export."""
    paras = [re.sub(r"\s+", " ", p.get_text(" ", strip=True)) for p in page.find_all("p")]
    soy = [x for x in paras if re.search(r"\bsoja\b", x, re.I) and BCR_HORIZON.search(x)]
    if len(soy) > 1:
        raise ScraperShapeError(f"BCR estimates: {len(soy)} soy paragraphs carry a horizon sentence")
    if not soy:
        return None, None
    para = soy[0]
    at = re.search(r"\bsoja\b", para, re.I).start()
    hor = BCR_HORIZON.search(para, at)
    if hor is None or OTHER_CROP.search(para, at, hor.start()):
        return None, para
    return hor, para


def magyp_progress() -> dict:
    """MAGyP weekly 'Avance de la siembra de soja', TOTAL PAÍS row: % of the area to sow, this campaign and
    the same week of the last one (MAGyP prints both rows on one date header). Needs poppler's pdftotext:
    pypdf scatters the table's header dates away from their columns."""
    import shutil
    import subprocess
    if not shutil.which("pdftotext"):
        return na("poppler's pdftotext is not installed on this machine; pypdf cannot keep this table's columns")
    today = EDITION
    prev_m = (today.replace(day=1) - timedelta(days=1))
    found = {}
    for ym in (today.strftime("%Y-%m"), prev_m.strftime("%Y-%m")):
        page = get(MAGYP_EST_LIST.format(ym=ym))
        for href, d, m, y in MAGYP_WEEKLY.findall(page.text):
            found[date(int(y), int(m), int(d))] = href
    if not found:
        raise ScraperShapeError("MAGyP estimaciones: no 'Informe Semanal al dd_mm_yyyy.pdf' link "
                                "in this or last month's listing")
    rep = max(found)
    href = found[rep]
    url = MAGYP_EST_HOST + urllib.parse.quote(href) if href.startswith("/") else href
    raw = get(url).content
    if not raw.startswith(b"%PDF"):
        raise ScraperShapeError(f"MAGyP weekly {rep}: link is not a PDF")
    txt = subprocess.run(["pdftotext", "-layout", "-", "-"], input=raw, capture_output=True,
                         check=True).stdout.decode("utf-8", "replace")
    title = re.search(r"Informe Semanal al (\d{1,2} de \w+ de \d{4})", txt)
    if not title or fecha_es(title.group(1)) != rep:
        raise ScraperShapeError(f"MAGyP weekly: title date {title.group(1) if title else None!r} "
                                f"does not match the file date {rep}")
    page = next((p for p in txt.split("\f") if "AVANCE DE LA SIEMBRA DE SOJA" in p
                 and re.search(r"^\s*TOTAL PA[IÍ]S\s*$", p, re.M)), None)
    if page is None:
        raise ScraperShapeError(f"MAGyP weekly {rep}: no soy planting page with a TOTAL PAÍS row")
    lines = page.splitlines()
    camp = re.search(r"CAMPAÑA:\s*(\d{4}/\d\d)", page)
    hdr = next((ln for ln in lines if re.fullmatch(r"\s*(\d\d/\d\d\s+){2,}\d\d/\d\d\s*", ln)), None)
    if not camp or not hdr:
        raise ScraperShapeError(f"MAGyP weekly {rep}: soy table campaign or week-date header not found")
    dates = hdr.split()
    if dates[-1] != rep.strftime("%d/%m"):
        raise ScraperShapeError(f"MAGyP weekly {rep}: last table column is {dates[-1]}, not the report date")
    i = next(k for k, ln in enumerate(lines) if re.fullmatch(r"\s*TOTAL PA[IÍ]S\s*", ln))
    row = re.compile(r"^\s*(\d\d/\d\d)\s+([\d.]+)\s+(.+?)\s*$")

    def pick(rng):
        for k in rng:
            m = row.match(lines[k])
            if m:
                return m, lines[k]
        raise ScraperShapeError(f"MAGyP weekly {rep}: TOTAL PAÍS campaign row not found")
    (cur, cur_raw), (ago, ago_raw) = pick(range(i - 1, max(i - 4, 0), -1)), pick(range(i + 1, min(i + 4, len(lines))))
    out = {}
    for key, m in (("now", cur), ("year_ago", ago)):
        vals = [num_ar(v) for v in m.group(3).split()]
        if len(vals) != len(dates):
            raise ScraperShapeError(f"MAGyP weekly {rep}: TOTAL PAÍS {m.group(1)} has {len(vals)} cells "
                                    f"for {len(dates)} weeks")
        if any(v is None or not 0 <= v <= 100 for v in vals):
            raise ScraperShapeError(f"MAGyP weekly {rep}: TOTAL PAÍS {m.group(1)} carries a value "
                                    f"outside 0..100: {vals}")
        out[key] = {"campaign": m.group(1), "area_ha": num_ar(m.group(2)), "pct": vals[-1],
                    "series": [{"week": f"{rep.year if int(d[3:]) <= rep.month else rep.year - 1}-{d[3:]}-{d[:2]}",
                                "pct": v}
                               for d, v in zip(dates, vals, strict=False)]}
    want = camp.group(1)[2:]
    if out["now"]["campaign"] != want:
        raise ScraperShapeError(f"MAGyP weekly {rep}: first TOTAL PAÍS row is {out['now']['campaign']}, "
                                f"table says campaign {want}")
    try:
        ya_date = rep.replace(year=rep.year - 1)
    except ValueError:
        ya_date = rep.replace(year=rep.year - 1, day=28)
    return {"state": "ok", "report_date": rep.isoformat(), "campaign": camp.group(1), "unit": "% of area to sow",
            "planted_pct": out["now"]["pct"], "area_ha": out["now"]["area_ha"], "series": out["now"]["series"],
            "year_ago": {"campaign": out["year_ago"]["campaign"], "pct": out["year_ago"]["pct"],
                         "area_ha": out["year_ago"]["area_ha"],
                         "date_approx": ya_date.isoformat(),
                         "note": "MAGyP prints last campaign's row under the same week-date header"},
            "source": src(url, f"{title.group(0)} · AVANCE DE LA SIEMBRA DE SOJA · TOTAL PAÍS · {hdr.strip()} · "
                               f"{cur_raw.strip()} · {ago_raw.strip()}",
                          page=MAGYP_EST_LIST.format(ym=rep.strftime('%Y-%m')), unit="hectares; % of area to sow")}


def bcr_weekly_link(content: bytes) -> tuple[str, date]:
    """The listing's one weekly core-zone PDF: its absolute URL and the date its name carries."""
    _, s = page_text(content)
    hrefs = list(dict.fromkeys(a["href"] for a in s.find_all("a", href=True) if BCR_WK_PDF.search(a["href"])))
    if not hrefs:
        raise ScraperShapeError("BCR weekly: no gea_<n>_<yyyy>_<mm>_<dd>[_<word>].pdf link, layout changed")
    if len(hrefs) > 1:
        raise ScraperShapeError(f"BCR weekly: {len(hrefs)} different gea_ PDF links, layout changed: {hrefs}")
    href = hrefs[0]
    y, mo, d = BCR_WK_PDF.search(href).groups()
    return (href if href.startswith("http") else "https://www.bcr.com.ar" + href), date(int(y), int(mo), int(d))


def bcr_weekly_week(pdf_text: str, named: date) -> date:
    """The PDF's own "Semana al <date>" stamp, which must be the week its file name carries."""
    wk = re.search(r"Semana al (\d{1,2} de \w+ de \d{4})", pdf_text)
    if not wk:
        raise ScraperShapeError("BCR weekly PDF: no 'Semana al' stamp")
    week = fecha_es(wk.group(1))
    if week != named:
        raise ScraperShapeError(f"BCR weekly PDF: stamped {week.isoformat()} but its file is named "
                                f"{named.isoformat()}, not this listing's report")
    return week


def bcr() -> dict:
    out = {}
    try:
        out["magyp"] = magyp_progress()
    except requests.RequestException as exc:
        out["magyp"] = na(f"MAGyP weekly estimates report unreachable ({exc})")
    try:
        r = get(BCR_EST)
        t, page = page_text(r.content)
        soy = re.search(r"Soja Area Sembrada Rinde Produccion 2026/2027 ([\d,]*) ?MILLONES HA "
                        r"([\d,]*) ?QQ/HA ([\d,]*) ?MILLONES TN "
                        r"2025/2026 ([\d,]*) ?MILLONES HA ([\d,]*) ?QQ/HA ([\d,]*) ?MILLONES TN", t)
        rep = re.search(r"Descargar - (\d{1,2} de \w+ de \d{4})", t)
        hor, soy_para = bcr_soy_horizon(page)
        plant = re.search(r"La implantación de soja avanzó en un (\d+)% cuando un año atrás ([^.]+)\.", t)
        if not soy or not rep:
            raise ScraperShapeError("BCR estimates: soy row or report date not found, layout changed")
        f = lambda s: float(s.replace(",", ".")) if s else None  # noqa: E731
        hor_ctx = re.search(r"[^.]*hay implantadas [^.]+\.", soy_para) if soy_para else None
        out["national"] = {
            "state": "ok", "report_date": fecha_es(rep.group(1)).isoformat(),
            "new": {"campaign": "2026/2027", "area_mha": f(soy.group(1)), "yield_qq_ha": f(soy.group(2)),
                    "prod_mt": f(soy.group(3))},
            "old": {"campaign": "2025/2026", "area_mha": f(soy.group(4)), "yield_qq_ha": f(soy.group(5)),
                    "prod_mt": f(soy.group(6))},
            "horizon_mt": f(hor.group(1)) if hor else None,
            "planted_pct": float(plant.group(1)) if plant else None,
            "why": {k: v for k, v in {
                "prod_mt": "BCR's table leaves the 2026/27 production cell blank" if not soy.group(3) else None,
                "yield_qq_ha": "BCR's table leaves the 2026/27 yield cell blank" if not soy.group(2) else None,
                "horizon_mt": "no soy production horizon sentence in this report's soy paragraph" if not hor else None,
                "planted_pct": "no national planting sentence in this report" if not plant else None}.items() if v},
            "source": src(BCR_EST, " ".join(x.group(0) for x in (soy, plant, hor_ctx, hor) if x),
                          unit="million ha, qq/ha, million t"),
        }
    except requests.RequestException as exc:
        out["national"] = na(f"BCR national estimate page unreachable ({exc})")
    try:
        url, named = bcr_weekly_link(get(BCR_WK).content)
        raw = get(url).content
        pt = re.sub(r"\s+", " ", " ".join(p.extract_text() or "" for p in pypdf.PdfReader(io.BytesIO(raw)).pages))
        week = bcr_weekly_week(pt, named)
        wk = re.search(r"Semana al \d{1,2} de \w+ de \d{4}", pt)
        m = re.search(r"La siembra de soja de 1ra alcanza el (\d+)% del área intencionada en la región núcleo[^.]*\.",
                      pt)
        out["core"] = {"state": "ok", "week": week.isoformat(),
                       "first_soy_planted_pct": float(m.group(1)) if m else None,
                       "why": ({} if m else
                               {"first_soy_planted_pct": "this week's report has no first-crop soy planting sentence"}),
                       "source": src(url, (wk.group(0) + " " + (m.group(0) if m else "")), page=BCR_WK,
                                     unit="% of intended area, core zone")}
    except requests.RequestException as exc:
        out["core"] = na(f"BCR weekly core-zone report unreachable ({exc})")
    # BCBA: primary only. The hunt found it behind a Cloudflare block; news reprints are one-off URLs, not reproducible.
    try:
        rr = S.get(BCBA, timeout=REQUEST_TIMEOUT)
        snippet = page_text(rr.content)[0][:160]
        blocked = "blocked" in snippet.lower()
        out["bcba"] = na("the Bolsa de Cereales site refused this edition "
                         f"(HTTP {rr.status_code}{', a Cloudflare block' if blocked else ''}). "
                         "News reprints are one-off articles, so they are not used" if rr.status_code != 200 else
                         "Bolsa de Cereales primary site answered, but no parser exists for it yet "
                         "(it was blocked when the source was proven)",
                         source=src(BCBA, snippet, status=rr.status_code))
    except requests.RequestException as exc:
        out["bcba"] = na(f"Bolsa de Cereales primary site unreachable ({exc})")
    return out


def main() -> None:
    parts = {}
    for key, fn in (("djve", djve), ("compras", compras), ("dex", dex), ("crush", molienda), ("estimates", bcr)):
        try:
            parts[key] = fn()
        except requests.RequestException as exc:
            # Transport failure is a gap, said as one. A changed format (ScraperShapeError) is not caught: it crashes.
            parts[key] = na(f"source unreachable on {EDITION}: {exc}")
        print(f"{key}: {parts[key].get('state', 'ok') if isinstance(parts[key], dict) else 'ok'}", file=sys.stderr)
    E.write("argentina", {"state": "ok", "edition_date": EDITION.isoformat(), "kinds": KINDS, **parts})


if __name__ == "__main__":
    main()
