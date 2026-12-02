"""Mirror World mod: logistics. "Will it load on time?": line-ups, barges, locks, canal.

Run from the Mirror-Market repo root:
    .venv/bin/python <worktree>/mods/export_logistics.py

None of these sources is in the repo yet (sources/markets.md ranks 6, 7, 10), so this exporter
fetches them itself, keyless, along the proven probe scripts in sources/probes/markets/:
  - Paranaguá line-up       n10_lineup_appa_paranagua.py   (APPA appaweb, export corridor report)
  - Santos expected vessels n10_lineup_santos_esperados.py (Autoridade Portuária de Santos)
  - Brazil weekly shipments n10_lineup_anec.py            (ANEC weekly PDF, Cargonave schedules)
  - Argentina line-up       n10_lineup_nabsa.py           (Agencia Marítima NABSA daily PDF)
  - US barge rates          n09_barge_socrata.py          (USDA AMS GTR on AgTransport Socrata)
  - Mississippi / Illinois  n12_logistics_locks_lpms.py   (USACE LPMS lock status JSON)
  - Panama Canal            n12_logistics_panama.py       (ACP Gatun level, draft projection, posts)

Rules kept here:
  - Every block carries its source URL, the retrieval time and a verbatim snippet.
  - A source that does not answer becomes n/a with that reason. A source that answers in a
    shape this parser does not know raises FormatChanged and the export fails (hard fail).
  - No unit conversion. Tonnes are the sources' own tonnes; barge USD/ton stays in the
    source's ton (the source does not say which ton, so no USD/MT figure is derived; see NOTES).
    Lake level and drafts stay in the ACP's feet. Number parsing (pt-BR "71.200,000") is
    separator handling only.
  - Derived figures (days waiting, week-on-week change) are differences of the source's own
    fields, flagged `derived` in the payload.
"""
from __future__ import annotations

import contextlib
import csv
import io
import json
import re
import shutil
import statistics
import subprocess
import sys
from collections import Counter, defaultdict
from datetime import date, datetime, timezone
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent))
import _edition as E  # noqa: E402
import requests  # noqa: E402
from bs4 import BeautifulSoup  # noqa: E402

from pricing.semantics import QUOTE_KIND_LABELS, is_price_quote_kind  # noqa: E402

UA = {"User-Agent": "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 "
                    "(KHTML, like Gecko) Chrome/130.0 Safari/537.36"}
RUN_AT = datetime.now(timezone.utc)
TODAY = RUN_AT.date()

# Chip words. Line-ups, locks and the canal are observations, not prices (pricing.semantics
# NON_PRICE_QUOTE_KINDS); barge rates are a weekly published assessment of freight.
assert not is_price_quote_kind("observation")
KINDS = {
    "lineup": "port line-up",
    "agency": "agency line-up",
    "anec": "weekly shipments",
    "barge": QUOTE_KIND_LABELS["weekly_assessment"],
    "locks": "lock status",
    "canal": "ACP projection",
}


class FormatChanged(RuntimeError):
    """The source answered, but not in the shape the probe proved. Fails the export."""


class Unreachable(Exception):
    """The source did not answer this run. Renders n/a with the reason."""


class NotHere(Exception):
    """A local prerequisite is missing (e.g. pdftotext). Renders n/a with the reason as written."""


def get(url: str, *, timeout: int = 60, tries: int = 2, **kw) -> requests.Response:
    last = None
    for _ in range(tries):
        try:
            r = requests.get(url, headers=UA, timeout=timeout, **kw)
            r.raise_for_status()
            return r
        except requests.RequestException as exc:
            last = exc
    raise Unreachable(f"{url.split('?')[0]} did not answer ({type(last).__name__}: {str(last)[:120]})")


def stamp() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def source(url: str, snippet: str, retrieved_at: str) -> dict:
    return {"url": url, "retrieved_at": retrieved_at, "snippet": re.sub(r"\s+", " ", snippet).strip()[:400]}


def run(name: str, fn) -> dict:
    try:
        out = fn()
    except Unreachable as exc:
        print(f"  {name}: n/a ({exc})", file=sys.stderr)
        return {"state": "n/a", "reason": f"the source did not answer this run: {exc}"}
    except NotHere as exc:
        print(f"  {name}: n/a ({exc})", file=sys.stderr)
        return {"state": "n/a", "reason": str(exc)}
    print(f"  {name}: ok", file=sys.stderr)
    return {"state": "ok", **out}


def need(cond: bool, what: str) -> None:
    if not cond:
        raise FormatChanged(what)


def ptbr(s: str) -> float | None:
    """'71.200,000' -> 71200.0 ; '' -> None. Anything else raises."""
    s = (s or "").replace("Tons.", "").strip()
    if not s:
        return None
    need(bool(re.fullmatch(r"\d{1,3}(\.\d{3})*(,\d+)?", s)), f"pt-BR number {s!r}")
    return float(s.replace(".", "").replace(",", "."))


def dmy(s: str) -> datetime | None:
    """'10/10/2026 18:18' or '28/11/2026 21:07:00' or '06/11/2026' -> naive local datetime."""
    s = (s or "").strip()
    if not s:
        return None
    for fmt in ("%d/%m/%Y %H:%M:%S", "%d/%m/%Y %H:%M", "%d/%m/%Y"):
        try:
            return datetime.strptime(s, fmt)
        except ValueError:
            pass
    raise FormatChanged(f"date {s!r}")


def days(a: datetime | None, b: datetime | None) -> float | None:
    if a is None or b is None or b < a:
        return None
    return round((b - a).total_seconds() / 86400, 1)


def iso(dt: datetime | date | None) -> str | None:
    return dt.isoformat() if dt else None


def tally(rows: list[dict]) -> dict:
    """{product: {vessels, tonnes}}; tonnes None when any row lacks one (a blank is never a zero)."""
    out: dict = {}
    for p in ("beans", "meal", "oil"):
        rs = [r for r in rows if r["product"] == p]
        tons = [r["tonnes"] for r in rs]
        out[p] = {"vessels": len({(r["vessel"], r.get("imo")) for r in rs}), "rows": len(rs),
                  "tonnes": sum(tons) if all(t is not None for t in tons) else None,
                  "tonnes_missing_rows": sum(1 for t in tons if t is None)}
    return out


# ── Brazil: Paranaguá (APPA export corridor line-up) ──────────────────────────────────────────
APPA = "https://www.appaweb.appa.pr.gov.br/appaweb/pesquisa.aspx?WCI=relEmitirLineUpCorex"
APPA_PRODUCT = {"SOJA": "beans", "FARELO DE SOJA": "meal", "OLEO DE SOJA": "oil", "ÓLEO DE SOJA": "oil"}
APPA_STAGE = [  # section-title prefix -> (stage key, words). Order matters ("PRÉ-LINE UP" before "LINE UP").
    ("ATRACADOS", "berthed", "berthed, loading"),
    ("PROGRAMADOS", "scheduled", "scheduled to berth"),
    ("PRÉ-LINE UP", "pre_lineup", "pre line-up"),
    ("LINE UP", "lineup", "in line-up"),
    ("ANUNCIADOS", "announced", "announced"),
    ("DESPACHADOS", "sailed", "sailed, last 72 hours"),
]


def paranagua() -> dict:
    at = stamp()
    r = get(APPA, timeout=180)
    soup = BeautifulSoup(r.content, "lxml")
    text = soup.get_text(" ", strip=True)
    em = re.search(r"Emissão:\s*(\d{2}/\d{2}/\d{4} \d{2}:\d{2})", text)
    need(em is not None, "APPA: no 'Emissão:' timestamp")
    issued = dmy(em.group(1))
    sections: dict[str, list[dict]] = {}
    for tb in soup.find_all("table"):
        rows = [[c.get_text(" ", strip=True) for c in tr.find_all(["td", "th"])] for tr in tb.find_all("tr")]
        rows = [x for x in rows if any(x)]
        if len(rows) >= 2 and len(rows[0]) == 1:
            hdr = rows[1]
            odd = [x for x in rows[2:] if len(x) != len(hdr)]
            need(not odd,
                 f"APPA {rows[0][0]}: {len(odd)} rows with {len(odd[0]) if odd else 0} cells, "
                 f"header has {len(hdr)}")
            sections[rows[0][0]] = [{**dict(zip(hdr, x, strict=False)), "_raw": " ".join(x)} for x in rows[2:]]
            if sections[rows[0][0]] or len(rows) > 2:
                need({"EMBARCAÇÃO", "PRODUTOS", "TONS PREV"} <= set(hdr), f"APPA {rows[0][0]}: header {hdr}")
    need(any(k.startswith("LINE UP") for k in sections) and "ATRACADOS" in sections,
         f"APPA: sections {sorted(sections)}")
    vessels, unknown = [], set()
    for title, rows in sections.items():
        stage = next(((k, w) for pre, k, w in APPA_STAGE if title.upper().startswith(pre)), None)
        need(stage is not None, f"APPA: unknown section {title!r}")
        for row in rows:
            prod = row.get("PRODUTOS", "").strip().upper()
            if "SOJA" in prod and prod not in APPA_PRODUCT:
                unknown.add(prod)
            if prod not in APPA_PRODUCT:
                continue
            arrived = dmy(row.get("CHEGADA"))
            berthed = dmy(row.get("ATRACAÇÃO"))
            sailed = dmy(row.get("DESATRACAÇÃO"))
            v = {"stage": stage[0], "stage_words": stage[1], "vessel": row["EMBARCAÇÃO"], "imo": row.get("IMO"),
                 "berth": row.get("BERÇO"), "product": APPA_PRODUCT[prod], "product_source": prod,
                 "tonnes": ptbr(row.get("TONS PREV")), "arrived": iso(arrived), "eta": iso(dmy(row.get("ETA"))),
                 "berthed_at": iso(berthed), "sailed_at": iso(sailed), "_raw": row["_raw"]}
            if stage[0] == "berthed":
                v["wait_days"], v["wait_kind"] = days(arrived, berthed), "arrival to berthing"
            elif stage[0] == "sailed":
                v["wait_days"], v["wait_kind"] = days(arrived, sailed), "arrival to sailing"
            else:
                v["wait_days"] = days(arrived, issued) if arrived and arrived <= issued else None
                v["wait_kind"] = "arrival to report time" if v["wait_days"] is not None else "not yet arrived"
            vessels.append(v)
    need(not unknown, f"APPA: unmapped soy products {sorted(unknown)}")
    queue = [v for v in vessels if v["stage"] in ("scheduled", "lineup", "pre_lineup", "announced")]
    waiting = [v["wait_days"] for v in queue if v["wait_days"] is not None]
    first = next((v for v in vessels if v["product"] == "beans"), vessels[0] if vessels else None)
    snip = f"Emissão: {em.group(1)}" + (f" | {first['_raw']}" if first else "")
    return {
        "port": "Paranaguá", "report": "Corredor de Exportação line-up (grain berths)",
        "as_of": iso(issued), "as_of_note": "report issue time, local (Brasília)",
        "age_days": (TODAY - issued.date()).days, "age_budget_days": 1,
        "source": source(APPA, snip, at),
        "queue": tally(queue), "berthed": tally([v for v in vessels if v["stage"] == "berthed"]),
        "sailed_72h": tally([v for v in vessels if v["stage"] == "sailed"]),
        "wait": {"vessels_with_arrival": len(waiting), "max_days": max(waiting) if waiting else None,
                 "median_days": round(statistics.median(waiting), 1) if waiting else None, "derived": True,
                 "how": "report issue time minus the vessel's CHEGADA (arrival) field, "
                        "vessels arrived and not yet berthed"},
        "china": {"state": "n/a", "reason": "the APPA line-up has no destination column"},
        "sections": {t: len(rows) for t, rows in sections.items()},
        "vessels": [{k: v for k, v in x.items() if k != "_raw"} for x in vessels],
        "unit": "t", "unit_note": "TONS PREV, the planned cargo as printed by APPA",
    }


# ── Brazil: Santos (expected vessels by cargo group) ─────────────────────────────────────────
SANTOS = ("https://www.portodesantos.com.br/informacoes-operacionais/operacoes-portuarias/"
          "navegacao-e-movimento-de-navios/navios-esperados-carga/")
SANTOS_PRODUCT = {"SOJA A GRANEL": "beans", "SOJA": "beans", "SOJA EM GRAOS": "beans",
                  "FARELO DE SOJA": "meal", "FARELO DE SOJA A GRANEL": "meal",
                  "OLEO DE SOJA": "oil", "ÓLEO DE SOJA": "oil", "OLEO DE SOJA A GRANEL": "oil"}


def santos() -> dict:
    at = stamp()
    r = get(SANTOS)
    soup = BeautifulSoup(r.content, "lxml")
    seen, unknown, groups = {}, set(), Counter()
    for tb in soup.find_all("table"):
        rows = [[c.get_text(" ", strip=True) for c in tr.find_all(["td", "th"])] for tr in tb.find_all("tr")]
        if len(rows) < 2:
            continue
        grp, hdr = rows[0][0], [h.split(" ")[0] for h in rows[1]]
        need(hdr[:1] == ["Navio"] and "Mercadoria" in hdr and "Peso" in hdr and "IMO" in hdr,
             f"Santos {grp}: header {rows[1]}")
        ix = {h: i for i, h in enumerate(hdr)}
        short = [x for x in rows[2:] if any(x) and len(x) < len(hdr)]
        need(not short, f"Santos {grp}: {len(short)} rows shorter than the header")
        body = [x for x in rows[2:] if any(x)]
        groups[grp] += len(body)
        for x in body:
            goods = x[ix["Mercadoria"]].strip().upper()
            if "SOJA" in goods and goods not in SANTOS_PRODUCT:
                unknown.add(goods)
            if goods not in SANTOS_PRODUCT or x[ix["Operaç"]].strip() != "EMB":
                continue
            wt = x[ix["Peso"]].strip()
            need(wt == "" or wt.isdigit(), f"Santos weight {wt!r}")
            key = (x[0], x[ix["IMO"]], SANTOS_PRODUCT[goods])  # the same parcel can repeat in a priority group
            arr = dmy(x[ix["Cheg/Arrival"]])
            seen.setdefault(key, {"vessel": x[0], "imo": x[ix["IMO"]].lstrip("0"), "group": grp,
                                  "product": SANTOS_PRODUCT[goods], "product_source": goods,
                                  "tonnes": float(wt) if wt else None, "arrival": iso(arr),
                                  "arrival_passed": bool(arr and arr.date() <= TODAY),
                                  "terminal": x[ix["Terminal"]], "_raw": " ".join(x)})
    need(bool(groups), "Santos: no tables parsed")
    need(not unknown, f"Santos: unmapped soy goods {sorted(unknown)}")
    vessels = sorted(seen.values(), key=lambda v: v["arrival"] or "")
    first = next((v for v in vessels if v["product"] == "beans"), None)
    snip = first["_raw"] if first else "no soy loading row; groups: " + ", ".join(f"{g} {n}" for g, n in groups.items())
    return {
        "port": "Santos", "report": "Navios esperados (expected vessels), loading (EMB) rows",
        "as_of": at, "as_of_note": "the page prints no timestamp; dated by retrieval", "age_days": 0,
        "age_budget_days": 1,
        "source": source(SANTOS, snip, at),
        "expected": tally(vessels),
        "arrival_passed": sum(1 for v in vessels if v["arrival_passed"]),
        "wait": {"state": "n/a", "reason": "the page lists expected arrivals with no berthing time, "
                                           "and vessels already "
                                           "arrived stay listed, so a waiting time cannot be read from it"},
        "china": {"state": "n/a", "reason": "the Santos expected-vessel list has no destination column"},
        "vessels": [{k: v for k, v in x.items() if k != "_raw"} for x in vessels],
        "unit": "t", "unit_note": "Peso (t), as printed by the port authority",
    }


# ── Brazil: ANEC weekly shipments (all ports, tonnes) ─────────────────────────────────────────
ANEC_IDX = "https://anec.com.br/estatisticas/"
MONTHS = {m: i for i, m in enumerate(
    ["Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"], 1)}


def anec_period(s: str, year: int) -> dict:
    m = re.fullmatch(r"(\d+)\w*\s+to\s+(\d+)\w*\s+(\w{3})\w*", s.strip())
    need(m is not None, f"ANEC period {s!r}")
    mon = MONTHS.get(m.group(3)[:3].title())
    need(mon is not None, f"ANEC month {s!r}")
    end = date(year, mon, int(m.group(2)))
    start_mon = mon if int(m.group(1)) <= int(m.group(2)) else (mon - 1 or 12)
    start = date(year if start_mon <= mon else year - 1, start_mon, int(m.group(1)))
    return {"label": s.strip(), "start": start.isoformat(), "end": end.isoformat()}


def anec() -> dict:
    if not shutil.which("pdftotext"):
        raise NotHere("poppler's pdftotext is not installed on this machine, "
                      "and pypdf reads blank tables from this PDF")
    at = stamp()
    idx = get(ANEC_IDX)
    weeks = sorted({(int(y), int(w))
                    for w, y in re.findall(r"biblioteca/estatisticas-semana-(\d+)-(\d{4})/", idx.text)})
    need(bool(weeks), "ANEC: no weekly statistics link on the index")
    y, w = weeks[-1]
    page = get(f"https://anec.com.br/biblioteca/estatisticas-semana-{w}-{y}/")
    pm = re.search(r'https?://anec\.com\.br/[^"\']+\.pdf', page.text)
    need(pm is not None, "ANEC: no PDF on the weekly page")
    pdf = get(pm.group(0), timeout=120)
    need(pdf.content.startswith(b"%PDF"), "ANEC: link is not a PDF")
    txt = subprocess.run(["pdftotext", "-layout", "-", "-"], input=pdf.content, capture_output=True, check=True
                         ).stdout.decode("utf-8", "replace")
    pages = txt.split("\f")
    need(len(pages) > 2, "ANEC: fewer than 3 pages")
    p1 = pages[1]
    per = re.findall(r"\((\d+\w* to \d+\w* \w+) ?\)", p1)
    need(len(per) == 2, f"ANEC: periods {per}")
    hdr = re.search(r"PORT\s+Soybean\s+Soybean meal\s+Maize\s+Wheat\s+DDGS\s+Sorghum\s+Soybean\s+Soybean meal", p1)
    need(hdr is not None, "ANEC: weekly table header changed")
    tot = re.search(r"^\s*TOTAL\s+(.+)$", p1, re.M)
    need(tot is not None, "ANEC: no TOTAL row")
    toks = tot.group(1).split()
    need(len(toks) == 12 and all(re.fullmatch(r"-|\d{1,3}(\.\d{3})*", t) for t in toks), f"ANEC TOTAL tokens {toks}")
    val = lambda t: None if t == "-" else float(t.replace(".", ""))  # noqa: E731
    last, cur = [val(t) for t in toks[:6]], [val(t) for t in toks[6:]]
    need("*Based on shipment schedule" in p1, "ANEC: current-week footnote missing")
    mon = re.search(r"^\s*([A-Z][a-z]+)\*\s+([\d.]+)\s+([\d.]+)", pages[2], re.M)
    need(mon is not None, "ANEC: no starred month row")
    periods = [anec_period(p, y) for p in per]
    end = date.fromisoformat(periods[1]["end"])
    return {
        "report": f"ANEC weekly statistics, week {w}/{y}", "week": w, "year": y,
        "as_of": periods[1]["end"], "age_days": (TODAY - end).days, "age_budget_days": 7,
        "source": source(pm.group(0), tot.group(0), at),
        "last_week": {"period": periods[0], "beans_t": last[0], "meal_t": last[1]},
        "current_week": {"period": periods[1], "beans_t": cur[0], "meal_t": cur[1],
                         "note": "Based on shipment schedule (ANEC's own footnote)"},
        "month": {"name": mon.group(1), "beans_t": float(mon.group(2).replace(".", "")),
                  "meal_t": float(mon.group(3).replace(".", "")),
                  "note": "Monthly total based on shipment schedule (ANEC's own footnote)"},
        "unit": "t", "unit_note": "metric tons, as the ANEC table states", "basis": "Source: Cargonave (ANEC footer)",
        "lag_note": "ANEC posts its PDF to the site days after the Tuesday release the press quotes",
    }


# ── Argentina: NABSA line-up ─────────────────────────────────────────────────────────────────
NABSA = "https://www.nabsa.com.ar/assets/vessel_update.pdf"
NABSA_PRODUCT = {"SOYA BEAN": "beans", "SOYA BEANS": "beans", "SOYBEANS": "beans", "SOYBEAN": "beans",
                 "SOYBEANMEAL": "meal", "SOYBEAN MEAL": "meal", "SOYA MEAL": "meal", "SOYA PELLETS": "meal",
                 "SOYBEAN OIL": "oil", "SOYA OIL": "oil", "SOYA BEAN OIL": "oil",
                 "NEUTRALIZED SOYBEAN OIL": "oil", "CRUDE SOYBEAN OIL": "oil", "DEGUMMED SOYBEAN OIL": "oil"}
NABSA_OTHER_SOY = {"SOYA HULL PELLETS", "SOYBEAN HULL PELLETS", "SOYA HULLS"}  # a by-product; counted apart
# new label 1 Dec 2026; not counted as soybean oil until confirmed, counted apart
NABSA_UNCONFIRMED_SOY = {"SOYA BEAN OIL (BLEND)"}
UP_RIVER = {"SAN LORENZO", "ROSARIO", "SAN NICOLAS", "RAMALLO", "VILLA CONSTITUCION", "ARROYO SECO", "TIMBUES"}
URUGUAY = re.compile(r"\(R\.O\.U\.?\)")
OPS = re.compile(r"^(load|discharge)\b")
REST = re.compile(r"^(?P<ops>load|discharge)\s+(?P<tons>\S+)\s+(?P<comm>\S.*?)(?:\s{2,}(?P<dest>\S.*?))?"
                  r"(?:\s{2,}(?P<origin>\S.*?))?(?:\s{2,}(?P<chart>\S.*?))?\s*$")
STATUS = re.compile(r"^(?:(?P<kind>ETA|AT|ETB|ETF)(?:\s+(?P<where>[A-Z. ]+?))?(?:\s+(?P<d>\d{1,2}/\d{1,2}))?"
                    r"|(?P<word>BERTHED|\(REJECTED\)))$")


def nabsa_date(dm: str | None, circ: date) -> date | None:
    """'04/12' with a circular of 27 Nov 2026 -> 2026-12-04; '02/01' -> 2027-01-02 (nearest year to the circular)."""
    if not dm:
        return None
    d, m = map(int, dm.split("/"))
    cands = []
    for k in (-1, 0, 1):
        with contextlib.suppress(ValueError):  # 29/02 outside a leap year, or a malformed day
            cands.append(date(circ.year + k, m, d))
    need(bool(cands), f"NABSA date {dm!r}")
    return min(cands, key=lambda x: abs((x - circ).days))


# The PDF's own legend, e.g. "Notes: REC (RECALADA PILOT STATION), AT CZONE (AT COMMON ZONE- LA PLATA ROADS)".
# An 'AT <place>' token is named from this legend; a place the legend does not define keeps its raw code.
NABSA_NOTES = re.compile(r"^\s*Notes:\s*(?P<body>.+)$", re.M)
NABSA_PLACE = {"REC": ("RECALADA PILOT STATION", "Recalada"),
               "CZONE": ("COMMON ZONE- LA PLATA ROADS", "the La Plata roads (common zone)")}


def nabsa_places(txt: str) -> dict[str, str]:
    """Place code -> words, checked against the PDF's Notes legend. Hard-fails when the legend moved."""
    m = NABSA_NOTES.search(txt)
    need(m is not None, "NABSA: no 'Notes:' legend line")
    body = m["body"]
    out = {}
    for code, (legend, words) in NABSA_PLACE.items():
        need(legend in body, f"NABSA: legend no longer defines {code} as {legend!r}: {body[:160]!r}")
        out[code] = words
    return out


def _on(x: str | None) -> date | None:
    return date.fromisoformat(x) if x and x != "given" else None


def nabsa_state(st: dict, circ: date) -> str:
    """One row's state on the circular date.

    rejected  (REJECTED) printed
    departed  ETF before the circular date: the row is history (dropped from the line-up and counted)
    expected  ETA after the circular date (whatever ETB/ETF it also forecasts)
    loading   BERTHED, or ETB <= circular <= ETF
    etf_only  ETF on or after the circular date with no ETA, ETB or AT printed: NABSA gives no berthing
              date, so the row is not assumed to be loading; it is counted on its own
    waiting   AT <place>, or an ETB not yet reached (or ETB reached with no ETF printed)
    expected  ETA on or before the circular date and nothing else (due, not yet reported at the roads)
    other     no status printed
    """
    eta, etb, etf = _on(st["eta"]), _on(st["etb"]), _on(st["etf"])
    if st["rejected"]:
        return "rejected"
    if etf and etf < circ:
        return "departed"
    if eta and eta > circ:
        return "expected"
    if st["berthed"]:
        return "loading"
    if etf and etb and etb <= circ <= etf:
        return "loading"
    if etf and not st["etb"] and not st["at"] and not st["eta"]:
        return "etf_only"
    if st["at"] or st["etb"]:
        return "waiting"
    if st["eta"]:
        return "expected"
    return "other"  # no status printed, or an undated ETF alone


def nabsa() -> dict:
    if not shutil.which("pdftotext"):
        raise NotHere("poppler's pdftotext is not installed on this machine")
    at = stamp()
    r = get(NABSA)
    need(r.content.startswith(b"%PDF"), "NABSA: vessel_update.pdf is not a PDF")
    txt = subprocess.run(["pdftotext", "-layout", "-", "-"], input=r.content, capture_output=True, check=True
                         ).stdout.decode("utf-8", "replace")
    hdr = re.search(r"Line Up:\s+([A-Z][a-z]+ \d{1,2}, \d{4})\s+Circ\.Nbr\.:\s*(\d+)", txt)
    need(hdr is not None, "NABSA: no 'Line Up: <date> Circ.Nbr.' header")
    need(re.search(r"^Port\s+Terminal\s+Vessel\s+ETA\s+ETB\s+ETF\s+Ops\s+Tons\s+Commodity\s+Destination", txt, re.M)
         is not None, "NABSA: column header changed")
    circ = datetime.strptime(hdr.group(1), "%B %d, %Y").date()
    places = nabsa_places(txt)
    rows, unparsed, unknown = [], [], set()
    for line in txt.splitlines():
        if not re.search(r"\s(load|discharge)\s", line):
            continue
        f = re.split(r"\s{2,}", line.strip())
        i = next((k for k, x in enumerate(f) if OPS.match(x)), None)
        m = REST.match("  ".join(f[i:])) if i is not None and i >= 3 else None
        if not m or not re.fullmatch(r"\d{1,3}(\.\d{3})*", m["tons"]):
            unparsed.append(line.strip()[:160])
            continue
        st = {"eta": None, "at": None, "at_where": None, "etb": None, "etf": None, "berthed": False,
              "rejected": False, "raw": []}
        for tok in f[3:i]:
            s = STATUS.match(tok.strip())
            need(s is not None, f"NABSA status token {tok!r}")
            st["raw"].append(tok.strip())
            if s["word"] == "BERTHED":
                st["berthed"] = True
            elif s["word"]:
                st["rejected"] = True
            else:
                st[s["kind"].lower()] = iso(nabsa_date(s["d"], circ)) or "given"
                if s["kind"] == "AT":
                    st["at_where"] = (s["where"] or "").strip() or None
        state = nabsa_state(st, circ)
        comm = m["comm"].strip()
        if ("SOY" in comm and comm not in NABSA_PRODUCT and comm not in NABSA_OTHER_SOY
                and comm not in NABSA_UNCONFIRMED_SOY):
            unknown.add(comm)
        rows.append({"_raw": line.strip(), "port": f[0], "terminal": f[1], "vessel": f[2], "ops": m["ops"],
                     "tonnes": float(m["tons"].replace(".", "")), "commodity": comm,
                     "product": NABSA_PRODUCT.get(comm), "dest": (m["dest"] or "").strip() or None,
                     "charterer": (m["chart"] or "").strip() or None, "state": state, "status_raw": " ".join(st["raw"]),
                     "eta": st["eta"], "arrived_at": st["at"], "arrived_where": st["at_where"],
                     "arrived_place": places.get(st["at_where"], st["at_where"]) if st["at_where"] else None,
                     "etb": st["etb"], "etf": st["etf"],
                     "wait_days": ((circ - date.fromisoformat(st["at"])).days
                                   if st["at"] and st["at"] != "given" and state == "waiting" else None)})
    lines_total = len(rows) + len(unparsed)
    need(len(rows) > 0, "NABSA: 0 rows parsed")
    need(len(unparsed) <= 0.1 * lines_total, f"NABSA: {len(unparsed)} of {lines_total} rows unparsed: {unparsed[:3]}")
    need(not unknown, f"NABSA: unmapped soy commodities {sorted(unknown)}")
    soy_all = [x for x in rows if x["ops"] == "load" and x["product"] and not URUGUAY.search(x["port"])]
    gone = [x for x in soy_all if x["state"] == "departed"]
    soy = [x for x in soy_all if x["state"] != "departed"]
    up = [x for x in soy if x["port"] in UP_RIVER]
    by = {}
    for p in ("beans", "meal", "oil"):
        rs = [x for x in up if x["product"] == p]
        by[p] = {"rows": len(rs), "vessels": len({x["vessel"] for x in rs}), "tonnes": sum(x["tonnes"] for x in rs),
                 "china_rows": sum(1 for x in rs if x["dest"] and "CHINA" in x["dest"]),
                 "china_tonnes": sum(x["tonnes"] for x in rs if x["dest"] and "CHINA" in x["dest"]),
                 "dest_named_rows": sum(1 for x in rs if x["dest"] and x["dest"] != "NOT AVAILABLE"),
                 "by_state": {s: {"rows": sum(1 for x in rs if x["state"] == s),
                                  "tonnes": sum(x["tonnes"] for x in rs if x["state"] == s)}
                              for s in ("loading", "etf_only", "waiting", "expected", "other", "rejected")}}
        top = Counter()
        for x in rs:
            if x["dest"] and x["dest"] != "NOT AVAILABLE":
                top[x["dest"]] += x["tonnes"]
        by[p]["top_dest"] = [[d, t] for d, t in top.most_common(4)]
    waited = [x for x in up if x["wait_days"] is not None]
    waits = [x["wait_days"] for x in waited]
    longest = max(waited, key=lambda x: x["wait_days"]) if waited else None
    first = next((x for x in up if x["product"] == "beans"), up[0] if up else None)
    snip = hdr.group(0) + (f" | {first['_raw']}" if first else "")
    other_ar = [x for x in soy if x["port"] not in UP_RIVER]
    return {
        "report": "NABSA vessel line-up", "circular": int(hdr.group(2)), "as_of": circ.isoformat(),
        "age_days": (TODAY - circ).days, "age_budget_days": 4, "source": source(NABSA, snip, at),
        "up_river_ports": sorted(UP_RIVER), "up_river": by,
        "wait": {"rows_with_arrival": len(waits), "max_days": max(waits) if waits else None, "derived": True,
                 "max_where": longest["arrived_where"] if longest else None,
                 "max_place": longest["arrived_place"] if longest else None,
                 "place_named": bool(longest and longest["arrived_where"] in places),
                 "how": "circular date minus the 'AT <place> dd/mm' arrival, rows still waiting to berth; "
                        "the place is named from the PDF's own Notes legend"},
        "places": places,
        "states": {"loading": "BERTHED, or ETB on or before the circular date and ETF on or after it",
                   "etf_only": "an ETF on or after the circular date with no ETA, ETB or arrival printed; "
                               "NABSA gives no berthing date, so it is not counted as loading",
                   "waiting": "AT a named place or an ETB still ahead, not yet loading",
                   "expected": "an ETA after the circular date, or an ETA alone",
                   "other": "no status printed", "rejected": "(REJECTED)",
                   "departed": "ETF before the circular date; left out of every total"},
        "departed": {"rows": len(gone), "tonnes": sum(x["tonnes"] for x in gone),
                     "up_river_rows": sum(1 for x in gone if x["port"] in UP_RIVER),
                     "vessels": [{"vessel": x["vessel"], "port": x["port"], "product": x["product"],
                                  "tonnes": x["tonnes"], "etf": x["etf"]} for x in gone]},
        "other_ports": tally_ports(other_ar),
        "vessels": [{k: v for k, v in x.items() if k != "_raw"}
                    for x in sorted(soy, key=lambda x: (x["port"] not in UP_RIVER, x["product"],
                                                        x["state"], x["vessel"]))],
        "parse": {"rows": len(rows), "unparsed": len(unparsed), "unparsed_sample": unparsed[:3]},
        "hulls_rows": sum(1 for x in rows if x["commodity"] in NABSA_OTHER_SOY),
        "unconfirmed_soy_rows": sum(1 for x in rows if x["commodity"] in NABSA_UNCONFIRMED_SOY),
        "unit": "t", "unit_note": "Tons as printed by NABSA (dot is the thousands separator)",
        "year_note": "the PDF prints dd/mm only; the year is the one nearest the circular date",
    }


def tally_ports(rows: list[dict]) -> list[dict]:
    """Soy load rows outside the Up-River cluster, per port and product."""
    out = defaultdict(lambda: {"rows": 0, "tonnes": 0.0})
    for x in rows:
        k = (x["port"], x["product"])
        out[k]["rows"] += 1
        out[k]["tonnes"] += x["tonnes"]
    return [{"port": p, "product": pr, **v} for (p, pr), v in sorted(out.items())]


# ── US: barge rates (AgTransport Socrata) ────────────────────────────────────────────────────
SOC = "https://agtransport.usda.gov/resource/{}.json"
BARGE_SETS = {"spot": "deqi-uken", "fwd1m": "svms-9yya", "fwd3m": "uuhv-5etw", "per_ton": "7spn-fbua"}
BARGE_ORDER = ["Twin Cities", "Mid-Mississippi", "Lower Illinois", "St. Louis", "Cincinnati", "Lower Ohio",
               "Cairo-Memphis"]
# 7spn-fbua's own description: "(4) St. Louis, from Grafton, IL, to Cape Girardeau, MO" -> its one segment.
STL_SEGMENT = "Cape Girardeau –Grafton"
EMPTY_RATE = "no rate record for that week at that location (the source: \"Empty cells indicate no rate record\")"


def soc(ds: str, n: int = 80) -> tuple[str, list[dict], str]:
    url = SOC.format(ds)
    r = get(url, params={"$order": "date DESC", "$limit": n})
    data = r.json()
    need(isinstance(data, list) and bool(data) and "date" in data[0], f"Socrata {ds}: empty or no date")
    return url, data, r.text


def barge() -> dict:
    at = stamp()
    out, srcs, raw = {}, {}, {}
    for key, ds in BARGE_SETS.items():
        url, data, raw[key] = soc(ds)
        srcs[key] = url
        dates = sorted({r["date"][:10] for r in data}, reverse=True)
        cur = [r for r in data if r["date"][:10] == dates[0]]
        prev = [r for r in data if len(dates) > 1 and r["date"][:10] == dates[1]]
        out[key] = {"week_ending": dates[0], "rows": cur, "prev_week": dates[1] if len(dates) > 1 else None,
                    "prev": prev}
    spot = out["spot"]
    locs = {r["location"] for r in spot["rows"]}
    need("St. Louis" in locs and locs <= set(BARGE_ORDER), f"barge spot locations {sorted(locs)}")

    def pct(rows, loc, field="rate"):
        r = next((x for x in rows if x.get("location") == loc), None)
        if r is None:
            return None, "location not in this week's rows"
        if field not in r:
            return None, EMPTY_RATE
        return float(r[field]), None

    table = []
    for loc in BARGE_ORDER:
        s, sw = pct(spot["rows"], loc)
        p, _ = pct(spot["prev"], loc)
        f1, f1w = pct(out["fwd1m"]["rows"], loc)
        f3, f3w = pct(out["fwd3m"]["rows"], loc)
        m1 = next((x.get("rate_month") for x in out["fwd1m"]["rows"] if x.get("location") == loc), None)
        m3 = next((x.get("rate_month") for x in out["fwd3m"]["rows"] if x.get("location") == loc), None)
        table.append({"location": loc, "spot_pct": s, "spot_why": sw, "prev_pct": p,
                      "chg_pts": round(s - p, 4) if s is not None and p is not None else None,
                      "fwd1m_pct": f1, "fwd1m_why": f1w, "fwd1m_month": int(m1) if m1 else None,
                      "fwd3m_pct": f3, "fwd3m_why": f3w, "fwd3m_month": int(m3) if m3 else None})
    pt = out["per_ton"]
    segs = [{"segment": r["river_system_location"], "usd_per_ton": float(r["price_per_ton"])}
            for r in pt["rows"] if "price_per_ton" in r]
    need(bool(segs), "barge per-ton: no price_per_ton")
    stl = next((s for s in segs if s["segment"] == STL_SEGMENT), None)
    stl_row = next(r for r in table if r["location"] == "St. Louis")
    m = re.search(r'\{[^{}]*"location"\s*:\s*"St\. Louis"[^{}]*\}', raw["spot"])
    need(m is not None, "barge spot: no St. Louis object in the raw response")
    snip = m.group(0)
    return {
        "week_ending": spot["week_ending"], "prev_week": spot["prev_week"],
        "fwd_quoted": out["fwd1m"]["week_ending"], "per_ton_week": pt["week_ending"],
        "age_days": (TODAY - date.fromisoformat(spot["week_ending"])).days, "age_budget_days": 8,
        "source": source(srcs["spot"], snip, at), "sources": srcs,
        "locations": table, "st_louis": {**stl_row, "usd_per_ton": stl["usd_per_ton"] if stl else None,
                                          "usd_per_ton_why": (None if stl
                                                              else f"segment {STL_SEGMENT!r} not in the per-ton rows"),
                                          "segment": STL_SEGMENT},
        "segments": segs,
        "unit_pct": "% of the 1976 tariff benchmark (the source's unit)",
        "unit_ton": "USD/ton", "unit_ton_note": (
            "USD per ton as AgTransport prints it (benchmark × percent of tariff). "
            "The source does not name the ton, so no USD/MT figure is derived here."),
        "week_note": "the dataset's 'Week ending date'",
    }


# ── US: Mississippi / Illinois locks (USACE LPMS) ────────────────────────────────────────────
LPMS = "https://ndc.ops.usace.army.mil/ords/lpms/lock_status_report_json?in_river_code={}"
# A lock note is flagged when one of its sentences states a closure or restriction in force. Standing
# operating instructions ("When tail stage reaches 13' FT Auxiliary Lock is closed", "restrictions start at
# 10.5 Tail stage") are conditional and stay quiet; the full note is kept in the room either way.
ACTIVE = re.compile(r"\b(closed|closure|closing|stoppage|shut ?down|no traffic|suspended|restricted|"
                    r"outdraft in effect|out draft in effect)\b", re.I)
CONDITIONAL = re.compile(r"\b(when|if|at stage|starts? at|recommended|may)\b", re.I)


def flagged(notes: str) -> list[str]:
    return [s.strip() for s in re.split(r"(?<=[.!?])\s+", notes)
            if ACTIVE.search(s) and not CONDITIONAL.search(s)]


def lpms_time(s: str | None) -> str | None:
    """'112926:1400' (MMDDYY:HHMM, local) -> '2026-11-29T14:00'; ':' -> None."""
    if not s or not re.fullmatch(r"\d{6}:\d{4}", s):
        return None
    return datetime.strptime(s, "%m%d%y:%H%M").isoformat(timespec="minutes")


def locks() -> dict:
    at = stamp()
    rivers, alerts, snip = [], [], ""
    for code in ("MI", "IL"):
        url = LPMS.format(code)
        r = get(url)
        try:
            data = json.loads(r.text, strict=False)
        except json.JSONDecodeError as exc:
            raise FormatChanged(f"LPMS {code}: not JSON ({exc})") from exc
        need(isinstance(data, list) and data and "locks" in data[0], f"LPMS {code}: shape")
        for rv in data:
            ls = [lock for lock in rv["locks"] if "lockName" in lock]
            need(all("totalPendingArrivals" in lock and "average24HourDelay" in lock for lock in ls),
                 f"LPMS {code}: fields")
            rows = []
            for lock in ls:
                notes = " ".join((lock.get("notes") or "").split())
                d = str(lock.get("average24HourDelay")).strip()
                delay = float(d) if d not in ("", "None") else None
                row = {"lock": lock["lockName"], "mile": lock.get("lockMile"),
                       "pending": lock.get("totalPendingArrivals"), "delay_min": delay,
                       "read_at": lpms_time(lock.get("readingEntryDateTime")), "notes": notes or None,
                       "flag": flagged(notes)}
                rows.append(row)
                if row["flag"]:
                    alerts.append({"river": rv["riverName"].title(), "lock": row["lock"],
                                   "note": " ".join(row["flag"])})
            worst = max((x for x in rows if x["delay_min"]), key=lambda x: x["delay_min"], default=None)
            reads = sorted(x["read_at"] for x in rows if x["read_at"])
            rivers.append({"river": rv["riverName"].title(), "code": code, "url": url, "locks": len(rows),
                           "pending": (sum(x["pending"] for x in rows)
                                       if all(isinstance(x["pending"], int) for x in rows) else None),
                           "pending_why": (None if all(isinstance(x["pending"], int) for x in rows)
                                           else "a lock reports no pending-arrivals figure"),
                           "pending_locks": sum(1 for x in rows if x["pending"]),
                           "worst": worst, "latest_reading": reads[-1] if reads else None, "rows": rows})
            if not snip:
                lm = re.search(r'\{"lockNumber"[^{}]*"lockName"[^{}]*?"average24HourDelay":[^,]*', r.text)
                snip = lm.group(0) if lm else r.text[:300]
    latest = max((rv["latest_reading"] for rv in rivers if rv["latest_reading"]), default=None)
    age = (TODAY - date.fromisoformat(latest[:10])).days if latest else None
    return {"as_of": latest or at, "as_of_note": "latest lock reading (local time)" if latest else "retrieval time",
            "age_days": age, "age_budget_days": 1,
            "source": source(LPMS.format("MI"), snip, at), "rivers": rivers,
            "alert": bool(alerts), "alerts": alerts,
            "flag_rule": ("a sentence in a lock note stating a closure, stoppage or restriction in force; "
                          "conditional standing "
                          "instructions (when, if, at stage) are not flagged"),
            "unit_delay": "min", "unit_note": "average delay of the past 24 hours, minutes (LPMS)"}


# ── Panama Canal (ACP) ───────────────────────────────────────────────────────────────────────
H2O = "https://evtms-rpts.pancanal.com/eng/h2o/"
WP = "https://pancanal.com/wp-json/wp/v2/"
_CUT = r"\b(reduc\w*|restric\w*|disminu\w*|baja\w*|limit\w*|lower\w*)\b"
RESTRICT = re.compile(rf"\b(calado|draft|draught)\b.*{_CUT}|{_CUT}.*\b(calado|draft|draught)\b", re.I)


def panama() -> dict:
    at = stamp()
    hist = get(H2O + "Download_Gatun_Lake_Water_Level_History.csv")
    lines = hist.text.strip().splitlines()
    need(lines and lines[0].strip() == "DATE_LOG,GATUN_LAKE_LEVEL(FEET)", f"ACP history header {lines[:1]}")
    pts = []
    for ln in lines[-60:]:
        d, v = ln.split(",")
        pts.append((date.fromisoformat(d.strip()), float(v)))
    last_d, last_v = pts[-1]
    ago = next(((d, v) for d, v in reversed(pts) if (last_d - d).days >= 30), None)
    proj = get(H2O + "Gatun_Water_Level_Projection.csv")
    need("projected_date" in proj.text, "ACP projection: no header")
    disclaimer = proj.text[:proj.text.index("projected_date")].strip()
    rows = list(csv.DictReader(io.StringIO(proj.text[proj.text.index("projected_date"):]), skipinitialspace=True))
    need(bool(rows) and {"projected_date", "max_neopanamax_draft_ft", "max_panamax_draft_ft"} <= set(rows[0]),
         f"ACP projection columns {list(rows[0]) if rows else []}")
    pr = [{"date": datetime.strptime(r["projected_date"].strip(), "%m/%d/%Y").date().isoformat(),
           "level_ft": float(r["projected_gatun_water_level"]), "neo_ft": float(r["max_neopanamax_draft_ft"]),
           "panamax_ft": float(r["max_panamax_draft_ft"])} for r in rows]
    low = min(pr, key=lambda r: (r["neo_ft"], r["date"]))
    first_cut = next((r for r in pr if r["neo_ft"] < pr[0]["neo_ft"]), None)
    try:
        posts = get(WP + "posts", params={"per_page": 10, "_fields": "date,title,link"}).json()
        media = get(WP + "media", params={"search": "Advisory", "per_page": 10, "orderby": "date", "order": "desc",
                                         "_fields": "date,title,source_url"}).json()
        notices = sorted([{"date": p["date"][:10], "title": BeautifulSoup(p["title"]["rendered"], "lxml").get_text(),
                           "url": p.get("link") or p.get("source_url"), "type": t}
                          for t, lst in (("post", posts), ("advisory", media)) for p in lst],
                         key=lambda x: x["date"], reverse=True)
        notices_why = None
    except Unreachable as exc:
        notices, notices_why = [], f"ACP notices did not answer: {exc}"
    recent = [n for n in notices if (TODAY - date.fromisoformat(n["date"])).days <= 30]
    alerts = [n for n in recent if RESTRICT.search(n["title"])]
    return {
        "as_of": last_d.isoformat(), "age_days": (TODAY - last_d).days, "age_budget_days": 3,
        "source": source(H2O + "Gatun_Water_Level_Projection.csv",
                         " | ".join(proj.text[proj.text.index("projected_date"):].splitlines()[:2]), at),
        "lake": {"date": last_d.isoformat(), "ft": last_v, "ago_date": ago[0].isoformat() if ago else None,
                 "ago_ft": ago[1] if ago else None,
                 "chg_ft": round(last_v - ago[1], 2) if ago else None,
                 "url": H2O + "Download_Gatun_Lake_Water_Level_History.csv"},
        "projection": {"first": pr[0], "low": low, "first_cut": first_cut, "last": pr[-1], "rows": len(pr),
                       "disclaimer": disclaimer},
        "notices": notices[:6], "notices_why": notices_why,
        "alert": bool(alerts), "alerts": alerts,
        "flag_rule": "an ACP post or advisory in the last 30 days whose title reports a draft reduction or restriction",
        "unit": "ft",
    }


def main() -> None:
    print("logistics export", file=sys.stderr)
    payload = {
        "edition": TODAY.isoformat(), "kinds": KINDS,
        "br": {"paranagua": run("paranagua", paranagua), "santos": run("santos", santos),
               "anec": run("anec", anec)},
        "ar": {"nabsa": run("nabsa", nabsa)},
        "us": {"barge": run("barge", barge), "locks": run("locks", locks), "panama": run("panama", panama)},
    }
    E.write("logistics", payload)


if __name__ == "__main__":
    main()
