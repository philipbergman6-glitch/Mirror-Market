"""Mirror World mod: brazil. Brazil origin depth for the Origins/Brazil sub-panel and the BR room.

Run from the Mirror-Market repo root:
    .venv/bin/python <worktree>/mods/export_brazil.py

Five public sources, each fetched here (none is ingested by the repo yet), each kept with its URL,
retrieval time and a verbatim snippet:
  1. CMA "Prêmio Soja Paranaguá-PR" FOB premiums by shipment month, embedded as JSON in the
     Sistema FAEP quotes page (probe sources/probes/markets/n03_brazil_faep_cma_premiums.py).
  2. AgRural port bids for Santos and Rio Grande (and the other ports on the same SOJA table),
     parsed with the repo's own fetchers.agrural helpers (probe n03_brazil_agrural_ports.py).
  3. CONAB weekly "Progresso de safra" XLSX (probe sources/probes/fundamentals/br_eu_conab_progresso.py).
  4. AgRural weekly planting/harvest % from its own RSS posts (probe br_eu_agrural_plantio.py).
  5. ABIOVE annual soy-complex balance from its public Power BI (probe br_eu_abiove_pbi.py).

Repo functions used: fetchers.agrural (_find_soy_table, _parse_banner_date, _find_header_columns,
_row_cells, _strip_accents), fetchers.cepea._parse_brl_price, pipeline.units.per_sack_to_per_metric_ton
and thousand_metric_tons_to_metric_tons, app.markets.load_markets + Source.to_usd_mt (the one
conversion site), app.block_builders.SiteContext.fx_on (A1 row-date FX), _fx_fields, reference_series
(the CBOT leg every basis is struck on), pricing.semantics.quote_kind_label, config.ORIGIN_LEGS.

A format change hard-fails the export. A source that does not answer is n/a with the reason.
No unit is converted here except through pipeline.units / Source.to_usd_mt.
"""
from __future__ import annotations

import base64
import gzip
import html as htmllib
import io
import json
import re
import sys
import time
from datetime import date, datetime, timezone
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent))
import _edition as E  # noqa: E402
import requests  # noqa: E402
from bs4 import BeautifulSoup  # noqa: E402

import config  # noqa: E402
from analysis.futures.domain import MONTH_ABBR  # noqa: E402
from analysis.futures.providers import open_provider  # noqa: E402
from app.block_builders import SiteContext, _fx_fields  # noqa: E402
from app.markets import load_markets  # noqa: E402
from fetchers import agrural as AG  # noqa: E402
from fetchers.cepea import _parse_brl_price  # noqa: E402
from pipeline.units import per_sack_to_per_metric_ton, thousand_metric_tons_to_metric_tons  # noqa: E402
from pricing.semantics import quote_kind_label  # noqa: E402

UA = {"User-Agent": ("Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 "
                     "(KHTML, like Gecko) Chrome/131.0 Safari/537.36"),
      "Accept-Language": "pt-BR,pt;q=0.9,en;q=0.8"}
NOW = datetime.now(timezone.utc)
TODAY = NOW.date()
MON_PT = {"JAN": 1, "FEV": 2, "MAR": 3, "ABR": 4, "MAI": 5, "JUN": 6, "JUL": 7, "AGO": 8, "SET": 9,
          "OUT": 10, "NOV": 11, "DEZ": 12}

# Kind chips. Prices take the repo's own vocabulary; non-price rows carry what they are.
PHYSICAL = quote_kind_label("physical")
KINDS = {"premium": PHYSICAL, "port": PHYSICAL, "conab": "official survey",
         "agrural": "consultancy survey", "abiove": "industry estimate", "abiove_actual": "industry balance",
         "anec": "shipment schedule"}


class Unreachable(Exception):
    """Transport failure: the section becomes n/a with this reason (never a hard fail)."""


def stamp() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def get(url: str, *, timeout: int = 60, tries: int = 3, **kw) -> requests.Response:
    last = None
    for i in range(tries):
        try:
            r = requests.get(url, headers=UA, timeout=timeout, **kw)
            if r.status_code == 200:
                return r
            last = f"HTTP {r.status_code}"
        except requests.RequestException as exc:
            last = type(exc).__name__
        time.sleep(2 * (i + 1))
    raise Unreachable(f"{url} did not answer ({last} after {tries} tries)")


def na(reason: str, **extra) -> dict:
    return {"state": "n/a", "reason": reason, **extra}


def days_old(d: str | date | None) -> int | None:
    if d is None:
        return None
    d = date.fromisoformat(str(d)[:10]) if not isinstance(d, date) else d
    return (TODAY - d).days


# ── 1. Paranaguá FOB premiums by shipment month (CMA via Sistema FAEP) ──────────────────────────
FAEP_URL = "https://www.sistemafaep.org.br/cotacoes/"
PREMIUM_UNIT_TITLE = "cent US$/bushel"
PREMIUM_UNIT_ID = "centUS$/bushel"
PREMIUM_DESC = re.compile(r"^Soja Premio Fob Pgua (\w{3}) Us\$ Cents/Bu\s*$")


def premiums() -> dict:
    r = get(FAEP_URL)
    at = stamp()
    i = r.text.find("cotacoes = {")
    if i < 0:
        raise SystemExit("FAEP: `cotacoes = {` JS variable not found (page format changed)")
    obj, _ = json.JSONDecoder().raw_decode(r.text[i + len("cotacoes = "):])
    cma = [s for s in obj.get("symbols", []) if (s.get("title") or "").strip().upper() == "CMA"]
    if len(cma) != 1:
        raise SystemExit(f"FAEP: expected one CMA source block, found {len(cma)}")
    soy = cma[0]["groups"]["soybeans"]
    prem = [sg for sg in soy["subgroups"] if "mio soja paranagu" in (sg.get("title") or "").lower()]
    if len(prem) != 1:
        raise SystemExit("FAEP: 'Prêmio Soja Paranaguá-PR' subgroup missing or duplicated")
    prem = prem[0]
    # Unit trap (sources/markets.md §3): the rendered table says R$, the JSON says cents/bu.
    # Trust the JSON, hard-fail on change.
    if prem.get("unitTitle") != PREMIUM_UNIT_TITLE or prem.get("unit") != PREMIUM_UNIT_ID:
        raise SystemExit(f"FAEP: premium unit changed to {prem.get('unitTitle')!r}/{prem.get('unit')!r}")
    months = []
    for m in prem["subgroups"]:
        v = m["values"]
        desc = v["description"].strip()
        dm = PREMIUM_DESC.match(desc)
        if m.get("unit") != PREMIUM_UNIT_ID or m.get("unitId") != PREMIUM_UNIT_ID or dm is None:
            raise SystemExit(f"FAEP: month row unit/description changed: {m.get('unit')!r} {desc!r}")
        mon, yr = int(m["mes"]), int(m["ano"])
        if MON_PT.get(dm[1].upper()) != mon or not m["title"].upper().startswith(dm[1].upper()):
            raise SystemExit(f"FAEP: month label {m['title']!r} / {desc!r} disagrees with mes={mon}")
        last = float(v["last"])
        prev = float(v["prev"]) if v.get("prev") is not None else None
        if not -300 <= last <= 400:
            raise SystemExit(f"FAEP: {m['title']} premium {last} outside the -300..400 cents/bu band")
        months.append({
            "label": m["title"].strip(), "shipment": f"{yr:04d}-{mon:02d}", "symbol": m["symbol"],
            "premium_c_bu": last, "as_of": v["lastDate"], "age_days": days_old(v["lastDate"]),
            "prev_c_bu": prev, "prev_as_of": v.get("prevDate"),
            "change_c_bu": (last - prev) if prev is not None else None,
            "snippet": f"{desc} · last {v['last']} on {v['lastDate']} · prev {v.get('prev')} on {v.get('prevDate')}",
        })
    months.sort(key=lambda x: x["shipment"])
    this_month = f"{TODAY.year:04d}-{TODAY.month:02d}"
    forward = [m for m in months if m["shipment"] > this_month][:6]
    newest = max(m["as_of"] for m in months)
    return {
        "state": "ok", "kind": KINDS["premium"], "age_budget_days": 4, "unit": "cents/bu",
        "unit_source": PREMIUM_UNIT_TITLE,
        "basis": "FOB Paranaguá, over CBOT soybeans",
        "as_of": newest, "age_days": days_old(newest),
        "months": months, "forward": [m["shipment"] for m in forward],
        "current_month_note": next((f"{m['label']} (the current month) last printed {m['as_of']}" for m in months
                                    if m["shipment"] == this_month), None),
        # The CMA rows carry a shipment month and a cents/bu figure, never the CBOT contract they are quoted over.
        # The repo's rule (app.block_builders._named_board): a quote that names no contract has no board to strike
        # against, so no outright is formed and no contract is assumed.
        "outright": na("CMA names the shipment month but not the CBOT contract each premium is quoted over, "
                       "so no contract close can be added without assuming one"),
        "source": {"name": "CMA, Prêmio Soja Paranaguá-PR, via Sistema FAEP", "url": FAEP_URL,
                   "retrieved_at": at, "page_stamp": obj.get("date"),
                   "probe": "sources/probes/markets/n03_brazil_faep_cma_premiums.py",
                   "snippet": f"{prem['title']} [{prem['unitTitle']}] · "
                    f"{next((m['snippet'] for m in months if m['shipment'] in [f['shipment'] for f in forward]), '')}"},
    }


# ── 2. Port bids on truck: Santos, Rio Grande (+ the other ports on the SOJA table) ─────────────
BOARD_KIND = quote_kind_label("board")


def named_board(ctx: SiteContext, when: date) -> tuple[str | None, float | None, str | None]:
    """(contract label, USD/MT close on `when`, reason when withheld) for the basis's CBOT leg.

    The reference series (ZS=F) names no delivery month (config key_labels: "contract not published"), so the
    leg is read as a named contract instead: the nearest-expiry soybean contract on the stored named curve,
    its Layer 11b close on the bid's own session only (invariant 8). USD/MT is the contract spec's own
    conversion (ContractQuote.usd_per_mt)."""
    if ctx.conn is None:
        return None, None, "no database to read the named CBOT curve from"
    prov = open_provider(ctx.conn)
    obs = prov.curve("Soybeans", as_of=when)
    if obs.is_empty:
        return None, None, f"no named CBOT soybean curve stored on or before {when.isoformat()}"
    c = obs.legs[0].contract
    name = f"{MONTH_ABBR[c.month]}-{c.year % 100:02d}"
    bar = next((q for q in prov.close_history(c, as_of=when, sessions=5) if q.observation_date == when), None)
    if bar is None:
        return name, None, f"no CBOT {name} close stored for {when.isoformat()}: no basis struck on another session"
    return name, bar.usd_per_mt, None
AGRURAL_PORTS = {"santos": "SP", "rio grande": "RS", "paranagua": "PR", "sao francisco do sul": "SC",
                 "sao luis": "MA", "barcarena": "PA"}
HEADLINE_PORTS = ("Santos", "Rio Grande", "Paranaguá")


def port_bids(ctx: SiteContext, markets) -> dict:
    r = get(config.AGRURAL_URL)
    at = stamp()
    soup = BeautifulSoup(r.text, "html.parser")
    foot = soup.get_text(" ", strip=True)
    m_foot = re.search(r"[^.]*sobre rodas[^.]*", foot)
    if not m_foot or "saca de 60 kg" not in foot:
        raise SystemExit("AgRural: the 'sobre rodas' / 'saca de 60 kg' footnote is gone (definition or unit changed)")
    table = AG._find_soy_table(soup)
    rows = table.find_all("tr")
    as_of = AG._parse_banner_date(AG._row_cells(rows[0]))
    header = AG._row_cells(rows[1])
    loc_i, price_i = AG._find_header_columns(header)
    norm_head = [AG._strip_accents(c) for c in header]
    if norm_head[:6] != ["estado", "praca", "compra", "variacao hoje", "1 semana", "1 mes"]:
        raise SystemExit(f"AgRural: SOJA header changed: {header!r}")

    br = markets["brazil"]
    src = br.basis  # the market's AgRural basis Source: home_per_mt, BRL. Its to_usd_mt is the conversion site.
    if src is None or src.unit != "home_per_mt" or br.home_currency != "BRL":
        raise SystemExit("brazil basis source is no longer a BRL home_per_mt leg")
    leg = config.ORIGIN_LEGS["br_paranagua"]
    if (leg["incoterm"], leg["carrier"]) != ("DAP", "truck") or not leg["label"].endswith("port bid (on truck)"):
        raise SystemExit(f"repo Paranaguá leg wording changed: {leg['label']!r} {leg['incoterm']}/{leg['carrier']}")
    fx = ctx.fx_on(br.currency_pair, date.fromisoformat(as_of))
    board_c, board, why_board = named_board(ctx, date.fromisoformat(as_of))
    # Invariant 7/8: an aligned conversion (a prior close standing in for the bid's own session) never makes a
    # one-session number. The USD bid can still show with its FX date; the basis is withheld.
    # The CBOT close itself stays on the page (it is the session's own); only the basis is withheld.
    aligned = fx.alignment is not None and fx.alignment.aligned
    why_basis = why_board
    if aligned and board is not None:
        why_basis = (f"the BRL rate is the {fx.alignment.observed_on.isoformat()} close, not the bid's own session "
                     f"{as_of}: an aligned conversion is not one session, so no basis is struck")
    strike = board is not None and not aligned

    out, state = [], None
    for tr in rows[2:]:
        cells = AG._row_cells(tr)
        if not cells:
            continue
        if len(cells) == 6:
            state, cells = cells[0], cells[1:]
        elif len(cells) != 5:
            raise SystemExit(f"AgRural: SOJA row with {len(cells)} cells: {cells!r}")
        praca, compra, var_d, w1, m1 = cells
        key = AG._strip_accents(praca).strip()
        if key not in AGRURAL_PORTS:
            continue
        if AGRURAL_PORTS[key] != state:
            raise SystemExit(f"AgRural: {praca} listed under {state!r}, expected {AGRURAL_PORTS[key]}")
        sc = _parse_brl_price(compra)
        if sc is None or not 60 <= sc <= 300:
            raise SystemExit(f"AgRural: {praca} bid {compra!r} outside the 60..300 R$/sc band")
        brl_mt = round(per_sack_to_per_metric_ton(sc), 2)
        usd = src.to_usd_mt(brl_mt, src.keys[0], fx.rate)
        out.append({
            "port": praca, "state": state, "label": leg["label"].replace("Paranaguá", praca),
            "brl_sc": sc, "brl_mt": brl_mt, "usd_mt": usd,
            "change_brl_sc": _parse_brl_price(var_d), "change_1w_pct": _parse_brl_price(w1),
            "change_1m_pct": _parse_brl_price(m1),
            "basis_usd_mt": (usd - board) if (usd is not None and strike) else None,
            "snippet": " ".join([state, praca, compra, var_d, w1, m1]),
        })
    names = {AG._strip_accents(p["port"]) for p in out}
    for need in ("santos", "rio grande", "paranagua"):
        if need not in names:
            raise SystemExit(f"AgRural: {need} row missing from the SOJA table")
    # Cross-check: the page's Paranaguá must be the row the repo stored for the same day.
    pgua = next(p for p in out if AG._strip_accents(p["port"]) == "paranagua")
    stored = ctx.conn.execute("SELECT price_brl FROM brazil_spot_prices WHERE commodity=? AND date(Date)=?",
                              (src.keys[0], as_of)).fetchone() if ctx.conn else None
    if stored is not None and abs(stored[0] - pgua["brl_mt"]) > 0.01:
        raise SystemExit(f"AgRural Paranaguá {pgua['brl_mt']} BRL/MT on {as_of} disagrees with the stored {stored[0]}")
    why_usd = None if fx.rate else (f"no BRL rate within {config.FX_ALIGNMENT_MAX_GAP_DAYS} days "
                                    f"before {as_of}: {fx.reason}")
    order = {AG._strip_accents(n): i for i, n in enumerate(HEADLINE_PORTS)}
    out.sort(key=lambda p: order.get(AG._strip_accents(p["port"]), 9))
    return {
        "state": "ok", "kind": KINDS["port"], "age_budget_days": 4, "as_of": as_of, "age_days": days_old(as_of),
        "unit_source": "R$ per 60 kg sack", "incoterm": leg["incoterm"], "carrier": leg["carrier"],
        "caveat": ('A gross "sobre rodas" port bid: beans on a truck at the terminal (DAP truck), not an FOB-vessel '
                   "level. Unloading, elevation and the terminal's margin still sit between it and a loaded vessel."),
        "repo_label": leg["label"], "stored_paranagua_matches": stored is not None,
        "board_usd_mt": board, "board_contract": board_c,
        "board_label": (f"CBOT soybeans {board_c}, {'same session' if strike else 'no basis struck'} ({BOARD_KIND})"
                        if board_c
                        else f"CBOT soybeans, no named contract ({BOARD_KIND})"),
        "board_rule": "the nearest-expiry CBOT soybean contract on the stored named curve, "
                      "closed on the bid's own session",
        "why_board": why_basis, "why_board_leg": why_board, "basis_struck": strike,
        "why_usd": why_usd, **_fx_fields(src, fx),
        "rows": out,
        "source": {"name": "AgRural, Preços soja e milho", "url": config.AGRURAL_URL, "retrieved_at": at,
                   "probe": "sources/probes/markets/n03_brazil_agrural_ports.py",
                   "snippet": f"SOJA {AG._row_cells(rows[0])[1]} · {' | '.join(p['snippet'] for p in out[:2])} · "
                              f"footnote: {m_foot.group(0).strip()}"},
    }


# ── 3. CONAB weekly planting / harvest progress ────────────────────────────────────────────────
CONAB_LIST = "https://www.gov.br/conab/pt-br/atuacao/informacoes-agropecuarias/safras/progresso-de-safra"


def _folder_end(u: str) -> date:
    m = re.search(r"lavouras-(\d\d)-(\d\d)-a-(\d\d)-(\d\d)-(\d\d)", u)
    return date(2000 + int(m[5]), int(m[4]), int(m[3])) if m else date.min


CONAB_BUDGET_DAYS = 8  # weekly survey (Monday release for the week to Friday): one missed week is withheld
CONAB_WIDTH = 5  # Estado | year ago | prior week | this week | 5-yr average


# The sheet's link, with or without ".xlsx": the 30/11-06/12/26 folder linked ".../plantio-e-colheita-28-11-a-04-12"
# (no extension), the week before ".../plantio-e-colheita-21-11-a-27-11.xlsx". Any other extension or a sub-path
# (/view, .pdf) does not match; what the link serves is then proven an xlsx by _require_xlsx.
CONAB_SHEET_HREF = re.compile(r'href="([^"]*/plantio-e-colheita[^"/.]*(?:\.xlsx)?)"')
XLSX_MIME = "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet"


def _require_xlsx(r: requests.Response, url: str) -> None:
    """Both forms of the link serve the xlsx MIME and a zip body; anything else is refused, never guessed at."""
    ctype = r.headers.get("Content-Type", "").split(";")[0].strip().lower()
    if ctype != XLSX_MIME:
        raise SystemExit(f"CONAB: {url} served Content-Type {ctype or 'none'!r}, not an xlsx ({XLSX_MIME})")
    if not r.content.startswith(b"PK\x03\x04"):
        raise SystemExit(f"CONAB: {url} claims xlsx but its body is not a zip (starts {r.content[:8]!r})")


def _blank_after(x: list, i: int) -> bool:
    return all(c is None for c in x[i:])


def conab() -> dict:
    import openpyxl

    page = get(CONAB_LIST).text
    # Folder hrefs are doubled (<slug>/<slug>) and one links a wrong inner slug: sort by the first slug.
    folders = sorted(set(re.findall(r'href="([^"]*/progresso-de-safra/acompanhamento-das-lavouras-[^"/]+/[^"]+)"',
                                    page)),
                     key=_folder_end)
    if not folders:
        raise SystemExit("CONAB: no acompanhamento-das-lavouras folders on the listing page")
    folder = folders[-1]
    xl = sorted(set(CONAB_SHEET_HREF.findall(get(folder).text)))
    if len(xl) != 1:
        raise SystemExit(f"CONAB: expected one plantio-e-colheita link in {folder}, found {xl or 'none'}")
    r = get(xl[0])
    _require_xlsx(r, xl[0])
    at = stamp()
    ws = openpyxl.load_workbook(io.BytesIO(r.content), data_only=True).worksheets[0]
    # Cells stay in their columns: a blank cell is None, never squeezed out (squeezing shortened a row with a
    # blank, and the short row then failed the width test and vanished). Column A is empty; B..F carry the table.
    if ws.max_column != CONAB_WIDTH + 1:
        raise SystemExit(f"CONAB: sheet is {ws.max_column} columns wide, expected {CONAB_WIDTH + 1} (layout changed)")
    rows, notes = [], []
    for raw in ws.iter_rows(values_only=True):
        raw = list(raw) + [None] * (CONAB_WIDTH + 1 - len(raw))
        if len(raw) != CONAB_WIDTH + 1:
            raise SystemExit(f"CONAB: row with {len(raw)} cells, expected {CONAB_WIDTH + 1}: {raw!r}")
        if raw[0] is not None:
            # Column A carries only sheet-wide footnotes (e.g. "* Percentual de colheita calculado ...").
            if isinstance(raw[0], str) and all(c is None for c in raw[1:]):
                notes.append(raw[0].strip())
                continue
            raise SystemExit(f"CONAB: column A carries data: {raw!r}")
        if any(c is not None for c in raw[1:]):
            rows.append(raw[1:])
    try:
        start = next(i for i, x in enumerate(rows) if isinstance(x[0], str) and x[0].startswith("Soja - Safra"))
    except StopIteration:
        raise SystemExit("CONAB: no 'Soja - Safra' block in the progress sheet") from None
    end = next((i for i in range(start + 1, len(rows)) if isinstance(rows[i][0], str) and " - Safra" in rows[i][0]),
               len(rows))
    block = rows[start:end]
    crop = block[0][0].replace("Soja - Safra", "").strip()
    stages, cur = [], None
    for x in block:
        if isinstance(x[0], str) and x[0].strip().rstrip("*") in ("Semeadura", "Colheita") and _blank_after(x, 1):
            cur = {"stage": "planted" if x[0].strip().rstrip("*") == "Semeadura" else "harvested",
                   "stage_pt": x[0].strip(), "footnoted": x[0].strip().endswith("*"),
                   "dates": None, "states": [], "national": None}
            stages.append(cur)
            continue
        if cur is None:
            continue
        if x[0] == "Estado":
            if "Semana" not in str(x[1]) or "5 anos" not in str(x[4]):
                raise SystemExit(f"CONAB: column header changed: {x!r}")
            continue
        if x[0] is None and any(isinstance(c, datetime) for c in x):
            if not (all(isinstance(c, datetime) for c in x[1:4]) and x[4] is None):
                raise SystemExit(f"CONAB: expected 3 week dates (year ago, prior week, this week), got {x!r}")
            cur["dates"] = {"year_ago": x[1].date().isoformat(), "prior_week": x[2].date().isoformat(),
                            "this_week": x[3].date().isoformat()}
            continue
        if x[0] is None and all(isinstance(c, int) or c is None for c in x[1:]):  # the year row above the dates
            continue
        if isinstance(x[0], str) and any(isinstance(c, (int, float)) for c in x[1:]):
            if cur["dates"] is None:
                raise SystemExit("CONAB: a state row came before the week-date row")
            if not all(c is None or isinstance(c, (int, float)) for c in x[1:]):
                raise SystemExit(f"CONAB: {x[0]} row carries a non-number: {x!r}")
            # The sheet stores fractions (0.829). A value >1 would mean the sheet moved to percent: refuse to guess.
            if any(c is not None and float(c) > 1.0 for c in x[1:]):
                raise SystemExit(f"CONAB: {x[0]} carries a value above 1.0; the sheet's fraction format changed: {x!r}")
            vals = [None if c is None else round(float(c) * 100, 1) for c in x[1:]]
            rec = {"name": x[0], "year_ago": vals[0], "prior_week": vals[1], "this_week": vals[2], "avg5": vals[3],
                   "blank": [k for k, v in zip(("year_ago", "prior_week", "this_week", "avg5"), vals, strict=False)
                             if v is None],
                   "snippet": repr([x[0]] + vals)}
            if re.match(r"^\d+ estados$", x[0]):
                if rec["blank"]:
                    raise SystemExit(f"CONAB: the national row has blank cells {rec['blank']}: {x!r}")
                cur["national"] = rec
            else:
                cur["states"].append(rec)  # a blank state cell stays None and renders n/a
            continue
        if cur is not None and isinstance(x[0], str) and _blank_after(x, 1):
            continue  # a title or footnote line inside the block
        raise SystemExit(f"CONAB: unrecognised row in the soy block: {x!r}")
    cover_pt = next((x[0].strip("()") for x in block if isinstance(x[0], str) and x[0].startswith("(")
                     and "estados" in x[0]), None)
    mc = re.search(r"(\d+) estados correspondem a (\d+)% da área", cover_pt or "")
    cover = f"{mc[1]} states, {mc[2]}% of the planted area" if mc else None
    for s in stages:
        if s["national"] is None or not s["states"]:
            raise SystemExit(f"CONAB: {s['stage_pt']} block has no national or state rows")
        s["states"].sort(key=lambda r: (r["this_week"] is None, -(r["this_week"] or 0)))
    if not stages:
        raise SystemExit("CONAB: soy block has no Semeadura/Colheita stage")
    live = stages[-1]
    return {
        "state": "ok", "kind": KINDS["conab"], "age_budget_days": CONAB_BUDGET_DAYS, "crop_year": crop,
        "coverage": cover,
        "coverage_pt": cover_pt, "unit": "% of area", "sheet_notes_pt": notes,
        "stages": stages, "as_of": live["dates"]["this_week"], "age_days": days_old(live["dates"]["this_week"]),
        "source": {"name": "CONAB, Progresso de safra", "url": xl[0], "listing": CONAB_LIST, "folder": folder,
                   "retrieved_at": at, "probe": "sources/probes/fundamentals/br_eu_conab_progresso.py",
                   "snippet": f"{block[0][0]} · {live['stage_pt']} · {live['national']['snippet']}"},
    }


# ── 4. AgRural weekly planting / harvest % (its own posts, via RSS) ─────────────────────────────
AGRURAL_FEED = "https://agrural.com.br/feed/"
AGRURAL_PAT = re.compile(
    r"(plantio|colheita) da safra (\d{4}/\d{2}) de soja (?:chegou|atingiu|alcançou), na ([\w-]+) \((\d+)\), a (\d+)% "
    r"da área[^.]*?contra (\d+)% uma semana antes e [^.]*?(\d+)% registrados um ano atrás", re.S)


def _day_before(pub: date, dom: int) -> date:
    """The weekday the post names, as a date: the latest day-of-month `dom` on or before the post date."""
    y, m = pub.year, pub.month
    while True:
        try:
            d = date(y, m, dom)
            if d <= pub:
                return d
        except ValueError:
            pass
        m -= 1
        if m == 0:
            y, m = y - 1, 12


def agrural_progress() -> dict:
    from email.utils import parsedate_to_datetime

    xml = get(AGRURAL_FEED).text
    at = stamp()
    items = re.findall(r"<item>(.*?)</item>", xml, re.S)
    if not items:
        raise SystemExit("AgRural feed: no <item> elements (feed format changed)")
    for it in items:
        title = htmllib.unescape(re.search(r"<title>(.*?)</title>", it, re.S)[1])
        if "AgRural" not in it or "soja" not in title.lower():
            continue
        pub = parsedate_to_datetime(re.search(r"<pubDate>(.*?)</pubDate>", it)[1]).date()
        link = re.search(r"<link>(.*?)</link>", it)[1].strip()
        text = re.sub(r"\s+", " ", re.sub(r"<[^>]+>", " ", htmllib.unescape(it)))
        m = AGRURAL_PAT.search(text)
        if not m:
            text = re.sub(r"\s+", " ", re.sub(r"<[^>]+>", " ", htmllib.unescape(get(link).text)))
            m = AGRURAL_PAT.search(text)
        if not m:
            continue
        data_day = _day_before(pub, int(m[4]))
        return {
            "state": "ok", "kind": KINDS["agrural"], "age_budget_days": 10,
            "stage": "planted" if m[1] == "plantio" else "harvested",
            "crop_year": m[2], "unit": "% of projected area", "this_week": float(m[5]), "prior_week": float(m[6]),
            "year_ago": float(m[7]), "as_of": data_day.isoformat(), "age_days": days_old(data_day),
            "weekday_pt": m[3], "posted": pub.isoformat(), "title": title,
            "source": {"name": "AgRural", "url": link, "feed": AGRURAL_FEED, "retrieved_at": at,
                       "probe": "sources/probes/fundamentals/br_eu_agrural_plantio.py",
                       "snippet": text[m.start():m.end()]},
        }
    return na("no AgRural soy progress post in the current feed carries its own weekly sentence")


# ── 5. ABIOVE annual soy-complex balance (public Power BI) ──────────────────────────────────────
ABIOVE_PAGE = "https://abiove.org.br/estatisticas-cadeia-da-soja-mensal/"
PBI = "https://wabi-brazil-south-b-primary-api.analysis.windows.net"
ABIOVE_WANT = {("1. Soja", "Processamento"): "crush", ("1. Soja", "Exportação"): "bean_exports",
               ("1. Soja", "Produção"): "bean_production", ("2. Farelo", "Exportação"): "meal_exports",
               ("2. Farelo", "Produção"): "meal_production", ("2. Farelo", "Consumo interno"): "meal_domestic",
               ("3. Óleo", "Exportação"): "oil_exports", ("3. Óleo", "Produção"): "oil_production",
               ("3. Óleo", "Consumo interno"): "oil_domestic"}


def _pbi_query(K: str, MID, frm, cols, measures):
    src_sel = [{"Column": {"Expression": {"SourceRef": {"Source": s}}, "Property": p}, "Name": f"{s}.{p}"} for s,
               p in cols]
    src_sel += [{"Measure": {"Expression": {"SourceRef": {"Source": s}}, "Property": p}, "Name": f"{s}.{p}"} for s,
                p in measures]
    query = {"Version": 2, "From": [{"Name": n, "Entity": e, "Type": 0} for n, e in frm], "Select": src_sel}
    body = {"version": "1.0.0", "queries": [{"Query": {"Commands": [{"SemanticQueryDataShapeCommand": {
        "Query": query, "Binding": {"Primary": {"Groupings": [{"Projections": list(range(len(src_sel)))}]},
                                    "DataReduction": {"DataVolume": 3, "Primary": {"Window": {"Count": 1000}}},
                                    "Version": 1}}}]}}], "modelId": MID}
    try:
        r = requests.post(f"{PBI}/public/reports/querydata?synchronous=true", json=body,
                          headers={"X-PowerBI-ResourceKey": K, "Content-Type": "application/json"}, timeout=90)
    except requests.RequestException as exc:
        raise Unreachable(f"ABIOVE Power BI querydata did not answer ({type(exc).__name__})") from exc
    if r.status_code != 200:
        raise Unreachable(f"ABIOVE Power BI querydata HTTP {r.status_code}")
    d = r.json()
    res = d["results"][0]["result"]["data"]
    if "dsr" not in res:
        raise SystemExit(f"ABIOVE: Power BI answer has no dsr: {json.dumps(d)[:400]}")
    ds = res["dsr"]["DS"][0]
    vd = ds.get("ValueDicts", {})
    out, prev, schema = [], None, None
    for ph in ds["PH"]:
        for _k, lst in ph.items():
            for row in lst:
                if "S" in row:
                    schema = row["S"]
                vals = iter(row.get("C", []))
                rbits, nbits, cur = row.get("R", 0), row.get("Ø", 0), []
                for i, sc in enumerate(schema):
                    if rbits >> i & 1:
                        cur.append(prev[i])
                        continue
                    if nbits >> i & 1:
                        cur.append(None)
                        continue
                    v = next(vals)
                    if "DN" in sc and isinstance(v, int):
                        v = vd[sc["DN"]][v]
                    cur.append(v)
                prev = cur
                out.append(cur)
    return out


def abiove() -> dict:
    page = get(ABIOVE_PAGE).text
    m = re.search(r"app\.powerbi\.com/view\?r=([A-Za-z0-9=_-]+)", page)
    if not m:
        raise SystemExit("ABIOVE: no Power BI iframe on the statistics page (page changed)")
    K = json.loads(base64.b64decode(m[1] + "=" * (-len(m[1]) % 4)))["k"]
    try:
        mx = requests.get(f"{PBI}/public/reports/{K}/modelsAndExploration?preferReadOnlySession=true",
                          headers={**UA, "X-PowerBI-ResourceKey": K}, timeout=60)
    except requests.RequestException as exc:
        raise Unreachable(f"ABIOVE Power BI model did not answer ({type(exc).__name__})") from exc
    if mx.status_code != 200:
        raise Unreachable(f"ABIOVE Power BI model HTTP {mx.status_code}")
    try:
        mxj = mx.json()
    except ValueError:
        mxj = json.loads(gzip.decompress(mx.content))
    model = mxj["models"][0]
    rows = _pbi_query(K, model["id"],
                      [("f", "Fato - Balanço anual Brasil"), ("i", "Dim - Indicadores - correção"),
                       ("c", "Dim - Calendário")],
                      [("c", "Ano"), ("i", "Produto do Indicador - correção"),
                       ("i", "Descrição do Indicador - correção")],
                      [("f", "Medida - Valor do balanço anual no Brasil")])
    at = stamp()
    years: dict[int, dict] = {}
    snippets = []
    for ano, prod, desc, val in rows:
        key = ABIOVE_WANT.get((prod, desc))
        if key is None or ano is None or val is None:
            continue
        ano = int(ano)
        if ano < TODAY.year - 1 or ano > TODAY.year + 1:
            continue
        # Power BI returns the measure as a string or number, in 1,000 t (the probe's documented unit).
        t = thousand_metric_tons_to_metric_tons(float(val))
        years.setdefault(ano, {})[key] = t
        if (ano, key) in ((TODAY.year, "crush"), (TODAY.year + 1, "crush"), (TODAY.year + 1, "meal_exports")):
            snippets.append(f"{ano} {prod} {desc} {val}")
    need = {TODAY.year, TODAY.year + 1}
    for y in need:
        miss = {"crush", "meal_exports", "oil_exports"} - set(years.get(y, {}))
        if miss:
            raise SystemExit(f"ABIOVE: {y} balance lacks {sorted(miss)} (model or indicator names changed)")
        if not 30e6 <= years[y]["crush"] <= 120e6:
            raise SystemExit(f"ABIOVE: {y} crush {years[y]['crush']} t outside the 30..120 Mt band (unit changed?)")
    return {
        "state": "ok", "kind": KINDS["abiove"], "age_budget_days": 45, "kind_actual": KINDS["abiove_actual"],
        "unit_source": "1,000 t",
        "years": {str(y): years[y] for y in sorted(years)}, "outlook_years": sorted(need),
        "refreshed": model.get("LastRefreshTime"), "as_of": (model.get("LastRefreshTime") or "")[:10] or None,
        "age_days": days_old((model.get("LastRefreshTime") or "")[:10] or None),
        "note": ("Calendar years, as ABIOVE stated them at its last refresh. The current and next year are its "
                 "projections, revised about monthly; the year before is its figure for a year already ended."),
        "source": {"name": "ABIOVE, Estatísticas cadeia da soja (public Power BI)", "url": ABIOVE_PAGE,
                   "api": f"{PBI}/public/reports/querydata", "retrieved_at": at,
                   "probe": "sources/probes/fundamentals/br_eu_abiove_pbi.py", "snippet": " · ".join(snippets)},
    }


# ── 5. ANEC weekly shipments, all Brazilian ports (Cargonave line-ups) ─────────────────────────
# Rotating-URL trap: the weekly PDF name changes every week and ANEC's site keeps only the newest weekly
# post, so the newest week is resolved each run from two listings (the statistics page and the WordPress
# sitemap of library posts), never from a stored or guessed link. A guessed next-week URL answers 404.
ANEC_IDX = "https://anec.com.br/estatisticas/"
ANEC_SITEMAP = "https://anec.com.br/wp-sitemap-posts-cpt_biblioteca-1.xml"
ANEC_POST = re.compile(r"https://anec\.com\.br/biblioteca/estatisticas-semana-(\d{1,2})-(\d{4})/")
ANEC_BUDGET_DAYS = 7
ANEC_MONTHS = {m: i for i,
               m in enumerate(["Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"], 1)}
ANEC_COLS = ["Soybean", "Soybean meal", "Maize", "Wheat", "DDGS", "Sorghum"]
ANEC_KEEP = {"Soybean": "beans", "Soybean meal": "meal", "Maize": "corn"}


def _anec_num(t: str) -> float | None:
    if t == "-":
        return None
    if not re.fullmatch(r"\d{1,3}(\.\d{3})*", t):
        raise SystemExit(f"ANEC: unparseable tonnage {t!r}")
    return float(t.replace(".", ""))


def _anec_period(s: str, year: int) -> dict:
    m = re.fullmatch(r"(\d+)\w*\s+to\s+(\d+)\w*\s+(\w{3})\w*", s.strip())
    if not m or m.group(3)[:3].title() not in ANEC_MONTHS:
        raise SystemExit(f"ANEC: period {s!r} changed format")
    mon = ANEC_MONTHS[m.group(3)[:3].title()]
    end = date(year, mon, int(m.group(2)))
    sm = mon if int(m.group(1)) <= int(m.group(2)) else (mon - 1 or 12)
    start = date(year if sm <= mon else year - 1, sm, int(m.group(1)))
    return {"label": re.sub(r"\s+", " ", s.strip()), "start": start.isoformat(), "end": end.isoformat()}


def anec() -> dict:
    import shutil
    import subprocess
    if not shutil.which("pdftotext"):
        return na("poppler's pdftotext is not installed on this machine, and pypdf reads blank tables from this PDF")
    at = stamp()
    posts, seen_in = {}, {}
    for name, url in (("statistics page", ANEC_IDX), ("sitemap", ANEC_SITEMAP)):
        try:
            txt = get(url).text
        except Unreachable as exc:
            seen_in[name] = f"n/a ({exc})"
            continue
        hits = {(int(y), int(w)): f"https://anec.com.br/biblioteca/estatisticas-semana-{w}-{y}/" for w,
                y in ANEC_POST.findall(txt)}
        seen_in[name] = ", ".join(f"week {w}/{y}" for y, w in sorted(hits)) or "no weekly post"
        posts.update(hits)
    if not posts:
        if all(v.startswith("n/a") for v in seen_in.values()):
            raise Unreachable(f"ANEC listings did not answer: {seen_in}")
        raise SystemExit(f"ANEC: no estatisticas-semana post on either listing ({seen_in})")
    (y, w), post = max(posts.items())
    page = get(post).text
    pm = re.search(r'https?://anec\.com\.br/[^"\']+\.pdf', page)
    if not pm:
        raise SystemExit(f"ANEC: no PDF on {post}")
    pdf = get(pm.group(0), timeout=120)
    if not pdf.content.startswith(b"%PDF"):
        raise SystemExit("ANEC: weekly link is not a PDF")
    posted = pdf.headers.get("Last-Modified")
    txt = subprocess.run(["pdftotext", "-layout", "-", "-"], input=pdf.content, capture_output=True,
                         check=True).stdout.decode("utf-8", "replace")
    pages = txt.split("\f")
    if len(pages) < 4 or f"Week {w}/{y}" not in pages[0]:
        raise SystemExit(f"ANEC: cover does not say Week {w}/{y}")
    p1, p2, p3 = pages[1], pages[2], pages[3]
    per = re.findall(r"\((\d+\w* to \d+\w* \w+) ?\)", p1)
    if len(per) != 2:
        raise SystemExit(f"ANEC: weekly periods {per}")
    if not re.search(r"PORT\s+" + r"\s+".join(map(re.escape, ANEC_COLS)) + r"\s+Soybean\s+Soybean meal\s+Maize", p1):
        raise SystemExit("ANEC: weekly table header changed")
    tot = re.search(r"^\s*TOTAL\s+(.+)$", p1, re.M)
    toks = tot.group(1).split() if tot else []
    if len(toks) != 12:
        raise SystemExit(f"ANEC: TOTAL row has {len(toks)} cells, expected 12: {toks}")
    if "*Based on shipment schedule" not in p1:
        raise SystemExit("ANEC: current-week footnote missing")
    vals = [_anec_num(t) for t in toks]
    last, cur = dict(zip(ANEC_COLS, vals[:6], strict=False)), dict(zip(ANEC_COLS, vals[6:], strict=False))
    if not re.search(r"Monthly shipments\s+" + str(y), p2) or "Total Products" not in p2:
        raise SystemExit("ANEC: monthly table header changed")
    mrow = re.search(r"^\s*([A-Z][a-z]+)\*\s+(.+)$", p2, re.M)
    if not mrow:
        raise SystemExit("ANEC: no starred (scheduled) month row")
    mt = mrow.group(2).split()
    if len(mt) != 7:
        raise SystemExit(f"ANEC: month row has {len(mt)} cells, expected 7 (6 products + total): {mt}")
    month = dict(zip(ANEC_COLS + ["Total"], [_anec_num(t) for t in mt], strict=False))
    # Same month a year earlier, from ANEC's own 2025 x 2026 comparison page (soy and maize left, meal and wheat below).
    mname = mrow.group(1)
    # Pairs in page order: soybeans, maize (top row), soybean meal, wheat (bottom row); each is 2025 then 2026.
    pairs = re.findall(re.escape(mname) + r"\*\s+([\d.]+)\s+([\d.]+)", p3)
    if len(pairs) < 3:
        raise SystemExit(f"ANEC: comparison page has {len(pairs)} {mname}* pairs, expected at least 3")
    ya = {key: {"year_ago_t": _anec_num(pairs[i][0]), "this_year_t": _anec_num(pairs[i][1])}
          for key, i in (("beans", 0), ("corn", 1), ("meal", 2))}
    for key, src_col in (("beans", "Soybean"), ("corn", "Maize"), ("meal", "Soybean meal")):
        if ya[key]["this_year_t"] != month[src_col]:
            raise SystemExit(f"ANEC: comparison page {key} {ya[key]['this_year_t']} != monthly table {month[src_col]}")
    periods = [_anec_period(p, y) for p in per]
    as_of = periods[1]["end"]
    pick = lambda d: {ANEC_KEEP[k]: d[k] for k in ANEC_KEEP}  # noqa: E731
    return {
        "state": "ok", "kind": KINDS["anec"], "age_budget_days": ANEC_BUDGET_DAYS,
        "report": f"ANEC weekly statistics, week {w}/{y}", "week": w, "year": y,
        "as_of": as_of, "age_days": days_old(as_of), "pdf_last_modified": posted,
        "last_week": {"period": periods[0], "t": pick(last)},
        "current_week": {"period": periods[1], "t": pick(cur),
                         "note": "Based on shipment schedule (ANEC's own footnote)"},
        "month": {"name": mname, "t": pick(month), "total_all_products_t": month["Total"],
                  "year_ago_t": {k: ya[k]["year_ago_t"] for k in ya},
                  "note": "Monthly total based on shipment schedule (ANEC's own footnote): "
                          "shipped plus scheduled for the whole month"},
        "unit": "t", "listings": seen_in,
        "source": {"name": "ANEC weekly statistics (Cargonave)", "url": pm.group(0), "listing": ANEC_IDX,
                   "sitemap": ANEC_SITEMAP,
                   "post": post, "retrieved_at": at,
                   "snippet": re.sub(r"\s+", " ",
                                     f"Week {w}/{y} · TOTAL {tot.group(1)} · {mname}* {mrow.group(2)}").strip()[:400]},
    }


def section(fn, *a) -> dict:
    try:
        return fn(*a)
    except Unreachable as exc:
        print(f"n/a: {exc}", file=sys.stderr)
        return na(str(exc))


def main() -> None:
    markets = load_markets(today=TODAY)
    ctx = SiteContext.open(today=TODAY, now=NOW)
    try:
        payload = {
            "edition_date": TODAY.isoformat(), "kinds": KINDS,
            "premiums": section(premiums),
            "ports": section(port_bids, ctx, markets),
            "progress": {"conab": section(conab), "agrural": section(agrural_progress)},
            "abiove": section(abiove),
            "anec": section(anec),
        }
    finally:
        ctx.close()
    E.write("brazil", payload)


if __name__ == "__main__":
    main()
