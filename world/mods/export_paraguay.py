"""Mirror World mod: paraguay. A Paraguay soybean price for the PY room, or the reason there is none.

Run from the Mirror-Market repo root:
    .venv/bin/python <worktree>/mods/export_paraguay.py

The one public table that carries a Paraguay soybean FOB column is the Bolsa de Comercio de Rosario
"Precios FOB/FAS" page (probe: sources/probes/markets/n04_fob_bcr_fobfas.py). It prints USD/MT bid and
offer by shipment month, so nothing is converted here. When the Paraguay cells are blank (as on every
table sampled Jan to Nov 2026), the price is n/a with that reason; the page is re-read every run, so a
printed Paraguay quote shows up the day BCR fills it in.

Also checked every run (recorded with HTTP status, never parsed for a price):
  - CAPECO "Cotizaciones de Productos": the chamber's own quotes page, which only links to BCR.
  - Banco Central del Paraguay foreign-trade pages (monthly export values), blocked to scripts.
Checked once and not repeated daily (see mods/southam.NOTES.md): UN Comtrade monthly (no 2026 rows for
Paraguay), Agrofy Paraguay (host does not resolve), Valor Agro / ABC / 5Dias (news articles only).

A changed table layout raises (pipeline.results.ScraperShapeError). A source that does not answer is n/a.
"""
from __future__ import annotations

import re
import sys
from datetime import date, datetime, timezone
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent))
import _edition as E  # noqa: E402
import requests  # noqa: E402
from bs4 import BeautifulSoup  # noqa: E402

from config import MAX_RETRIES, REQUEST_TIMEOUT  # noqa: E402
from fetchers._backoff import retry_sleep  # noqa: E402
from pipeline.results import ScraperShapeError  # noqa: E402
from pricing.semantics import quote_kind_label  # noqa: E402

UA = {"User-Agent": "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 "
                    "(KHTML, like Gecko) Chrome/130.0 Safari/537.36"}
NOW = datetime.now(timezone.utc)
TODAY = NOW.date()
BCR_FOBFAS = "https://www.bcr.com.ar/es/mercados/mercado-de-granos/cotizaciones/cotizaciones-locales-1"
CAPECO = "https://capeco.org.py/cotizaciones-de-productos/"
BCP = "https://www.bcp.gov.py/informe-de-comercio-exterior-i366"
PRICE_BUDGET_DAYS = 4  # a daily FOB table; same budget the Brazil port bids use
KIND = quote_kind_label("physical")
MES = {"Ene": 1, "Feb": 2, "Mar": 3, "Abr": 4, "May": 5, "Jun": 6, "Jul": 7, "Ago": 8, "Sep": 9, "Oct": 10,
       "Nov": 11, "Dic": 12}


class Unreachable(Exception):
    pass


def stamp() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def get(url: str, tries: int = MAX_RETRIES) -> requests.Response:
    last = "no attempt"
    for attempt in range(1, tries + 1):
        try:
            r = requests.get(url, headers=UA, timeout=max(REQUEST_TIMEOUT, 60))
            if r.status_code == 200:
                return r
            last = f"HTTP {r.status_code}"
        except requests.RequestException as exc:
            last = type(exc).__name__
        if attempt < tries:
            retry_sleep(attempt)
    raise Unreachable(f"{url} did not answer ({last} after {tries} tries)")


def num(s: str) -> float | None:
    s = s.strip()
    if not s:
        return None
    if not re.fullmatch(r"[\d.]+(,\d+)?", s):
        raise ScraperShapeError(f"BCR FOB/FAS: unparseable price cell {s!r}")
    return float(s.replace(".", "").replace(",", "."))


def ship_month(lab: str) -> str:
    m = re.fullmatch(r"([A-Z][a-z]{2})-(\d\d)", lab.strip())
    if not m or m.group(1) not in MES:
        raise ScraperShapeError(f"BCR FOB/FAS: unknown shipment month header {lab!r}")
    return f"20{m.group(2)}-{MES[m.group(1)]:02d}"


def bcr_paraguay() -> dict:
    at = stamp()
    r = get(BCR_FOBFAS)
    soup = BeautifulSoup(r.content, "html.parser")
    tables = soup.find_all("table")
    if not tables:
        raise ScraperShapeError("BCR FOB/FAS: no table on the page")
    rows = [[c.get_text(" ", strip=True) for c in tr.find_all(["th", "td"])] for tr in tables[0].find_all("tr")]
    day = next((c for r_ in rows[:3] for c in r_ if re.fullmatch(r"\d\d/\d\d/\d{4}", c)), None)
    i = next((k for k, r_ in enumerate(rows)
              if r_ and r_[0].startswith("Commodity") and len(r_) > 1 and "Soja" in r_[1]), None)
    if day is None or i is None or i + 4 >= len(rows):
        raise ScraperShapeError("BCR FOB/FAS: table date or soybean block not found")
    as_of = date(int(day[6:]), int(day[3:5]), int(day[:2]))
    port, months, bid, offer = rows[i + 1], rows[i + 2], rows[i + 3], rows[i + 4]
    if len({len(rows[i]), len(port), len(months), len(bid), len(offer)}) != 1:
        raise ScraperShapeError(f"BCR FOB/FAS: soybean block rows are not cell-aligned "
                                f"({len(rows[i])}, {len(port)}, {len(months)}, {len(bid)}, {len(offer)})")
    groups, cur = [], ""
    for c, com in zip(port[1:], rows[i][1:], strict=False):
        cur = c or cur
        groups.append(cur if (not com or "Soja" in com) else None)
    if "Paraguay" not in groups:
        raise ScraperShapeError(f"BCR FOB/FAS: no Paraguay column in the soybean block "
                                f"(groups {sorted(set(g for g in groups if g))})")
    cells = []
    for g, m, b, o in zip(groups, months[1:], bid[1:], offer[1:], strict=False):
        if g != "Paraguay":
            continue
        cells.append({"ship": ship_month(m) if m else None, "ship_label": m, "bid_usd_mt": num(b),
                      "offer_usd_mt": num(o)})
    snippet = f"{day} · Paraguay · " + " · ".join(
        f"{c['ship_label'] or '(no month)'} bid {c['bid_usd_mt'] or '-'} offer {c['offer_usd_mt'] or '-'}"
        for c in cells)
    src = {"name": "Bolsa de Comercio de Rosario, Precios FOB/FAS", "url": BCR_FOBFAS, "retrieved_at": at,
           "snippet": snippet, "table_date": as_of.isoformat()}
    priced = [c for c in cells if c["bid_usd_mt"] is not None or c["offer_usd_mt"] is not None]
    age = (TODAY - as_of).days
    if not priced:
        months_txt = ", ".join(c["ship_label"] for c in cells if c["ship_label"]) or "no month"
        return {"state": "n/a", "reason": f"BCR's FOB/FAS table of {as_of.strftime('%d %b %Y').lstrip('0')} "
                                          "lists a Paraguay "
                                          f"column ({months_txt}) with no bid or offer in it",
                "as_of": as_of.isoformat(), "age_days": age, "cells": cells, "source": src}
    return {"state": "ok", "kind": KIND, "unit": "USD/MT", "incoterm": "FOB", "as_of": as_of.isoformat(),
            "age_days": age,
            "age_budget_days": PRICE_BUDGET_DAYS, "cells": priced, "source": src,
            "note": "BCR market quote for Paraguayan soybeans, bid and offer by shipment month, as printed (USD/MT)."}


def check(name: str, url: str, look) -> dict:
    """Status of a source that has no price parser: answered or not, and what it showed."""
    at = stamp()
    try:
        r = requests.get(url, headers=UA, timeout=max(REQUEST_TIMEOUT, 45))
    except requests.RequestException as exc:
        return {"name": name, "url": url, "retrieved_at": at, "status": None,
                "finding": f"did not answer ({type(exc).__name__})"}
    text = re.sub(r"\s+", " ", BeautifulSoup(r.content, "html.parser").get_text(" ", strip=True))
    return {"name": name, "url": url, "retrieved_at": at, "status": r.status_code, "finding": look(r, text),
            "snippet": text[:160]}


def capeco_look(r, text: str) -> str:
    if r.status_code != 200:
        return f"HTTP {r.status_code}"
    links = sorted(set(re.findall(r"https?://www\.bcr\.com\.ar[^\s\"'<]*", r.text)))
    priced = re.search(r"\bsoja\b[^.]{0,120}US\$ ?\d{3}", text, re.I)
    if priced:
        return "answered with a soy figure in US$ that this exporter does not parse yet: review by hand"
    return ("answered; no Paraguay price on the page, only a link to BCR's international quotes" if links
            else "answered; no Paraguay price on the page")


def bcp_look(r, text: str) -> str:
    if r.status_code == 403:
        return ("HTTP 403, a Cloudflare challenge page" if "Just a moment" in text
                else "HTTP 403 (refuses scripted requests)")
    return f"HTTP {r.status_code}; monthly export values, not parsed"


def main() -> None:
    try:
        price = bcr_paraguay()
    except Unreachable as exc:
        price = {"state": "n/a", "reason": f"the BCR FOB/FAS page did not answer: {exc}"}
    checks = [check("CAPECO, Cotizaciones de Productos", CAPECO, capeco_look),
              check("Banco Central del Paraguay, foreign trade", BCP, bcp_look)]
    for c in checks:
        print(f"  {c['name']}: {c['finding']}", file=sys.stderr)
    print(f"  price: {price['state']} {price.get('reason', '')}", file=sys.stderr)
    E.write("paraguay", {"edition_date": TODAY.isoformat(), "price": price, "checks": checks,
                         "kinds": {"price": KIND}})


if __name__ == "__main__":
    main()
