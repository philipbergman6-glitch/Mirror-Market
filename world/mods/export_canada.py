"""Mirror World mod: canada. Ontario soybean cash bids (Grain Farmers of Ontario daily report), in USD/MT.

Run from the Mirror-Market repo root:
    .venv/bin/python <worktree>/mods/export_canada.py

Source: the Grain Farmers of Ontario (GFO) Daily Commodity Report, "FARM MARKET NEWS - ONTARIO COMMODITY
REPORT", one plain-text file per business day. GFO links its archive from
https://gfo.ca/marketing/daily-commodity-report/ to one public Google Drive folder per year, with one
sub-folder per month. This exporter resolves year -> month -> newest file from those pages each run (the
rotating-URL rule: never a stored deep link).

The report prints, per location, the old-crop basis in CAD/bu over a named CBOT contract, the cash price
in CAD/bu and in CAD/mt, and (on average rows) the basis in US funds. CAD/mt is the report's own figure.
USD/MT goes through the repo's one conversion site, app.markets.Source.to_usd_mt (unit "home_per_mt"),
with the Bank of Canada daily FXCADUSD (US dollars per Canadian dollar, the repo's fx convention) of the
report's own date. No rate of that date: the USD figure is withheld (never an earlier or later rate).

Kind: physical assessment (cash bids reported to Farm Market News; pricing.semantics "physical").
Age budget: 3 business days from the report date.
"""
from __future__ import annotations

import re
import sys
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent))
import _edition as E  # noqa: E402
import requests  # noqa: E402
from bs4 import BeautifulSoup  # noqa: E402

from app.markets import Source  # noqa: E402
from pricing.semantics import QUOTE_KIND_LABELS  # noqa: E402

UA = {"User-Agent": "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 "
                    "(KHTML, like Gecko) Chrome/130.0 Safari/537.36"}
TODAY = datetime.now(timezone.utc).date()
GFO = "https://gfo.ca/marketing/daily-commodity-report/"
FOLDER = "https://drive.google.com/embeddedfolderview?id={}"
FILE = "https://drive.google.com/uc?export=download&id={}"
BOC = "https://www.bankofcanada.ca/valet/observations/FXCADUSD/json"
BUDGET_BUSINESS_DAYS = 3
MONTHS = ["January", "February", "March", "April", "May", "June", "July", "August", "September",
          "October", "November", "December"]
CME = {"JAN": "F", "MAR": "H", "MAY": "K", "JUL": "N", "AUG": "Q", "SEP": "U", "NOV": "X"}
# Rows shown, in order, with what each is. The first is the headline. Names exactly as the report prints them.
ROWS = [
    ("Hamilton", "Hamilton", "transfer elevator (Lake Ontario port)"),
    ("Windsor", "Windsor", "processor"),
    ("CK Average", "Chatham-Kent", "elevator average"),
    ("Mdsx Average", "Middlesex", "elevator average"),
    ("Port Colborn", "Port Colborne", "transfer elevator (Welland Canal)"),
]


class FormatChanged(RuntimeError):
    pass


class Unreachable(Exception):
    pass


def need(cond: bool, what: str) -> None:
    if not cond:
        raise FormatChanged(what)


def get(url: str, **kw) -> requests.Response:
    try:
        r = requests.get(url, headers=UA, timeout=60, **kw)
        r.raise_for_status()
        return r
    except requests.RequestException as exc:
        raise Unreachable(f"{url.split('?')[0]} did not answer ({type(exc).__name__})") from exc


def stamp() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def folder_entries(folder_id: str) -> list[tuple[str, str]]:
    """(id, title) of every entry in a public Drive folder's embedded view."""
    html = get(FOLDER.format(folder_id)).text
    items = re.findall(r'<a href="https://drive\.google\.com/(?:drive/folders/|file/d/)([\w-]+)[^"]*"[^>]*>.*?'
                       r'<div class="flip-entry-title">([^<]+)</div>', html, re.S)
    need(bool(items), f"Drive folder {folder_id}: no entries in the embedded view")
    return items


def biz_days(a: date, b: date) -> int:
    n, d = 0, a
    while d < b:
        d += timedelta(days=1)
        if d.weekday() < 5:
            n += 1
    return n


def newest_report() -> dict:
    soup = BeautifulSoup(get(GFO).content, "lxml")
    years = {}
    for a in soup.find_all("a", href=True):
        m = re.search(r"drive\.google\.com/drive/folders/([\w-]+)", a["href"])
        t = a.get_text(strip=True)
        if m and re.fullmatch(r"20\d\d", t):
            years[int(t)] = m.group(1)
    need(bool(years), "GFO page: no year folder links")
    year = max(years)
    months = [(fid, t) for fid, t in folder_entries(years[year]) if re.fullmatch(r"\d\d-[A-Z][a-z]+", t)]
    need(bool(months), f"GFO {year}: no month folders")
    mid, mtitle = max(months, key=lambda x: x[1])
    files = []
    for fid, t in folder_entries(mid):
        m = re.fullmatch(r"([A-Z][a-z]+) (\d{1,2}), (\d{4})\.txt", t.strip())
        need(m is not None and m.group(1) in MONTHS, f"GFO {mtitle}: file name {t!r}")
        files.append((date(int(m.group(3)), MONTHS.index(m.group(1)) + 1, int(m.group(2))), fid, t))
    d, fid, title = max(files)
    text = get(FILE.format(fid)).content.decode("utf-8", "replace").replace("\r\n", "\n")
    need(text.startswith("FARM MARKET NEWS - ONTARIO COMMODITY REPORT FOR"), f"GFO {title}: not the commodity report")
    return {"date": d, "title": title, "text": text, "url": FILE.format(fid),
            "folder": f"https://drive.google.com/drive/folders/{mid}", "year_folder": years[year]}


NUM = r"-?\d+\.\d+"
# Old-crop columns of the soybean table, as character slices (fixed-width text, numbers right-aligned).
# Proved on the 30 Nov 2026 report against its header
# "Location    Basis  1mt   2mt   3mt  U.S.  $/bu   $/mt Basis  U.S.   $/bu   $/mt".
COLS = {"basis": (11, 17), "us": (34, 41), "cad_bu": (41, 47), "cad_mt": (47, 54)}


def parse_soy(text: str, report_date: date) -> dict:
    hdr = re.search(r"COMMODITY REPORT FOR \w{3}, (\w+) (\d{1,2})", text)
    need(hdr is not None and MONTHS.index(hdr.group(1)) + 1 == report_date.month
         and int(hdr.group(2)) == report_date.day,
         "GFO: report header date does not match the file name")
    i = text.find("Chicago soybeans closed")
    need(i > 0, "GFO: no soybean section")
    j = text.find("Chicago wheat closed", i)
    sec = text[i:j if j > 0 else None]
    fx_line = re.search(r"Exchange rate was (\d\.\d+)", text[:i][-200:])
    fut = re.search(r"^\s*([A-Z]{3})(\d\d)\s+HI\s", sec, re.M)
    need(fut is not None, "GFO soy: no old-crop futures block")
    close = re.search(r"CLOSE\s*(\d+\.\d+)(?:\s+(\d)/(\d))?\s+(Up|Down|Unch)", sec)
    need(close is not None, "GFO soy: no CLOSE line")
    fut_close = float(close.group(1)) + (int(close.group(2)) / int(close.group(3)) / 100 if close.group(2) else 0)
    need("Location    Basis  1mt   2mt   3mt  U.S.  $/bu   $/mt" in sec, "GFO soy: column header changed")
    need(re.search(r"ELEVATORS\s+\+([A-Z]{3}\d\d)", sec) is not None, "GFO soy: no basis contract line")
    basis_ctr = re.search(r"ELEVATORS\s+\+([A-Z]{3}\d\d)", sec).group(1)
    need(basis_ctr == f"{fut.group(1)}{fut.group(2)}",
         f"GFO soy: basis contract {basis_ctr} is not the old-crop block {fut.group(1)}{fut.group(2)}")
    rows = []
    for name, place, what in ROWS:
        line = next((ln for ln in sec.splitlines() if ln.startswith(name)), None)
        if line is None:
            rows.append({"name": place, "what": what, "state": "n/a", "reason": "row not in this report"})
            continue
        cells = {k: line[max(a, len(name)):b].strip() for k, (a, b) in COLS.items()}
        if cells["basis"] == "N/A":
            rows.append({"name": place, "what": what, "state": "n/a",
                         "reason": "the report prints N/A for old crop", "raw": line.strip()})
            continue
        for k, v in cells.items():
            need(v == "" or v == "N/A" or re.fullmatch(NUM, v) is not None, f"GFO soy row {name!r} {k}={v!r}: {line!r}")
        need(all(cells[k] not in ("", "N/A") for k in ("basis", "cad_bu", "cad_mt")), f"GFO soy row {name!r}: {line!r}")
        basis, cad_bu, cad_mt = float(cells["basis"]), float(cells["cad_bu"]), float(cells["cad_mt"])
        us_basis = float(cells["us"]) if cells["us"] not in ("", "N/A") else None
        need(abs(cad_bu - (fut_close + basis)) < 0.015, f"GFO soy row {name!r}: {cad_bu} != {fut_close} + {basis}")
        rows.append({"name": place, "what": what, "state": "ok", "basis_cad_bu": basis, "cad_bu": cad_bu,
                     "cad_mt": cad_mt, "us_basis_usd_bu": us_basis, "raw": line.strip()})
    return {"contract": f"{fut.group(1)}{fut.group(2)}", "contract_code": f"ZS{CME[fut.group(1)]}{fut.group(2)}",
            "contract_label": f"CBOT {fut.group(1).title()} 20{fut.group(2)} soybeans",
            "futures_close_usd_bu": fut_close,
            "close_line": re.sub(r"\s+", " ",
                                 sec[sec.rfind("\n", 0, close.start()) + 1:sec.find("\n", close.end())]).strip(),
            "report_fx_cad_per_usd": float(fx_line.group(1)) if fx_line else None,
            "rows": rows}


def boc_rate(d: date) -> dict:
    r = get(BOC, params={"start_date": d.isoformat(), "end_date": d.isoformat()})
    j = r.json()
    unit = j["seriesDetail"]["FXCADUSD"]["metadata"]["unit"]
    need(unit == "US dollars per Canadian dollar", f"BoC FXCADUSD unit {unit!r}")
    obs = [o for o in j.get("observations", []) if o.get("d") == d.isoformat() and "FXCADUSD" in o]
    if not obs:
        return {"state": "n/a", "reason": f"the Bank of Canada has no FXCADUSD rate for {d.isoformat()} (yet), "
                                          "and a rate of another date is never used"}
    v = float(obs[0]["FXCADUSD"]["v"])
    return {"state": "ok", "date": d.isoformat(), "usd_per_cad": v, "unit": unit,
            "source": {"url": f"{BOC}?start_date={d.isoformat()}&end_date={d.isoformat()}", "retrieved_at": stamp(),
                       "snippet": f'"d": "{d.isoformat()}", "FXCADUSD": {{"v": "{obs[0]["FXCADUSD"]["v"]}"}}'}}


def build() -> dict:
    rep = newest_report()
    at = stamp()
    soy = parse_soy(rep["text"], rep["date"])
    age = biz_days(rep["date"], TODAY)
    src = {"url": rep["url"], "retrieved_at": at, "page": GFO, "folder": rep["folder"], "file": rep["title"],
           "snippet": next(r["raw"] for r in soy["rows"] if r.get("raw")) + " | " + soy["close_line"]}
    if age > BUDGET_BUSINESS_DAYS:
        return {"state": "stale", "date": rep["date"].isoformat(), "age_business_days": age,
                "reason": f"the newest GFO report ({rep['title']}) is {age} business days old, past the "
                          f"{BUDGET_BUSINESS_DAYS}-business-day budget", "source": src}
    fx = boc_rate(rep["date"])
    leg = Source(layer="gfo_daily", table="gfo_daily_report", date_column="date", key_column="location",
                 keys=tuple(r["name"] for r in soy["rows"]), value_column="cad_mt", unit="home_per_mt")
    for r in soy["rows"]:
        if r["state"] != "ok":
            continue
        if fx["state"] == "ok":
            r["usd_mt"] = round(leg.to_usd_mt(r["cad_mt"], "Soybeans", fx["usd_per_cad"]), 2)
        else:
            r["usd_mt"], r["usd_why"] = None, fx["reason"]
    head = soy["rows"][0]
    return {
        "state": "ok", "date": rep["date"].isoformat(), "age_business_days": age,
        "age_budget_business_days": BUDGET_BUSINESS_DAYS, "kind": QUOTE_KIND_LABELS["physical"],
        "crop": "old crop", "headline": head["name"], **soy, "fx": fx, "source": src,
        "units": {"basis": "CAD/bu over the named CBOT contract (the report: \"All Bases in CAD\")",
                  "cad_bu": "CAD/bu", "cad_mt": "CAD/mt, the report's own figure",
                  "us_basis": "USD/bu, the report's U.S. column (basis in US funds)"},
        "how": ("USD/MT = the report's CAD/mt through the repo's Source.to_usd_mt (home_per_mt) at the Bank of "
                "Canada FXCADUSD of the report's own date."),
    }


def main() -> None:
    try:
        ca = build()
    except Unreachable as exc:
        ca = {"state": "n/a", "reason": f"the source did not answer this run: {exc}"}
    print(f"  canada: {ca['state']}", file=sys.stderr)
    E.write("canada", {"ontario": ca})


if __name__ == "__main__":
    main()
