"""Mirror World mod exporter: landed. "Where it lands cheapest": origins costed to a destination, CFR.

Run from the Mirror-Market repo root:
    cd ~/Documents/Coding_Projects/Mirror-Market && .venv/bin/python <worktree>/mods/export_landed.py

Two comparisons, both through the repo's own engine (`compute_landed_cost`, `window_verdict`):

1. **Same-basis board (the headline).** Every origin's FOB vessel leg is the EC Oilseeds Market
   Observatory weekly world price of ONE Wednesday (the workbook the repo's `fetchers.ec_oilseeds`
   already downloads; its download, parse and unit checks are reused, with the soy columns mapped in
   this process only). Freight for every route is ONE publication: World Perspectives, Inc.
   "Grain Vessel Market Indications", the newest issue WP's listing names (a listed issue with no public
   PDF withholds WP freight; it never falls back to an older issue). While WP is past its budget or
   withheld, the Shanghai Shipping Exchange CDFI prices the ranked routes it covers (US Gulf to North
   China), labelled with its own source and date; every other route stays n/a with WP's reason. While WP
   is current the CDFI is a cross-check on every route it covers (#742). Each row is
   `compute_landed_cost(..., stack=("ocean_freight",))`, i.e. CFR.
   The EC file names no shipment month, so the engine's verdict on each row is `window_unknown`
   against a dated month. The board ranks only rows whose only non-comparable verdict is that shared
   unnamed window: same publisher, same day, same delivery term, same freight method. Anything stale,
   unbridged or missing an input is never ranked. A ranking needs two such rows.
2. **Dated board (behind a disclosure).** The repo's `analysis.origins.comparison.build_ranking` for
   the first whole forward month, unchanged, on the dated quotes the repo ingests.

Checks shown, never applied: USGC Market Perspectives reprint of the same freight table, Baltic P7/P8
(in USGC), USDA AMS GTR Table 20 fixtures, Baltic Panamax index reprints, the Shanghai CDFI (fetched),
and for FOB: AMS Gulf CIF barge, MAGyP official FOB, FAEP/CMA Paranaguá premiums, AgRural on-truck.

Units: EC and freight publish USD/t (= USD/MT). The only conversion is cents/bu to USD/MT for the
cross-checks, done by the repo's `pipeline.units.to_metric_tons`. No factor is written here.
Freight entries are written in the repo's assumption shape to `<E.WORK>/landed_assumptions/private/`
(the loader only reads desk components from a `private/` folder; nothing there is a client record),
and the register with this run's fetched rows to `<E.WORK>/landed_register.yml`. E.WORK is
`mods/` on the Mac build and the build's scratch dir under `world.build`, so a CI run never
rewrites the tracked `mods/landed_register.yml`.
"""
from __future__ import annotations

import io
import json
import logging
import re
import sqlite3
import sys
from datetime import date, datetime, timedelta, timezone
from functools import partial
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent))
import _edition as E  # noqa: E402
import openpyxl  # noqa: E402
import pypdf  # noqa: E402
import requests  # noqa: E402
import yaml  # noqa: E402

import config  # noqa: E402
import fetchers.ec_oilseeds as EC  # noqa: E402
from analysis.origins import comparison as C  # noqa: E402
from analysis.origins.assumptions import (  # noqa: E402
    AssumptionMiss,
    AssumptionSet,
    default_expiry,
    load_assumptions,
    parse_assumption,
)
from analysis.origins.domain import (  # noqa: E402
    USD,
    Carrier,
    Comparability,
    CostComponent,
    Freshness,
    Grade,
    Incoterm,
    OriginQuote,
    QuoteKind,
    ShipmentWindow,
    SourceRef,
    usd_mt,
)
from analysis.origins.landed_cost import (  # noqa: E402
    COMPONENT_LABELS,
    bridge_components,
    compute_landed_cost,
    window_verdict,
)
from analysis.origins.sources import _descriptor, port_for, read_origin_quotes  # noqa: E402
from app.block_builders import _unit_value  # noqa: E402
from pipeline.units import to_metric_tons  # noqa: E402
from pricing.semantics import quote_kind_label  # noqa: E402

logging.disable(logging.WARNING)  # pypdf "rotated text" noise; failures below raise instead

# Generated each run, so they live in the build's scratch (E.WORK): the freight entries this run
# fetched, and the register rewritten with them. The hand-kept register is only read (REGISTER).
ASSUMPTIONS = E.WORK / "landed_assumptions"
FREIGHT_YML = ASSUMPTIONS / "private" / "ocean_freight.yml"
REGISTER = E.BUILD / "mods" / "landed_register.yml"
REGISTER_OUT = E.WORK / "landed_register.yml"
CFR_STACK = ("ocean_freight",)
# Context line only (never the ranking basis): the repo's own stack order up to duty, minus marine insurance,
# which no source covers. The engine applies the duty rung to the running total, so the base is CFR, not CIF.
DUTY_STACK = ("ocean_freight", "import_duty")
CHINAIMPORT_JSON = E.DATA / "chinaimport.json"
TODAY = date.today()
NOW = datetime.now(timezone.utc).isoformat(timespec="seconds")
UA = {"User-Agent": "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 "
      "(KHTML, like Gecko) Chrome/130.0 Safari/537.36"}
# A freight table older than this is not entered: every freight leg is n/a with the reason, and what does
# not depend on freight still publishes (freight_withheld; #742). WP publishes weekly, usually Thursday,
# after the 09:00 UTC build, and skips some weeks (9 Jul, 17 Sep, 26 Nov 2026): one skipped week leaves
# about a day of this budget.
FREIGHT_MAX_ISSUE_AGE_DAYS = 14

EXTRA_ORIGINS = {"ua": {"name": "Ukraine", "country": "Ukraine", "country_iso": "UA"}}
EXTRA_DESTINATIONS = {
    "eu_rotterdam": {"name": "Rotterdam (ARA range)", "country": "Netherlands", "country_iso": "NL"},
}
# EC workbook column -> origin port key. The probe (sources/probes/markets/n04_fob_ec_world_prices.py)
# proved these four headers in the USD/t block of the `Data` sheet.
EC_COLUMNS = {
    "Soyabeans - US Gulf": "us_gulf",
    "Soyabeans - Argentina, Up River": "ar_up_river",
    "Soyabeans - Brazil, Paranagua": "br_paranagua",
    "Soyabeans - Ukraine": "ua",
}
EC_USD_BLOCK = "Soyabeans prices - $/t"
BOARD_ORIGINS = ("us_gulf", "ar_up_river", "br_paranagua", "ua", "us_pnw")

COMPARABILITY_WORDS = {
    "comparable": "comparable",
    "window_mismatch": "quoted for a different shipment window",
    "window_unknown": "no shipment month named",
    "incoterm_unbridged": "delivery term has no costed path to FOB vessel",
    "missing_input": "an input is missing",
    "stale": "quote past its age budget",
    "observation_spread": "origins observed too many days apart",
}


def _get(url: str, **kw) -> requests.Response:
    r = requests.get(url, headers=UA, timeout=kw.pop("timeout", 60), **kw)
    r.raise_for_status()
    return r


def _pdf_text(content: bytes, url: str) -> str:
    if not content.startswith(b"%PDF"):
        raise SystemExit(f"{url}: not a PDF (format changed)")
    return "\n".join(p.extract_text(extraction_mode="layout") for p in pypdf.PdfReader(io.BytesIO(content)).pages)


class FormatChanged(Exception):  # noqa: N818 - the repo's word for it (export_chinaimport)
    """A freight source's page no longer has the shape this parser reads. Scoped: that source goes n/a with
    this reason and the rest of the mod publishes (#748 review; as #736/#743)."""


def _squash(s: str) -> str:
    return re.sub(r"\s{2,}", " | ", s.strip())


# ---------------------------------------------------------------------------------------------
# EC weekly FOB (repo fetcher)
# ---------------------------------------------------------------------------------------------
def ec_fob() -> dict:
    url = EC._resolve_world_prices_url()
    raw = EC._download_world_prices()
    if not raw:
        raise SystemExit("EC world-prices workbook did not download (fetchers.ec_oilseeds)")
    wb = openpyxl.load_workbook(io.BytesIO(raw), read_only=True, data_only=True)
    # The header row is found by what it names (#834: an empty row 1 moved it); the block titles are the row above.
    head = list(wb["Data"].iter_rows(min_row=1, max_row=EC.HEADER_SCAN_ROWS, values_only=True))
    i = EC.locate_header_row(head, EC_COLUMNS)
    first_block = next((c for c in head[i - 1] if c), None) if i else None
    if first_block != EC_USD_BLOCK:
        raise SystemExit(f"EC Data sheet: first block is {first_block!r}, expected {EC_USD_BLOCK!r} (format changed)")
    for col in EC_COLUMNS:
        if col not in head[i]:
            raise SystemExit(f"EC Data sheet: column {col!r} missing (format changed)")
    update = None
    for row in wb["Graphs"].iter_rows(min_row=1, max_row=4, values_only=True):
        vals = [c for c in row if c is not None]
        if vals and vals[0] == "Update:" and isinstance(vals[1], datetime):
            update = vals[1].date()
    if update is None:
        raise SystemExit("EC Graphs sheet: 'Update:' stamp missing (format changed)")
    # The repo's own parser, pointed at the soy columns in this process only.
    EC.EC_OILSEEDS_SERIES = {col: col for col in EC_COLUMNS}
    parsed = EC._parse_world_prices(raw)
    missing = set(EC_COLUMNS) - set(parsed)
    if missing:
        raise SystemExit(f"EC parse returned no rows for {sorted(missing)}")
    week = max(df["Date"].max() for df in parsed.values()).date()
    out = {}
    for col, origin in EC_COLUMNS.items():
        df = parsed[col]
        hit = df[df["Date"].dt.date == week]
        prev = df[df["Date"].dt.date < week].tail(1)
        out[origin] = {
            "column": col,
            "usd_t": float(hit["price_usd"].iloc[0]) if len(hit) else None,
            "reason": None if len(hit) else f"not quoted in the EC file for the week of {week.isoformat()}",
            "prev_week": prev["Date"].iloc[0].date() if len(prev) else None,
            "prev_usd_t": float(prev["price_usd"].iloc[0]) if len(prev) else None,
        }
    snippet = " | ".join(f"{c} {out[o]['usd_t']}" for c, o in EC_COLUMNS.items())
    return {"url": url, "retrieved_at": NOW, "update": update, "week": week,
            "snippet": f"Data sheet, {EC_USD_BLOCK}, Wednesday {week.isoformat()}: {snippet}",
            "publisher": "European Commission, Oilseeds Market Observatory, World oilseed prices (FOB)",
            "max_age_days": config.LAYER_MAX_DATA_AGE_DAYS["ec_oilseeds"], "by_origin": out}


def ec_quote(ec: dict, origin: str) -> OriginQuote | None:
    v = ec["by_origin"][origin]
    if v["usd_t"] is None:
        return None
    return OriginQuote(
        origin=port_for(origin), grade=Grade(product="soybeans"),
        quote_kind=QuoteKind.WEEKLY_ASSESSMENT, incoterm=Incoterm.FOB, carrier=Carrier.VESSEL,
        price=usd_mt(v["usd_t"]), native_price=v["usd_t"], native_currency=USD, native_unit="usd_per_mt",
        observation_date=ec["week"], publication_date=ec["update"],
        source=SourceRef(layer="ec_oilseeds", table="EC world-prices xlsx (Data sheet, USD/t block)",
                         key=v["column"], detail=f"EC weekly FOB, {v['column']}", href=ec["url"]),
        shipment_window=None, max_age_days=ec["max_age_days"],
        notes=("The EC weekly world price names no shipment month.",),
    )


# ---------------------------------------------------------------------------------------------
# Freight: World Perspectives "Grain Vessel Market Indications", newest issue
# ---------------------------------------------------------------------------------------------
WP_URL = "https://worldperspectives.com/storage/media/transportation-perspectives-{d}{m}{y}.pdf"
# (origin, destination, line regex, size note). Value is the first $ figure on the line.
WP_ROUTES = [
    ("us_gulf", "cn_north", r"US Gulf\s*[–-]\s*China\b", True),
    ("us_pnw", "cn_north", r"(?<!US )PNW\s*-\s*China\b", False),
    ("br_paranagua", "cn_north", r"Brazil, Santos\s*[–-]\s*China.*54-59,000", False),
    ("ar_up_river", "cn_north", r"Argentina/Rosario-China", True),
    ("us_gulf", "eu_rotterdam", r"US Gulf\s*[–-]\s*Rotterdam", True),
    ("ua", "eu_rotterdam", r"Ukraine\s*-\s*Rotterdam", False),
    ("ar_up_river", "eu_rotterdam", r"Argentina\s*-\s*Rotterdam", False),
    ("br_paranagua", "eu_rotterdam", r"N\. Brazil\s*-\s*Rotterdam", False),
]


WP_SCAN_DAYS = 21
# The listing names every issue (#742 proposal 2). Each entry's date span is the POST date, which can be a
# day after the issue date (listed "04 September 2026", titled "Transportation Perspectives - 3 September",
# PDF ...-3sep2026.pdf), so the issue date is read from the title, with the year from the post date.
WP_LIST = "https://worldperspectives.com/publications/transportation-perspectives"
WP_LIST_ENTRY = re.compile(
    r'<span class="article-date">\s*(\d{1,2} [A-Z][a-z]+ \d{4})[^<]*(?:<i class="icon-locked"></i>)?\s*</span>'
    r'\s*<h2 class="article-title"><a href="([^"]+)">\s*Transportation Perspectives\s*-\s*(\d{1,2} [A-Z][a-z]+)\s*<')
# A PDF the article page links (unlocked articles only; 12 Nov 2026 links ...-12nov2026v2.pdf).
WP_ARTICLE_PDF = re.compile(r'href="(https://worldperspectives\.com/storage/media/transportation-perspectives-[^"]+\.pdf)"')


def wp_listing(html: str) -> list[dict]:
    """Issues on WP's listing page, newest first: {date, article}. Zero entries is a format change."""
    out = {}
    for posted, article, titled in WP_LIST_ENTRY.findall(html):
        p = datetime.strptime(posted, "%d %B %Y").date()
        d = datetime.strptime(f"{titled} {p.year}", "%d %B %Y").date()
        if d > p:  # titled late December, posted early January
            d = d.replace(year=p.year - 1)
        if (p - d).days > 7:
            raise FormatChanged(f"{WP_LIST}: {titled!r} posted {posted}, more than a week apart (format changed)")
        out[d] = {"date": d, "article": article}
    if not out:
        raise FormatChanged(f"{WP_LIST}: no 'Transportation Perspectives' entry parsed (format changed)")
    return sorted(out.values(), key=lambda e: e["date"], reverse=True)


def _wp_url(d: date, suffix: str = "") -> str:
    return WP_URL.format(d=d.day, m=d.strftime("%b").lower(), y=d.year).replace(".pdf", f"{suffix}.pdf")


def _wp_pdf(d: date, url: str) -> dict | None:
    r = requests.get(url, headers=UA, timeout=60)
    if r.status_code == 404:
        return None
    r.raise_for_status()
    if not r.content.startswith(b"%PDF"):
        raise FormatChanged(f"{url}: not a PDF (format changed)")
    text = _pdf_text(r.content, url)
    # Any run of spaces between the parts: the 3 Dec 2026 masthead prints "3  December 2026" (two spaces).
    # The day must stand alone, or "13 December 2026" would prove a 3 December issue.
    if not re.search(rf"(?<!\d){d.day}\s+{d.strftime('%B')}\s+{d.year}(?!\d)", text):
        raise FormatChanged(f"{url}: issue date {d} not printed in the PDF (format changed)")
    return {"date": d, "url": url, "text": text, "retrieved_at": NOW}


def wp_issue() -> dict:
    """The newest World Perspectives issue: the listing's newest, or a newer one already at its dated URL.

    Returns the issue ({date, url, text, retrieved_at}), or {"missing": reason} when the listing names an
    issue with no public PDF (never the older issue instead), or when the listing cannot be read."""
    try:
        return _wp_find()
    except requests.RequestException as exc:
        return {"missing": f"World Perspectives unreachable ({type(exc).__name__}: {exc})"}
    except FormatChanged as exc:
        return {"missing": f"World Perspectives format changed: {exc}"}


def _wp_find() -> dict:
    try:
        html = _get(WP_LIST).text
    except requests.RequestException as exc:
        return {"missing": f"World Perspectives' listing ({WP_LIST}) unreachable ({type(exc).__name__}), so the "
                           "newest issue is unknown"}
    listed = wp_listing(html)[0]
    newest = listed["date"]
    # An issue posted after the listing was read: its plain dated URL only, newest first.
    for back in range(0, WP_SCAN_DAYS + 1):
        d = TODAY - timedelta(days=back)
        if d <= newest:
            break
        found = _wp_pdf(d, _wp_url(d))
        if found:
            return found
    # The listed issue: the PDF its article links, then the plain and the revised (v2) dated URLs.
    # An unreachable article page is not fatal (the dated URLs may still serve), but if they don't,
    # the reason must say the article's own PDF link was never read, and why.
    article_note = f"article {listed['article']}"
    try:
        linked = WP_ARTICLE_PDF.findall(_get(listed["article"]).text)
    except requests.RequestException as exc:
        linked = []
        article_note = f"article page {listed['article']} unreachable ({type(exc).__name__}: {exc})"
    tried = list(dict.fromkeys([*linked, _wp_url(newest), _wp_url(newest, "v2")]))
    for url in tried:
        found = _wp_pdf(newest, url)
        if found:
            return found
    return {"listed_date": newest,
            "missing": f"World Perspectives lists {newest.strftime('%-d %b %Y')} but no public PDF at "
                       f"{' or '.join(tried)} ({article_note})"}


def freight_withheld(issue: dict) -> str | None:
    """Why no WP freight is entered this run, or None. The reason rides on every freight leg (#742)."""
    if issue.get("missing"):
        return f"freight withheld: {issue['missing']}"
    age = (TODAY - issue["date"]).days
    if age > FREIGHT_MAX_ISSUE_AGE_DAYS:
        return (f"freight withheld: the newest World Perspectives issue, {issue['date'].isoformat()} "
                f"({issue['url']}), is {age} days old, past its {FREIGHT_MAX_ISSUE_AGE_DAYS}-day budget; "
                "no newer issue is listed")
    return None


def wp_routes(issue: dict) -> dict:
    t = issue["text"]
    i, j = t.find("Grain Vessel Market Indications"), t.find("Source: World Perspectives",
                                                             t.find("Grain Vessel Market Indications"))
    if i < 0 or j < 0:
        raise FormatChanged(f"{issue['url']}: 'Grain Vessel Market Indications' table not found (format changed)")
    table = t[i:j]
    w = re.search(r"Rates are estimates for the (\d+) to (\d+)-day forward period\.", table)
    if not w:
        raise FormatChanged(f"{issue['url']}: forward-period sentence missing (format changed)")
    lines = table.splitlines()
    out, missing = {}, []
    for origin, dest, rx, required in WP_ROUTES:
        hit = next((k for k, ln in enumerate(lines) if re.search(rx, ln)), None)
        if hit is None:
            if required:
                raise FormatChanged(f"{issue['url']}: route {rx!r} missing (format changed)")
            missing.append({"origin": origin, "destination": dest, "reason": "route not printed in this issue"})
            continue
        line = lines[hit]
        m = re.search(r"\$(\d+\.\d{2})", line)
        if not m:
            raise FormatChanged(f"{issue['url']}: no USD/MT figure on {line.strip()!r}")
        verbatim = _squash(line)
        extra = None
        if origin == "ar_up_river" and dest == "cn_north":
            nxt = " ".join(ln.strip() for ln in lines[hit:hit + 3])
            verbatim = _squash(" ".join(lines[hit:hit + 2]))
            top = re.search(r"Upriver with Top-off,.*?\+\$(\d+\.\d{2})-(\d+\.\d{2})", nxt, re.S)
            if not top:
                raise FormatChanged(f"{issue['url']}: up-river top-off range missing (format changed)")
            extra = {"deep_draft": float(m.group(1)), "topoff_low": float(top.group(1)),
                     "topoff_high": float(top.group(2))}
        out[(origin, dest)] = {"value": float(m.group(1)), "verbatim": verbatim, "extra": extra}
    lo, hi = int(w.group(1)), int(w.group(2))
    window = ShipmentWindow(issue["date"] + timedelta(days=lo), issue["date"] + timedelta(days=hi),
                            label=f"{lo} to {hi} days forward of {issue['date'].strftime('%-d %b')}")
    return {"routes": out, "missing": missing, "window": window, "window_sentence": w.group(0)}


# Routes the engine applies. A route not listed is a cross-check only (no FOB on that basis, or the
# rate is for a different port than the FOB quote).
APPLIED = {("us_gulf", "cn_north"), ("ar_up_river", "cn_north"), ("us_gulf", "eu_rotterdam"),
           ("ua", "eu_rotterdam"), ("ar_up_river", "eu_rotterdam")}
ROUTE_NAMES = {
    ("us_gulf", "cn_north"): "US Gulf to China (North or South), 65,000 t",
    ("us_pnw", "cn_north"): "US PNW to China",
    ("br_paranagua", "cn_north"): "Brazil, Santos to China, 54-59,000 t",
    ("ar_up_river", "cn_north"): "Argentina / Rosario to China, up-river with top-off, 56-60,000 t",
    ("us_gulf", "eu_rotterdam"): "US Gulf to Rotterdam, 60-70,000 t",
    ("ua", "eu_rotterdam"): "Ukraine to Rotterdam, 50,000 t",
    ("ar_up_river", "eu_rotterdam"): "Argentina to Rotterdam, 60,000 t",
    ("br_paranagua", "eu_rotterdam"): "North Brazil to Rotterdam, 60,000 t",
}
CAVEATS = {
    ("ar_up_river", "cn_north"): (
        "Up-river with top-off is published as deep draft {d:.2f} plus {l:.2f} to {h:.2f} top-off, "
        "so {lo:.2f} to {hi:.2f} USD/MT. The low end, {lo:.2f}, is used; the high end adds {gap:.2f}."),
    ("ar_up_river", "eu_rotterdam"): "The source row says \"Argentina\", not Rosario; read as the up-river range.",
    ("ua", "eu_rotterdam"): "The source row says \"Ukraine\" and names no port; the EC quote names none either.",
}


def freight_entries(issue: dict, parsed: dict) -> tuple[list[dict], list[dict]]:
    """Assumption entries (repo shape) for the applied routes, plus register rows for every route found."""
    w = parsed["window"]
    entries, register = [], []
    for (origin, dest), r in parsed["routes"].items():
        value, cav = r["value"], None
        if r["extra"]:
            x = r["extra"]
            lo, hi = x["deep_draft"] + x["topoff_low"], x["deep_draft"] + x["topoff_high"]
            value = round(lo, 2)
            r["range"] = [round(lo, 2), round(hi, 2)]
            cav = CAVEATS[(origin, dest)].format(d=x["deep_draft"], l=x["topoff_low"], h=x["topoff_high"],
                                                 lo=lo, hi=hi, gap=hi - lo)
        else:
            cav = CAVEATS.get((origin, dest))
        aid = f"ocean_freight.{origin}.{dest}.wp-{issue['date'].isoformat()}"
        applied = (origin, dest) in APPLIED
        register.append({
            "assumption_id": aid if applied else None, "origin": origin, "destination": dest,
            "route": ROUTE_NAMES[(origin, dest)], "value": value, "published": r["verbatim"], "unit": "USD/MT",
            "as_of": issue["date"], "window": w.describe(), "method": parsed["window_sentence"],
            "publisher": "World Perspectives, Inc.",
            "url": issue["url"], "retrieved_at": issue["retrieved_at"], "quote": r["verbatim"],
            "range": r.get("range"), "caveat": cav,
            "not_applied_why": None if applied else (
                "no FOB quote on the same basis for this port" if origin == "us_pnw"
                else ("a Santos rate, not a Paranaguá rate" if dest == "cn_north" else "a North Brazil rate, not a "
                                                                                       "Paranaguá rate")
                if origin == "br_paranagua"
                else "not a ranked route"),
        })
        if not applied:
            continue
        entries.append({
            "id": aid, "component": "ocean_freight", "value": value, "unit": "usd_per_mt",
            "origin": origin, "destination": dest,
            "window": {"start": w.start, "end": w.end,
                       "label": f"{w.start.strftime('%-d')}-{w.end.strftime('%-d %b %Y')} ({w.describe()})"},
            "basis": f"World Perspectives Grain Vessel Market Indications, {issue['date'].isoformat()}: "
                     f"\"{r['verbatim']}\". "
                     f"{parsed['window_sentence']}",
            "source": f"World Perspectives, Inc., Transportation Perspectives, {issue['date'].strftime('%-d %b %Y')}",
            "entered_by": "mirror-world landed exporter, fetched from a public source",
            "entered_at": TODAY,
            "expires_on": default_expiry(CostComponent.OCEAN_FREIGHT, entered_at=TODAY, window=w),
            "confidence": "provisional" if cav else "indicative",
            "caveat": cav, "citation": issue["url"],
        })
    return entries, register


# ---------------------------------------------------------------------------------------------
# Freight, second source: Shanghai Shipping Exchange CDFI soybean routes (#742 proposal 1)
# ---------------------------------------------------------------------------------------------
# The English site's JSON behind its CDFI page: today's and the previous day's value for every route. History
# needs a login (www.sse.net.cn/index/mutipleIndex answers "not logged in"), so only the newest day is read.
CDFI_URL = "https://en.sse.net.cn/currentIndex?indexName=cdfi"
CDFI_PUBLISHER = "Shanghai Shipping Exchange, China Import Dry Bulk Freight Index (CDFI)"
# Cadence, measured 3 Dec 2026: one value per Shanghai business day (currentDate 3 Dec, lastDate 2 Dec; the
# register's hand-entered lines were dated Fri 27 Nov). No value on Chinese public holidays: a Wayback copy of
# Mon 12 Feb 2024 (Spring Festival) still showed Fri 9 Feb. 7 days carries a weekend and the 3-to-5-day
# holidays; the Spring Festival and Golden Week breaks (8 to 10 days) withhold it, with this reason.
CDFI_MAX_AGE_DAYS = 7
# dataItemTypeName -> (origin, destination, lineName_EN, sizeMT_EN), as published. The code AND the label are
# checked: the 55,000 t Gulf (CD12) and 60,000 t Santos (CD10) lines are still listed, with null values.
CDFI_ROUTES = {
    "CDFI_CD23": ("us_gulf", "cn_north", "Mississippi(US Gulf)—North China", "66000/10%"),
    "CDFI_CD11": ("us_pnw", "cn_north", "Tacoma(West America)—North China", "63000/10%"),
    "CDFI_CD30": ("br_paranagua", "cn_north", "Santos(Brazil)— North China", "66000/10%"),
}
CDFI_ROUTE_NAMES = {
    ("us_gulf", "cn_north"): "Mississippi (US Gulf) to North China, 66,000 t ±10%",
    ("us_pnw", "cn_north"): "Tacoma (US PNW) to North China, 63,000 t ±10%",
    ("br_paranagua", "cn_north"): "Santos to North China, 66,000 t ±10%",
}
CDFI_METHOD = "A daily index of the spot rate; the publisher names no loading window."


def _nospace(s: str | None) -> str:
    return re.sub(r"\s+", "", s or "")


def cdfi_fetch() -> dict:
    """The newest CDFI soybean routes: {state: ok, date, routes{(o, d): ...}, missing{(o, d): why}} or n/a.
    Unreachable or a format change: n/a with the reason (the CDFI only, never the mod)."""
    try:
        return _cdfi_read()
    except FormatChanged as exc:
        return {"state": "n/a", "publisher": CDFI_PUBLISHER, "url": CDFI_URL,
                "reason": f"Shanghai CDFI format changed: {exc}"}


def _cdfi_read() -> dict:
    try:
        raw = _get(CDFI_URL).json()
    except requests.RequestException as exc:
        return {"state": "n/a", "publisher": CDFI_PUBLISHER, "url": CDFI_URL,
                "reason": f"Shanghai CDFI unreachable ({type(exc).__name__})"}
    except ValueError as exc:
        raise FormatChanged(f"{CDFI_URL}: not JSON ({exc}) (format changed)") from None
    try:
        data = raw["data"]
        day = date.fromisoformat(data["currentDate"])
        lines = {ln["dataItemTypeName"]: ln for ln in data["lineDataList"]}
    except (KeyError, TypeError, ValueError) as exc:
        raise FormatChanged(f"{CDFI_URL}: no currentDate / lineDataList ({exc!r}) (format changed)") from None
    routes, missing = {}, {}
    for code, (origin, dest, name, size) in CDFI_ROUTES.items():
        ln = lines.get(code)
        if ln is None:
            raise FormatChanged(f"{CDFI_URL}: route {code} missing (format changed)")
        p = ln.get("properties") or {}
        got = (_nospace(p.get("lineName_EN")), p.get("sizeMT_EN"), p.get("cargoVesselSize_EN"), p.get("unit_EN"))
        if got != (_nospace(name), size, "Soybean", "$/ton"):
            raise FormatChanged(f"{CDFI_URL}: {code} reads {got}, expected {(name, size, 'Soybean', '$/ton')} "
                             "(format changed)")
        label = f"{p['lineName_EN']} {size}"
        if ln.get("currentContent") is None:
            missing[(origin, dest)] = f"the Shanghai CDFI published no value for {label} on {day.isoformat()}"
            continue
        v = float(ln["currentContent"])
        routes[(origin, dest)] = {"code": code, "value": round(v, 3), "verbatim": f"{label} Soybean $/ton {v}",
                                  "prev": ln.get("lastContent")}
    return {"state": "ok", "publisher": CDFI_PUBLISHER, "url": CDFI_URL, "retrieved_at": NOW, "date": day,
            "last_date": data.get("lastDate"), "routes": routes, "missing": missing}


def cdfi_withheld(cdfi: dict) -> str | None:
    """Why the CDFI may not price a route this run, or None."""
    if cdfi["state"] != "ok":
        return cdfi["reason"]
    age = (TODAY - cdfi["date"]).days
    if age > CDFI_MAX_AGE_DAYS:
        return (f"the Shanghai CDFI of {cdfi['date'].isoformat()} ({cdfi['url']}) is {age} days old, past its "
                f"{CDFI_MAX_AGE_DAYS}-day budget")
    return None


def cdfi_entries(cdfi: dict) -> list[dict]:
    """Assumption entries (repo shape) for the ranked routes the CDFI prices. Only called with WP withheld."""
    out = []
    for (origin, dest), r in cdfi["routes"].items():
        if (origin, dest) not in APPLIED:
            continue
        out.append({
            "id": f"ocean_freight.{origin}.{dest}.cdfi-{cdfi['date'].isoformat()}", "component": "ocean_freight",
            "value": r["value"], "unit": "usd_per_mt", "origin": origin, "destination": dest,
            "basis": f"{CDFI_PUBLISHER}, {cdfi['date'].isoformat()}: \"{r['verbatim']}\". {CDFI_METHOD}",
            "source": f"{CDFI_PUBLISHER}, {cdfi['date'].strftime('%-d %b %Y')}",
            "entered_by": "mirror-world landed exporter, fetched from a public source",
            "entered_at": TODAY,
            "expires_on": default_expiry(CostComponent.OCEAN_FREIGHT, entered_at=TODAY, window=None),
            "confidence": "provisional",
            "caveat": ("Second source: the World Perspectives table is withheld today, so this route is priced from "
                       f"the Shanghai CDFI ({CDFI_ROUTE_NAMES[(origin, dest)]}). It names no loading window."),
            "citation": cdfi["url"],
        })
    return out


def cdfi_register(cdfi: dict, applied: set, why_not: str) -> list[dict]:
    """Register rows for every CDFI route fetched. `why_not` is why a ranked route is not applied this run."""
    if cdfi["state"] != "ok":
        return []
    rows = []
    for (origin, dest), r in cdfi["routes"].items():
        on = (origin, dest) in applied
        rows.append({
            "assumption_id": f"ocean_freight.{origin}.{dest}.cdfi-{cdfi['date'].isoformat()}" if on else None,
            "origin": origin, "destination": dest, "route": CDFI_ROUTE_NAMES[(origin, dest)], "value": r["value"],
            "published": r["verbatim"], "unit": "USD/MT", "as_of": cdfi["date"], "window": None,
            "method": CDFI_METHOD, "publisher": CDFI_PUBLISHER, "url": cdfi["url"],
            "retrieved_at": cdfi["retrieved_at"], "quote": r["verbatim"], "range": None, "caveat": None,
            "not_applied_why": None if on else (
                "no FOB quote on the same basis for this port" if origin == "us_pnw"
                else "a Santos rate, not a Paranaguá rate" if origin == "br_paranagua" else why_not),
        })
    return rows


def cdfi_check(cdfi: dict, cdfi_why: str | None, issue: dict, parsed: dict | None, withheld: str | None) -> dict:
    """The CDFI against the WP table, route by route, while WP is current. Gap and dates only: the two differ
    in vessel size, date and method, so no agreement is claimed."""
    if cdfi["state"] != "ok":
        return {"state": "n/a", "reason": cdfi["reason"]}
    if withheld:
        return {"state": "n/a", "reason": f"no World Perspectives table to compare: {withheld}"}
    out = []
    for (origin, dest), r in cdfi["routes"].items():
        wp = parsed["routes"].get((origin, dest))
        out.append({"origin": origin, "destination": dest, "cdfi_route": CDFI_ROUTE_NAMES[(origin, dest)],
                    "wp_route": ROUTE_NAMES[(origin, dest)], "cdfi": r["value"], "cdfi_date": cdfi["date"],
                    "wp": wp["value"] if wp else None, "wp_date": issue["date"],
                    "gap_usd_mt": round(r["value"] - wp["value"], 3) if wp else None, "quote": r["verbatim"]})
    return {"state": "ok", "publisher": CDFI_PUBLISHER, "url": cdfi["url"], "date": cdfi["date"],
            "age_days": (TODAY - cdfi["date"]).days, "max_age_days": CDFI_MAX_AGE_DAYS, "stale_reason": cdfi_why,
            "routes": out,
            "missing": [{"origin": o, "destination": d, "reason": w} for (o, d), w in cdfi["missing"].items()],
            "note": "CDFI minus World Perspectives, USD/MT. Different vessel sizes, days and methods: a gap, not "
                    "a verdict."}


class _NoAlias(yaml.SafeDumper):
    def ignore_aliases(self, data):  # noqa: ARG002 - every entry spelled out in full
        return True


def write_freight_yml(entries: list[dict], src: str) -> None:
    """Always rewritten, so a withheld run never leaves an earlier run's entries for the loader to find."""
    src = "".join(f"# {ln}\n" for ln in src.splitlines())
    head = (
        "# GENERATED by mods/export_landed.py. Do not edit by hand; re-run the exporter.\n"
        f"{src}"
        "# in the repo's assumption shape (analysis/origins/assumptions.py). One publication for every\n"
        "# priced route. Lifetime: config.ASSUMPTION_DEFAULT_LIFETIME_DAYS['ocean_freight'] days from entry.\n"
        "# The private/ folder name is what the repo loader requires for desk components; no client records.\n"
    )
    body = yaml.dump([{k: v for k, v in e.items() if v is not None} for e in entries], Dumper=_NoAlias,
                     sort_keys=False, allow_unicode=True, width=110)
    FREIGHT_YML.parent.mkdir(parents=True, exist_ok=True)
    FREIGHT_YML.write_text(head + body, encoding="utf-8")


# ---------------------------------------------------------------------------------------------
# Freight checks (never applied)
# ---------------------------------------------------------------------------------------------
USGC_LABELS = {"us_gulf": "US Gulf to China", "us_pnw": "PNW to China", "br_paranagua": "Santos to China",
               "ar_up_river": "Rosario to China (deep draft)"}


def usgc_check(issue_date: date, wp: dict) -> dict:
    """US Grains Council Market Perspectives: the same WP table reprinted, plus Baltic P7/P8 and the BPI."""
    try:
        arch = _get("https://grains.org/market_perspectives/")
        link = re.search(r'href="(https://grains.org/market_perspectives/market-perspectives-[^"]+)"', arch.text)
        if not link:
            return {"state": "n/a", "reason": "no issue link on the USGC archive page"}
        page = _get(link.group(1))
        pm = re.search(r"https://grains.org/wp-content/uploads/[^\"']+MP\.pdf", page.text)
        if not pm:
            return {"state": "n/a", "reason": "no Market Perspectives PDF on the issue page"}
        text = _pdf_text(_get(pm.group(0), timeout=120).content, pm.group(0))
    except requests.RequestException as exc:
        return {"state": "n/a", "reason": f"USGC unreachable ({type(exc).__name__})"}
    d = re.search(r"Bulk Freight Indices.*?\n\s*([A-Z][a-z]+ \d{1,2}, \d{4})", text, re.S)
    if not d:
        return {"state": "n/a", "reason": "USGC freight table date not found in the PDF"}
    tdate = datetime.strptime(d.group(1), "%B %d, %Y").date()
    same = []
    for (origin, dest), rx in {("us_gulf", "cn_north"): r"U\.S\. Gulf\s*[–-]\s*China",
                               ("us_pnw", "cn_north"): r"PNW\s*-\s*China",
                               ("br_paranagua", "cn_north"): r"Brazil, Santos\s*[–-]\s*China.*54-59,000",
                               ("ar_up_river", "cn_north"): r"Argentina/Rosario-China"}.items():
        line = next((ln for ln in text.splitlines() if re.search(rx, ln)), None)
        m = re.search(r"\$(\d+\.\d{2})", line or "")
        wpv = wp["routes"].get((origin, dest), {}).get("extra", {}) or {}
        wpval = wpv.get("deep_draft") or wp["routes"].get((origin, dest), {}).get("value")
        same.append({"origin": origin, "destination": dest, "label": USGC_LABELS[origin],
                     "usgc": float(m.group(1)) if m else None,
                     "wp": wpval, "agree": (m is not None and wpval is not None and float(m.group(1)) == wpval),
                     "quote": _squash(line) if line else None})
    # Every expected route must be found on both sides. With a route line gone, zero matches would make
    # "all agree" vacuously true, so the check is withheld instead of claimed.
    lost = [r["label"] for r in same if r["usgc"] is None]
    no_wp = [r["label"] for r in same if r["wp"] is None]
    if lost or no_wp:
        why = "; ".join(x for x in (
            f"the USGC PDF of {tdate.isoformat()} has no rate line for {', '.join(lost)}" if lost else "",
            f"the World Perspectives table has no rate for {', '.join(no_wp)}" if no_wp else "") if x)
        return {"state": "n/a", "reason": f"{why}, so no agreement is claimed", "url": pm.group(0), "retrieved_at": NOW,
                "table_date": tdate, "routes": same}
    baltic = {}
    for key, rx in {"P7": r"P7 Trial: Miss\. River to Qingdao, China\s+([\d.]+)",
                    "P8": r"P8 Trial: Santos to Qingdao, China\s+([\d.]+)",
                    "BPI": r"Baltic Panamax\s+([\d,]+)"}.items():
        m = re.search(rx, text)
        baltic[key] = float(m.group(1).replace(",", "")) if m else None
    bline = re.search(r"P7 Trial:.*", text)
    return {"state": "ok", "url": pm.group(0), "retrieved_at": NOW, "table_date": tdate,
            "same_issue_as_wp": tdate == issue_date, "routes": same, "all_agree": all(r["agree"] for r in same),
            "baltic": baltic,
            "baltic_quote": _squash(bline.group(0)) if bline else None}


GTR_ROW = re.compile(r"^\s*(U\.S\. Gulf|PNW|Brazil|River Plate|Argentina)\s{2,}(.+?)\s{2,}(Heavy grain|[A-Za-z "
                     r"]+?)\s{2,}"
                     r"(\w+\.? \d+, \d{4})\s{2,}(.+?)\s{2,}([\d,]+)\s{2,}([\d.]+)\s*$")


def gtr_check() -> dict:
    base = "https://www.ams.usda.gov"
    try:
        land = _get(base + "/services/transportation-analysis/gtr")
        m = re.search(r'href="(/sites/default/files/media/[^"]*\d{8}\.pdf)"', land.text)
        if not m:
            return {"state": "n/a", "reason": "no GTR PDF link on the AMS landing page"}
        url = base + m.group(1)
        text = _pdf_text(_get(url, timeout=120).content, url)
    except requests.RequestException as exc:
        return {"state": "n/a", "reason": f"AMS GTR unreachable ({type(exc).__name__})"}
    hdr = next((ln.strip() for ln in text.splitlines() if ln.strip().startswith("Table 20.")), None)
    rows = [[re.sub(r"\s+", " ", g) for g in r.groups()] for r in (GTR_ROW.match(ln) for ln in text.splitlines()) if r]
    if not rows:
        raise SystemExit(f"{url}: Table 20 parsed to 0 rows (format changed)")
    newest = {}
    for exp, imp, grain, entry, load, vol, rate in rows:
        if "China" not in imp:
            continue
        key = {"U.S. Gulf": "us_gulf", "PNW": "us_pnw", "Brazil": "br_paranagua"}.get(exp)
        if not key:
            continue
        ed = datetime.strptime(entry.replace(".", ""), "%b %d, %Y").date()
        if key not in newest or ed > newest[key]["entry"]:
            newest[key] = {"export": exp, "import": imp, "entry": ed, "loading": load, "tonnes": vol,
                           "usd_mt": float(rate), "quote": f"{exp} {imp} {grain} {entry} {load} {vol} {rate}"}
    return {"state": "ok", "url": url, "retrieved_at": NOW, "table": re.sub(r"\s+", " ", hdr or ""),
            "newest_china_fixture": newest,
            "note": "Table 20 is a rolling list of reported fixtures (Maritime Research); old rows linger, so "
                    "the newest entry date per route is shown."}


def bpi_check() -> dict:
    # One sentence about the Panamax index (decimals like "7.7%" do not end it). The level is the first
    # "to 2,315" / "at 2,273" figure in it; vessel sizes ("60,000 to 70,000 tons") have two digits
    # before the comma and never match.
    sent = re.compile(r"(?:[^.]|\.(?=\d))*\bpanamax (?:index|sub-index)(?:[^.]|\.(?=\d))*\.(?=\s|$)", re.I)
    level = re.compile(r"\b(?:to|at) (\d,\d{3})\b")
    out = []
    for name, lst, rx in [
        ("Hellenic Shipping News", "https://www.hellenicshippingnews.com/category/dry-bulk-market/",
         r'href="(https://www.hellenicshippingnews.com/baltic-dry-index-(?!climbs|falls-to)[^"]+/)"'),
        ("Baird Maritime", "https://www.bairdmaritime.com/shipping/dry-cargo/bulkers",
         r'href="(https://www.bairdmaritime.com/shipping/dry-cargo/bulkers/[^"]*(?:baltic|index)[^"]*)"'),
    ]:
        try:
            from bs4 import BeautifulSoup
            links = list(dict.fromkeys(re.findall(rx, _get(lst).text)))[:8]
            for u in links:
                html = _get(u).text
                body = BeautifulSoup(html, "lxml")
                body = body.find("div", class_="td-post-content") or body.find("article") or body
                t = body.get_text(" ", strip=True)
                sm = sent.search(t)
                m = level.search(sm.group(0)) if sm else None
                if m:
                    when = re.search(r'"datePublished":"(\d{4}-\d{2}-\d{2})', html)
                    if not when:
                        dm = re.search(r"\b(\d{2})/(\d{2})/(\d{4})\b", t)
                        when_s = f"{dm.group(3)}-{dm.group(2)}-{dm.group(1)}" if dm else None
                    else:
                        when_s = when.group(1)
                    out.append({"publisher": name, "url": u, "published": when_s,
                                "bpi": float(m.group(1).replace(",", "")), "quote": sm.group(0).strip()})
                    break
            else:
                out.append({"publisher": name, "state": "n/a",
                            "reason": f"no Panamax index sentence in {len(links)} articles"})
        except requests.RequestException as exc:
            out.append({"publisher": name, "state": "n/a", "reason": f"unreachable ({type(exc).__name__})"})
    return {"retrieved_at": NOW, "reprints": out}


# ---------------------------------------------------------------------------------------------
# FOB checks (never applied)
# ---------------------------------------------------------------------------------------------
def faep_premiums() -> dict:
    url = "https://www.sistemafaep.org.br/cotacoes/"
    try:
        r = _get(url, timeout=40)
    except requests.RequestException as exc:
        return {"state": "n/a", "reason": f"FAEP unreachable ({type(exc).__name__})"}
    i = r.text.find("cotacoes = {")
    if i < 0:
        raise SystemExit(f"{url}: `cotacoes = {{` variable missing (format changed)")
    obj, _ = __import__("json").JSONDecoder().raw_decode(r.text[i + len("cotacoes = "):])
    cma = next((s for s in obj["symbols"] if (s.get("title") or "").strip().upper() == "CMA"), None)
    if cma is None:
        raise SystemExit(f"{url}: CMA block missing (format changed)")
    prem = next((sg for sg in cma["groups"]["soybeans"]["subgroups"] if "mio soja "
                                                                        "paranagu" in (sg.get("title") or "").lower()),
                None)
    if prem is None or prem.get("unitTitle") != "cent US$/bushel":
        raise SystemExit(f"{url}: Paranaguá premium block or its unit changed ({prem and prem.get('unitTitle')!r})")
    months = []
    for m in prem["subgroups"]:
        v = m["values"]
        months.append({"month": f"{int(m['ano']):04d}-{int(m['mes']):02d}", "title": m["title"],
                       "last_cents_bu": float(v["last"]), "last_date": v["lastDate"],
                       "prev_cents_bu": float(v["prev"]), "prev_date": v["prevDate"],
                       "description": v["description"].strip()})
    return {"state": "ok", "url": url, "retrieved_at": NOW, "page_stamp": obj.get("date"),
            "publisher": "CMA via Sistema FAEP", "unit": "US cents/bu over CBOT (board month not named)",
            "months": months}


def cbot_close(conn, contract_month: str, on: date) -> float | None:
    row = conn.execute(
        "SELECT close FROM forward_curve WHERE commodity='Soybeans' AND contract_month=? AND observation_date=? "
        "ORDER BY fetched_date DESC LIMIT 1", (contract_month, on.isoformat())).fetchone()
    return float(row[0]) if row and row[0] is not None else None


def fob_checks(conn, ec: dict, window: ShipmentWindow) -> list[dict]:
    week = ec["week"]
    out = []
    # US Gulf: AMS 3147 CIF barge (the repo's dated leg) for the requested month, newest report.
    qs = read_origin_quotes(conn, "us_gulf", today=TODAY)
    q = C.select_quote(qs, window)
    g = ec["by_origin"]["us_gulf"]["usd_t"]
    if not (q and g is not None):
        out.append({"origin": "us_gulf", "state": "n/a", "reason": "no AMS Gulf bid or no EC Gulf quote this week"})
    elif q.observation_date != week:
        out.append({"origin": "us_gulf", "state": "n/a",
                    "reason": f"the newest AMS Gulf bid ({q.observation_date.isoformat()}) "
                              "is not from the EC Wednesday; no cross-day comparison"})
    else:
        gap = round(g - q.price.amount, 2)
        out.append({"origin": "us_gulf", "ec_usd_t": g, "ec_week": week,
                    "check": "USDA AMS Gulf CIF barge bid (report 3147), the repo's Gulf leg",
                    "check_usd_mt": q.price.amount, "check_date": q.observation_date,
                    "check_window": q.shipment_window.describe() if q.shipment_window else None,
                    "same_day": q.observation_date == week, "gap_usd_mt": gap,
                    "agree": gap >= 0,
                    "reading": (f"EC FOB vessel sits {abs(gap):.1f} USD/MT {'above' if gap >= 0 else 'below'} "
                                "the CIF barge bid. "
                                + ("FOB vessel should sit above CIF barge by the elevation margin, so the two agree in "
                                   "direction."
                                   if gap >= 0 else "FOB vessel below CIF barge cannot both be right: they "
                                                    "disagree."))})
    # Argentina: MAGyP official FOB on the EC week's own date, the band covering the requested month.
    leg, _, src = _descriptor("ar_up_river")
    a = ec["by_origin"]["ar_up_river"]["usd_t"]
    rows = conn.execute(
        f"SELECT {src['value_column']}, {leg['window_columns'][0]}, {leg['window_columns'][1]} FROM {src['table']} "  # noqa: S608
        f"WHERE {src['key_column']}=? AND {src['date_column']}=?", (leg["key"], week.isoformat())).fetchall()
    from analysis.origins.sources import parse_magyp_window
    bands = [(float(v), parse_magyp_window(f, t)) for v, f, t in rows]
    band = next(((v, w) for v, w in bands if w is not None and w.overlaps(window)), None)
    if not (band and a is not None):
        out.append({"origin": "ar_up_river", "state": "n/a",
                    "reason": f"no MAGyP band covering {window.describe()} on the EC Wednesday {week.isoformat()}"})
    else:
        gap = round(a - band[0], 2)
        out.append({"origin": "ar_up_river", "ec_usd_t": a, "ec_week": week,
                    "check": "MAGyP official FOB (administered minimum), the repo's Up-River leg",
                    "check_usd_mt": band[0], "check_date": week, "check_window": band[1].describe(), "same_day": True,
                    "gap_usd_mt": gap, "agree": abs(gap) <= 2.0,
                    "reading": (f"EC Up River is {abs(gap):.2f} USD/MT {'above' if gap >= 0 else 'below'} "
                                "the MAGyP band of the same day"
                                + (", so the EC figure tracks the official FOB." if abs(gap) <= 2.0
                                   else ": they disagree."))})
    # Paranaguá: EC minus CBOT Jan on the EC day = implied premium; FAEP/CMA premiums by month.
    p = ec["by_origin"]["br_paranagua"]["usd_t"]
    faep = faep_premiums()
    # The first CBOT contract after the requested loading month, on the EC Wednesday itself.
    nxt = conn.execute(
        "SELECT MIN(contract_month) FROM forward_curve WHERE commodity='Soybeans' AND observation_date=? AND "
        "contract_month>?",
        (week.isoformat(), window.end.isoformat())).fetchone()
    jan = nxt[0] if nxt and nxt[0] else None
    board = cbot_close(conn, jan, week) if jan else None
    entry = {"origin": "br_paranagua", "ec_usd_t": p, "ec_week": week, "faep": faep,
             "check": "CMA Paranaguá FOB premiums by shipment month (Sistema FAEP)"}
    if p is not None and board is not None and faep.get("state") == "ok":
        board_mt = to_metric_tons(board, "Soybeans")
        implied = p - board_mt
        near = []
        for m in faep["months"]:
            near.append({**m, "last_usd_mt": round(to_metric_tons(m["last_cents_bu"], "Soybeans"), 2),
                         "prev_usd_mt": round(to_metric_tons(m["prev_cents_bu"], "Soybeans"), 2)})
        ahead = [m for m in near if m["month"] >= f"{window.start.year}-{window.start.month:02d}"] or near
        best = min(ahead, key=lambda m: abs(m["prev_usd_mt"] - implied))
        dec = next((m for m in near if m["month"] == f"{window.start.year}-{window.start.month:02d}"), None)
        entry.update({
            "cbot_contract": jan[:7], "cbot_cents_bu": board, "cbot_date": week, "cbot_usd_mt": round(board_mt, 2),
            "implied_premium_usd_mt": round(implied, 2),
            "months": near, "closest_month": best["month"], "requested_month": dec,
            # Agreement: the EC-implied premium sits nearer the requested month's CMA premium than any other month's.
            "agree": bool(dec and best["month"] == dec["month"]),
            "reading": (f"EC Paranaguá minus CBOT {datetime.strptime(jan, '%Y-%m-%d').strftime('%b %Y')} "
                        f"on {week.strftime('%-d %b')} "
                        f"is {implied:+.2f} USD/MT. CMA's premiums ({dec['prev_date'] if dec else 'n/a'}): "
                        + ", ".join([f"{datetime.strptime(m['month'] + '-01', '%Y-%m-%d').strftime('%b %Y')} "
                                     f"{m['prev_usd_mt']:+.2f} USD/MT"
                                     for m in near
                                     if m["month"] >= f"{window.start.year}-{window.start.month:02d}"][:3])
                        + ". The EC level matches the "
                          f"{datetime.strptime(best['month'] + '-01', '%Y-%m-%d').strftime('%b %Y')} premium closest."),
            "caveat": (f"CMA does not name the board month; read here against the next CBOT contract after "
                       f"{window.describe()} loading. "
                       "CMA's premiums are from a later day than the EC Wednesday (prev and last shown)."),
        })
    else:
        entry.update({"state": "n/a", "reason": "no CBOT close on the EC day, or FAEP unreachable"})
    out.append(entry)
    return out


# ---------------------------------------------------------------------------------------------
# Rows and boards
# ---------------------------------------------------------------------------------------------
def _step(s) -> dict:
    return {"component": s.component.value, "label": s.label, "amount_usd_mt": s.amount.amount,
            "running_total_usd_mt": s.running_total.amount, "basis": s.basis, "confidence": s.confidence.value,
            "assumption_id": s.assumption_id, "entered_at": s.entered_at, "expires_on": s.expires_on}


def _legs(lc, assumptions, reg_by_id, unsourced) -> list[dict]:
    q = lc.quote
    bridge = bridge_components(q.incoterm.value, q.carrier.value)
    steps = {s.component.value: _step(s) for s in lc.steps}
    legs = []
    for comp in [*(bridge or ()), *[CostComponent(c) for c in CFR_STACK]]:
        found = assumptions.lookup(comp, origin=q.origin.key, destination=lc.destination.key,
                                   window=lc.requested_window, on=TODAY)
        src = miss = None
        if isinstance(found, AssumptionMiss):
            why = (unsourced.get(f"{comp.value}:{q.origin.key}:{lc.destination.key}")
                   or unsourced.get(f"{comp.value}:{q.origin.key}:*")
                   or unsourced.get(f"{comp.value}:*:*"))
            miss = {"code": found.code, "engine_reason": found.reason, "why": why}
        else:
            r = reg_by_id.get(found.id)
            if r is None:
                raise SystemExit(f"assumption {found.id} has no register row (source URL, route, date, unit)")
            src = {"id": found.id, "value": found.value, "source": found.source, "citation": found.citation,
                   "basis": found.basis, "as_of": r["as_of"], "route": r["route"], "unit": r["unit"],
                   "publisher": r["publisher"], "method": r.get("method"),
                   "published": r.get("published") or r.get("value"), "range": r.get("range"),
                   "window": found.window.describe() if found.window else None, "expires_on": found.expires_on,
                   "entered_at": found.entered_at, "confidence": found.confidence.value, "caveat": found.caveat}
        legs.append({"component": comp.value, "label": COMPONENT_LABELS[comp], "step": steps.get(comp.value),
                     "source": src, "miss": miss})
    return legs


def _row(lc, assumptions, reg_by_id, unsourced, fob_label: str) -> dict:
    q = lc.quote
    return {
        "origin": q.origin.key, "origin_name": q.origin.name, "iso": q.origin.country_iso,
        "fob_leg": {
            "label": fob_label, "usd_mt": q.price.amount, "native": q.native_price, "native_unit": q.native_unit,
            "native_currency": q.native_currency,
            "fx": ({"pair": q.fx.pair, "usd_per_unit": q.fx.usd_per_unit,
                    "observed_on": q.fx.observed_on} if q.fx else None),
            "incoterm": q.incoterm.value, "carrier": q.carrier.value, "quote_kind": q.quote_kind.value,
            "kind_label": quote_kind_label(q.quote_kind.value), "observed": q.observation_date,
            "published": q.publication_date, "age_days": q.age_days(TODAY), "max_age_days": q.max_age_days,
            "window": q.shipment_window.describe() if q.shipment_window else None,
            "window_verdict": window_verdict(q, lc.requested_window).value,
            "board_contract": q.board_contract.delivery_month if q.board_contract else None,
            "layer": q.source.layer, "href": q.source.href,
        },
        "bridge": [c.value for c in (bridge_components(q.incoterm.value, q.carrier.value) or ())],
        "legs": _legs(lc, assumptions, reg_by_id, unsourced),
        "fob_vessel_usd_mt": lc.fob_equivalent.amount if lc.fob_equivalent else None,
        "cfr_usd_mt": lc.landed.amount if lc.landed else None,
        "comparability": lc.comparability.value, "comparability_words": COMPARABILITY_WORDS[lc.comparability.value],
        "rankable": lc.is_rankable, "confidence": lc.confidence.value, "freshness": lc.freshness.value,
        "blockers": [{"code": b.code, "message": b.message, "component": b.component.value if b.component else None}
                     for b in lc.blockers],
        "notes": list(lc.notes),
    }


def _same_basis_ok(lc) -> str | None:
    """None when this row may rank on the same-basis board, else the reason it may not."""
    if lc.landed is None:
        return "missing_input"
    if lc.freshness is not Freshness.CURRENT:
        return "stale"
    if lc.comparability not in (Comparability.COMPARABLE, Comparability.WINDOW_UNKNOWN):
        return lc.comparability.value
    return None


def same_basis_board(dest: str, window, ec, assumptions, proxy_set, reg_by_id, unsourced, reg_rows) -> dict:
    destination = port_for(dest, role="destination")
    rows, out_rows = [], []
    by_origin = {}
    for origin in BOARD_ORIGINS:
        q = ec_quote(ec, origin) if origin in EC_COLUMNS.values() else None
        if q is None:
            why = (ec["by_origin"][origin]["reason"] if origin in ec["by_origin"]
                   else "the EC file carries no US PNW column, and the repo ingests no PNW price")
            out_rows.append({"origin": origin, "origin_name": port_for(origin).name, "reason": why,
                             "freight": [r for r in reg_rows if r["origin"] == origin and r["destination"] == dest]})
            continue
        lc = compute_landed_cost(q, destination, window, assumptions, today=TODAY, stack=CFR_STACK)
        row = _row(lc, assumptions, reg_by_id, unsourced, f"EC weekly FOB, {ec['by_origin'][origin]['column']}")
        row["same_basis_block"] = _same_basis_ok(lc)
        # The engine's own verdict against the named month stays on the row, under an unambiguous name.
        row["engine_rankable_for_month"] = row.pop("rankable")
        row["cross_checks"] = [r for r in reg_rows
                               if r["origin"] == origin and r["destination"] == dest and not r.get("assumption_id")]
        by_origin[origin] = (q, lc)
        rows.append(row)
    # Rank: rows whose only non-comparable verdict is the shared, unnamed EC window.
    ok_rows = [r for r in rows if r["same_basis_block"] is None]
    # The shared basis, enforced rather than assumed: one EC Wednesday, one freight issue.
    basis = {(r["fob_leg"]["layer"], r["fob_leg"]["observed"],
              next(g["source"]["id"].rsplit(".", 1)[-1] for g in r["legs"] if g["component"] == "ocean_freight"))
             for r in ok_rows}
    if len(basis) > 1:
        raise SystemExit(f"same-basis board {dest}: ranked rows do not share one basis: {sorted(map(str, basis))}")
    if basis and next(iter(basis))[0] != "ec_oilseeds":
        raise SystemExit(f"same-basis board {dest}: a ranked FOB leg is not the EC weekly assessment")
    ok_rows.sort(key=lambda r: r["cfr_usd_mt"])
    for i, r in enumerate(ok_rows):
        r["rank"] = i + 1
    for r in rows:
        r.setdefault("rank", None)
    rows.sort(key=lambda x: (x["rank"] is None, x["rank"] or 0, x["cfr_usd_mt"] is None, x["origin"]))
    decisive = len(ok_rows) >= 2
    winner = ok_rows[0] if decisive else None
    adv = round(ok_rows[1]["cfr_usd_mt"] - ok_rows[0]["cfr_usd_mt"], 2) if decisive else None
    # Robustness: up-river freight at the high end of its published range (engine override, same identity).
    robust = None
    reg_up = next((r for r in reg_rows if r["origin"] == "ar_up_river" and r["destination"] == dest and r.get("range")),
                  None)
    if reg_up and "ar_up_river" in by_origin and by_origin["ar_up_river"][1].landed is not None:
        hi = compute_landed_cost(by_origin["ar_up_river"][0], destination, window, assumptions, today=TODAY,
                                 stack=CFR_STACK, overrides={CostComponent.OCEAN_FREIGHT: reg_up["range"][1]})
        others = [r for r in ok_rows if r["origin"] != "ar_up_river"]
        robust = {"origin": "ar_up_river", "freight_high": reg_up["range"][1],
                  "cfr_high": hi.landed.amount if hi.landed else None,
                  "order_holds": bool(hi.landed and winner and (
                      winner["origin"] != "ar_up_river"
                      or all(hi.landed.amount < o["cfr_usd_mt"] for o in others)))}
    # What-if: Paranaguá at the Santos rate (a different port). Engine run on a separate set; never ranked.
    what_if = None
    if dest == "cn_north" and proxy_set is not None and "br_paranagua" in by_origin:
        lc = compute_landed_cost(by_origin["br_paranagua"][0], destination, window, proxy_set, today=TODAY,
                                 stack=CFR_STACK)
        if lc.landed is not None:
            place = 1 + sum(1 for r in ok_rows if r["cfr_usd_mt"] < lc.landed.amount)
            what_if = {"origin": "br_paranagua", "freight_route": "Brazil, Santos to China, 54-59,000 t",
                       "freight_usd_mt": lc.steps[-1].amount.amount, "cfr_usd_mt": lc.landed.amount,
                       "would_place": place, "of": len(ok_rows) + 1}
    return {
        "destination": dest, "destination_name": destination.name, "destination_iso": destination.country_iso,
        "requested_window": window.describe(), "rows": rows, "unavailable": out_rows,
        "decisive": decisive, "winner": winner["origin"] if winner else None,
        "runner_up": ok_rows[1]["origin"] if decisive else None, "advantage_usd_mt": adv,
        "ranked_count": len(ok_rows), "robust": robust, "what_if": what_if,
        "rule": ("Ranked only where every leg is on one basis: EC FOB vessel of one Wednesday, one freight "
                 "publication, nothing stale, nothing missing. The EC names no loading month, so this orders the "
                 "origins against each other; it is not a quote for a named month."),
    }


def dated_board(conn, dest_key, window, assumptions, reg_by_id, unsourced) -> dict:
    """The repo's build_ranking for the requested month on the repo's dated quotes (behaviour of round 2)."""
    r = C.build_ranking(conn, destination_key=dest_key, window=window, today=TODAY, assumptions=assumptions)
    ranks = {id(row): i + 1 for i, row in enumerate(r.rankable)}
    rows = []
    for row in r.rows:
        d = _row(row, assumptions, reg_by_id, unsourced, config.ORIGIN_LEGS[row.quote.origin.key]["label"])
        d["rank"] = ranks.get(id(row))
        rows.append(d)
    rows.sort(key=lambda x: (x["rank"] is None, x["rank"] or 0, x["cfr_usd_mt"] is None, x["origin"]))
    cheapest = r.cheapest
    return {
        "destination": dest_key, "destination_name": r.destination.name, "window": window.describe(),
        "rows": rows,
        "unavailable": [{"origin": u.port.key, "label": u.label, "reason": u.reason} for u in r.unavailable],
        "decisive": r.is_decisive, "winner": cheapest.quote.origin.key if (cheapest and r.is_decisive) else None,
        "advantage_usd_mt": r.advantage_usd_mt, "observation_spread_days": r.observation_spread_days,
        "notes": list(r.notes), "method_version": r.method_version,
    }


def comex_china(conn) -> dict:
    """Brazil to China soybeans, newest month: the repo's _unit_value over that month's China rows."""
    spec = config.CUSTOMS_EXPORTS["comexstat"]
    rows = conn.execute(
        f"SELECT month_end, SUM(kg), SUM(fob_usd) FROM {spec['table']} "  # noqa: S608 registry table
        "WHERE product = 'Soybeans' AND country = ? GROUP BY month_end ORDER BY month_end DESC LIMIT 13",
        (spec["focus_destination"],),
    ).fetchall()
    if not rows:
        return {"state": "empty", "reason": "no Comex Stat Brazil to China soybean rows in the edition"}
    trend = [{"month_end": m, "unit_value_usd_mt": _unit_value({"kg": int(kg), "fob_usd": int(fob)})} for m, kg,
             fob in rows]
    latest = trend[0]
    return {
        "state": "ok", "focus": spec["focus_destination"], "publisher": spec["publisher"],
        "month_end": latest["month_end"], "age_days": (TODAY - date.fromisoformat(latest["month_end"])).days,
        "budget_days": config.LAYER_MAX_DATA_AGE_DAYS[spec["layer"]],
        "unit_value_usd_mt": latest["unit_value_usd_mt"], "trend": list(reversed(trend)),
        "caveat": ("Customs unit value: FOB USD over net tonnes, an average over every contract that cleared in "
                   "the month, struck weeks earlier. Not a price."),
        "attribution": spec["attribution"],
    }


def duty_context() -> list[dict]:
    """The committed (public) policy tier: China import duty by origin. Context only, never added to CFR."""
    pub = load_assumptions(audience="public")
    window = C.default_window(TODAY)
    out = []
    for origin in ("us_gulf", "ar_up_river", "br_paranagua", "ua"):
        found = pub.lookup(CostComponent.IMPORT_DUTY, origin=origin, destination="cn_north", window=window, on=TODAY)
        if isinstance(found, AssumptionMiss):
            out.append({"origin": origin, "rate": None, "reason": found.reason, "code": found.code})
            continue
        without = None
        if found.caveat:
            m = re.search(r"without one .*?\((\d+(?:\.\d+)?)% total\)", found.caveat)
            if origin == "us_gulf" and not m:
                raise SystemExit(f"duty caveat for {found.id} no longer states the no-exclusion total (format changed)")
            without = float(m.group(1)) / 100 if m else None
        out.append({"origin": origin, "rate": found.value, "rate_without_exclusion": without, "id": found.id,
                    "expires_on": found.expires_on, "caveat": found.caveat, "citation": found.citation})
    return out


def duty_paid(ec: dict, assumptions: AssumptionSet, window: ShipmentWindow, board: dict,
              withheld: str | None = None) -> dict:
    """CFR plus China import duty for each ranked North China row, through compute_landed_cost.

    Duty comes from the repo's committed policy tier (load_assumptions(audience="public")), freight from the
    same entries the board uses. The repo charges duty on CIF (config.LANDED_STACK); no marine insurance is
    sourced, so the engine's duty rung runs on the CFR total and these figures sit slightly low. The US row is
    also run with the no-exclusion rate as an engine override (same assumption identity). Never ranked."""
    if not any(r.get("rank") for r in board["rows"]):
        return {"state": "n/a", "reason": withheld or "no North China row is ranked, so no CFR to charge duty on"}
    pub = load_assumptions(audience="public")
    duty = tuple(a for a in pub.assumptions if a.component is CostComponent.IMPORT_DUTY)
    if not duty:
        return {"state": "n/a", "reason": "the repo's policy tier holds no import duty entry"}
    aset = AssumptionSet(assumptions=(*assumptions.assumptions, *duty))
    destination = port_for("cn_north", role="destination")
    without = {d["origin"]: d.get("rate_without_exclusion") for d in duty_context()}
    rows = []
    for r in board["rows"]:
        if not r.get("rank"):
            continue
        origin = r["origin"]
        lc = compute_landed_cost(ec_quote(ec, origin), destination, window, aset, today=TODAY, stack=DUTY_STACK)
        if lc.landed is None:
            rows.append({"origin": origin, "usd_mt": None,
                         "reason": "; ".join(b.message for b in lc.blockers) or "the engine returned no total"})
            continue
        step = next(s for s in lc.steps if s.component is CostComponent.IMPORT_DUTY)
        base = step.running_total.amount - step.amount.amount
        if abs(base - r["cfr_usd_mt"]) > 1e-6:
            raise SystemExit(f"duty-paid {origin}: duty base {base} is not the board's CFR {r['cfr_usd_mt']}")
        row = {"origin": origin, "rank": r["rank"], "cfr_usd_mt": base, "rate": step.rate,
               "duty_usd_mt": step.amount.amount, "usd_mt": lc.landed.amount, "assumption_id": step.assumption_id,
               "expires_on": step.expires_on, "usd_mt_without_exclusion": None}
        if without.get(origin) is not None:
            hi = compute_landed_cost(ec_quote(ec, origin), destination, window, aset, today=TODAY, stack=DUTY_STACK,
                                     overrides={CostComponent.IMPORT_DUTY: without[origin]})
            row["usd_mt_without_exclusion"] = hi.landed.amount if hi.landed else None
            row["rate_without_exclusion"] = without[origin]
        rows.append(row)
    return {"state": "ok", "stack": list(DUTY_STACK), "rows": rows,
            "base_note": "duty charged on CFR: the repo's base is CIF, and no marine insurance is sourced"}


def _ym(d: str) -> str:
    return datetime.strptime(d[:7] + "-01", "%Y-%m-%d").strftime("%b %Y")


def china_cnf_check(conn) -> dict:
    """Brazil CNF implied by the China port premium, for the one shipment month the source quotes.

    Premium: feedtrade.com.cn, as exported to data/chinaimport.json (US cents/bu over CBOT, CNF a Chinese port).
    Board: the CBOT soybean close of the premium's own date from the edition DB. The source names no board
    month; the first CBOT contract at or after the shipment month is used (February loading reads March).
    Cents/bu to USD/MT only through pipeline.units.to_metric_tons. A missing same-day close withholds."""
    if not CHINAIMPORT_JSON.exists():
        return {"state": "n/a", "reason": "no China premium file in this edition"}
    P = json.loads(CHINAIMPORT_JSON.read_text(encoding="utf-8")).get("premiums") or {}
    if P.get("state") != "ok":
        return {"state": "n/a", "reason": P.get("reason") or "no China premium in this edition"}
    row = next((r for r in P["rows"] if r["origin"] == "brazil"), None)
    if row is None:
        return {"state": "n/a", "reason": f"no Brazil premium on {P['as_of']}"}
    if row["cents_bu_lo"] != row["cents_bu_hi"]:
        return {"state": "n/a", "reason": f"the Brazil premium on {P['as_of']} is a range, not one figure"}
    day, ship, prem = P["as_of"], row["ship_month"], float(row["cents_bu_lo"])
    hit = conn.execute(
        "SELECT MIN(contract_month) FROM forward_curve WHERE commodity='Soybeans' AND observation_date=? AND "
        "contract_month>=?",
        (day, f"{ship}-01")).fetchone()
    contract = hit[0] if hit and hit[0] else None
    board = cbot_close(conn, contract, date.fromisoformat(day)) if contract else None
    if board is None:
        return {"state": "n/a",
                "reason": f"no CBOT soybean close stored for {day}, the premium's date: not one session"}
    cnf = to_metric_tons(board + prem, "Soybeans")
    if cnf is None:
        raise SystemExit("pipeline.units.to_metric_tons has no Soybeans factor")
    return {"state": "ok", "origin": "brazil", "date": day, "ship_month": ship, "premium_cents_bu": prem,
            "premium_usd_mt": to_metric_tons(prem, "Soybeans"), "cbot_contract": contract[:7],
            "cbot_cents_bu": board, "cbot_usd_mt": to_metric_tons(board, "Soybeans"), "cnf_usd_mt": cnf,
            "verbatim": row["verbatim"], "source": P["source"]["name"], "url": P["source"]["url"],
            "board_rule": (f"The source names no board month; read against CBOT {_ym(contract)}, the first contract at "
                           f"or after {_ym(ship)} loading."),
            "basis_note": (f"CFR China (CNF) for {_ym(ship)} loading: a quoted premium on a named shipment month, "
                           "plus the "
                           "same-day CBOT close. Not the same basis as the CFR board (EC weekly FOB, no month named, "
                           "plus freight).")}


def freight_checks(issue, parsed, reg, withheld: str | None, cdfi: dict) -> dict:
    # USGC reprints the WP table: with the table withheld there is nothing to compare it against.
    usgc = {"state": "n/a", "reason": withheld} if withheld else usgc_check(issue["date"], parsed)
    bpi = bpi_check()
    since = None
    base = usgc.get("baltic", {}).get("BPI") if usgc.get("state") == "ok" else None
    newest = max((r for r in bpi["reprints"] if r.get("bpi")), key=lambda r: r["published"] or "", default=None)
    if base and newest and usgc.get("table_date"):
        since = {"from": base, "from_date": usgc["table_date"], "to": newest["bpi"], "to_date": newest["published"],
                 "pct": round((newest["bpi"] / base - 1) * 100, 1), "agree_reprints":
                 len({r["bpi"] for r in bpi["reprints"] if r.get("bpi")}) == 1}
    return {"usgc": usgc, "gtr": gtr_check(), "bpi": bpi, "bpi_since_table": since, "cdfi": cdfi,
            "manual": reg["manual_checks"]}


def _register() -> dict:
    if not REGISTER.exists():
        raise SystemExit(f"missing {REGISTER}: the freight register is required")
    doc = yaml.safe_load(REGISTER.read_text(encoding="utf-8")) or {}
    for key in ("destinations", "manual_checks", "unsourced"):
        if key not in doc:
            raise SystemExit(f"{REGISTER}: missing top-level key {key!r}")
    return doc


def write_register(doc: dict, fetched: list[dict]) -> None:
    head = (
        "# Mirror World landed mod: freight register. `destinations`, `manual_checks` and `unsourced` are\n"
        "# maintained by hand; `fetched` is REWRITTEN by mods/export_landed.py on every run (every route in\n"
        "# the newest World Perspectives table and the Shanghai CDFI, applied or not, with URL, retrieval time\n"
        "# and verbatim line).\n"
        "# `assumption_id` links a fetched row to its entry in landed_assumptions/private/ocean_freight.yml.\n"
    )
    keep = {k: doc[k] for k in ("destinations", "manual_checks", "unsourced")}
    REGISTER_OUT.parent.mkdir(parents=True, exist_ok=True)
    REGISTER_OUT.write_text(head + yaml.dump({**keep, "fetched": fetched}, Dumper=_NoAlias, sort_keys=False,
                                             allow_unicode=True, width=110),
                        encoding="utf-8")


def main() -> None:
    reg = _register()
    for key, d in EXTRA_ORIGINS.items():
        config.ORIGIN_PORTS.setdefault(key, d)          # in memory only
    for key, d in EXTRA_DESTINATIONS.items():
        config.DESTINATION_PORTS.setdefault(key, d)     # in memory only
    window = C.default_window(TODAY)

    ec = ec_fob()
    issue = wp_issue()
    withheld = freight_withheld(issue)
    parsed = None
    if not withheld:
        try:
            parsed = wp_routes(issue)
        except FormatChanged as exc:  # the issue is found, its table is not read: WP freight withheld
            withheld = f"freight withheld: World Perspectives format changed: {exc}"
    cdfi = cdfi_fetch()
    cdfi_why = cdfi_withheld(cdfi)
    fallback = None
    if withheld:
        print(f"WARNING: {withheld}", file=sys.stderr)
        parsed, fetched = None, []
        # The CDFI prices the ranked routes it covers (#742); every other route keeps WP's reason.
        entries = [] if cdfi_why else cdfi_entries(cdfi)
        fallback = ({"state": "n/a", **{k: cdfi[k] for k in ("publisher", "url")}, "reason": cdfi_why,
                     **({"date": cdfi["date"]} if cdfi.get("date") else {})} if cdfi_why else
                    {"state": "ok", "publisher": cdfi["publisher"], "url": cdfi["url"], "date": cdfi["date"],
                     "retrieved_at": cdfi["retrieved_at"], "age_days": (TODAY - cdfi["date"]).days,
                     "max_age_days": CDFI_MAX_AGE_DAYS,
                     "expires_on": entries[0]["expires_on"] if entries else None,
                     "applied": [[e["origin"], e["destination"]] for e in entries],
                     "missing": [{"origin": o, "destination": d, "reason": w} for (o, d), w in cdfi["missing"].items()],
                     "method": CDFI_METHOD})
        if cdfi_why:
            print(f"WARNING: second freight source withheld: {cdfi_why}", file=sys.stderr)
        src = (f"No World Perspectives entries: {withheld}\n"
               + (f"Ocean freight from {cdfi['url']} (retrieved {cdfi['retrieved_at']})," if entries
                  else f"No CDFI entries: {cdfi_why or 'it covers no ranked route today'}"))
    else:
        entries, fetched = freight_entries(issue, parsed)
        src = f"Ocean freight from {issue['url']} (retrieved {issue['retrieved_at']}),"
    applied = {(e["origin"], e["destination"]) for e in entries if ".cdfi-" in e["id"]}
    fetched = fetched + cdfi_register(cdfi, applied, (
        f"not applied: {cdfi_why}" if cdfi_why else
        "a cross-check: World Perspectives is the freight method while its issue is inside its budget"))
    write_freight_yml(entries, src)
    write_register(reg, fetched)

    assumptions = load_assumptions(ASSUMPTIONS, audience="private")
    reg_by_id = {r["assumption_id"]: r for r in fetched if r.get("assumption_id")}
    for a in assumptions.assumptions:
        if a.id not in reg_by_id:
            raise SystemExit(f"assumption {a.id} is not in the register")
    unsourced = {u["key"]: u["why"] for u in reg["unsourced"]}
    if withheld:  # every freight leg's reason, after any route's own (a route with no rate published says so)
        unsourced["ocean_freight:*:*"] = withheld
        # A ranked route the CDFI covers but does not price today says why, after WP's reason.
        for o, d, _name, _size in CDFI_ROUTES.values():
            if (o, d) in APPLIED and (o, d) not in applied:
                second = cdfi_why or cdfi["missing"].get((o, d))
                unsourced.setdefault(f"ocean_freight:{o}:{d}", f"{withheld}; second source: {second}")

    # The Paranaguá what-if set: every applied entry plus the Santos rate as a labelled stand-in.
    santos = parsed["routes"].get(("br_paranagua", "cn_north")) if parsed else None
    proxy_set = None
    if santos and entries:
        e0 = next(e for e in entries if e["destination"] == "cn_north")
        proxy = parse_assumption({**e0,
                                  "id": ("ocean_freight.br_paranagua.cn_north."
                                         f"santos-stand-in-{issue['date'].isoformat()}"),
                                  "origin": "br_paranagua", "value": santos["value"], "confidence": "provisional",
                                  "basis": f"Santos rate standing in for Paranaguá: \"{santos['verbatim']}\"",
                                  "caveat": "Santos is not Paranaguá. What-if only, never ranked."}, where="what-if")
        proxy_set = AssumptionSet(assumptions=(*assumptions.assumptions, proxy))

    reg_rows = fetched + [{**m, "assumption_id": None} for m in reg["manual_checks"]]
    conn = sqlite3.connect(E.DB)
    # The same-basis board prices loading in the freight table's own window (QA M2, 1 Dec 2026). Its EC
    # FOB names no month, so the only dated leg is the freight; asking it for the first whole forward
    # month instead (`window`) missed every route whenever the newest issue's 15-30-day window still sat
    # in the current month (19 Nov issue -> 4-19 Dec loading, asked for Jan 2027: no CFR at all).
    board_window = parsed["window"] if parsed else window
    boards = [same_basis_board(d, board_window, ec, assumptions, proxy_set, reg_by_id, unsourced, reg_rows)
              for d in reg["destinations"]]
    C.compute_landed_cost = partial(compute_landed_cost, stack=CFR_STACK)  # in-process: CFR for build_ranking
    dated = dated_board(conn, "cn_north", window, assumptions, reg_by_id, unsourced)

    payload = {
        "edition_date": TODAY,
        "basis": "CFR", "stack": list(CFR_STACK),
        "cfr_note": ("CFR: FOB vessel plus ocean freight. No marine insurance, import duty, VAT, port costs or "
                     "financing are in it."),
        "requested_window": {"label": window.describe(), "start": window.start, "end": window.end,
                             "why": "the first whole forward month (analysis.origins.comparison.default_window)"},
        "board_window": {"label": board_window.describe(), "start": board_window.start, "end": board_window.end,
                         "why": (f"the first whole forward month: {withheld}" if withheld else
                                 "the same-basis board's loading window: the freight table's own forward period. "
                                 "The EC FOB names no month; the dated board below keeps the first whole "
                                 "forward month.")},
        "ec": {k: v for k, v in ec.items()},
        "freight": {"state": "n/a" if withheld else "ok", "reason": withheld,
                    "publisher": "World Perspectives, Inc.",
                    "title": "Transportation Perspectives, Grain Vessel Market Indications",
                    "issue_date": issue.get("date"), "url": issue.get("url"), "retrieved_at": issue.get("retrieved_at"),
                    "listed_date": issue.get("listed_date") or issue.get("date"),
                    "window": parsed["window"].describe() if parsed else None,
                    "window_start": parsed["window"].start if parsed else None,
                    "window_end": parsed["window"].end if parsed else None,
                    "window_sentence": parsed["window_sentence"] if parsed else None,
                    "age_days": (TODAY - issue["date"]).days if issue.get("date") else None,
                    "max_issue_age_days": FREIGHT_MAX_ISSUE_AGE_DAYS,
                    "expires_on": entries[0]["expires_on"] if entries else None,
                    "lifetime_days": config.ASSUMPTION_DEFAULT_LIFETIME_DAYS["ocean_freight"],
                    "routes": fetched, "routes_missing": parsed["missing"] if parsed else []},
        "freight_fallback": fallback,
        "freight_checks": freight_checks(issue, parsed, reg, withheld,
                                         cdfi_check(cdfi, cdfi_why, issue, parsed, withheld)),
        "boards": boards,
        "dated": dated,
        "fob_checks": fob_checks(conn, ec, window),
        "unsourced": reg["unsourced"],
        "comex_china": comex_china(conn),
        "duty_cn": duty_context(),
        "duty_paid": duty_paid(ec, assumptions, board_window, boards[0], withheld),
        "china_cnf_check": china_cnf_check(conn),
    }
    E.write("landed", payload)


def derive() -> None:
    """--derive: recompute only the derived context lines (duty_paid, china_cnf_check) on the published edition.

    Nothing is fetched. The EC block, the freight entries and the boards stay exactly as published; TODAY is
    the published run date so every lookup sees what the full run saw. generated_at (the fetch time) is kept,
    derived_at records this pass."""
    global TODAY
    out = E.DATA / "landed.json"
    L = json.loads(out.read_text(encoding="utf-8"))
    TODAY = date.fromisoformat(L["edition_date"])
    for key, d in EXTRA_ORIGINS.items():
        config.ORIGIN_PORTS.setdefault(key, d)
    for key, d in EXTRA_DESTINATIONS.items():
        config.DESTINATION_PORTS.setdefault(key, d)
    ec = {**L["ec"], "week": date.fromisoformat(L["ec"]["week"]), "update": date.fromisoformat(L["ec"]["update"])}
    window = C.default_window(TODAY)
    if (window.start.isoformat(), window.end.isoformat()) != (L["requested_window"]["start"],
                                                              L["requested_window"]["end"]):
        raise SystemExit(f"--derive: published window {L['requested_window']} is not default_window({TODAY})")
    assumptions = load_assumptions(ASSUMPTIONS, audience="private")
    board = next(b for b in L["boards"] if b["destination"] == "cn_north")
    bw = L["board_window"]
    board_window = ShipmentWindow(date.fromisoformat(bw["start"]), date.fromisoformat(bw["end"]), label=bw["label"])
    L["duty_paid"] = duty_paid(ec, assumptions, board_window, board, (L.get("freight") or {}).get("reason"))
    L["china_cnf_check"] = china_cnf_check(sqlite3.connect(E.DB))
    L["derived_at"] = NOW
    E.write("landed", L)


if __name__ == "__main__":
    derive() if "--derive" in sys.argv[1:] else main()
