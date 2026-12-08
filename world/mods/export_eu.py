"""Mirror World mod: eu. Europe in the Ring: EUR/USD, EU meal and oil, EU imports, EUDR.

Run from the Mirror-Market repo root:
    .venv/bin/python <worktree>/mods/export_eu.py

Four public sources, all keyless, all proven in sources/*.md with a probe:
  1. ECB euro reference rate, USD per EUR (markets.md rank 5, probe n01_eurusd_ecb.py).
     The repo's fetchers.ecb_fx builds USD crosses through the EUR legs and cannot ask for
     EUR itself (USD+EUR raises EcbShapeError: no EUR-per-EUR series exists), so this
     reads the repo's own config.ECB_EXR_URL for the USD leg alone and applies the same
     shape checks ecb_fx._cross applies (required columns, no duplicate day, positive rate).
  2. EC agri-food API weekly member-state prices, EUR/t (markets.md rank 8, probe
     n06_mealoil_ec_agrifood_api.py). USD/MT only through app.markets.Source.to_usd_mt
     (unit home_per_mt) at the rate pricing.fx_alignment.align_fx picks for the row's own
     date. No factor is written here.
  3. EC agri-food TAXUD weekly import surveillance (fundamentals.md 6a/6b, probe
     br_eu_ec_taxud.py). kg to Mt through pipeline.units.kg_to_million_metric_tons.
  4. EUDR application dates (fundamentals.md 10c, probe policy_eudr.py): the DG ENV page
     and Regulation (EU) 2025/2650 via CELLAR.

Failure policy (repo invariant 1): a changed format raises and the export fails. A
transport failure after retries (the EC gateway's intermittent "endpoint SUSPENDED")
leaves that section n/a with the HTTP reason, never a stale or padded value.
Every section keeps its URL, retrieval time and a verbatim snippet.
"""
from __future__ import annotations

import collections
import html
import io
import json
import re
import sys
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent))
import _edition as E  # noqa: E402
import pandas as pd  # noqa: E402
import requests  # noqa: E402

import config  # noqa: E402
from app.markets import Source  # noqa: E402
from pipeline.units import kg_to_metric_tons, kg_to_million_metric_tons  # noqa: E402
from pricing.fx_alignment import align_fx  # noqa: E402
from pricing.semantics import QUOTE_KIND_LABELS  # noqa: E402

UA = {"User-Agent": "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 "
      "(KHTML, like Gecko) Chrome/130.0 Safari/537.36", "Accept": "application/json"}
TODAY = date.today()
PAIR = "EUR/USD"
# Kind chips for figures that are not prices; prices take the repo's QUOTE_KIND_LABELS.
KINDS = {
    "fx": "ECB reference rate",
    "price": QUOTE_KIND_LABELS["weekly_assessment"],
    "imports": "customs surveillance",
    "policy": "regulation",
}
# EUR/t legs convert through the one site, as a home_per_mt Source.
EUR_LEG = Source(layer="mod_eu", table="ec_agrifood_prices", date_column="endDate", key_column="product",
                 keys=("ec_agrifood",), value_column="price", unit="home_per_mt", cadence="weekly",
                 quote_kind="weekly_assessment")


class ShapeError(SystemExit):
    """A source answered, but not in the format this exporter was built on."""


def now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def na(reason: str, **extra) -> dict:
    return {"state": "n/a", "reason": reason, **extra}


# Time budgets (E1, 2026-12-01). world.build kills a mod at 900 s (world/build.py DEFAULT_TIMEOUT), and a
# killed mod loses every section, the healthy ones too. So each section gets its own budget: an attempt
# starts only with MIN_ATTEMPT_S left, its timeout and any backoff are capped at what is left, and a
# spent budget is the section's n/a with the source's own failure. Worst case, every source dead and
# every request costing its full timeout: 90 + 150 + 180 + 90 = 510 s, 390 s inside the 900 s
# (pinned by world/tests/test_eu_budget.py). That sum is a bound: the sections run side by side
# (main), so the wall time is the slowest chain, max(90 + 150, 180, 90) = 240 s. The timeout is
# requests' connect/read timeout, so a source trickling bytes slower than it could still overrun;
# world.build's 900 s stays the backstop.
BUDGET_S = {"fx": 90, "prices": 150, "imports": 180, "eudr": 90}
MIN_ATTEMPT_S = 10
TIMEOUT_S = 45
# TAXUD's weekly import query returned 1.3 MB in 36 s when it answered on 1 Dec: a 45 s read timeout cut
# off answers that were coming.
TAXUD_TIMEOUT_S = 60


def deadline(section: str) -> float:
    """The monotonic time by which `section` must stop starting requests."""
    return time.monotonic() + BUDGET_S[section]


def get(url: str, params: dict | None = None, accept: str | None = None, tries: int = 8, *,
        until: float, timeout: float = TIMEOUT_S) -> requests.Response | str:
    """The response on HTTP 200; the last failure as a string after retries on a transport error or 5xx
    (the caller marks the section n/a), or on 404 (the EC's "No results found"). Any other 4xx means the
    request no longer fits the source, and raises (429, a quota throttle, is retried like a 5xx).

    `until` is the section's deadline (deadline()): no attempt starts with less than MIN_ATTEMPT_S left,
    and the failure string then says the budget ran out."""
    # CELLAR answers 400 without a language preference (probe policy_eudr.py sends "eng").
    headers = {**UA, **({"Accept": accept, "Accept-Language": "eng"} if accept else {})}
    last = ""
    for attempt in range(1, tries + 1):
        left = until - time.monotonic()
        if left < MIN_ATTEMPT_S:
            spent = f"the section's time budget ran out after {attempt - 1} attempt(s)"
            return f"{last}; {spent}" if last else spent
        try:
            r = requests.get(url, params=params, headers=headers, timeout=min(timeout, left))
        except requests.RequestException as exc:
            last = f"{type(exc).__name__}: {exc}"
        else:
            if r.status_code == 200:
                return r
            last = f"HTTP {r.status_code} from the source: {r.text[:160].strip()}"
            if r.status_code == 404:
                return last
            if 400 <= r.status_code < 500 and r.status_code != 429:  # 429: the gateway's quota, retry then n/a
                raise ShapeError(f"{url}: {last}")
        if attempt < tries:
            time.sleep(max(0.0, min(2 * attempt, 8, until - time.monotonic())))
    return last


def ecb_rates() -> tuple[dict, list[tuple[date, float]]]:
    """The payload block and the (date, USD per EUR) closes align_fx reads."""
    url = config.ECB_EXR_URL.format(series="USD")
    params = {"format": "csvdata", "detail": "dataonly", "startPeriod": (TODAY - timedelta(days=75)).isoformat()}
    r = get(url, params, accept="text/csv", tries=config.MAX_RETRIES + 2, until=deadline("fx"))
    if isinstance(r, str):
        return na(f"the ECB data API did not answer ({r})", url=url), []
    raw = pd.read_csv(io.StringIO(r.text))
    need = ("CURRENCY", "CURRENCY_DENOM", "TIME_PERIOD", "OBS_VALUE")
    if [c for c in need if c not in raw.columns]:
        raise ShapeError(f"ECB EXR: response lacks {[c for c in need if c not in raw.columns]}")
    if set(raw["CURRENCY"]) != {"USD"} or set(raw["CURRENCY_DENOM"]) != {"EUR"}:
        raise ShapeError(f"ECB EXR: expected USD per EUR only, got {set(raw['CURRENCY'])}/{set(raw['CURRENCY_DENOM'])}")
    if raw["TIME_PERIOD"].duplicated().any():
        raise ShapeError("ECB EXR: two rates on one day")
    raw = raw.dropna(subset=["OBS_VALUE"]).sort_values("TIME_PERIOD")
    if raw.empty or (raw["OBS_VALUE"] <= 0).any():
        raise ShapeError("ECB EXR: empty or non-positive series")
    rows = [(date.fromisoformat(d), float(v)) for d, v in zip(raw["TIME_PERIOD"], raw["OBS_VALUE"], strict=False)]
    lines = r.text.strip().splitlines()
    latest, prior = rows[-1], rows[-2] if len(rows) > 1 else None
    return {
        "state": "ok", "kind": KINDS["fx"], "pair": PAIR, "quote": "USD per EUR",
        "as_of": latest[0], "usd_per_eur": latest[1],
        "prior": {"as_of": prior[0], "usd_per_eur": prior[1]} if prior else None,
        "recent": [{"d": d, "v": v} for d, v in rows[-10:]],
        "age_days": (TODAY - latest[0]).days,
        "source": {"publisher": "European Central Bank", "url": r.url, "retrieved_at": now(),
                   "snippet": f"{lines[0][:120]} … {lines[-1]}"},
    }, rows


# ── 2. EC weekly meal and oil prices ──────────────────────────────────────────
EC_PRICES = "https://ec.europa.eu/agrifood/api/oilseeds/prices"
EC_PRODUCTS = "https://ec.europa.eu/agrifood/api/oilseeds/products"
# (id, product, member state, marketStage, market, label). Market names are the EC's own.
SERIES = [
    ("soy_meal_nl", "Soya meal", "NL", "Not Defined", "Not Defined", "Soybean meal, Netherlands"),
    ("soy_meal_de", "Soya meal", "DE", "Köln - DEPSILO-GEX", "Not Defined", "Soybean meal, Germany (Köln)"),
    ("soy_oil_de", "Crude soya bean oil", "DE", "FOB", "Hamburg", "Crude soybean oil, FOB Hamburg"),
    ("rape_meal_de", "Rapeseed meal", "DE", "FOB", "Hamburg", "Rapeseed meal, FOB Hamburg"),
    ("rape_oil_de", "Crude rape oil", "DE", "FOB", "Hamburg", "Crude rapeseed oil, FOB Hamburg"),
]
EURO_AREA = {"NL", "DE"}  # "national currency/ton" is EUR only for euro-area members
PRICE = re.compile(r"^€(\d+(?:\.\d+)?)$")


def ec_prices(rates: list[tuple[date, float]]) -> dict:
    until = deadline("prices")
    p = get(EC_PRODUCTS, until=until)
    if isinstance(p, str):
        return na(f"the EC agri-food API did not answer ({p})", url=EC_PRODUCTS)
    catalogue = p.json()
    missing = {s[1] for s in SERIES} - set(catalogue)
    if missing:
        raise ShapeError(f"EC oilseeds product catalogue no longer lists {sorted(missing)}: {catalogue}")
    begin, end = TODAY - timedelta(days=63), TODAY
    fetched, rows_by_product = now(), {}
    for product in sorted({s[1] for s in SERIES}):
        r = get(EC_PRICES, {"products": product, "beginDate": begin.strftime("%d/%m/%Y"),
                            "endDate": end.strftime("%d/%m/%Y")}, until=until)
        rows_by_product[product] = r if isinstance(r, str) else r.json()
    out = []
    for sid, product, ms, stage, market, label in SERIES:
        rows = rows_by_product[product]
        if isinstance(rows, str):
            out.append({"id": sid, "label": label, **na(f"the EC agri-food API did not answer for {product} ({rows})")})
            continue
        if not isinstance(rows, list):
            raise ShapeError(f"EC prices {product}: expected a list, got {type(rows).__name__}")
        hits = [x for x in rows
                if x.get("memberStateCode") == ms and x.get("marketStage") == stage and x.get("market") == market]
        if not hits:
            others = sorted({x.get("memberStateCode") for x in rows})
            out.append({"id": sid, "label": label, **na(
                f"the EC published no {product} row for {ms} ({stage}, {market}) between {begin} and {end}; "
                f"it published one only for {', '.join(others) or 'no member state'}")})
            continue
        pts = []
        for x in hits:
            if x.get("unit") != "national currency/ton" or ms not in EURO_AREA:
                raise ShapeError(
                    f"EC prices {sid}: unit {x.get('unit')!r} for {ms}, expected EUR national currency/ton")
            m = PRICE.match(str(x.get("price", "")).strip())
            if not m:
                raise ShapeError(f"EC prices {sid}: price {x.get('price')!r} is not '€<number>'")
            pts.append({"begin": datetime.strptime(x["beginDate"], "%d/%m/%Y").date(),
                        "end": datetime.strptime(x["endDate"], "%d/%m/%Y").date(),
                        "eur_t": float(m.group(1)), "raw": x})
        pts.sort(key=lambda q: q["end"])
        if len({q["end"] for q in pts}) != len(pts):
            raise ShapeError(f"EC prices {sid}: two rows for one week")
        last, prev = pts[-1], (pts[-2] if len(pts) > 1 else None)
        # The weekly row converts at the ECB rate align_fx picks for the week's last day (never a later one).
        conv = {"state": "n/a", "reason": "no ECB rate was fetched"}
        if rates:
            res = align_fx(PAIR, rates, last["end"]).to_dict()
            usd = EUR_LEG.to_usd_mt(last["eur_t"], sid, res.get("usd_per_unit"))
            conv = ({"state": "ok", "usd_mt": usd, "usd_per_eur": res["usd_per_unit"],
                     "fx_observed_on": res["observed_on"],
                     "fx_price_date": res["price_date"], "gap_days": res["gap_days"]}
                    if usd is not None else {"state": "n/a",
                                             "reason": f"no ECB rate within {config.FX_ALIGNMENT_MAX_GAP_DAYS} days "
                                                       f"before {last['end']} ({res['reason']})"})
        out.append({
            "id": sid, "label": label, "state": "ok", "product": product, "member_state": ms,
            "market_stage": stage, "market": market, "product_type": last["raw"].get("productType"),
            "unit": "EUR/t", "week_begin": last["begin"], "week_end": last["end"],
            "week_number": last["raw"].get("weekNumber"),
            "eur_t": last["eur_t"], "prev": {"week_end": prev["end"], "eur_t": prev["eur_t"]} if prev else None,
            "chg_eur_t": (last["eur_t"] - prev["eur_t"]) if prev else None,
            "age_days": (TODAY - last["end"]).days, "usd": conv,
            "snippet": json.dumps({k: last["raw"][k] for k in ("memberStateCode", "beginDate", "endDate", "price",
                                                                "unit", "product", "marketStage", "market")},
                                  ensure_ascii=False),
        })
    return {"state": "ok", "kind": KINDS["price"], "series": out,
            "source": {"publisher": "European Commission, agri-food data portal (member-state weekly prices)",
                       "url": f"{EC_PRICES}?products=<product>&beginDate={begin:%d/%m/%Y}&endDate={end:%d/%m/%Y}",
                       "retrieved_at": fetched}}


# ── 3. TAXUD weekly imports ───────────────────────────────────────────────────
TAXUD = "https://api.tech.ec.europa.eu/agrifood/api/taxud/weeklyData/import"
TAXUD_FIELDS = ("marketingYear", "week", "partnerCode", "partner", "product", "kgEquivalent")


def my_label(d: date) -> str:
    y = d.year if d.month >= 7 else d.year - 1  # EU oilseeds marketing year starts 1 Jul
    return f"{y}/{y + 1}"


def week_end(my: str, n: int) -> date:
    """MY week n's last day: week 1 runs 1 Jul to the first Sunday.

    Probe br_eu_ec_taxud, verified on Reuters reprints."""
    d = date(int(my[:4]), 7, 1)
    return d + timedelta(days=(6 - d.weekday())) + timedelta(days=7 * (n - 1))


def taxud_rows(product: str, my: str, until: float) -> list | str:
    r = get(TAXUD, {"products": product, "marketingYears": my}, tries=4, until=until, timeout=TAXUD_TIMEOUT_S)
    if isinstance(r, str):
        return r
    rows = r.json()
    if not isinstance(rows, list):
        raise ShapeError(f"TAXUD {product} {my}: expected a list")
    if not rows:
        return f"no {product} rows published yet for MY {my}"  # e.g. the first days of July
    lacking = [f for f in TAXUD_FIELDS if f not in rows[0]]
    if lacking:
        raise ShapeError(f"TAXUD {product} {my}: rows lack {lacking}")
    if {x["product"] for x in rows} != {product} or {x["marketingYear"] for x in rows} != {my}:
        raise ShapeError(f"TAXUD {product} {my}: rows for another product or year")
    return rows


def season(rows: list, through: int) -> dict:
    kg, by = 0.0, collections.Counter()
    for x in rows:
        if x["week"] > through:
            continue
        if x["kgEquivalent"] is None:
            raise ShapeError(f"TAXUD row with no kgEquivalent: {x}")
        kg += float(x["kgEquivalent"])
        by[(x["partnerCode"], x["partner"])] += float(x["kgEquivalent"])
    return {"kg": kg, "by": by}


LOG_KEEP = 12  # pulls kept per product to measure revisions against an earlier day's pull


def imports(previous: dict | None) -> dict:
    """Season-to-date imports, with revisions measured against the pull log in `previous`
    (the prior edition's state, E.read_state("eu"); None on a first edition)."""
    my = my_label(TODAY)
    prev_my = f"{int(my[:4]) - 1}/{int(my[:4])}"
    fetched, out, logs = now(), [], {}
    until = deadline("imports")
    for pid, product, label in (("beans", "Soya beans", "Soybeans"), ("meal", "Soya meal", "Soybean meal")):
        cur = taxud_rows(product, my, until)
        # No last-year query once this year's failed: the series is n/a either way, and its time is
        # the next product's.
        ly = taxud_rows(product, prev_my, until) if not isinstance(cur, str) else ""
        if isinstance(cur, str) or isinstance(ly, str):
            logs[pid] = ((previous or {}).get("pull_log") or {}).get(pid, [])  # keep the log through an outage
            failure = f"EC TAXUD, {product}: {cur if isinstance(cur, str) else ly}"
            # n/a with the failure. The prior edition's state is a pull log for revisions, never a
            # series to show again.
            out.append({"id": pid, "label": label, **na(failure), "checked_at": fetched})
            continue
        through = max(x["week"] for x in cur)
        top_row = max((x for x in cur if x["week"] == through), key=lambda x: float(x["kgEquivalent"] or 0))
        a, b = season(cur, through), season(ly, through)
        mt, ly_mt = kg_to_million_metric_tons(a["kg"]), kg_to_million_metric_tons(b["kg"])

        def origins(s: dict, top: int = 6) -> list:
            return [{"code": c, "name": n, "mt": kg_to_million_metric_tons(v),
                     "share_pct": 100 * v / s["kg"] if s["kg"] > 0 else None}
                    for (c, n), v in s["by"].most_common(top)]

        def share(s: dict, code: str):
            v = sum(val for (c, _), val in s["by"].items() if c == code)
            return 100 * v / s["kg"] if s["kg"] > 0 else None

        no_ly = f"no {product} imports recorded for {prev_my} through MY week {through}"

        # Revisions: recent weeks get revised (about +2% at the probe). The pull log carries each earlier pull's
        # season-to-date kg for its own latest week; the newest pull from an earlier day is the baseline.
        log = [e for e in ((previous or {}).get("pull_log") or {}).get(pid, []) if e.get("marketing_year") == my]
        log = [e for e in log if e["pulled_at"][:10] != fetched[:10]]
        base = next((e for e in reversed(log) if e["through_week"] <= through), None)
        revision = None
        if base:
            then = season(cur, base["through_week"])
            revision = {"through_week": base["through_week"], "week_end": week_end(my, base["through_week"]),
                        "pulled_at": base["pulled_at"], "was_kg": base["kg"], "now_kg": then["kg"],
                        "delta_t": kg_to_metric_tons(then["kg"] - base["kg"])}
        logs[pid] = (log + [{"marketing_year": my, "pulled_at": fetched, "through_week": through,
                             "kg": a["kg"]}])[-LOG_KEEP:]
        out.append({
            "id": pid, "label": label, "state": "ok", "product": product, "unit": "Mt", "marketing_year": my,
            "through_week": through, "week_end": week_end(my, through), "retrieved_at": fetched,
            "kg": a["kg"], "mt": mt,
            "ly": {"marketing_year": prev_my, "mt": ly_mt, "week_end": week_end(prev_my, through)},
            "yoy_pct": 100 * (mt / ly_mt - 1) if ly_mt > 0 else None,
            "why": {"yoy_pct": no_ly, "share_ly": no_ly} if ly_mt <= 0 else {},
            "shares": {c: {"now": share(a, c), "ly": share(b, c)} for c in ("US", "BR", "AR", "UA", "CA")},
            "origins": origins(a), "revision": revision,
            "age_days": (TODAY - week_end(my, through)).days,
            # The largest row of the latest week: a verbatim record behind the figure shown.
            "snippet": json.dumps({k: top_row[k] for k in TAXUD_FIELDS}, ensure_ascii=False),
        })
    return {"state": "ok", "kind": KINDS["imports"], "series": out, "pull_log": logs,
            "note": "Marketing year starts 1 Jul. Weekly import licences and customs surveillance, "
                    "all EU member states, all customs procedures; "
                    "the latest weeks are revised as declarations arrive.",
            "source": {"publisher": "European Commission, DG AGRI agri-food data portal (TAXUD surveillance)",
                       "url": f"{TAXUD}?products=<product>&marketingYears={my}", "retrieved_at": fetched}}


# ── 4. EUDR ───────────────────────────────────────────────────────────────────
EUDR_PAGE = "https://environment.ec.europa.eu/topics/forests/deforestation/regulation-deforestation-free-products_en"
EUDR_REG = "http://publications.europa.eu/resource/celex/32025R2650"


def text(h: str) -> str:
    h = re.sub(r"<script.*?</script>|<style.*?</style>", "", h, flags=re.S)
    return re.sub(r"\s+", " ", html.unescape(re.sub(r"<[^>]+>", " ", h))).strip()


def eudr() -> dict:
    until = deadline("eudr")
    page = get(EUDR_PAGE, accept="text/html", tries=4, until=until)
    reg = get(EUDR_REG, accept="application/xhtml+xml", tries=4, until=until)
    if isinstance(page, str) or isinstance(reg, str):
        return na(f"the EUDR sources did not answer ({page if isinstance(page, str) else reg})", url=EUDR_PAGE)
    page.encoding = reg.encoding = "utf-8"
    ec, rg = text(page.text), text(reg.text)
    # EC wording since 4 Dec 2026: the large/medium date also covers micro and small companies already under the
    # EU Timber Regulation. Any other wording is a format change, not something to guess around.
    large = re.search(r"Large and medium-sized companies, as well as (micro and small companies covered by the EU "
                      r"Timber Regulation \(EUTR\)): (\d{1,2} \w+ 20\d\d)", ec)
    sme = re.search(r"micro & small enterprises \(SMEs\), (\d{1,2} \w+ 20\d\d)", ec)
    legal = re.search(r"\b(Legally produced)\s*,", ec)
    scope = re.search(r"The Regulation covers the seven commodities[^.]*?soy[^.]*\.", ec)
    dd = re.search(r"Due diligence requirement: "
                   r"(Economic operators that place a relevant product on the EU market"
                   r"[^:]*?must conduct due diligence)"
                   r"[^;]*?(deforested after \d{1,2} \w+ 20\d\d)", ec)
    hdr = re.search(r"REGULATION \(EU\) 2025/2650 OF THE EUROPEAN PARLIAMENT AND OF THE COUNCIL of \d+ \w+ 2025", rg)
    art = re.search(r"Articles 3 to 13, Articles 16 to 24 and Articles 26, 31 and 32 shall apply from "
                    r"(\d{1,2} \w+ 20\d\d)", rg)
    if not (large and sme and scope and dd and legal and hdr and art):
        raise ShapeError("EUDR: application-date box, product scope or 2025/2650 Art. 38 sentence not found")
    day = lambda m, g=1: datetime.strptime(m.group(g), "%d %B %Y").date()  # noqa: E731
    d_large = day(large, 2)
    if day(art) != d_large:
        raise ShapeError(f"EUDR: EC page says {large.group(2)}, Regulation 2025/2650 says {art.group(1)}")
    return {
        "state": "ok", "kind": KINDS["policy"], "regulation": "Regulation (EU) 2023/1115",
        "amended_by": "Regulation (EU) 2025/2650", "large_operators_from": d_large,
        "also_from_then": large.group(1),
        "sme_from": day(sme),
        "scope_quote": scope.group(0), "duty_quote": dd.group(1), "cutoff": dd.group(2),
        "legal_quote": legal.group(1), "article_quote": art.group(0), "page_quote": large.group(0),
        "source": {"publisher": "European Commission (DG ENV) and the EU Publications Office (CELLAR)",
                   "url": EUDR_PAGE, "regulation_url": EUDR_REG, "retrieved_at": now()},
    }


def _fx_and_prices() -> tuple[dict, dict]:
    fx, rates = ecb_rates()
    return fx, ec_prices(rates)


def main() -> None:
    previous = E.read_state("eu")  # {"pull_log": ...} from the prior edition, or None
    # The sections share nothing but prices' FX rates, so fx -> prices, imports and EUDR run side by
    # side (#701 speed): the mod takes its slowest section's time, not the sum. Each keeps its own
    # budget. A ShapeError in any of them still fails the export (Future.result re-raises it).
    with ThreadPoolExecutor(max_workers=3) as pool:
        fp, im, pol = pool.submit(_fx_and_prices), pool.submit(imports, previous), pool.submit(eudr)
        (fx, prices), imp, policy = fp.result(), im.result(), pol.result()
    payload = {"edition": TODAY, "fx": fx, "prices": prices, "imports": imp, "eudr": policy,
               "prior": E.prior_note("eu", previous)}
    E.write("eu", payload)
    E.write_state("eu", {"pull_log": payload["imports"]["pull_log"]})


if __name__ == "__main__":
    main()
