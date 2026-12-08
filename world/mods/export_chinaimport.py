"""Mirror World mod: chinaimport. China, "is the buyer pulling?" (GAPS section 5).

Run from the Mirror-Market repo root:
    .venv/bin/python <worktree>/mods/export_chinaimport.py

New public sources (proven in sources/markets.md section 7 and sources/fundamentals.md 1a / 2):
  - feedtrade.com.cn daily CFR premiums and port distribution prices  (probe n07_china_feedtrade.py)
  - 10jqka (iFinD) port spot: imported bean, meal by city, first-grade oil  (probe n07_china_10jqka_spot.py)
  - 100ppi national spot table, cross-check only                           (probe n07_china_100ppi_spot.py)
    A failed cross-check (not yet published, changed page) is withheld n/a with its reason: it never
    takes the mod down (#734).
  - GACC English preliminary release, table (6), soybean imports           (probe china_asia_gacc_prelim.py)
  - USDA FAS daily export sales announcements (flash sales)                (probe us_fas_daily_sales.py)

Repo functions reused, never restated:
  - FX for a CNY leg: analysis.origins.sources.fx_resolution_on (the repo's align_fx, own-date or prior
    close inside the cap, never later), on the dalian market's own currency pair.
  - Unit conversion: analysis.origins.sources.to_usd_per_mt (pinned byte-for-byte to Source.to_usd_mt):
    'home_per_mt' for CNY/t, 'native_exchange' with key 'Soybeans' for US cents/bu.
  - Kind labels: pricing.semantics.QUOTE_KIND_LABELS / PriceType.
  - Business days: analysis.futures.domain.is_business_day (the CME US holiday calendar).
  - Import crush: config.PHYSICAL_CRUSH['dalian'] and analysis.origins.crush.gross_physical_crush are
    called; the repo declares no China cash legs, so no margin is derived here (see NOTES).

Policy: a network failure renders that block n/a with the error; a changed page format raises,
except in the 100ppi cross-check, which withholds itself with the reason and says so on stderr.
Every block keeps its source URL, retrieval time and a verbatim snippet.
"""
from __future__ import annotations

import calendar
import html
import json
import random
import re
import sqlite3
import sys
import time
from collections import Counter
from datetime import date, datetime, timedelta, timezone
from email.utils import parsedate_to_datetime
from pathlib import Path
from urllib.parse import parse_qs
from zoneinfo import ZoneInfo

sys.path.insert(0, str(Path(__file__).parent))
import _edition as E  # noqa: E402
import requests  # noqa: E402

import config  # noqa: E402
from analysis.futures.domain import is_business_day  # noqa: E402
from analysis.origins.crush import gross_physical_crush  # noqa: E402
from analysis.origins.sources import fx_resolution_on, to_usd_per_mt  # noqa: E402
from pricing.semantics import QUOTE_KIND_LABELS, PriceType  # noqa: E402

EDITION = date.today()
UA = ("Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 "
      "(KHTML, like Gecko) Chrome/130.0.0.0 Safari/537.36")
TIMEOUT = 30
PAIR = config.MARKETS["dalian"]["currency_pair"]           # CNY/USD, USD per CNY
HOME = config.MARKETS["dalian"]["home_currency"]
KINDS = {
    "physical": QUOTE_KIND_LABELS["physical"],             # port spot, distribution, CFR premium
    "physical_type": PriceType.ASSESSMENT.label,
    "physical_caveat": PriceType.ASSESSMENT.caveat,
    "customs": "China customs, preliminary",
    "flash": "USDA flash sale",
}


class FormatChanged(RuntimeError):
    """The page answered but no longer looks like the proven format.

    Caught only by the scoped sections: `cross_check` and `flash` go n/a with the reason; anywhere else
    it fails the mod."""


def now_utc() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def na(reason: str, **extra) -> dict:
    return {"state": "n/a", "reason": reason, **extra}


def text_of(fragment: str) -> str:
    fragment = re.sub(r"<script.*?</script>|<style.*?</style>", "", fragment, flags=re.S)
    return re.sub(r"\s+", " ", html.unescape(re.sub(r"<[^>]+>", " ", fragment))).strip()


def need(cond, what: str):
    if not cond:
        raise FormatChanged(what)
    return cond


# ── conversions, all through the repo ─────────────────────────────────────────
def fx_for(conn, day: date) -> dict:
    res = fx_resolution_on(conn, PAIR, day)
    return {"rate": res.rate, "observed_on": res.observed_on, "label": res.label, "note": res.note,
            "pair": PAIR}


def cny_leg(conn, value: float, day: date) -> dict:
    """A CNY/t print: the source's own number, plus USD/MT at the print's own-date FX (align_fx)."""
    fx = fx_for(conn, day)
    usd = to_usd_per_mt(value, unit="home_per_mt", key="CNY", fx=fx["rate"])
    out = {"cny_t": value, "usd_mt": usd, "fx": fx}
    if usd is None:
        out["why_usd"] = fx["note"] or "no FX alignment for this date"
    return out


def cents_bu_usd_mt(cents: float) -> float:
    """US cents/bu (soybeans, 60 lb) to USD/MT via the repo's exchange-unit factor."""
    v = to_usd_per_mt(cents, unit="native_exchange", key="Soybeans", fx=None)
    need(v is not None, "repo has no Soybeans cents/bu factor")
    return v


# ── 1. feedtrade: CFR premiums and port distribution prices ──────────────────
FT = "https://www.feedtrade.com.cn/api/v1"
FT_APP = "app-www-feedtrade-desktop"
FT_LIST = f"{FT}/channel/getArticles?classid=76"
ORIGINS = {"墨西哥湾": ("us_gulf", "US Gulf"), "美国西岸": ("us_west", "US West Coast"),
           "巴西港口": ("brazil", "Brazil ports"), "阿根廷": ("argentina", "Argentina")}
PORTS = {"天津港": "Tianjin", "日照港": "Rizhao", "黄埔港": "Huangpu", "大连港": "Dalian", "青岛港": "Qingdao",
         "张家港": "Zhangjiagang", "南通港": "Nantong", "防城港": "Fangchenggang", "湛江港": "Zhanjiang"}
PREMIUM_RE = re.compile(r"(墨西哥湾|巴西港口|美国西岸|阿根廷\S*?)\((\d{1,2})月船期\)\s*[：:]?\s*升贴水报价"
                        r"\s*(-?\d+)(?:\s*-\s*(-?\d+))?\s*美分/蒲式耳")


def ft_session() -> requests.Session:
    s = requests.Session()
    s.headers.update({"User-Agent": UA, "X-Requested-With": "XMLHttpRequest",
                      "Referer": "https://www.feedtrade.com.cn/", "Accept": "application/json"})

    def ok(r):
        r.raise_for_status()
        d = r.json()
        need(d.get("status") == 200 and "result" in d, f"feedtrade answer shape changed: {str(d)[:200]}")
        return d["result"]

    key = ok(s.post(f"{FT}/server/applyAppKey", data={"app_id": FT_APP}, timeout=TIMEOUT))
    tok = ok(s.post(f"{FT}/server/applyClientToken", data={"app_id": FT_APP, "app_key": key}, timeout=TIMEOUT))
    need(isinstance(tok, dict) and tok.get("access_token"), "feedtrade token shape changed")
    s.headers.update({"SSM-CLIENT-TOKEN": f"Bearer {tok['access_token']}", "X-CLIENT-APP": FT_APP})
    s.ok = ok  # type: ignore[attr-defined]
    return s


def title_date(title: str) -> date:
    m = need(re.match(r"(\d{4})年(\d{1,2})月(\d{1,2})日", title), f"feedtrade title has no date: {title!r}")
    return date(int(m.group(1)), int(m.group(2)), int(m.group(3)))


def ship_month(article: date, month: int) -> str:
    """'1月船期' in a Nov article is next January. A month before the article's month rolls the year."""
    year = article.year if month >= article.month else article.year + 1
    return f"{year}-{month:02d}"


def ft_article(s, art: dict) -> tuple[str, str, str]:
    det = s.ok(s.get(f"{FT}/article/getArticleDetail", params={"classid": 76, "id": art["id"]}, timeout=TIMEOUT))
    need(isinstance(det, dict) and "newstext" in (det.get("data") or {}), "feedtrade detail shape changed")
    t = text_of(det["data"]["newstext"])
    upd = re.search(r"最后更新时间:\s*([\d/ :]+)", t)
    url = f"{FT}/article/getArticleDetail?classid=76&id={art['id']}"
    return t, (upd.group(1).strip() if upd else None), url


def parse_premiums(t: str, day: date) -> list[dict]:
    need(f"{day.year}年{day.month}月{day.day}日" in t, f"premium article text is not dated {day}")
    rows = []
    for m in PREMIUM_RE.finditer(t):
        label = next((v for k, v in ORIGINS.items() if m.group(1).startswith(k)), None)
        need(label, f"unknown premium origin {m.group(1)!r}")
        lo = int(m.group(3))
        hi = int(m.group(4)) if m.group(4) else lo
        rows.append({"origin": label[0], "origin_label": label[1], "origin_cn": m.group(1),
                     "ship_month": ship_month(day, int(m.group(2))),
                     "cents_bu_lo": lo, "cents_bu_hi": hi,
                     "usd_mt_lo": cents_bu_usd_mt(lo), "usd_mt_hi": cents_bu_usd_mt(hi),
                     "verbatim": m.group(0)})
    need(rows, f"no premium rows parsed for {day}: {t[:200]!r}")
    need(t.count("升贴水报价") == len(rows), f"{t.count('升贴水报价')} premium quotes, {len(rows)} parsed on {day}")
    return rows


def parse_distribution(conn, t: str, day: date) -> list[dict]:
    need(f"{day.year}年{day.month}月{day.day}日" in t, f"distribution article text is not dated {day}")
    rows = []
    for m in re.finditer(r"(\S+?港)\s*[：:]\s*交货价格\s*(\d+)\s*元/吨", t):
        port = need(PORTS.get(m.group(1)), f"unknown distribution port {m.group(1)!r}")
        rows.append({"port": port, "port_cn": m.group(1), "date": day.isoformat(),
                     **cny_leg(conn, float(m.group(2)), day),
                     "verbatim": m.group(0)})
    need(rows, f"no distribution rows parsed for {day}")
    need(t.count("交货价格") == len(rows), f"{t.count('交货价格')} distribution quotes, {len(rows)} parsed")
    return rows


def feedtrade(conn) -> tuple[dict, dict]:
    try:
        return _feedtrade(conn)
    except requests.RequestException as exc:
        why = f"feedtrade.com.cn did not answer ({type(exc).__name__}: {exc})"
        return na(why), na(why)


def _feedtrade(conn) -> tuple[dict, dict]:
    s = ft_session()
    lst = s.ok(s.get(f"{FT}/channel/getArticles",
                     params={"classid": 76, "num": 30, "order": "newstime DESC"}, timeout=TIMEOUT))
    rows = lst if isinstance(lst, list) else (lst.get("data") or lst.get("list"))
    need(isinstance(rows, list) and rows and "title" in rows[0], "feedtrade article list shape changed")
    got = now_utc()
    prem_arts = [a for a in rows if "升贴水" in a["title"]][:10]
    dist_arts = [a for a in rows if "分销价" in a["title"]][:2]
    need(prem_arts and dist_arts, "no premium or distribution article in the newest 30 of classid 76")

    days = []
    for a in prem_arts:
        d = title_date(a["title"])
        t, upd, url = ft_article(s, a)
        days.append({"date": d, "updated": upd, "url": url, "title": a["title"], "rows": parse_premiums(t, d),
                     "snippet": t[:240]})
    days.sort(key=lambda x: x["date"])
    latest = days[-1]
    # Session-to-session change, only where the origin quotes the same shipment month both days.
    prev = days[-2] if len(days) > 1 else None
    for r in latest["rows"]:
        p = next((x for x in (prev["rows"] if prev else []) if x["origin"] == r["origin"]), None)
        if p is None:
            r["chg_why"] = "no prior session in the list"
        elif p["ship_month"] != r["ship_month"]:
            r["chg_why"] = f"the prior session quoted {p['ship_month']} shipment, not {r['ship_month']}"
        elif r["cents_bu_lo"] != r["cents_bu_hi"] or p["cents_bu_lo"] != p["cents_bu_hi"]:
            r["chg_why"] = "a range quote on one of the two days"
        else:
            r["chg_cents_bu"] = r["cents_bu_lo"] - p["cents_bu_lo"]
            r["chg_vs"] = prev["date"]
    series = {}
    for d in days:
        for r in d["rows"]:
            series.setdefault(r["origin"], []).append({"d": d["date"], "ship_month": r["ship_month"],
                                                        "lo": r["cents_bu_lo"], "hi": r["cents_bu_hi"]})
    # Within the current shipment month only: where the run of sessions quoting it began, and the level then.
    for r in latest["rows"]:
        run = []
        for x in reversed(series[r["origin"]]):
            if x["ship_month"] != r["ship_month"]:
                break
            run.append(x)
        start = run[-1]
        r["run"] = {"since": start["d"], "sessions": len(run), "from_lo": start["lo"], "from_hi": start["hi"],
                    "earlier_cut": len(run) == len(series[r["origin"]])}
        if start["lo"] == start["hi"] and r["cents_bu_lo"] == r["cents_bu_hi"]:
            r["run"]["chg_cents_bu"] = r["cents_bu_lo"] - start["lo"]
    premiums = {
        "state": "ok", "as_of": latest["date"], "updated_local": latest["updated"],
        "age_days": (EDITION - latest["date"]).days,
        "unit": "US cents/bu over CBOT", "unit_source": "美分/蒲式耳 (升贴水报价)",
        "rows": latest["rows"], "prior_session": prev["date"] if prev else None, "series": series,
        "sessions": len(days),
        "source": {"name": "feedtrade.com.cn (China Feed Industry Information Network), 进口大豆港口升贴水报价行情",
                   "url": latest["url"], "list_url": FT_LIST, "retrieved_at": got,
                   "title": latest["title"], "snippet": latest["snippet"]},
    }

    da = dist_arts[0]
    dd = title_date(da["title"])
    t, upd, url = ft_article(s, da)
    distribution = {
        "state": "ok", "as_of": dd, "updated_local": upd, "age_days": (EDITION - dd).days, "unit": "CNY/t",
        "unit_source": "元/吨, 交货价格 (delivered)", "rows": parse_distribution(conn, t, dd),
        "source": {"name": "feedtrade.com.cn, 进口大豆港口分销价行情", "url": url, "list_url": FT_LIST,
                   "retrieved_at": got, "title": da["title"], "snippet": t[:240]},
    }
    return premiums, distribution


# ── 2. 10jqka port spot: imported bean, meal by city, first-grade oil ─────────
JQ = "https://fupage.10jqka.com.cn/futgwapi/api/market"
MEAL_MEASURE = "7024187161947668952"
BEAN_SPOT_INDEX = "2856687"
MEAL_CITIES = {"张家港": "Zhangjiagang", "日照": "Rizhao", "天津": "Tianjin", "东莞": "Dongguan"}
OIL_NAMES = {"张家港一级豆油": "Zhangjiagang", "日照一级豆油": "Rizhao"}   # the two 10jqka publishes; both required


def jq(path: str, **params):
    r = requests.get(f"{JQ}{path}", params=params, headers={"User-Agent": UA}, timeout=TIMEOUT)
    r.raise_for_status()
    d = r.json()
    need(d.get("code") == 0 and "data" in d, f"10jqka answer shape changed at {path}: {str(d)[:200]}")
    return d["data"], r.url


def jq_day(s: str) -> date:
    return date.fromisoformat(
        need(re.match(r"\d{4}[.-]\d{2}[.-]\d{2}", s), f"bad 10jqka date {s!r}").group(0).replace(".", "-"))


def port_spot(conn) -> dict:
    try:
        bean_rows, bean_url = jq("/v1/basisData/getContractList", contract="b9999")
        oil_rows, oil_url = jq("/v1/basisData/getContractList", contract="y9999")
        mealn_rows, mealn_url = jq("/v1/basisData/getContractList", contract="m9999")
        meal_map, meal_url = jq("/spot_map/v1/get_spot", measure_id=MEAL_MEASURE)
        trend, trend_url = jq("/basis/v2/trend_data", contract="b9999", spot_index_id=BEAN_SPOT_INDEX)
    except requests.RequestException as exc:
        return na(f"10jqka (iFinD) did not answer ({type(exc).__name__}: {exc})")
    got = now_utc()

    def basis_row(rows, name):
        need(isinstance(rows, list), "10jqka basis list shape changed")
        r = need(next((x for x in rows if x.get("spotIndexName") == name), None), f"10jqka has no {name!r} row")
        need({"futuresPrice", "tranDate", "spotUpdTime"} <= set(r), f"10jqka {name!r} row fields changed")
        return r

    # In getContractList the spot level sits in `futuresPrice` and the board in `closePrice`
    # (proven in the probe: 张家港进口大豆 4500 vs 豆二主连 close 3892, basis 608 = 4500 - 3892).
    b = basis_row(bean_rows, "张家港进口大豆")
    need(abs(float(b["futuresPrice"]) - float(b["closePrice"]) - float(b["closeBasisValue"])) < 0.6,
         "10jqka bean row no longer reads spot - close = basis")
    bday = jq_day(b["tranDate"])
    bean = {"place": "Zhangjiagang", "name_cn": b["spotIndexName"], "date": bday, "updated_local": b["spotUpdTime"],
            **cny_leg(conn, float(b["futuresPrice"]), bday),
            "verbatim": f"{b['spotIndexName']} {b['futuresPrice']} {b['tranDate']}"}
    # The bean level moves in steps: say when it last changed (from the same series' history).
    need(isinstance(trend, list) and trend and "futuresPrice" in trend[-1], "10jqka bean trend shape changed")
    t_day = jq_day(trend[-1]["tranDate"])
    need(t_day <= bday, "10jqka bean trend runs past the basis row")
    if t_day == bday:  # during China's trading day the trend lags the basis row by one day
        need(float(trend[-1]["futuresPrice"]) == float(b["futuresPrice"]),
             "10jqka bean trend's last row disagrees with the basis row")
    steps = [(jq_day(n["tranDate"]), float(p["futuresPrice"]), float(n["futuresPrice"]))
             for p, n in zip(trend, trend[1:], strict=False) if p["futuresPrice"] != n["futuresPrice"]]
    if steps:
        bean["last_change"] = {"date": steps[-1][0], "from": steps[-1][1], "to": steps[-1][2]}
        bean["unchanged_sessions"] = sum(1 for x in trend if jq_day(x["tranDate"]) >= steps[-1][0]) - 1
    bean["history"] = [{"d": jq_day(x["tranDate"]), "v": float(x["futuresPrice"])} for x in trend[-66:]]

    oils = []
    for name, place in OIL_NAMES.items():
        r = need(next((x for x in oil_rows if x.get("spotIndexName") == name), None), f"10jqka has no {name!r} row")
        d = jq_day(r["tranDate"])
        oils.append({"place": place, "name_cn": name, "date": d, "updated_local": r["spotUpdTime"],
                     **cny_leg(conn, float(r["futuresPrice"]), d),
                     "verbatim": f"{name} {r['futuresPrice']} {r['tranDate']}"})

    need(isinstance(meal_map, dict) and isinstance(meal_map.get("spot_detail"), list), "10jqka meal map shape changed")
    meals = []
    for c in meal_map["spot_detail"]:
        place = MEAL_CITIES.get(c.get("city_name"))
        if not place:
            continue
        dd = need(c.get("day_datas"), f"10jqka meal {c['city_name']} has no day_datas")[0]
        d = date.fromisoformat(dd["date"])
        meals.append({"place": place, "name_cn": f"{c['city_name']}豆粕", "date": d,
                      **cny_leg(conn, float(dd["value"]), d),
                      "chg_cny_t": float(dd["diff"]) if dd.get("diff") not in (None, "") else None,
                      "verbatim": f"{c['city_name']} {dd['date']} {dd['value']}"})
    need(len(meals) == len(MEAL_CITIES), f"10jqka meal map is missing cities: {[m['place'] for m in meals]}")
    nat = basis_row(mealn_rows, "国内豆粕")
    nd = jq_day(nat["tranDate"])
    national_meal = {"place": "China average", "name_cn": "国内豆粕", "date": nd, "updated_local": nat["spotUpdTime"],
                     **cny_leg(conn, float(nat["futuresPrice"]), nd),
                     "verbatim": f"国内豆粕 {nat['futuresPrice']} {nat['tranDate']}"}

    # One port, one session: bean, meal and oil at Zhangjiagang side by side. No margin is derived.
    zj = {"bean": bean, "meal": next(m for m in meals if m["place"] == "Zhangjiagang"),
          "oil": next(o for o in oils if o["place"] == "Zhangjiagang")}
    zj_days = {k: v["date"] for k, v in zj.items()}
    return {
        "state": "ok", "unit": "CNY/t", "as_of": bday, "age_days": (EDITION - bday).days,
        "bean": bean, "meal": meals, "national_meal": national_meal, "oil": oils,
        "zhangjiagang": {"legs": zj, "one_session": len(set(zj_days.values())) == 1, "dates": zj_days},
        "source": {"name": "10jqka 期货通 (iFinD data): basis lists b9999 / y9999 / m9999, "
                           "meal spot map, bean basis trend",
                   "urls": [bean_url, oil_url, mealn_url, meal_url, trend_url], "retrieved_at": got,
                   "snippet": f"{b['spotIndexName']} spot {b['futuresPrice']} | {b['name']} close {b['closePrice']} | "
                              f"basis {b['closeBasisValue']} | tranDate {b['tranDate']} spotUpd {b['spotUpdTime']}"},
    }


# ── 2b. 100ppi national spot, cross-check only ───────────────────────────────
PPI_UNPUBLISHED = "暂无数据"  # "no data yet": the day page before its table is up (HTTP 200, chrome only)


def cross_check(spot: dict) -> dict:
    """The 100ppi cross-check of the port spot, or n/a with the reason. Never raises FormatChanged.

    A cross-check is scoped: a page it cannot read is withheld (loudly, on stderr) and the primary
    port spot publishes regardless. No cross-check value is ever substituted.
    """
    if spot.get("state") != "ok":
        return na("no port spot to cross-check")
    day = spot["as_of"]
    try:
        return ppi_check(day, spot)
    except FormatChanged as exc:
        url = ppi_url(day)
        print(f"100ppi cross-check withheld, format changed at {url}: {exc}", file=sys.stderr)
        return na(f"100ppi format changed: {exc}", url=url)


def ppi_url(day: date) -> str:
    return f"https://www.100ppi.com/sf/day-{day.isoformat()}.html"


def ppi_check(day: date, spot: dict) -> dict:
    url = ppi_url(day)
    s = requests.Session()
    s.headers["User-Agent"] = UA
    try:
        r = s.get(url, timeout=TIMEOUT)
        r.encoding = "utf-8"
        m = re.search(r'_0x2 = "([0-9a-f]+)"', r.text)
        if m:
            s.cookies.set("HW_CHECK", m.group(1), domain="www.100ppi.com")
            r = s.get(url, timeout=TIMEOUT)
            r.encoding = "utf-8"
        r.raise_for_status()
    except requests.RequestException as exc:
        return na(f"100ppi did not answer ({type(exc).__name__}: {exc})", url=url)
    rows = {}
    for tr in re.findall(r"<tr[^>]*>(.*?)</tr>", r.text, re.S):
        t = re.sub(r"(&nbsp;|\s)+", " ", re.sub(r"<[^>]+>", " ", tr)).strip()
        m = re.match(r"^(豆一|豆二|豆粕|豆油) ([\d.]+) ", t)
        if m:
            rows[m.group(1)] = {"spot_cny_t": float(m.group(2)), "verbatim": t[:120]}
    if "豆粕" not in rows and PPI_UNPUBLISHED in r.text:
        return na(f"100ppi has not published the {day.isoformat()} table yet (page says {PPI_UNPUBLISHED})",
                  url=url, retrieved_at=now_utc())
    need("豆粕" in r.text, f"no 豆粕 row on {url} (cookie wall changed?)")
    need("豆粕" in rows, "100ppi 豆粕 row did not parse")
    out = {"state": "ok", "date": day, "url": url, "retrieved_at": now_utc(), "rows": rows}
    if spot.get("state") == "ok" and spot["national_meal"]["date"] == day:
        out["meal_vs_10jqka_cny_t"] = rows["豆粕"]["spot_cny_t"] - spot["national_meal"]["cny_t"]
    return out


# ── 3. import crush: the repo's own answer ────────────────────────────────────
def crush_status(spot: dict) -> dict:
    conn = sqlite3.connect(E.DB)
    try:
        res = gross_physical_crush(conn, "dalian", today=EDITION)
    finally:
        conn.close()
    need(not res.is_ok, "the repo now builds a China physical crush: render it instead of the legs")
    desc = config.PHYSICAL_CRUSH["dalian"]
    out = na(
        "the repo has no builder for a China import or physical crush, so no margin is derived from these legs",
        repo_reason=("config.PHYSICAL_CRUSH['dalian'] declares the China cash legs absent: "
                     f"\"{desc['absent_reason']}\". analysis.origins.crush.gross_physical_crush reads only declared "
                     "DB tables, and no CFR landed-cost builder exists for China (an import margin needs "
                     "CFR premium + CBOT + FX)."),
        repo_blockers=[b.to_dict() for b in res.blockers],
    )
    if spot.get("state") == "ok":
        z = spot["zhangjiagang"]
        out["legs_one_session"] = z["one_session"]
        out["legs_dates"] = z["dates"]
    return out


# ── 4. GACC preliminary monthly imports ───────────────────────────────────────
GACC = "http://english.customs.gov.cn"
GACC_INDEX = f"{GACC}/statics/report/preliminary.html"
GACC_ROW = "(6) China's Major Imports by Quantity and Value (in USD)"
MON = ["Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"]


def cells(page: str) -> list[str]:
    t = re.sub(r"<script.*?</script>|<style.*?</style>", "", page, flags=re.S)
    t = html.unescape(re.sub(r"<[^>]+>", "|", t)).replace("\xa0", "")
    return [c.strip() for c in t.split("|") if c.strip()]


def num(s: str) -> float | None:
    s = s.replace(",", "").strip()
    return None if s in ("-", "") else float(s)


def gacc_page(url: str) -> dict:
    r = requests.get(url, headers={"User-Agent": UA}, timeout=TIMEOUT)
    r.raise_for_status()
    r.encoding = "utf-8"
    c = cells(r.text)
    title = need(next((x for x in c
                       if re.match(r"\(6\) China's Major Imports by Quantity and Value, \w{3} \d{4} \(in USD\)", x)),
                      None),
                 f"GACC table title changed at {url}")
    mon, yr = re.search(r"Value, (\w{3}) (\d{4})", title).groups()
    m = MON.index(mon) + 1
    posted = next((x for x in c if re.fullmatch(r"\d{4}/\d{2}/\d{2}", x)), None)
    hdr = c.index("Commodity")
    span = f"1-{m}" if m > 1 else "1"
    expect = ["Commodity", "QTY Unit", str(m), f"{span} Total", f"{span} Total, {int(yr) - 1}",
              f"{span} Total Year-On-Year(%)"]
    # Jan-Feb is released combined: its month column is "1-2", not "2".
    if c[hdr + 2] != str(m):
        expect[2] = c[hdr + 2]
    need(c[hdr:hdr + 6] == expect, f"GACC header changed at {url}: {c[hdr:hdr + 6]} vs {expect}")
    i = c.index("Soya beans")
    row = c[i:i + 10]
    need(row[1] == "10,000 Tons", f"GACC soybean unit changed: {row[1]!r}")
    return {"month": f"{yr}-{m:02d}", "month_col": c[hdr + 2], "title": title, "posted": posted, "url": url,
            "qty": num(row[2]), "value_usd_mn": num(row[3]), "ytd_qty": num(row[4]), "ytd_value_usd_mn": num(row[5]),
            "ytd_prev_qty": num(row[6]), "ytd_prev_value_usd_mn": num(row[7]),
            "ytd_yoy_qty_pct": num(row[8]), "ytd_yoy_value_pct": num(row[9]),
            "verbatim": " | ".join(row)}


def gacc() -> dict:
    try:
        r0 = requests.get(GACC_INDEX, headers={"User-Agent": UA}, timeout=TIMEOUT)
        r0.raise_for_status()
        r0.encoding = "utf-8"
        h = r0.text
    except requests.RequestException as exc:
        return na(f"GACC English site did not answer ({type(exc).__name__}: {exc})")
    row = need(next((r for r in re.findall(r"<tr>(.*?)</tr>", h, re.S) if GACC_ROW in r), None),
               f"row {GACC_ROW!r} not on {GACC_INDEX}")
    links = need(re.findall(r"href=(\S+?)>\s*(\w+)\.</a>", row), "no month links in the GACC row")
    got = now_utc()
    try:
        months = [gacc_page(u) for u, _ in links]
    except requests.RequestException as exc:
        return na(f"a GACC month page did not answer ({type(exc).__name__}: {exc})")
    latest = months[-1]
    need(latest["month"][5:] == f"{MON.index(links[-1][1]) + 1:02d}", "GACC newest link and page month disagree")
    yr, mo = int(latest["month"][:4]), int(latest["month"][5:])
    nxt = f"{yr + (mo == 12)}-{mo % 12 + 1:02d}"
    def after_month_end(m):
        y, mm = int(m["month"][:4]), int(m["month"][5:])
        end = date(y, mm, calendar.monthrange(y, mm)[1])
        return (datetime.strptime(m["posted"], "%Y/%m/%d").date() - end).days
    gap_days = [after_month_end(m) for m in months if m["posted"]]
    return {
        "state": "ok", "unit": "10,000 t", "unit_source": "10,000 Tons", "unit_note":
            "Shown in the source's own unit: the repo has no 10,000-tonne converter (pipeline/units.py).",
        "latest": latest,
        "months": [{k: m[k] for k in ("month", "month_col", "qty", "ytd_qty", "posted")} for m in months],
        "monthly_yoy": na("GACC's preliminary table publishes the month and the year-to-date with a year-to-date "
                          "y/y only; no same-month y/y is printed"),
        "next": {"month": nxt, "expected": f"about 7 {MON[(mo + 1) % 12]}",
                 "basis": "sources/fundamentals.md 1a: monthly, about 7 to 10 days after month end; "
                          f"this year's postings came {min(gap_days) if gap_days else 'n/a'} to "
                          f"{max(gap_days) if gap_days else 'n/a'} days after the month's last day"},
        "posting_lag_days": gap_days,
        "source": {"name": "GACC English site, Preliminary Release, table (6) Major Imports by Quantity and "
                           "Value (USD)",
                   "url": latest["url"], "index_url": GACC_INDEX, "retrieved_at": got, "snippet": latest["verbatim"]},
    }


# ── 5. USDA FAS daily flash sales ─────────────────────────────────────────────
FAS = "https://fas-prod.azureedge.us"
FAS_LIST_PATH = "/newsroom/search"
FAS_LIST_QUERY = "news%5B0%5D=news_type%3A10106"
FAS_LIST = f"{FAS}{FAS_LIST_PATH}?{FAS_LIST_QUERY}"   # the listing as cited; requested at an encoded path
FAS_H = {"User-Agent": UA, "Accept-Encoding": "identity"}   # gzip gets a stale CDN variant (probe TRAP)
#: The listing's own filter, as its pager links and its drupalSettings.currentQuery name it. The CDN caches
#: /newsroom/search with the query string ignored (probed 3 Dec 2026: a `news_type:10101` request, a bare
#: `/newsroom/search` and a random `cb=` all came back TCP_HIT with the 10106 listing), so an edge answers
#: our page-1 request with whatever request last filled it: page 71 of this feed at some edges on 3 Dec,
#: page 1 of `news_programs:17` + 10106 (a subset: 15 flashes lack the program tag, one of them China
#: soybeans in Nov 2025) on 6 to 8 Dec (#767). The served page names itself in its pager and currentQuery.
FAS_FEED = {"news[0]": ["news_type:10106"]}
FAS_FEED_QUERY = {"news": ["news_type:10106"]}
FAS_NEUTRAL_KEYS = {"page", "_usda_monitor_ts"}   # keys that do not change what is listed
FAS_LIST_TRIES = 8          # each try is a new connection and a new cache key
FAS_RETRY_PAUSE_S = 2.0
#: USDA posts flashes about 08:00 to 09:00 ET; a day's flashes are all out by this hour (ET). A day counts
#: in the window once it has passed, and a listing snapshot covers a day only if rendered after it.
FAS_RELEASED_BY_HOUR_ET = 10
ET = ZoneInfo("America/New_York")
SOY_CLAUSE = re.compile(
    r"([\d,]+) (?:metric tons|MT) of soybeans(?: received in the reporting period)? (?:for delivery )?to (?:the )?"
    r"([A-Za-z][A-Za-z ]*?) during (?:the )?(?:MY )?(\d{4}/\d{4})(?: marketing year)?")
SOY_ANY = re.compile(r"(?:metric tons|MT) of soybeans\b")


def fas_fetch(path: str) -> requests.Response:
    r = requests.get(FAS + path, headers=FAS_H, timeout=TIMEOUT)
    r.raise_for_status()
    return r


def fas_fetch_exact(path: str) -> requests.Response:
    """GET FAS + `path` with the path sent byte for byte, on a new connection.

    requests' prepare() re-quotes a URL and decodes percent-encoded unreserved characters
    (`requote_uri`: `/n%65wsroom/%73earch` goes out as `/newsroom/search`, requests 2.34), which would
    put the request straight back on the cache key it is meant to avoid. The prepared URL is reset to
    the one written; urllib3 sends it as given.
    """
    url = FAS + path
    with requests.Session() as s:
        prep = s.prepare_request(requests.Request("GET", url, headers=FAS_H))
        prep.url = url
        r = s.send(prep, timeout=TIMEOUT)
    r.raise_for_status()
    return r


def fas_get(path: str) -> str:
    return fas_fetch(path).text


def listing_rendered_at(headers) -> tuple[str, datetime]:
    """When the served listing was rendered: its Last-Modified, Drupal's render time.

    The CDN keeps a rendering up to a day (`max-age=86400`) and sends it unchanged, so this is the
    snapshot's own time. Probed 8 Dec 2026: a TCP_HIT rendered 07:58 UTC on 7 Dec lacked that day's
    08:36 ET flash; one rendered 14:20 UTC listed it. `Age` is Varnish's at the origin (0 on a day-old
    TCP_HIT), not the snapshot's age, so it is not used.
    """
    raw = need(headers.get("Last-Modified"), "no Last-Modified on the FAS listing: its snapshot cannot be dated")
    try:
        at = parsedate_to_datetime(raw)
    except (TypeError, ValueError) as exc:
        raise FormatChanged(f"unreadable Last-Modified on the FAS listing: {raw!r}") from exc
    need(at.tzinfo is not None, f"Last-Modified without a time zone on the FAS listing: {raw!r}")
    return raw, at.astimezone(timezone.utc)


def listing_path(used: set[str], rng: random.Random) -> str:
    """/newsroom/search with a random non-empty set of its letters percent-encoded, not one in `used`.

    The CDN keys its cache on the raw path and ignores the query, while the origin decodes the path:
    `/newsroom/%73earch?news[0]=news_type:10106` is a miss rendered for exactly that query (probed 8 Dec
    2026, 48 of 48 fresh encodings; docs/research/fas-program17-2026-12.md). A key once filled ignores the
    query too, and would serve its own earlier render, so each run and each try draws a fresh encoding
    (14 letters: 16,383 paths). Undocumented CDN behaviour: if the CDN starts to normalise the encoding,
    the identity check below still fails closed.
    """
    letters = [i for i, c in enumerate(FAS_LIST_PATH) if c.isalpha()]
    while True:
        mask = rng.randrange(1, 2 ** len(letters))
        enc = {letters[b] for b in range(len(letters)) if mask >> b & 1}
        path = "".join(f"%{ord(c):02X}" if i in enc else c for i, c in enumerate(FAS_LIST_PATH))
        if path not in used:
            return path


class WrongListing(RuntimeError):
    """The CDN served another listing than page 1 of the flash-sales feed on every try."""


def listing_identity(page: str) -> tuple[int, dict, dict]:
    """Which listing a served /newsroom/search page is: its page number (from 1), the filter its pager
    links carry, and the query Drupal rendered it for (drupalSettings.currentQuery)."""
    cur = need(re.search(r"Currently on page\s*</span>\s*(\d+)", page), "no current page in the listing's pager")
    link = need(re.search(r'class="c-pager__link[^"]*" href="\?([^"]+)"', page), "no page link in the listing's pager")
    q = parse_qs(html.unescape(link.group(1)), keep_blank_values=True)
    cq = need(re.search(r'"currentQuery":(\{[^{}]*\})', page), "no currentQuery in the listing's drupalSettings")
    try:
        rendered_for = json.loads(cq.group(1))
    except ValueError as exc:
        raise FormatChanged(f"unreadable currentQuery on the FAS listing: {cq.group(1)!r}") from exc
    need(isinstance(rendered_for, dict), f"currentQuery is not an object: {cq.group(1)!r}")
    return (int(cur.group(1)), {k: v for k, v in q.items() if k not in FAS_NEUTRAL_KEYS},
            {k: v for k, v in rendered_for.items() if k not in FAS_NEUTRAL_KEYS})


def fas_listing() -> tuple[list[str], int, str, tuple[str, datetime]]:
    """Page 1 of the flash-sales listing: its export-sales item paths, the try that got it, the URL that
    try requested and its Last-Modified (raw, and as UTC).

    Accepted only when the pager says page 1, its links carry exactly `news[0]=news_type:10106`, and
    currentQuery agrees. Raises WrongListing when every try served another page or filter (named, per
    try), and FormatChanged when page 1 itself no longer lists export-sales items.
    """
    rng, used, seen = random.SystemRandom(), set(), []
    for k in range(1, FAS_LIST_TRIES + 1):
        path = listing_path(used, rng)
        used.add(path)
        resp = fas_fetch_exact(f"{path}?{FAS_LIST_QUERY}")
        page = resp.text
        try:
            n, filt, rendered_for = listing_identity(page)
        except FormatChanged as exc:
            seen.append(f"a page without a readable identity ({exc})")
        else:
            if n == 1 and filt == FAS_FEED and rendered_for == FAS_FEED_QUERY:
                hrefs = re.findall(r'href="(/newsroom/export-sales[^"#?]*)"', page)
                need(hrefs, "no export-sales items on page 1 of the FAS listing")
                return hrefs, k, f"{FAS}{path}?{FAS_LIST_QUERY}", listing_rendered_at(resp.headers)
            shown = "&".join(f"{key}={v}" for key, vals in sorted(filt.items()) for v in vals) or "no filter"
            what = f"page {n} of {shown}"
            if filt == FAS_FEED and rendered_for != FAS_FEED_QUERY:
                what += f" rendered for {json.dumps(rendered_for, sort_keys=True)}"
            seen.append(what)
        if k < FAS_LIST_TRIES:
            time.sleep(FAS_RETRY_PAUSE_S)
    tally = "; ".join(f"{what} x{c}" for what, c in Counter(seen).items())
    raise WrongListing(f"the FAS CDN served another listing than page 1 of news_type 10106 on all {FAS_LIST_TRIES} "
                       f"tries, each at a fresh encoded path ({tally}): its cache ignores the query string")


def fas_item(path: str, first: date) -> dict:
    page = fas_get(path)
    stamp = need(re.search(r'<time datetime="([^"]+)"', page), f"no <time> on {path}").group(1)
    if date.fromisoformat(stamp[:10]) < first:   # outside the window: not parsed, not followed
        return {"path": path, "date": stamp[:10], "related": []}
    body_all = text_of(page)
    esr = need(re.search(r"FAS-ESR-(\d+)-(\d+)", body_all), f"no FAS-ESR id on {path}")
    start = need(body_all.find("Private exporters") + 1, f"no 'Private exporters' on {path}") - 1
    end = body_all.find("###", start)
    body = body_all[start:end if end > 0 else start + 1500]
    sales = []
    for m in SOY_CLAUSE.finditer(body):
        dest = m.group(2).strip()
        sales.append({"tonnes": int(m.group(1).replace(",", "")), "destination": dest,
                      "marketing_year": m.group(3),
                      "flag": ("china" if dest.lower() == "china"
                               else "unknown" if dest.lower() == "unknown destinations" else None),
                      "verbatim": m.group(0)})
    need(len(SOY_ANY.findall(body)) == len(sales), f"soybean clauses changed on {path}: {body[:400]!r}")
    related = sorted(set(re.findall(r'href="(/newsroom/export-sales[^"#?]*)"', page)) - {path})
    return {"path": path, "url": FAS + path, "released": stamp, "date": stamp[:10],
            "esr": f"FAS-ESR-{esr.group(1)}-{esr.group(2)}", "esr_seq": int(esr.group(1)),
            "esr_year": int(esr.group(2)),
            "sales": sales, "text": body, "related": related}


def flash_withheld(reason: str) -> dict:
    """Flash sales n/a with the reason, said on the build log. The rest of chinaimport publishes."""
    print(f"USDA FAS flash sales withheld: {reason}", file=sys.stderr)
    return na(reason, url=FAS_LIST)


def flash() -> dict:
    # USDA posts flashes about 08:00 to 09:00 ET. Today counts only once 10:00 ET has passed, so a run
    # before the release never shows today as a day without a flash.
    et = datetime.now(ET)
    d = et.date() if et.hour >= FAS_RELEASED_BY_HOUR_ET else et.date() - timedelta(days=1)
    window = []
    while len(window) < 10:
        if is_business_day(d):
            window.append(d)
        d -= timedelta(days=1)
    window.reverse()
    first = window[0]
    try:
        hrefs, tries, requested, (last_modified, rendered) = fas_listing()
        # The CDN listing can lag (on 2026-11-29 it missed FAS-ESR-109-26 of 20 Nov), so follow each
        # item's own "related news" links too, inside the window.
        seen, queue, items = set(), list(dict.fromkeys(hrefs)), {}
        while queue:
            p = queue.pop(0)
            if p in seen:
                continue
            seen.add(p)
            it = fas_item(p, first)
            if date.fromisoformat(it["date"]) < first:
                continue
            items[p] = it
            queue.extend(x for x in it["related"] if x not in seen)
    except requests.RequestException as exc:
        return flash_withheld(f"FAS newsroom did not answer ({type(exc).__name__}: {exc})")
    except WrongListing as exc:
        return flash_withheld(str(exc))
    except FormatChanged as exc:
        return flash_withheld(f"FAS format changed: {exc}")
    got = now_utc()
    inwin = sorted(items.values(), key=lambda x: x["released"])
    # Completeness: FAS-ESR ids run in sequence. A missing id inside the window is named, never skipped.
    seqs = sorted({(i["esr_year"], i["esr_seq"]) for i in inwin})
    missing = [f"FAS-ESR-{s}-{y}"
               for (y, lo), (y2, hi) in zip(seqs, seqs[1:], strict=False) if y == y2 for s in range(lo + 1, hi)]
    # The listing is a snapshot (CDN, up to a day old). A day whose flashes were not all out when it was
    # rendered is not checked: never shown as a day without a flash. Items reached through related links
    # still show, but the day stays not checked: others released since may be missing.
    snap = f"listing snapshot from {rendered:%Y-%m-%d %H:%M} UTC"
    covered = [d for d in window
               if datetime.combine(d, datetime.min.time(), ET).replace(hour=FAS_RELEASED_BY_HOUR_ET) <= rendered]
    days = []
    for day in window:
        its = [i for i in inwin if i["date"] == day.isoformat()]
        soy = [dict(s, esr=i["esr"], released=i["released"], url=i["url"]) for i in its for s in i["sales"]]
        row = {"date": day, "checked": day in covered, "announcements": [i["esr"] for i in its], "soy": soy,
               "other": [i["esr"] for i in its if not i["sales"]]}
        if not row["checked"]:
            row["not_checked"] = (f"{snap}; other flashes since may be missing" if its
                                  else f"{snap}; flashes since not seen")
            if not its:
                row.update(announcements=None, soy=None, other=None)
        days.append(row)
    soy_all = [s for dd in days for s in dd["soy"] or []]
    tot = lambda f: sum(s["tonnes"] for s in soy_all if f(s))  # noqa: E731
    return {
        "state": "ok", "unit": "t", "unit_source": "metric tons (MT)", "window": [first, window[-1]],
        "days": days, "missing_esr": missing,
        "checked_through": covered[-1] if covered else None, "complete": len(covered) == len(window),
        "totals": {"soy_t": tot(lambda s: True), "china_t": tot(lambda s: s["flag"] == "china"),
                   "unknown_t": tot(lambda s: s["flag"] == "unknown"), "count": len(soy_all),
                   "china_count": sum(1 for s in soy_all if s["flag"] == "china")},
        "marketing_years": sorted({s["marketing_year"] for s in soy_all}),
        "threshold_note": "USDA publishes a flash only when one exporter reports a sale of 100,000 t or more of one "
                          "commodity to one destination in one day (or 200,000 t over the reporting week). A day "
                          "without one is not a day without sales.",
        "calendar_note": "Business days on the CME US holiday calendar (analysis.futures.domain), ending at the last "
                         "US business day whose 10:00 ET has passed.",
        "holidays_skipped": [first + timedelta(days=k) for k in range((window[-1] - first).days + 1)
                             if (first + timedelta(days=k)).weekday() < 5
                             and not is_business_day(first + timedelta(days=k))],
        "source": {"name": "USDA FAS newsroom, Export Sales Announcement (news_type 10106), Azure origin",
                   "url": FAS_LIST, "listing_request": requested, "retrieved_at": got, "listing_tries": tries,
                   "listing_last_modified": last_modified, "listing_rendered_at": rendered.isoformat(),
                   "snippet": inwin[-1]["text"][:240] if inwin else None},
    }


def main() -> None:
    conn = sqlite3.connect(E.DB)
    try:
        premiums, distribution = feedtrade(conn)
        spot = port_spot(conn)
    finally:
        conn.close()
    cross = cross_check(spot)
    payload = {
        "state": "ok", "edition_date": EDITION, "kinds": KINDS, "home_currency": HOME,
        "premiums": premiums, "distribution": distribution, "port_spot": spot, "cross_check": cross,
        "crush": crush_status(spot), "gacc": gacc(), "flash": flash(),
        "port_stocks": na("Port soybean stocks (10jqka iNews daily) need an article-discovery step: the article id "
                          "cannot be derived, so a run is not reproducible from a fixed rule. Not shown."),
        "weekly_crush": na("Mill meal stocks and weekly crush come only from news reprints (Mysteel via Sina, three "
                           "weeks stale; SCI99 via caaa.cn). Not shown in this edition."),
    }
    E.write("chinaimport", payload)


if __name__ == "__main__":
    main()
