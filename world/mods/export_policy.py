"""Mirror World mod: policy. The policy clock for the Arrival stop.

Run from the Mirror-Market repo root:
    .venv/bin/python <worktree>/mods/export_policy.py

A short dated list of policy deadlines that change what a cargo is worth or whether it can land.
Each item is checked live on every run against its publisher of record (sources/parts/policy.md,
probes in sources/probes/fundamentals/policy_*.py and us_fedreg_rfs.py):

  gmo     MARA 转基因 approval lists: do the 2021 soy import certificates (valid to 2026-12-16)
          have a renewal posted?                                      (policy_china_gmo.py)
  tariff  MOF 税委会 notice list: hash + newest US-origin notice; the repo's own rate via
          analysis.origins.assumptions.load_assumptions().lookup      (policy_china_tariff.py)
  mfn     the repo's MFN entry (2026 schedule) lapse date, same lookup
  rfs     Federal Register API: SRE reallocation proposal + any newer EPA RFS action (us_fedreg_rfs.py)
  deal    White House fact-sheet feed + the 2025-11-01 sentence; progress from the edition DB's
          export_sales table via pipeline.query.read_export_sales    (policy_us_china_deal.py)
  ar_dex  Decreto 423/2026 Anexo II (BORA) + InfoLEG "modificada" status (policy_ar_dex.py)
  eudr    EC DG ENV key dates + CELLAR Reg. (EU) 2025/2650 Art. 38   (policy_eudr.py)

Rules kept here:
  - A page that answers but no longer parses is a format change: the export FAILS (SystemExit).
  - A publisher that cannot be reached is not a format change: that item is n/a with the reason,
    and the last successful check (from the previous data/policy.json) is carried with its time.
  - Every item keeps the source URL, the retrieval time (UTC) and a verbatim snippet.
  - No unit is converted. Rates are the publisher's own percent; the repo's duty fractions are
    shown as the percent the yml documents (13% = 0.13). Tonnes stay metric tons.
"""
from __future__ import annotations

import base64
import hashlib
import html
import io
import re
import sys
import time
from datetime import date, datetime, timezone
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent))
import _edition as E  # noqa: E402
import pypdf  # noqa: E402
import requests  # noqa: E402

from analysis.origins.assumptions import Assumption, load_assumptions  # noqa: E402
from analysis.origins.domain import CostComponent, ShipmentWindow  # noqa: E402
from pipeline.query import read_export_sales  # noqa: E402

UA = {"User-Agent": "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 "
                    "(KHTML, like Gecko) Chrome/130 Safari/537.36"}
TODAY = datetime.now(timezone.utc).date()  # UTC, the same clock as every checked_at
# The prior edition's comparison state (E.read_state): per item, the tariff list baseline and the
# status hashes and last_change, so a change stays flagged CHANGE_SHOW_DAYS days. Never shown again.
PREV = E.read_state("policy")
PREV_ITEMS: dict[str, dict] = (PREV or {}).get("items", {})
# Baselines from the 2026-11-29 hunt (sources/parts/policy.md), used when no earlier export exists.
HUNT = "2026-11-29"
BASE_HASH = {"tariff_list": "e0f12e5818a9cecf", "eudr_key_dates": "ceed37574e23647f"}
KINDS = {"official": "official text", "repo_rate": "repo policy rate", "usda": "USDA reported",
         "derived": "derived from the text"}
NEAR_DAYS = 21


CHANGE_SHOW_DAYS = 7


def change_flag(item_id: str, h: str, base_hash: str, at: str, detail: dict | None = None) -> dict:
    """A change seen on this run, or the last one (kept on screen CHANGE_SHOW_DAYS days)."""
    prev = PREV_ITEMS.get(item_id, {}).get("status", {}).get("last_change")
    if h != base_hash:
        return {"at": at, "from_hash": base_hash, "to_hash": h, **(detail or {})}
    if prev and (TODAY - date.fromisoformat(prev["at"][:10])).days <= CHANGE_SHOW_DAYS:
        return prev
    return None


class Unreachable(Exception):
    """The publisher did not answer. Not a format change: the item goes n/a with this reason."""


MON = ["Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"]


def hd(iso: str | None) -> str:
    """'2026-12-04' -> '4 Dec 2026', the page's own long date (MW.h.dLong)."""
    if not iso:
        return "n/a"
    y, m, d = str(iso)[:10].split("-")
    return f"{int(d)} {MON[int(m) - 1]} {y}"


def now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def fail(msg: str) -> None:
    raise SystemExit(f"FORMAT CHANGE: {msg}")


def get(url: str, *, accept: str | None = None, params=None, encoding="utf-8", tries=2) -> requests.Response:
    hdr = {**UA, **({"Accept": accept, "Accept-Language": "eng"} if accept else {})}
    last = None
    for k in range(tries):
        try:
            r = requests.get(url, headers=hdr, params=params, timeout=60)
            if r.status_code == 429 or r.status_code >= 500:
                last = f"HTTP {r.status_code} from {url}"
            else:
                r.raise_for_status()
                if encoding:
                    r.encoding = encoding
                return r
        except requests.RequestException as e:
            last = f"{type(e).__name__} on {url}: {str(e)[:160]}"
        time.sleep(2 + 3 * k)
    raise Unreachable(last)


def text(h: str) -> str:
    h = re.sub(r"<script.*?</script>|<style.*?</style>", "", h, flags=re.S)
    return re.sub(r"\s+", " ", html.unescape(re.sub(r"<[^>]+>", " ", h))).strip()


def sha16(s: str) -> str:
    return hashlib.sha256(s.encode()).hexdigest()[:16]


def pdf_flat(raw: bytes) -> str:
    return re.sub(r"\s+", "", "".join(p.extract_text() for p in pypdf.PdfReader(io.BytesIO(raw)).pages))


def src(name: str, url: str, at: str, snippet: str, lang: str | None = None) -> dict:
    return {"name": name, "url": url, "retrieved_at": at, "snippet": snippet, **({"lang": lang} if lang else {})}


# ── 1. China GMO import safety certificates (MARA) ──────────────────────────────────────────────
GMO_COL = "https://www.moa.gov.cn/ztzl/zjyqwgz/spxx/"
GMO_VALID = "2021年12月17日至2026年12月16日"
# Event code (as MARA prints it) -> the trade name the line adds. The code must be on the parsed list.
GMO_NAMED = {"GTS40-3-2": "", "MON87701×MON89788": "Intacta"}


def gmo() -> dict:
    at = now()
    col = get(GMO_COL).text
    items = re.findall(r"""href="\./(\d{6}/t\d+_\d+\.htm)" title='([^']+?)\((\d{4}-\d\d-\d\d)\)'""", col)
    if not items:
        fail("no list items parsed from the MARA 审批信息 column")
    records = []  # (event, cert_no, valid_from, valid_to, list_posted, list_title, list_url)
    flat2021 = None
    for u, t, d in items:  # the probe's loop: every list on column page 1
        page = get(GMO_COL + u).text
        pdfs = re.findall(r'href="\./(P\d+\.pdf)"[^>]*>([^<]*)', page)
        for p in sorted({p for p, name in pdfs if "进口" in name}):
            raw = get(GMO_COL + u.split("/")[0] + "/" + p, encoding=None).content
            flat = pdf_flat(raw)
            if u.startswith("202112"):
                flat2021 = (flat, GMO_COL + u, GMO_COL + u.split("/")[0] + "/" + p, d, t)
            for rec in re.split(r"(?=农基安证字（\d{4}）第\d+号)", flat)[1:]:
                if "大豆" not in rec:
                    continue
                no = re.match(r"农基安证字（\d{4}）第\d+号", rec).group(0)
                ev = re.search(r"大豆(?:\d{4}年\d+月\d+日至\d?（续申请）)?([A-Z][A-Za-z0-9×\-.]+)", rec)
                val = re.search(r"(\d{4})年(\d+)月(\d+)日至(\d)?(?:（续申请）[A-Z0-9×\-]+进口用作加工原料的安全证书)?"
                                r"(\d{4})年(\d+)月(\d+)日", rec)
                if ev and val:
                    records.append((ev.group(1), no,
                                    f"{val.group(1)}-{int(val.group(2)):02d}-{int(val.group(3)):02d}",
                                    f"{val.group(5)}-{int(val.group(6)):02d}-{int(val.group(7)):02d}",
                                    d, t, GMO_COL + u))
    if flat2021 is None:
        fail("the 2021 import list (202112/…) is no longer on MARA column page 1")
    flat, page21, pdf21, posted21, title21 = flat2021
    if GMO_VALID not in flat:
        fail(f"the 2021 import list no longer reads {GMO_VALID}")
    lapsing = sorted({r[0] for r in records if r[3] == "2026-12-16" and r[4].startswith("2021")})
    if len(lapsing) < 8:
        fail(f"only {len(lapsing)} soy events with validity to 2026-12-16 parsed from the 2021 list: {lapsing}")
    certs = sorted({(r[0], r[1]) for r in records if r[3] == "2026-12-16" and r[4].startswith("2021")},
                   key=lambda x: int(re.search(r"第(\d+)号", x[1]).group(1)))
    renewals = [r for r in records if r[0] in lapsing and r[3] > "2026-12-16"]
    renewed = sorted({r[0] for r in renewals})
    newest = items[0]
    gts = next((rec for rec in re.split(r"(?=农基安证字（\d{4}）第\d+号)", flat)
                if "GTS40-3-2" in rec and GMO_VALID in rec), None)
    if gts is None:
        fail("the 2021 import list has no GTS40-3-2 record valid " + GMO_VALID)
    snippet = gts[: gts.index(GMO_VALID) + len(GMO_VALID)]
    if renewals:
        first = min(r[4] for r in renewals)
        status = {"state": "renewal_posted", "date": first, "checked_at": at,
                  "renewed": renewed, "not_renewed": [e for e in lapsing if e not in renewed],
                  "list_title": next(r[5] for r in renewals if r[4] == first),
                  "list_url": next(r[6] for r in renewals if r[4] == first)}
    else:
        status = {"state": "none_yet", "checked_at": at}
    # The two events the line names are asserted against the parsed certificate list, never typed in.
    events = {e for e, _ in certs}
    for e in GMO_NAMED:
        if e not in events:
            fail(f"the 2021 list no longer carries a soybean certificate for {e} valid to 2026-12-16: {sorted(events)}")
    named = " and ".join(f"{GMO_NAMED[e]} {e}".strip() for e in GMO_NAMED)
    vm = re.fullmatch(r"(\d{4})年(\d+)月(\d+)日至\d{4}年\d+月\d+日", GMO_VALID)
    start21 = date(int(vm.group(1)), int(vm.group(2)), int(vm.group(3)))
    gap21 = (date.fromisoformat(posted21) - start21).days
    if gap21 <= 0:
        fail(f"the 2021 list date {posted21} is not after the certificates' start date {start21}")
    return {
        "id": "gmo", "countries": ["CN"], "date": "2026-12-16", "time_note": None,
        "event": "expires", "kind": KINDS["official"],
        "title": "China GMO import certificates lapse",
        "line": f"{len(certs)} soybean import safety certificates on China's 2021 list are valid to 16 Dec 2026, "
                f"including {named}.",
        "status": status,
        "context": f"In 2021 the list was posted on {hd(posted21)}, {gap21} {'day' if gap21 == 1 else 'days'} "
                   "after the "
                   f"certificates' start date of {hd(start21.isoformat())}, so a renewal posted after the expiry date "
                   "has precedent.",
        "context_gap_days": gap21, "context_derived": "list posting date minus the certificates' start date",
        "certs": [{"event": e, "cert_no": n} for e, n in certs],
        "newest_list": {"title": newest[1], "posted": newest[2], "url": GMO_COL + newest[0]},
        "sources": [src("MARA 转基因权威关注, 审批信息 (2021 import list PDF)", pdf21, at, snippet, "zh")],
        "why": "A soybean event without a valid import certificate cannot be imported as processing material, so this "
               "bears on whether US and Brazil cargoes carrying these traits can land.",
        "watch": f"MARA column {GMO_COL}: newest list title and date, then its 进口 PDF",
    }


# ── 2. China tariff on US soybeans (MOF 税委会) + the repo's rates ─────────────────────────────────
MOF = "https://gss.mof.gov.cn/gzdt/"
TARIFF_NOTICE = "税委会公告2026年第6号"


def mof_listing(section: str):
    """(url, title, date) per list item. Each date is read inside its own <li>, beside its own link: pairing a
    page-wide list of titles with a page-wide list of dates by position mis-dates every row after a gap."""
    h = get(MOF + section + "/").text
    lis = re.findall(r"<li>\s*(<a href=\"\./\d{6}/t\d+_\d+\.htm\".*?)</li>", h, re.S)
    links = re.findall(r'<a href="\./(\d{6}/t\d+_\d+\.htm)"', h)
    out = []
    for li in lis:
        m = re.match(r'<a href="\./(\d{6}/t\d+_\d+\.htm)"[^>]*title="([^"]+)"', li)
        ds = re.findall(r"<span>\s*(20\d\d-\d\d-\d\d)\s*</span>", li)
        if not m or len(ds) != 1:
            fail(f"MOF {section} list item without exactly one title and one <span> date: {li[:160]!r}")
        out.append((MOF + section + "/" + m.group(1), m.group(2), ds[0]))
    if not out or len(out) != len(links):
        fail(f"MOF {section} list: {len(out)} dated <li> items for {len(links)} document links")
    return out


def repo_duty(origin: str) -> Assumption:
    w = ShipmentWindow(TODAY, TODAY, label="spot")
    r = load_assumptions().lookup(CostComponent.IMPORT_DUTY, origin=origin, destination="cn_north", window=w, on=TODAY)
    return r


def pct_of(a: Assumption) -> float:
    if a.unit != "fraction":
        fail(f"{a.id} unit is {a.unit!r}, not fraction")
    return round(a.value * 100, 6)


def tariff_and_mfn() -> list[dict]:
    at = now()
    docs = mof_listing("zhengcefabu")
    titles = [t for _, t, _ in docs]
    h = sha16("|".join(titles))
    prev = PREV_ITEMS.get("tariff", {}).get("list")
    base_hash, base_at, base_titles = (prev["hash"], prev["checked_at"], prev["titles"]) if prev else \
        (BASE_HASH["tariff_list"], HUNT, None)
    us = [x for x in docs if "原产于美国" in x[1]]
    if not us:
        fail("no US-origin announcement on MOF zhengcefabu page 1")
    u, t, d = us[0]
    body = text(get(u).text)
    num = re.search(r"税委会公告\d{4}年第\d+号", body)
    rate = re.search(r"自\d{4}年\d+月\d+日\d+时\d+分起[^。]*。", body)
    if not (num and rate):
        fail("US-origin notice: announcement number or rate sentence not found")
    new_titles = [x for x in titles if base_titles is not None and x not in base_titles]
    last_change = change_flag("tariff", h, base_hash, at, {"new_titles": new_titles})
    changed = last_change is not None
    list_status = {"hash": h, "checked_at": at, "titles": titles, "changed": changed,
                   "baseline_hash": base_hash, "baseline_at": base_at, "new_titles": new_titles,
                   "newest": {"title": docs[0][1], "date": docs[0][2], "url": docs[0][0]}}
    us_rate = repo_duty("us_gulf")
    mfn = repo_duty("br_paranagua")
    if not isinstance(us_rate, Assumption) or not isinstance(mfn, Assumption):
        fail(f"repo duty lookup returned a miss: {us_rate} / {mfn}")
    if mfn.id != "import_duty.cn_north.mfn":
        fail(f"MFN lookup resolved {mfn.id}")
    same = num.group(0) == TARIFF_NOTICE
    if same:
        s = rate.group(0)
        for need in ("2026年11月10日13时01分", "2个月", "24%", "10%"):
            if need not in s:
                fail(f"{TARIFF_NOTICE} rate sentence no longer contains {need!r}")
        if us_rate.citation is None or "t20261109_4004260" not in us_rate.citation:
            fail(f"repo US entry {us_rate.id} no longer cites {TARIFF_NOTICE}")
    tariff = {
        "id": "tariff", "countries": ["CN", "US"], "event": "ends", "kind": KINDS["derived"],
        "date": "2027-01-10" if same else None, "time_note": "13:01 China time" if same else None,
        "date_why": None if same else (f"the newest US-origin notice is now {num.group(0)} ({d}); "
                                       "read it before relying on a date"),
        "title": "China's tariff hold on US soybeans ends",
        "line": (f"{TARIFF_NOTICE} keeps the 24% suspended and the 10% in place for two months from 10 Nov 2026 13:01, "
                 "so to 10 Jan 2027 13:01 China time.") if same else
                f"A newer US-origin notice, {num.group(0)}, is posted ({hd(d)}).",
        "rate": {"pct": pct_of(us_rate), "unit": "% of CIF value", "id": us_rate.id, "kind": KINDS["repo_rate"],
                 "expires_on": us_rate.expires_on.isoformat(), "caveat": us_rate.caveat,
                 "build": f"MFN {pct_of(mfn):g}% + 10% additional"},
        "status": {"state": "new_notice" if (changed or not same) else "no_change", "checked_at": at,
                   "last_change": last_change},
        "list": list_status,
        "notice": {"number": num.group(0), "date": d, "url": u, "title": t},
        "sources": [src("MOF Customs Tariff Dept, 税委会 notice", u, at, rate.group(0), "zh"),
                    src("Mirror Market repo, china_import_policy.yml",
                        "data/reference/assumptions/china_import_policy.yml",
                        at, f"{us_rate.id}: value {us_rate.value} {us_rate.unit}, expires_on {us_rate.expires_on}")],
        "why": "The additional tariff is the gap between a US and a Brazil cargo's duty into China.",
        "watch": f"MOF list {MOF}zhengcefabu/ page 1, hashed",
    }
    # Canada measure, same list (10e): the 100% on canola meal and peas, suspended to 2026-12-31.
    ca = [x for x in docs if "加拿大" in x[1]]
    canada = None
    if ca:
        b = text(get(ca[0][0]).text)
        s = re.search(r"自\d{4}年\d+月\d+日至\d{4}年\d+月\d+日[^。]*。", b)
        n = re.search(r"税委会公告\d{4}年第\d+号", b)
        if not (s and n):
            fail("Canada notice: period sentence or number not found")
        m = re.search(r"至(\d{4})年(\d+)月(\d+)日", s.group(0))
        canada = {"number": n.group(0), "url": ca[0][0], "date": ca[0][2],
                  "until": f"{m.group(1)}-{int(m.group(2)):02d}-{int(m.group(3)):02d}", "snippet": s.group(0),
                  "meal": "油渣饼" in s.group(0)}
    mfn_item = {
        "id": "mfn", "countries": ["CN"], "event": "lapses", "kind": KINDS["repo_rate"],
        "date": mfn.expires_on.isoformat(), "time_note": None,
        "title": "China's 2026 tariff schedule runs out",
        "line": f"The MFN duty on soybeans, {pct_of(mfn):g}% of CIF value, is the 2026 schedule's "
                "rate; the repo holds it to "
                f"{hd(mfn.expires_on.isoformat())} and needs the 2027 schedule, normally published in late December.",
        "rate": {"pct": pct_of(mfn), "unit": "% of CIF value", "id": mfn.id, "kind": KINDS["repo_rate"],
                 "expires_on": mfn.expires_on.isoformat()},
        "canada": canada if canada and canada["until"] == mfn.expires_on.isoformat() else None,
        "status": {"state": "no_change", "checked_at": at},
        "sources": [src("Mirror Market repo, china_import_policy.yml",
                        "data/reference/assumptions/china_import_policy.yml",
                        at, f"{mfn.id}: value {mfn.value} {mfn.unit}, expires_on {mfn.expires_on}"),
                    *([src("MOF Customs Tariff Dept, 税委会 notice (Canada)", canada["url"], at,
                           canada["snippet"], "zh")]
                      if canada else [])],
        "why": "Every origin's duty into China rests on this rate; the repo withholds it from 1 Jan "
               "until the 2027 schedule is entered.",
        "watch": f"MOF list {MOF}zhengcefabu/ for the 2027 税则",
    }
    return [tariff, mfn_item]


# ── 3. US RFS, Federal Register ─────────────────────────────────────────────────────────────────
FR = "https://www.federalregister.gov/api/v1/documents.json"
SRE_DOC = "2026-21155"


def rfs() -> dict:
    at = now()
    params = [("conditions[agencies][]", "environmental-protection-agency"),
              ("conditions[term]", '"renewable fuel standard"'),
              ("conditions[publication_date][gte]", "2026-01-01"),
              ("order", "newest"), ("per_page", "40")] + \
             [("fields[]", f) for f in ("publication_date", "type", "citation", "comments_close_on",
                                         "title", "html_url", "document_number")]
    r = get(FR, params=params, encoding=None)
    try:
        res = r.json()["results"]
    except (ValueError, KeyError):
        fail("Federal Register API: no results array")
    if not res or not all({"publication_date", "type", "document_number", "title"} <= set(x) for x in res):
        fail("Federal Register API: result fields changed")
    sre = next((x for x in res if x["document_number"] == SRE_DOC), None)
    if sre is None:
        fail(f"Federal Register API: {SRE_DOC} (SRE reallocation proposal) not in the EPA RFS results")
    if "Reallocation" not in sre["title"] or sre["type"] != "Proposed Rule":
        fail(f"{SRE_DOC} title/type changed: {sre['type']} {sre['title']}")
    newer = [{"date": x["publication_date"], "type": x["type"], "citation": x.get("citation"),
              "title": x["title"], "url": x.get("html_url"), "comments_close_on": x.get("comments_close_on")}
             for x in res if x["publication_date"] > sre["publication_date"]]
    close = sre.get("comments_close_on")
    return {
        "id": "rfs", "countries": ["US"], "event": "closes", "kind": KINDS["official"],
        "date": close, "date_why": None if close else "the Federal Register lists no comment close date",
        "time_note": None,
        "title": "US RFS comments close on the SRE reallocation",
        "line": f"EPA's proposal to reallocate additional 2025 small refinery exemptions ({sre['citation']}, "
                f"published {hd(sre['publication_date'])}) takes comments to {hd(close)}.",
        "why": "Reallocated exemptions raise what other refiners must blend; "
               "biomass-based diesel is where soy oil enters.",
        "status": {"state": "newer_action" if newer else "no_change", "checked_at": at, "newer": newer},
        "sources": [src("Federal Register API", sre.get("html_url") or FR, at,
                        f"{sre['type']} | {sre['citation']} | comments close {close} | {sre['title']}")],
        "watch": "Federal Register API, EPA documents with the term \"renewable fuel standard\"",
    }


# ── 4. US–China purchase commitment (White House) + progress (edition DB) ───────────────────────
WH_FEED = "https://www.whitehouse.gov/fact-sheets/feed/"
WH_FS = ("https://www.whitehouse.gov/fact-sheets/2025/11/fact-sheet-president-donald-j-trump-strikes-deal-"
         "on-economic-and-trade-relations-with-china/")


def deal() -> dict:
    at = now()
    feed = get(WH_FEED).text
    items = re.findall(r"<item>(.*?)</item>", feed, re.S)
    if not items:
        fail("White House fact-sheet feed has no <item>")
    china = []
    for it in items:
        t = re.search(r"<title>(.*?)</title>", it, re.S)
        d = re.search(r"<pubDate>(.*?)</pubDate>", it)
        lk = re.search(r"<link>(.*?)</link>", it)
        if not (t and d):
            fail("White House feed item without title or pubDate")
        title = html.unescape(re.sub(r"<!\[CDATA\[|\]\]>", "", t.group(1))).strip()
        if "China" in title:
            pub = datetime.strptime(d.group(1).strip()[:25].strip(), "%a, %d %b %Y %H:%M:%S").date().isoformat()
            china.append({"title": title, "date": pub, "url": lk.group(1).strip() if lk else None,
                          "soy": bool(re.search(r"soybean", it, re.I))})
    newest_feed = re.search(r"<pubDate>(.*?)</pubDate>", items[0]).group(1).strip()
    body = text(get(WH_FS).text)
    m = re.search(r"China will purchase at least 12 million metric tons.{0,200}?2028\.", body)
    if not m:
        fail("2025-11-01 fact sheet: soybean commitment sentence not found")
    if "25 MMT" not in m.group(0):
        fail("2025-11-01 fact sheet: the 25 MMT figure is not in the sentence")
    es = read_export_sales("Soybeans")
    cn = es[es["country"].astype(str).str.upper() == "CHINA"].copy()
    if cn.empty:
        fail("export_sales has no CHINA soybean rows")
    cy = cn[cn["week_ending"] >= "2026-01-01"].sort_values("week_ending")
    shipped = float(cy["weekly_exports"].sum()) if cy["weekly_exports"].notna().all() else None
    last = cn.sort_values("week_ending").iloc[-1]
    out = float(last["outstanding_sales"]) if last["outstanding_sales"] == last["outstanding_sales"] else None
    first_w = cy["week_ending"].iloc[0].date().isoformat()
    last_w = cy["week_ending"].iloc[-1].date().isoformat()
    return {
        "id": "deal", "countries": ["US", "CN"], "event": "window ends", "kind": KINDS["derived"],
        "date": "2026-12-31", "time_note": None,
        "title": "The 2026 year of the US–China soybean pledge ends",
        "line": "The US text says China will buy at least 25 Mt of US soybeans in each of 2026, 2027 and 2028. "
                "China has published no tonnage.",
        "progress": {"kind": KINDS["usda"], "unit": "MT", "shipped_mt": shipped, "weeks": int(len(cy)),
                     "first_week": first_w, "last_week": last_w,
                     "outstanding_mt": out, "outstanding_week": last["week_ending"].date().isoformat(),
                     "why": ({} if shipped is not None
                             else {"shipped_mt": "a China week in 2026 has no weekly_exports figure"}),
                     "note": f"The first week, ending {hd(first_w)}, is mostly December 2025 shipments. "
                             "The pledge says purchase and does not define shipped versus sold."},
        "status": {"state": "no_change", "checked_at": at, "china_sheets": china[:4], "feed_newest": newest_feed},
        "sources": [src("White House fact sheet, 2025-11-01", WH_FS, at, m.group(0)),
                    src("USDA FAS weekly export sales (edition DB, export_sales)", "fetchers/export_sales.py", at,
                        f"CHINA soybeans, {len(cy)} weeks {first_w} to {last_w}")],
        "why": "The pledge is the stated floor under China's US buying; "
               "the year-end tally is the first test of the 2026 figure.",
        "watch": f"White House fact-sheet feed {WH_FEED}",
    }


# ── 5. Argentina export duty, Decreto 423/2026 ──────────────────────────────────────────────────
BO = "https://www.boletinoficial.gob.ar"
DEC_URL = f"{BO}/detalleAviso/primera/342702/20260603"
INFOLEG = "https://servicios.infoleg.gob.ar/infolegInternet/verNorma.do?id=426351"
SAVED_ANEXO = E.BUILD / "sources" / "probes" / "fundamentals" / "samples" / "policy_ar_dec423_2026_anexo2.pdf"
NUM = re.compile(r"^(\d{1,2},\d\d)( \d{1,2},\d\d){10,12}\s*$")


def _row(page, key):
    for j, line in enumerate(page):
        if key in line:
            for k in range(j, min(j + 8, len(page))):
                s = page[k].replace(key, "").strip() if k == j else page[k].strip()
                if NUM.match(s):
                    return s.split()
    return None


def ar_dex() -> dict:
    at = now()
    annex_from, annex_at, annex_note = "BORA POST /pdf/download_anexo (idAnexo 7670081, nroAnexo 2)", at, None
    try:
        r = requests.post(f"{BO}/pdf/download_anexo", headers={**UA, "X-Requested-With": "XMLHttpRequest"},
                          data={"seccion": "primera", "nroAnexo": "2", "idAnexo": "7670081",
                                "fechaPublicacion": "20260603"}, timeout=90)
        if r.status_code == 429 or "Demasiadas solicitudes" in r.text[:400]:
            raise Unreachable(f"BORA HTTP {r.status_code}: rate limit")
        r.raise_for_status()
        pdf = base64.b64decode(r.json()["pdfBase64"])
    except (Unreachable, requests.RequestException, ValueError, KeyError) as e:
        if not SAVED_ANEXO.exists():
            raise Unreachable(f"BORA annex: {e}") from e
        pdf = SAVED_ANEXO.read_bytes()
        annex_from, annex_at = "the hunt's saved copy of the BORA annex PDF", f"{HUNT} (hunt)"
        annex_note = f"BORA did not serve the annex on this run ({str(e)[:120]}); parsed the copy saved on {HUNT}"
    pages = [p.extract_text().splitlines() for p in pypdf.PdfReader(io.BytesIO(pdf)).pages]
    if not (pages[0] and pages[0][0].strip() == "ANEXO II" and any("Año 2028" in line for line in pages[2])):
        fail("annex layout is not Decreto 423/2026 Anexo II")
    beans27, meal27 = _row(pages[1], "1201.90.00"), _row(pages[1], "1507.10.00")
    beans28, meal28 = _row(pages[3], "1201.90.00"), _row(pages[3], "1507.10.00")
    if not (beans27 and meal27 and beans28 and meal28) or len(beans27) != 13 or len(meal27) != 13:
        fail("Anexo II soy rows not parsed with 13 columns (2026 + 12 months of 2027)")
    pct = lambda s: float(s.replace(",", "."))  # noqa: E731  the annex's own decimal comma, same unit (%)
    if (pct(beans27[0]), pct(meal27[0])) != (24.0, 22.5):
        fail(f"2026 base rates changed: beans {beans27[0]}, meal/oil {meal27[0]}")
    # InfoLEG: is 423/2026 modified? (the hunt read "no es complementada ni modificada por ninguna norma")
    modified = None
    try:
        il = text(get(INFOLEG, encoding=None).text)
        if "no es complementada ni modificada" in il:
            modified = {"state": "not_modified",
                        "snippet": re.search(r"Esta norma no es complementada ni modificada[^.]*", il).group(0)}
        elif re.search(r"modificad|complementad", il, re.I):
            modified = {"state": "modified",
                        "snippet": re.search(r".{0,80}(?:modificad|complementad).{0,120}", il, re.I).group(0)}
        else:
            fail("InfoLEG 426351: no modification status line")
    except Unreachable as e:
        modified = {"state": "n/a", "reason": f"InfoLEG did not answer ({e})"}
    snippet = f"1201.90.00 {' '.join(beans27)}"
    return {
        "id": "ar_dex", "countries": ["AR"], "event": "steps down", "kind": KINDS["official"],
        "date": "2027-01-01", "time_note": "by DJVE shipment start date",
        "title": "Argentina's export tax takes its first monthly step down",
        "line": f"Decreto 423/2026 rates in force: beans {pct(beans27[0]):g}%, "
                f"meal and crude oil {pct(meal27[0]):g}% of FOB. "
                f"For DJVE shipments from 1 Jan 2027: beans {pct(beans27[1]):g}%, meal and oil {pct(meal27[1]):g}%.",
        "rates": {"unit": "% of FOB", "beans_now": pct(beans27[0]), "meal_oil_now": pct(meal27[0]),
                  "beans_jan27": pct(beans27[1]), "meal_oil_jan27": pct(meal27[1]),
                  "beans_dec27": pct(beans27[-1]), "meal_oil_dec27": pct(meal27[-1]),
                  "beans_dec28": pct(beans28[-1]), "meal_oil_dec28": pct(meal28[-1])},
        "modified": modified,
        "status": {"state": "no_change" if (modified or {}).get("state") != "modified" else "new_notice",
                   "checked_at": at, "annex_from": annex_from, "annex_retrieved": annex_at, "annex_note": annex_note},
        "sources": [src("Boletín Oficial, Decreto 423/2026 Anexo II", DEC_URL, annex_at, snippet, "es"),
                    *([src("InfoLEG norma 426351", INFOLEG, at, modified["snippet"], "es")]
                      if modified and modified.get("snippet") else [])],
        "why": "The export tax sits between the FOB price and what an Argentine farmer is paid.",
        "watch": "InfoLEG modification status of norma 426351",
    }


# ── 6. EUDR application date ────────────────────────────────────────────────────────────────────
EC_EUDR = "https://environment.ec.europa.eu/topics/forests/deforestation/regulation-deforestation-free-products_en"
CELLAR = "http://publications.europa.eu/resource/celex/32025R2650"


def eudr() -> dict:
    at = now()
    ec = text(get(EC_EUDR, accept="text/html").text)
    box = re.search(r"Application dates.{0,400}?30 Dec 2027", ec)
    key = re.search(r"Key dates related to the EUDR.{0,900}?Second EUDR amendment", ec)
    if not (box and key):
        fail("EC EUDR page: application-date box or key-dates block not found")
    # EC wording since 4 Dec 2026; the line below states both dates, so both are read from the page.
    if not re.search(r"Large and medium-sized companies, as well as micro and small companies covered by the EU "
                     r"Timber Regulation \(EUTR\): 30 December 2026", box.group(0)):
        fail(f"EC EUDR page: large/medium date sentence changed: {box.group(0)[:200]}")
    if not re.search(r"micro & small enterprises \(SMEs\), 30 June 2027", box.group(0)):
        fail(f"EC EUDR page: micro/small date sentence changed: {box.group(0)[:200]}")
    kh = sha16(key.group(0))
    prev = PREV_ITEMS.get("eudr", {}).get("status", {})
    base = prev.get("key_dates_hash") or BASE_HASH["eudr_key_dates"]  # last run's hash, else the hunt's
    last_change = change_flag("eudr", kh, base, at)
    reg_snip, reg_note = None, None
    try:
        reg = text(get(CELLAR, accept="application/xhtml+xml").text)
        a = re.search(r"Articles 3 to 13, Articles 16 to 24 and Articles 26, 31 and 32 shall apply from [^.,;]+", reg)
        if not a:
            fail("CELLAR 32025R2650: Art. 38 application sentence not found")
        if "30 December 2026" not in a.group(0):
            fail(f"CELLAR 32025R2650: Art. 38 date changed: {a.group(0)}")
        reg_snip = a.group(0)
    except Unreachable as e:
        reg_note = f"CELLAR did not answer ({e}); the EC page alone is the source today"
    return {
        "id": "eudr", "countries": ["EU"], "event": "applies", "kind": KINDS["official"],
        "date": "2026-12-30", "time_note": None,
        "title": "EUDR applies to large and medium companies",
        "line": "From 30 Dec 2026 soy placed on the EU market by large and medium companies, and by micro and small "
                "companies already covered by the EU Timber Regulation, needs deforestation-free due diligence. "
                "Other micro and small enterprises follow on 30 Jun 2027.",
        "status": {"state": "new_notice" if last_change else "no_change", "checked_at": at,
                   "key_dates_hash": kh, "baseline_hash": base, "reg_note": reg_note, "last_change": last_change},
        "sources": [src("European Commission, DG ENV EUDR page", EC_EUDR, at, box.group(0)),
                    *([src("Regulation (EU) 2025/2650, Art. 38 (CELLAR)", CELLAR, at, reg_snip)] if reg_snip else [])],
        "why": "An EU-bound soy cargo needs a due-diligence statement on its origin plots to be placed on the market.",
        "watch": "EC EUDR key-dates block, hashed",
    }


TITLES = {"gmo": "China GMO import certificates", "tariff": "China's tariff on US soybeans",
          "mfn": "China's 2026 tariff schedule", "rfs": "US RFS", "deal": "US–China soybean pledge",
          "ar_dex": "Argentina's export tax", "eudr": "EUDR"}


def run(name, fn):
    try:
        out = fn()
        return out if isinstance(out, list) else [out]
    except Unreachable as e:
        print(f"  {name}: UNREACHABLE {e}", file=sys.stderr)
        ids = ["tariff", "mfn"] if name == "tariff" else [name]
        res = []
        for i in ids:
            res.append({"id": i, "state": "n/a", "title": TITLES[i],
                        "reason": f"the publisher did not answer on this run ({e})"})
        return res


def main():
    t0 = time.time()
    items = []
    for name, fn in (("gmo", gmo), ("tariff", tariff_and_mfn), ("rfs", rfs), ("deal", deal),
                     ("ar_dex", ar_dex), ("eudr", eudr)):
        got = run(name, fn)
        for g in got:
            g.setdefault("state", "ok")
            if g["state"] == "ok" and g.get("date"):
                g["days_to_go"] = (date.fromisoformat(g["date"]) - TODAY).days
        items += got
        print(f"  {name}: {[g['state'] for g in got]}", file=sys.stderr)
    E.write("policy", {
        "state": "ok", "as_of": TODAY.isoformat(), "checked_at": now(), "near_days": NEAR_DAYS,
        "kinds": KINDS, "items": items, "run_seconds": round(time.time() - t0, 1),
        "prior": E.prior_note("policy", PREV),
    })
    E.write_state("policy", {"items": policy_state(items)})


def policy_state(items: list[dict]) -> dict[str, dict]:
    """The next edition's comparison base: this run's ok items, and the prior state of any item
    that was n/a this run (an outage does not reset its history)."""
    state = dict(PREV_ITEMS)
    for g in items:
        if g.get("state") == "ok":
            st = g.get("status") or {}
            state[g["id"]] = {"list": g.get("list"),
                              "status": {"last_change": st.get("last_change"),
                                         "key_dates_hash": st.get("key_dates_hash")}}
    return state


if __name__ == "__main__":
    main()
