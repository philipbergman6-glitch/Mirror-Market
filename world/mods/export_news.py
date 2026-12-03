"""Mirror World mod: news. Soy headlines per country, and the policy watch list.

Run from the Mirror-Market repo root:
    cd ~/Documents/Coding_Projects/Mirror-Market && .venv/bin/python <worktree>/mods/export_news.py

What it does, in order (every rule is a table in this file, so a reader can audit a tag):
  1. Fetch every SOURCE (RSS, a WordPress JSON list, or one HTML listing page). Titles, links and
     publication dates only. Article bodies are never stored or republished.
  2. Keep items published in the last WINDOW_DAYS days. An item with no parseable date is dropped
     and counted: an undated headline cannot be honest about its age.
  3. Keep soy-relevant titles only (RELEVANT, or POLICY + AGRI together).
  4. Tag countries (ISO2; "EU" for EU-wide items) from COUNTRY words in the title, plus the
     source's home country for national press (home=...). Tag topics from TOPIC words.
  5. Deduplicate on the normalised title (a direct source beats an aggregator copy).
  6. Run the repo's wording contract (pricing.policy.scan) over every title. A title that makes a
     forbidden claim is held back and counted, never reworded.
No LLM, no summaries, no translation: the title is the claim, with its source, date and link.
Repo functions reused: config.REQUEST_TIMEOUT / MAX_RETRIES, fetchers._backoff.retry_sleep,
fetchers._tls.request_failure_reason, pricing.policy.scan. There is no news layer in the repo
(app.block_builders.news_block returns STATE_ABSENT), so nothing here re-derives a repo number.
"""
from __future__ import annotations

import html as _html
import re
import sys
import unicodedata
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
from email.utils import parsedate_to_datetime
from pathlib import Path
from urllib.parse import quote_plus, urljoin

sys.path.insert(0, str(Path(__file__).parent))
import _edition as E  # noqa: E402
import requests  # noqa: E402
from lxml import etree  # noqa: E402
from lxml import html as lhtml  # noqa: E402

from config import MAX_RETRIES, REQUEST_TIMEOUT  # noqa: E402
from fetchers._backoff import retry_sleep  # noqa: E402
from fetchers._tls import request_failure_reason  # noqa: E402
from pricing.policy import scan  # noqa: E402

WINDOW_DAYS = 7
NOW = datetime.now(timezone.utc)
SINCE = NOW - timedelta(days=WINDOW_DAYS)
UA = {"User-Agent": "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 "
                    "(KHTML, like Gecko) Chrome/126.0 Safari/537.36",
      "Accept-Language": "en,pt;q=0.8,es;q=0.8"}


def gnews(q: str, hl: str, gl: str, ceid: str) -> str:
    return f"https://news.google.com/rss/search?q={quote_plus(q + ' when:7d')}&hl={hl}&gl={gl}&ceid={ceid}"


# ── sources ────────────────────────────────────────────────────────────────────
# kind: rss | gnews (rss whose items name their publisher) | wp (WordPress JSON) | html:<parser>
# home: ISO2 the publisher is national press for (added as a country tag), or None.
SOURCES = [
    # United States
    # usda, fas, sf, reuters, na: the publishers' own feeds refuse automated readers (probed 2026-12-03:
    # USDA and FAS 403 Akamai, agriculture.com 402, Reuters 401, Notícias Agrícolas 403 Cloudflare), so
    # their headlines come through Google News, which names the publisher on every item.
    dict(key="usda", name="Google News: USDA (usda.gov)", kind="gnews", home="US",
         url=gnews("site:usda.gov", "en-US", "US", "US:en")),
    dict(key="fas", name="Google News: USDA FAS (fas.usda.gov)", kind="gnews", home="US",
         url=gnews("site:fas.usda.gov", "en-US", "US", "US:en")),
    dict(key="ams", name="USDA AMS news", kind="rss", home="US", url="https://www.ams.usda.gov/rss.xml"),
    dict(key="farmdoc", name="farmdoc daily", kind="rss", home="US", url="https://farmdocdaily.illinois.edu/feed"),
    dict(key="farmprogress", name="Farm Progress", kind="rss", home="US", url="https://www.farmprogress.com/rss.xml"),
    dict(key="sf", name="Google News: Successful Farming (agriculture.com)", kind="gnews", home="US",
         url=gnews("site:agriculture.com", "en-US", "US", "US:en")),
    dict(key="reuters", name="Google News: Reuters (reuters.com)", kind="gnews", home=None,
         url=gnews("site:reuters.com soybean OR soybeans OR soymeal OR soyoil OR oilseed", "en-US", "US", "US:en")),
    # Global trade press
    dict(key="worldgrain", name="World Grain", kind="rss", home=None, url="https://www.world-grain.com/rss/articles"),
    dict(key="bloomberg", name="Bloomberg Markets", kind="rss", home=None,
         url="https://feeds.bloomberg.com/markets/news.rss"),
    dict(key="hellenic", name="Hellenic Shipping News", kind="rss", home=None,
         url="https://www.hellenicshippingnews.com/feed/"),
    # Brazil
    dict(key="na", name="Google News: Notícias Agrícolas (noticiasagricolas.com.br)", kind="gnews", home="BR",
         url=gnews("site:noticiasagricolas.com.br", "pt-BR", "BR", "BR:pt-419")),
    dict(key="canalrural", name="Canal Rural", kind="rss", home="BR", url="https://www.canalrural.com.br/feed/"),
    # Argentina
    dict(key="bcr", name="Bolsa de Comercio de Rosario", kind="html:bcr", home="AR",
         url="https://www.bcr.com.ar/es/mercados/investigacion-y-desarrollo/informativo-semanal"),
    dict(key="magyp", name="Argentina, Secretaría de Agricultura", kind="html:argob", home="AR",
         url="https://www.argentina.gob.ar/economia/agricultura/noticias"),
    dict(key="lanacion", name="La Nación Campo", kind="rss", home="AR",
         url="https://www.lanacion.com.ar/arc/outboundfeeds/rss/category/economia/campo/"),
    dict(key="clarin", name="Clarín Rural", kind="rss", home="AR", url="https://www.clarin.com/rss/rural/"),
    # European Union
    dict(key="ecpress", name="European Commission press corner", kind="rss", home=None,
         url="https://ec.europa.eu/commission/presscorner/api/rss?language=en"),
    dict(key="ecenv", name="European Commission, Environment news", kind="html:ecenv", home=None,
         url="https://environment.ec.europa.eu/news_en"),
    # China
    dict(key="mofcom", name="China MOFCOM (English)", kind="html:mofcom", home="CN",
         url="https://english.mofcom.gov.cn/News/"),
    # India
    dict(key="sea", name="Solvent Extractors' Association of India", kind="wp", home="IN",
         url="https://seaofindia.com/wp-json/wp/v2/posts?per_page=30&_fields=date_gmt,link,title"),
    dict(key="hbl", name="The Hindu BusinessLine, agri-business", kind="rss", home="IN",
         url="https://www.thehindubusinessline.com/economy/agri-business/feeder/default.rss"),
    dict(key="et", name="Economic Times, agriculture", kind="rss", home="IN",
         url="https://economictimes.indiatimes.com/news/economy/agriculture/rssfeeds/1202099874.cms"),
    # South Africa
    dict(key="grainsa", name="Grain SA press releases", kind="wp", home="ZA",
         url="https://grainsa.co.za/wp-json/wp/v2/press-release?per_page=20&_fields=date_gmt,link,title"),
    # Aggregator queries: the publisher comes from each item's <source>. Local-language national
    # editions carry home=...; English topic queries do not (only title words tag them).
    dict(key="gn_us", name="Google News: soybeans (US)", kind="gnews", home=None,
         url=gnews("soybeans", "en-US", "US", "US:en")),
    dict(key="gn_br", name="Google News: soja (Brasil)", kind="gnews", home="BR",
         url=gnews("soja", "pt-BR", "BR", "BR:pt-419")),
    dict(key="gn_ar", name="Google News: soja (Argentina)", kind="gnews", home="AR",
         url=gnews("soja", "es-419", "AR", "AR:es-419")),
    dict(key="gn_ar_tax", name="Google News: retenciones soja", kind="gnews", home="AR",
         url=gnews("retenciones soja", "es-419", "AR", "AR:es-419")),
    dict(key="gn_cn", name="Google News: China soybean", kind="gnews", home=None,
         url=gnews("China soybean", "en-US", "US", "US:en")),
    dict(key="gn_cn_gacc", name="Google News: China soybean imports, customs", kind="gnews", home=None,
         url=gnews('China "soybean imports" OR GACC soybean', "en-US", "US", "US:en")),
    dict(key="gn_in", name="Google News: soybean India", kind="gnews", home=None,
         url=gnews("soybean OR soymeal India", "en-IN", "IN", "IN:en")),
    dict(key="gn_eudr", name="Google News: EUDR", kind="gnews", home=None,
         url=gnews("EUDR OR \"deforestation regulation\"", "en-GB", "GB", "GB:en")),
    dict(key="gn_eu", name="Google News: soy Europe", kind="gnews", home=None,
         url=gnews("soy OR soybean OR soymeal Europe OR EU", "en-GB", "GB", "GB:en")),
    dict(key="gn_nl", name="Google News: soja (Nederland)", kind="gnews", home="NL",
         url=gnews("soja", "nl", "NL", "NL:nl")),
    dict(key="gn_eg", name="Google News: Egypt soybean", kind="gnews", home=None,
         url=gnews("Egypt soybean OR soybeans OR soymeal", "en-US", "US", "US:en")),
    dict(key="gn_za", name="Google News: soybean South Africa", kind="gnews", home=None,
         url=gnews("soybean South Africa", "en-ZA", "ZA", "ZA:en")),
    dict(key="gn_ng", name="Google News: soybean Nigeria", kind="gnews", home=None,
         url=gnews("soybean Nigeria", "en-NG", "NG", "NG:en")),
    dict(key="gn_policy", name="Google News: soybean tariff, export tax", kind="gnews", home=None,
         url=gnews('soybean tariff OR "export tax" OR "import duty"', "en-US", "US", "US:en")),
]

# Sources no longer read, each with why: shown on the mod, so a reader knows the gap is known.
DROPPED = [
    dict(name="Bolsa de Cereales de Buenos Aires", url="https://www.bolsadecereales.com/rss",
         reason="HTTP 403 on the feed and the whole site (probed 2026-12-03), and Google News carries no "
                "headline of it, only page names; Argentina's soy news comes from the other Argentine sources"),
]

# Per-source titles that are listings, not headlines (exact prefixes, shown here so nothing is hidden).
NOISE = {"sea": re.compile(r"^(press clips|weekly comparative rate)", re.I)}

# ── keyword maps ───────────────────────────────────────────────────────────────
# Relevance: a title is kept when it names the soy complex or the rules around it, or a strong
# policy word together with an agricultural word. Competing oils are carried, as in the mission.
RELEVANT = re.compile(
    r"\bsoy|soja|soya|sojabonen|oilseed|oleaginos|oleaginos|\bcrush|esmagamento|molienda|soymeal|soyoil|"
    r"farelo|harina de soja|óleo de soja|aceite de soja|biodiesel|renewable diesel|vegetable oil|edible oil|"
    r"palm oil|canola|rapeseed|EUDR|deforest|desmatamento|deforestaci|retenciones|derechos de exportaci", re.I)
POLICY_STRONG = re.compile(
    r"tariff|arancel|export tax|import dut|retenci|derechos de exportaci|\bquota|\bcupo|\bcota\b|"
    r"trade (?:deal|war|truce|talks)|acuerdo comercial|acordo comercial|biofuel|\bRVO\b|\b45Z\b|"
    r"\bban(?:s|ned)?\b|embargo|import approval|GMO|transg[eé]nic|transgênic", re.I)
AGRI = re.compile(r"grain|granos|grãos|cereal|\bagro|farm|crop|cosecha|safra|campo|agricult|agr[ií]col|commodit", re.I)

# Country words. "(?-i:...)" marks a case-sensitive acronym. EU-wide items get "EU"; every EU
# member's room shows them (the page decides membership with MW.marketFor, the core's own rule).
COUNTRY = {
    "US": r"(?-i:\bU\.S\.|\bUS\b(?!\$)|\bUSA\b|\bEE\.? ?UU\b|\bEUA\b|USDA|CBOT|NOLA)|United States|(?<!South "
          r")(?<!Latin )\bAmerican|"
          r"Estados Unidos|Washington|Trump|Illinois|Iowa|Mississippi|Chicago|Midwest|Corn Belt|Nebraska|Minnesota|"
          r"Indiana|Ohio|Kansas|Dakota",
    "BR": r"Brazil|Brasil|brasileñ|brasileir|Mato Grosso|Paranaguá|Goiás|Rio Grande do Sul|Matopiba|Bahia|"
          r"(?-i:\bConab\b|\bCONAB\b|\bCepea\b|\bAbiove\b|\bAnec\b|\bIbama\b)|\bLula\b",
    "AR": r"Argentin|Rosario|Buenos Aires|Milei|retenciones|derechos de exportaci|(?-i:\bBCR\b|\bBCBA\b|\bSenasa\b)|"
          r"Bolsa de Cereales|Entre Ríos|Santa Fe\b|Córdoba",
    "PY": r"Paragua[yi]", "UY": r"Urugua[yi]", "BO": r"Bolivia",
    "CN": r"China|Chinese|chin[aeê]s|Beijing|Pequim|Pekín|Dalian|Sinograin|COFCO|(?-i:MOFCOM|GACC)|Heilongjiang|"
          r"Qingdao|Xi Jinping",
    "IN": r"\bIndia\b|\bIndian\b|Solvent Extractors|(?-i:\bSEA\b|NCDEX)|Madhya Pradesh|Maharashtra|Rajasthan|Indore|"
          r"kharif|\brabi\b|New Delhi",
    "NL": r"Netherlands|Dutch|Rotterdam|Amsterdam|Nederland|Holanda|Países Bajos|Paises Bajos|Holland",
    "DE": r"German|Alemania|Alemanha|Deutschland|Hamburg", "FR": r"\bFrance\b|French|Francia|França",
    "ES": r"\bSpain\b|Spanish|España|Espanha", "IT": r"\bItaly\b|Italian|Italia|Itália",
           "PL": r"Poland|Polish|Polonia|Polônia",
    "EU": r"(?-i:\bEU\b|\bUE\b|EUDR)|European|\bEurope\b|\bEuropa\b|Brussels|Bruselas|Bruxelas|deforestation "
          r"regulation",
    "GB": r"(?-i:\bUK\b)|Britain|British|Reino Unido",
    "EG": r"Egypt|Egito|Egipto|Cairo|(?-i:\bGASC\b|Mostakbal Misr)",
    "ZA": r"South Africa|Sudáfrica|África do Sul|Grain SA|(?-i:SAFEX|\bJSE\b)|Free State|Mpumalanga",
    "NG": r"Nigeria", "KE": r"Kenya", "MA": r"Morocc|Marruecos", "DZ": r"Algeria|Argelia", "TN": r"Tunisia",
    "CA": r"Canada|Canadian|canola", "MX": r"Mexic|México", "CO": r"Colombia",
    "ID": r"Indonesia", "MY": r"Malaysia", "TH": r"Thailand|Thai\b", "VN": r"Vietnam|Viet Nam", "PH": r"Philippin",
    "JP": r"Japan", "KR": r"South Korea|\bKorea", "TW": r"Taiwan", "BD": r"Bangladesh", "PK": r"Pakistan",
    "TR": r"Turkey|Türkiye|Turkish", "IR": r"\bIran", "SA": r"Saudi", "RU": r"Russia|Rusia|Rússia",
           "UA": r"Ukrain|Ucrania|Ucrânia",
    "AU": r"Australia", "NZ": r"New Zealand",
}
MERCOSUR = re.compile(r"Mercosu[lr]", re.I)  # tags AR BR PY UY

TOPIC = {
    "price": r"price|futures|rall(?:y|ies)|slump|slide|plunge|surge|jump|\bgains?\b|\blower\b|\bhigher\b|\bbull|\bbear|"
             r"\bbasis\b|premium|"
             r"cota[çc]|preço|precio|cotiz|\balta\b|\bbaja\b|queda|\bsube|\bcae\b|\bcaen\b|bushel|US\$|¢|valoriza|"
             r"desvaloriza|prijs|duurder|\bhoger\b|\blager\b|\bcents?\b|"
             r"\bsub(?:e|i[óo]|en|ieron)\b|\balza\b|\bca(?:e|en|y[óo]|íd)|mejora|baja",
    "crop": r"\bcrop|harvest|planting|\bplant(?:ed|s)\b|yield|acre|production|output|estimat|forecast|WASDE|safra|"
            r"colheita|plantio|"
            r"semeadura|produtividade|cosecha|siembra|campaña|rinde|producci|kharif|\bseed|semilla|semente|transg|"
            r"genétic|genetic",
    "weather": r"weather|drought|\brains?\b|\bdry|heat|frost|flood|El Niño|La Niña|\bclima|\bseca\b|chuva|lluvia|"
               r"sequía|helada|geada|"
               r"\bcalor|storm|monsoon|cyclone|tormenta|tempestade",
    "policy": r"tariff|\btax|\bdut(?:y|ies)\b|retenci|derechos de exportaci|imposto|impuesto|arancel|tarifa|EUDR|"
              r"regulat|regulaci|"
              r"regulament|\blaw\b|\bley\b|\blei\b|\bban\b|\bbans\b|banned|quota|\bcupo|\bcota\b|approv|autoriz|aprob|"
              r"aprov|sanction|"
              r"trade (?:deal|war|truce|talks)|agreement|acuerdo|acordo|policy|polític|government|gobierno|governo|"
              r"minist|"
              r"biofuel mandate|\bRVO\b|\b45Z\b|\bRFS\b|(?-i:\bEPA\b)|Congress|Farm Bill|embargo|protocol|(?-i:MOFCOM|"
              r"GACC)|"
              r"Commission|Comisi[oó]n|Comiss[aã]o|(?-i:Ibama|Senasa)|deforest|desmatamento|subsid|subsíd|\bblend|"
              r"mandat|"
              r"customs|aduana|alfândega|white house|casa blanca",
    "logistics": r"\bports?\b|\bporto|puerto|freight|frete|flete|barge|barcaza|\briver|\brio\b|río|shipping|\bships?\b|"
                 r"vessel|navio|"
                 r"buque|\bstrike|greve|huelga|\brail|ferrovi|truck|caminh|camión|log[ií]stic|Hidrov|Panama Canal|"
                 r"line-?up|congestion|"
                 r"warehouse|storage|armazen|almacen|\bsilo",
    "demand": r"export|import|purchas|\bbuy|bought|compra|demand|demanda|\bsales\b|\bsale\b|venda|venta|\bcrush|"
              r"esmagamento|molienda|"
              r"processing|processamento|consum|\bfeed\b|ração|biodiesel|biofuel|renewable diesel|booking|cargo|"
              r"shipment|embarque",
}
COUNTRY_RE = {k: re.compile(v, re.I) for k, v in COUNTRY.items()}
TOPIC_RE = {k: re.compile(v, re.I) for k, v in TOPIC.items()}

# ── fetch ──────────────────────────────────────────────────────────────────────
class Failed(Exception):
    pass


def get(src: dict) -> bytes:
    """GET with the repo's retry policy. 4xx is final (a bot wall or a moved page does not heal in seconds)."""
    last = None
    for attempt in range(1, MAX_RETRIES + 1):
        try:
            r = requests.get(src["url"], headers=UA, timeout=REQUEST_TIMEOUT)
        except requests.RequestException as exc:
            last = request_failure_reason(exc, src["url"], publisher=src["name"], timeout=REQUEST_TIMEOUT)
            if attempt < MAX_RETRIES:
                retry_sleep(attempt)
            continue
        if r.status_code == 200:
            return r.content
        last = f"HTTP {r.status_code}"
        if r.status_code < 500 or attempt == MAX_RETRIES:
            break
        retry_sleep(attempt)
    raise Failed(short_reason(last))


def short_reason(s: str | None) -> str:
    s = s or "no response"
    if "HTTP " in s:
        code = s.split("HTTP ")[1][:3]
        return {"401": "HTTP 401, the feed asks for a login", "402": "HTTP 402, the feed is paywalled",
                "403": "HTTP 403, the site refuses automated readers", "404": "HTTP 404, the feed is gone"}.get(code, s)
    if "Max retries" in s or "NameResolution" in s or "Connection" in s:
        return "no connection to the site"
    if "timed out" in s.lower():
        return "timed out"
    return s[:120]


def text(s) -> str:
    return " ".join(_html.unescape(str(s or "")).split())


def when(s: str) -> datetime | None:
    s = (s or "").strip()
    if not s:
        return None
    for fn in (lambda v: parsedate_to_datetime(v), lambda v: datetime.fromisoformat(v.replace("Z", "+00:00"))):
        try:
            d = fn(s)
        except (TypeError, ValueError, IndexError):
            continue
        return d if d.tzinfo else d.replace(tzinfo=timezone.utc)
    return None


SPANISH_MONTHS = {m: i for i, m in enumerate(
    ["enero", "febrero", "marzo", "abril", "mayo", "junio",
     "julio", "agosto", "septiembre", "octubre", "noviembre", "diciembre"], 1)}


def parse_rss(raw: bytes, src: dict) -> list[dict]:
    root = etree.fromstring(raw, etree.XMLParser(recover=True, resolve_entities=False, no_network=True))
    if root is None:
        raise Failed("the response is not a feed")
    nodes = root.xpath("//*[local-name()='item']|//*[local-name()='entry']")
    if not nodes and root.xpath("//*[local-name()='channel' or local-name()='feed']") == []:
        raise Failed("the response is not a feed")
    out = []
    for it in nodes:
        g = lambda n, it=it: it.xpath(f"string(./*[local-name()='{n}'])").strip()  # noqa: E731
        link = g("link") or (it.xpath("string(./*[local-name()='link']/@href)") or "").strip()
        title, publisher = text(g("title")), None
        if src["kind"] == "gnews":
            publisher = text(g("source")) or None
            if publisher and title.endswith(" - " + publisher):
                title = title[: -len(publisher) - 3].strip()
        out.append(dict(title=title, link=link, at=when(g("pubDate") or g("published") or g("updated") or g("date")),
                        publisher=publisher))
    return out


def parse_wp(raw: bytes, src: dict) -> list[dict]:
    import json
    try:
        rows = json.loads(raw)
    except ValueError as exc:
        raise Failed("the response is not JSON") from exc
    return [dict(title=text(lhtml.fromstring(r["title"]["rendered"] or " ").text_content()), link=r["link"],
                 at=when(r.get("date_gmt", "") + "+00:00" if r.get("date_gmt") else ""), publisher=None) for r in rows]


def parse_bcr(raw: bytes, src: dict) -> list[dict]:
    """The weekly report's listing page. Its edition line ('Edición N° 2271 - 27 de Noviembre de 2026')
    dates every article on the page; the article pages themselves carry no date."""
    doc = lhtml.fromstring(raw)
    m = re.search(r"Edici[oó]n N[°º]\s*\d+\s*-\s*(\d{1,2}) de (\w+) de (\d{4})", doc.text_content(), re.I)
    if not m:
        raise Failed("the edition date line was not found on the listing page")
    at = datetime(int(m.group(3)), SPANISH_MONTHS[m.group(2).lower()], int(m.group(1)), 12, tzinfo=timezone.utc)
    out, seen = [], set()
    for a in doc.xpath("//a[contains(@href,'noticias-informativo-semanal')]"):
        t, h = text(a.text_content()), urljoin(src["url"], a.get("href"))
        if len(t) > 25 and h not in seen:
            seen.add(h)
            out.append(dict(title=t, link=h, at=at, publisher=None))
    return out


def parse_argob(raw: bytes, src: dict) -> list[dict]:
    doc = lhtml.fromstring(raw)
    out = []
    for a in doc.xpath("//a[contains(@href,'/noticias/')][.//h3]"):
        out.append(dict(title=text(a.xpath("string(.//h3)")), link=urljoin(src["url"], a.get("href")),
                        at=when(a.xpath("string(.//time/@datetime)").replace(" ", "T") + "-03:00"), publisher=None))
    if not out:
        raise Failed("no dated news cards on the page")
    return out


def parse_ecenv(raw: bytes, src: dict) -> list[dict]:
    doc = lhtml.fromstring(raw)
    out, seen = [], set()
    for a in doc.xpath("//a[contains(@href,'/news/')]"):
        h = urljoin(src["url"], a.get("href"))
        m = re.search(r"-(\d{4}-\d\d-\d\d)_en", h)
        t = text(a.text_content())
        if m and len(t) > 20 and h not in seen:
            seen.add(h)
            out.append(dict(title=t, link=h, at=when(m.group(1) + "T12:00:00+00:00"), publisher=None))
    return out


def parse_mofcom(raw: bytes, src: dict) -> list[dict]:
    """Listing gives titles; the listing's own date column is ambiguous (mm/dd vs dd/mm), so the date
    is read from each relevant article's PubDate meta tag (title and date only, no body is kept)."""
    doc = lhtml.fromstring(raw)
    cands, seen, out = [], set(), []
    for a in doc.xpath("//a[contains(@href,'/art/')]"):
        t, h = text(a.get("title") or a.text_content()), urljoin(src["url"], a.get("href"))
        if len(t) <= 20 or h in seen:
            continue
        seen.add(h)
        if keep(t):
            cands.append((t, h))
        else:  # read and judged off topic from its title: counted as such, its page never fetched
            out.append(dict(title=t, link=h, at=None, publisher=None, off_topic=True))
    for t, h in cands[:15]:
        try:
            page = get({**src, "url": h})
        except Failed as exc:
            # A relevant headline whose date could not be read: counted as not reached, never silently dropped.
            out.append(dict(title=t, link=h, at=None, publisher=None, unreached=str(exc)))
            continue
        m = re.search(rb'name="PubDate" content="([\d-]+ [\d:]+)"', page)
        out.append(dict(title=t, link=h, at=when(m.group(1).decode().replace(" ", "T") + ":00+08:00") if m else None,
                        publisher=None))
    return out


PARSERS = {"rss": parse_rss, "gnews": parse_rss, "wp": parse_wp,
           "html:bcr": parse_bcr, "html:argob": parse_argob, "html:ecenv": parse_ecenv, "html:mofcom": parse_mofcom}


# ── classify ───────────────────────────────────────────────────────────────────
def keep(title: str) -> bool:
    return bool(RELEVANT.search(title) or (POLICY_STRONG.search(title) and AGRI.search(title)))


def countries(title: str, home: str | None) -> list[str]:
    tags = {k for k, rx in COUNTRY_RE.items() if rx.search(title)}
    if MERCOSUR.search(title):
        tags |= {"AR", "BR", "PY", "UY"}
    if home:
        tags.add(home)
    return sorted(tags)


def topics(title: str) -> list[str]:
    return [k for k, rx in TOPIC_RE.items() if rx.search(title)]


def norm(title: str) -> str:
    t = unicodedata.normalize("NFKD", title.casefold())
    t = "".join(c for c in t if not unicodedata.combining(c))
    return re.sub(r"[^a-z0-9]+", " ", t).strip()[:90]


def run(src: dict) -> tuple[dict, list[dict]]:
    try:
        raw = get(src)
        rows = PARSERS[src["kind"]](raw, src)
    except Failed as exc:
        return dict(key=src["key"], name=src["name"], url=src["url"], ok=False, reason=str(exc)), []
    except (etree.LxmlError, KeyError, ValueError) as exc:
        return dict(key=src["key"], name=src["name"], url=src["url"], ok=False,
                    reason=f"unreadable page ({type(exc).__name__})"), []
    st = dict(key=src["key"], name=src["name"], url=src["url"], ok=True, read=len(rows), undated=0, old=0, off_topic=0,
              kept=0,
              not_reached=0)
    unreached = [r["unreached"] for r in rows if r.get("unreached")]
    fetched = [r for r in rows if not r.get("off_topic")]  # article pages this source asked for
    if unreached:
        st["not_reached"] = len(unreached)
        why = f"{len(unreached)} of {len(fetched)} article pages not reached ({unreached[0]})"
        if len(unreached) == len(fetched):
            return dict(key=src["key"], name=src["name"], url=src["url"], ok=False, reason=why), []
        st["partial"] = why
    items = []
    for r in rows:
        if r.get("unreached"):
            continue
        if not r["title"] or not r["link"]:
            continue
        if r.get("off_topic"):
            st["off_topic"] += 1
            continue
        if r["at"] is None:
            st["undated"] += 1
            continue
        if r["at"] < SINCE or r["at"] > NOW + timedelta(hours=14):
            st["old"] += 1
            continue
        if (src["key"] in NOISE and NOISE[src["key"]].search(r["title"])) or not keep(r["title"]):
            st["off_topic"] += 1
            continue
        st["kept"] += 1
        items.append(dict(
            title=r["title"], link=r["link"], at=r["at"].astimezone(timezone.utc).isoformat(timespec="minutes"),
            source=r["publisher"] or src["name"], via=src["name"] if r["publisher"] else None, feed=src["key"],
            direct=src["kind"] != "gnews", countries=countries(r["title"], src["home"]), topics=topics(r["title"]),
        ))
    return st, items


def main() -> None:
    with ThreadPoolExecutor(max_workers=8) as pool:
        results = list(pool.map(run, SOURCES))
    sources = [st for st, _ in results]
    allitems = [it for _, its in results for it in its]
    # Dedup: direct before aggregator, then newest first; merge country tags of duplicates.
    allitems.sort(key=lambda i: (not i["direct"], i["at"]), reverse=False)
    by: dict[str, dict] = {}
    for it in sorted(allitems, key=lambda i: (not i["direct"], -datetime.fromisoformat(i["at"]).timestamp())):
        k = norm(it["title"])
        if k in by:
            first = by[k]
            first["countries"] = sorted(set(first["countries"]) | set(it["countries"]))
            if it["source"] != first["source"] and it["source"] not in first["also"]:
                first["also"].append(it["source"])
            continue
        by[k] = {**it, "also": []}
    items, held = [], []
    for it in by.values():
        v = scan(it["title"], surface=f"mirror-world news: {it['source']}")
        if v:
            held.append(dict(source=it["source"], at=it["at"], claim=v[0].kind.value, phrase=v[0].phrase))
            continue
        it.pop("direct", None)
        items.append(it)
    items.sort(key=lambda i: i["at"], reverse=True)
    for n, it in enumerate(items):
        it["id"] = n
    by_country: dict[str, list[int]] = {}
    for it in items:
        for c in it["countries"]:
            by_country.setdefault(c, []).append(it["id"])
    policy = [it["id"] for it in items if "policy" in it["topics"]][:12]
    payload = dict(
        window_days=WINDOW_DAYS, since=SINCE.isoformat(timespec="minutes"),
                   fetched_at=NOW.isoformat(timespec="minutes"),
        method=("Headlines as published: titles, links and dates only, no summaries and no translation. "
                "Countries come from words in the title, plus the home country of national press. "
                "Keyword maps live in mods/export_news.py."),
        items=items, by_country=by_country, policy_watch=policy, held_back=held,
        sources=sources, failed=[dict(name=s["name"], reason=s["reason"] if not s["ok"] else s["partial"])
                                  for s in sources if not s["ok"] or s.get("partial")],
        dropped=DROPPED,
    )
    E.write("news", payload)
    print(f"{len(items)} items, {len(held)} held back, {sum(s['ok'] for s in sources)}/{len(sources)} sources answered",
          file=sys.stderr)
    for s in sources:
        print(("  ok   " if s["ok"] else "  FAIL ") + s["name"]
              + (f": read {s['read']} kept {s['kept']} (old {s['old']}, undated {s['undated']}, "
                 f"off-topic {s['off_topic']}, not reached {s['not_reached']})"
                 if s["ok"] else f": {s['reason']}"), file=sys.stderr)
    for c in ["US", "BR", "AR", "CN", "IN", "NL", "EU", "EG", "ZA", "NG"]:
        print(f"  {c}: {len(by_country.get(c, []))}", file=sys.stderr)


if __name__ == "__main__":
    main()
