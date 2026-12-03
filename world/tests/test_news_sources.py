"""News feeds (#701): the sources that refuse automated readers are replaced or dropped, and a
source's counts say what its listing held.

Probe record, 2026-12-03 (curl with the exporter's browser User-Agent, from the owner's Mac; the live
CI edition of the same morning logged the same six refusals):
  usda.gov/rss/latest-releases.xml          403 Akamai "Access Denied"
  fas.usda.gov/rss/news-and-events.xml      403 Akamai "Access Denied"
  agriculture.com/rss (Successful Farming)  402 "reader experiencing an access issue"
  reuters.com arc news-sitemap              401
  noticiasagricolas.com.br/rss/             403 Cloudflare "Just a moment..."
  bolsadecereales.com/rss (and its home)    403
  english.mofcom.gov.cn/News/               200, 15 article links (reachable again; 1 Dec was the Mac's)
Google News `site:` queries the same morning: usda.gov 86 items, fas.usda.gov 13, agriculture.com 38,
reuters.com 100, noticiasagricolas.com.br 100, each naming the publisher; bolsadecereales.com 6 items,
every title "Bolsa de Cereales" or a page name, no headline.

Exporters are imported in their own interpreter (they rebind config at import), as in test_prior_state.py.
"""
from __future__ import annotations

import json
import os
import sqlite3
import subprocess
import sys
from pathlib import Path

REPO = Path(__file__).resolve().parents[2]
MODS = REPO / "world" / "mods"
REFUSED = {
    "https://www.usda.gov/rss/latest-releases.xml", "https://www.fas.usda.gov/rss/news-and-events.xml",
    "https://www.agriculture.com/rss", "https://www.reuters.com/arc/outboundfeeds/news-sitemap/?outputType=xml",
    "https://www.noticiasagricolas.com.br/rss/", "https://www.bolsadecereales.com/rss",
}


def _run(code: str, tmp: Path) -> dict:
    db = tmp / "e.db"
    sqlite3.connect(db).close()
    prelude = f"import sys, json; sys.path.insert(0, {str(MODS)!r}); import export_news as N\n"
    clean = {k: v for k, v in os.environ.items() if not k.startswith("MW_")}
    env = {**clean, "MW_DB": str(db), "MW_OUT": str(tmp / "out"), "MW_WORK": str(tmp / "work")}
    r = subprocess.run([sys.executable, "-c", prelude + code], cwd=REPO, env=env,
                       capture_output=True, text=True, timeout=120)
    assert r.returncode == 0, r.stderr[-2000:]
    return json.loads(r.stdout.strip().splitlines()[-1])


def test_no_refusing_feed_is_read_and_each_is_replaced_or_dropped_with_its_reason(tmp_path):
    got = _run("print(json.dumps({'sources': N.SOURCES, 'dropped': N.DROPPED}))", tmp_path)
    urls = {s["url"] for s in got["sources"]}
    assert not urls & REFUSED
    by_key = {s["key"]: s for s in got["sources"]}
    # Replaced: the same publisher's headlines through Google News, which names the publisher per item.
    for key, site in (("usda", "usda.gov"), ("fas", "fas.usda.gov"), ("sf", "agriculture.com"),
                      ("reuters", "reuters.com"), ("na", "noticiasagricolas.com.br")):
        assert by_key[key]["kind"] == "gnews" and f"site%3A{site}" in by_key[key]["url"], key
    # Dropped: no feed and no aggregator copy carries BCBA headlines.
    assert "bcba" not in by_key
    assert [d["name"] for d in got["dropped"]] == ["Bolsa de Cereales de Buenos Aires"]
    assert "403" in got["dropped"][0]["reason"] and "2026-12-03" in got["dropped"][0]["reason"]
    assert by_key["mofcom"]["kind"] == "html:mofcom"


LISTING = b"""<html><body>
<a href="/News/SignificantNews/art/2026/art_a.html" title="Vice Premier meets US delegation on trade">x</a>
<a href="/News/SpokesmansRemarks/art/2026/art_b.html"
   title="MOFCOM spokesperson on export controls for rare earths">x</a>
<a href="/News/PressConference/art/2026/art_c.html"
   title="China extends soybean import tariff exclusion for US cargoes">x</a>
</body></html>"""


def test_a_listing_reports_every_headline_it_read_not_only_the_kept_ones(tmp_path):
    got = _run(f"""
from datetime import datetime, timezone, timedelta
listing = {LISTING!r}
day = (datetime.now(timezone.utc) - timedelta(days=1)).strftime("%Y-%m-%d 10:00")
article = ('<meta name="PubDate" content="' + day + '">').encode()
N.get = lambda src: listing if src["url"].endswith("/News/") else article
src = next(s for s in N.SOURCES if s["key"] == "mofcom")
st, items = N.run(src)
print(json.dumps({{"st": st, "titles": [i["title"] for i in items]}}))
""", tmp_path)
    st = got["st"]
    assert st["ok"] and st["read"] == 3
    assert st["off_topic"] == 2 and st["kept"] == 1
    assert got["titles"] == ["China extends soybean import tariff exclusion for US cargoes"]
