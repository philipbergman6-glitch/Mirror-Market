# NOPA monthly US soybean crush: is there a public, keyless, machine-parseable source? (#708)

- **Date:** 2026-12-02 (every URL fetched this date; clock stamps UTC)
- **Question:** is there a public, keyless, machine-parseable source for NOPA's monthly crush report (soybeans crushed in bushels, soybean oil stocks in lbs, ideally oil yield in lbs/bu), each tied to its report month and release date, ideally with an archive?
- **Method:** `curl` with a Chrome User-Agent and again with curl's bare UA; WebSearch/WebFetch with "2026" in the query. Downloads kept in a scratch directory, not the repo.

**Evidence tiers:** **[D]** directly observed today · **[I]** inference from observed data · **[A]** assumption or secondary source · **[?]** could not verify.

---

## Verdict (up front)

**No such source exists for current NOPA data.** NOPA publishes no figures on its own site. Its report page says "Refinitiv is the sole distributor" and sells a 12-month subscription for US $1,200. No API, feed, calendar or government page carries NOPA numbers in a structured form. The only public copies are newswire and trade-press prose: Reuters syndications and Barchart's grain commentary. Those sit on rotating per-article URLs, several hosts block bots, and the wording, rounding and even the numbers vary between outlets. In the cross-check below, one outlet printed different September crush and September oil-stocks numbers from the others. A scraper built on that prose would break invariants 2 and 10 and the "a wrong number is worse than a gap" rule (11).

**What is buildable:** USDA NASS *Fats and Oils: Oilseed Crushings, Production, Consumption and Stocks* (`cafo`). It is the government US crush series, not NOPA. It is keyless, comes as CSV in a zip with a fixed-pattern URL, and covers about 100% of the crush rather than NOPA's members. It is released about 2 weeks after NOPA, on the 1st business day of the second month after the data month, at 15:00 ET. Historical NOPA monthly PDFs (Jan 2002 – Oct 2012) are on the Wayback Machine. NOPA stopped self-publishing when Thomson Reuters became sole distributor in 2013.

**Recommendation:** ingest NASS `cafo` as the US crush layer. Treat NOPA as either (a) a desk-entered reference file, typed in by a human with the source sentence and URL quoted, or (b) a paid LSEG feed if a commercial trigger appears. Do not build a news scraper.

**Side finding [D]:** `analysis/futures/release_schedule.py:NOPA_URL` is dead. `https://www.nopa.org/wp-content/uploads/2026/02/NOPA-ONLY-Crush-Reporting-Release-Dates-2026-FINAL.pdf` returns 404 because nopa.org moved from WordPress to Squarespace. The same PDF now lives at `https://www.nopa.org/s/NOPA-ONLY-Crush-Reporting-Release-Dates-2026-FINAL.pdf`, which 302-redirects to `static1.squarespace.com/...` and returns 200, `application/pdf`, 81,567 bytes. Its dates match the code. No 2027 calendar is published yet: the `/s/...-2027-FINAL.pdf` and `-2027.pdf` guesses both return 404, so the `nopa` schedule runs out after 2026-12-15.

---

## 1 — nopa.org

**[D]** The site is now Squarespace (`server: Squarespace`; robots.txt header `# Squarespace Robots Txt`). Every WordPress path is gone. The bare UA and the browser UA got identical responses on every nopa.org probe: no bot gate.

| URL | Status | Type / bytes | Finding |
|---|---|---|---|
| `https://www.nopa.org/` | 200 | html, 1,906,767 | no figures |
| `/news/` | 200 | html, 239,816 | 20 posts listed: policy statements, member news. No crush releases. |
| `/news?format=rss` | 200 | rss+xml, 169,228 | newest `pubDate` Tue 13 Oct 2026. Bushel numbers appear only as plant capacities (e.g. "process 40 million bushels annually"). No monthly crush. |
| `/news?format=json` | 200 | json, 372,271 | same posts (robots.txt disallows `?format=json`) |
| `/resources` (`?format=json`) | 200 | json | 6 items; one is "NOPA Monthly Crush Report" |
| `/resources/nopa-monthly-crush-report` | 200 | html, 122,622 | the subscription notice, quoted below. No data. |
| `/s/NOPA-ONLY-Crush-Reporting-Release-Dates-2026-FINAL.pdf` | 200 (via 302) | pdf, 81,567 | "LSEG Release Dates (at Noon Eastern)": Jan 15 … Mon Nov 16, Tue Dec 15 |
| `/sitemap.xml` | 200 | xml, 71,860 | 106 `<loc>`. The only crush-related page is the report page above. |
| `/resources/statistics/`, `/resources/data/`, `/statistics/`, `/feed/`, `/wp-sitemap.xml`, `/post-sitemap.xml`, `/sitemap_index.xml` | 404 | html, 556,344 | Squarespace 404 page |
| `/wp-json/wp/v2/posts?search=crush`, `/wp-json/wp/v2/media?search=crush`, `/wp-json/wp/v2/pages` | 404 | html, 556,344 | no WordPress REST API |
| old `/wp-content/uploads/2026/02/NOPA-ONLY-...-2026-FINAL.pdf` | 404 | html, 556,344 | **the URL in our code is dead** |

**[D]** Report page text, verbatim: "The NOPA Crush Report contains data from 20 member companies that account for 99% of the US soybean crush. Refinitiv is the sole distributor of the National Oilseed Processors Association (NOPA) monthly Crush Report. The report includes data on: Soybean crush and oils stocks for the current month, previous month, and comparable month a year ago for six regions … Soybean meal: tons produced, yield, and exports … Soybean oil pounds produced and yield … A 12-month subscription to the NOPA Crush Report is US $1,200. For 2026, the report will be published at 12:00 noon (EST) on the dates listed HERE".

**[D]** NOPA's X account posts headline numbers, e.g. "NOPA reported June soybean crush of 214.3 million bushels…" (`x.com/Nopa_Oilseed/status/2077432057890779320`, found by WebSearch). X needs JS or a login to read, and the post is one rounded number. **[I]** Not a source.

## 2 — Government re-publications

| Source | Probe | Finding |
|---|---|---|
| **NASS Fats & Oils (`cafo`)** | ESMIS `esmis.nal.usda.gov/publication/fats-and-oils-oilseed-crushings-production-consumption-and-stocks` → 200, 56,508 B; `release-files/796175/cafo1226.{txt,zip}` → 200, `text/plain` 38,431 B / `application/zip` 10,113 B; `https://release.nass.usda.gov/reports/cafo1226.{pdf,txt,zip}` → 200, `application/octet-stream`, 364,711 / 38,431 / 10,113 B | **Alive. Government series, not NOPA.** Detail under Alternatives. |
| NASS Quick Stats API | `quickstats.nass.usda.gov/api/api_GET/?commodity_desc=SOYBEANS&statisticcat_desc=CRUSHED…` → **401** `{"error":["unauthorized"]}` | needs a free key. The `cafo` zip already holds the same table without one. |
| Census M311J *Fats & Oils: Oilseed Crushings* | `census.gov/manufacturing/cir/historical_data/m311j/index.html` → 404; `census.gov/data/tables/time-series/econ/cir/m311j.html` → 200 (historical tables page) | **[A]** Discontinued mid-2011. The Fed G.17 note and NBB say July 2011; ERS says June 2011. NASS's CAIR program replaced it with `cafo` from **2015**, not 2011. Dead series. |
| ERS *Oil Crops Outlook* | `OCS-26e.pdf` (May 2026) → 200, 377,914 B | `grep -i NOPA` → 0 hits. ERS cites NASS and WASDE, not NOPA. **[?]** Later 2026 issues not checked. |
| USDA AMS MyMarketNews / MARS | WebSearch for any AMS report carrying NOPA figures, 2026 | none found. **[?]** The MARS catalogue itself was not queried because it needs a key. |
| USDA FAS | none | no NOPA re-publication found or expected. FAS PSD is annual balance sheets. |

## 3 — Newswires, trade press, calendars

| Source | URL probed | Browser UA | Bare UA | Gives a dated figure? |
|---|---|---|---|---|
| Barchart via Yahoo Finance | `finance.yahoo.com/markets/commodities/articles/soybeans-posting-midday-losses-despite-181742672.html` | 200, 764,434 | **429** | yes, in prose. JSON-LD `"datePublished":"2026-11-16T18:17:42+00:00"` |
| same (Sep crush) | `…/soybeans-fading-another-round-chinese-170940520.html` | 200, 765,332 | 429 | yes, `2026-10-15T17:09:40+00:00` |
| Barchart own story | `barchart.com/story/news/35447682/…` | **202, 0 bytes** | 202, 0 | no (bot gate) |
| Barchart RSS | `barchart.com/news/rss/commodities` | 200, xml, 28,010 | 200 | last 20 items only, title + one-line description. Links go to the gated story pages. |
| Reuters (syndicated on a radio station's WordPress) | `933thedrive.com/2026/05/15/nopa-april-us-soybean-crush-below-most-estimates-at-211-856-million-bushels/` | 200, 99,249 | 200 | yes, full Reuters text (April crush). Its `wp-json/wp/v2/posts?search=NOPA` → 200, 1 post only. Syndication is patchy. |
| Reuters (AOL) | `aol.com/articles/nopa-april-us-soybean-crush-160827000.html` | 200, 608,795 | 200 | same story (April). No Sep/Oct copy found. |
| Reuters (MarketScreener) | `marketscreener.com/news/nopa-september-us-soybean-crush-drops-to-13-month-low-of-196-3-million-bushels-ce785dd3de8df120` | **403** Akamai | 403 | headline only (via search). WebFetch → empty. |
| Reuters direct | `reuters.com/markets/commodities/` | **401** | 401 | no |
| UkrAgroConsult | `ukragroconsult.com/en/news/us-soybean-crush-rises-19-month-on-month-to-a-new-record/` (Oct), `…/us-soybean-crush-falls-to-13-month-low/` (Sep) | 200, ~107 KB | 200 | yes, prose. Tagged "Source: Profarmer" (Oct) and "Source: Reuters" (Sep). |
| Brownfield | `brownfieldagnews.com/news/nopa-reports-record-october-soybean-crush/` | **403** | **200**, 212,815 | interview audio and summary. No figures in the text. |
| Oklahoma Farm Report | `oklahomafarmreport.com/2026/11/17/…`, `…/2026/10/20/…` | 200 | 200 | prose. **Disagrees on September** (below). |
| KXEL / Iowa Agribusiness Radio | `kxel.com/news/2026/11/20/record-crush-highlights-changing-us-soybean-markets` | 200 | 200 | "234 million" (rounded, quoting NOPA's CEO) |
| Farmers Co-op *Morning Comments* PDF | `farmersco-operative.com/getmedia/45542983-…/Morning-Comments-11-17-2026.pdf` | 200, pdf, 295,697 | — | yes, 3-decimal. The PDF heading says "November 16, 2026" but the filename says 11-17. |
| AgWeb | `agweb.com/markets/market-analysis/corn-soybeans-close-below-support-harvest-nopa-crush-cattle-rebound` | **403** | 403 | no |
| Nasdaq | `nasdaq.com/articles/soybeans-posting-midday-losses-despite-record-nopa-crush` | 403 | 000 (no response) | no |
| CME Group / Econoday | `cmegroup.com/education/events/econoday/638804` | **403** JSON: "This IP address is blocked due to suspected web scraping activity…" | 000 (no response) | no |
| Econoday direct | `us.econoday.com/byshoweventfull.aspx?fid=638804` | 200, 21,153 | 200 | **definition and a stale 2025 release schedule only, no values.** Still says "12 member companies … ~95%" and "Thomson Reuters". |
| Investing.com calendar | `investing.com/economic-calendar/` | 403 | 403 | no |
| myfxbook / fxverify / TipRanks "NOPA Crush Report" calendars | listed pages | 403 (Cloudflare) | 403 | no. WebFetch also 403. |
| Trading Economics / FXStreet calendars | `tradingeconomics.com/united-states/calendar`, `fxstreet.com/economic-calendar` | 200 | 200 | 0 "NOPA" strings |
| GitHub | WebSearch, 2026 | — | — | no NOPA scraper or dataset found. `rossi-diego/usda-reports-dashboard` deliberately leaves NOPA out ("proprietary") and uses NASS `cafo_all_tables.csv`. |

**[D] Watermark trap in Reuters syndication.** The 933thedrive copy has 21 invisible characters inside the body of the article (`U+200B` ×8, `U+2060` ×8, `U+200C` ×5), including inside numeric phrases: "the 1.527 `<U+2060>`billion pounds", "from `<U+2060>`the April 2025 crush". A regex over raw text silently misses or splits numbers.

## 4 — Archives

**[D]** Wayback CDX (`web.archive.org/cdx/search/cdx?url=nopa.org&matchType=domain…`): 503 "Temporarily Offline" twice, 200 on the third try (3,052 URL keys). NOPA **self-published** monthly PDFs at `http://www.nopa.org/content/stats/{YYYY}/{mon}_{YY}_crush.pdf`. Captures run from 2002 to 2012: 12 a year, 6 in 2012, the last `Oct__12_crush_Revised.pdf`. Capture timestamps span 2004-09-25 to 2015-10-16.

**[D]** `web.archive.org/web/2013id_/http://www.nopa.org/content/stats/2012/May__12_crush.pdf` → 200, pdf, 65,756 B. `pdftotext -layout` gives the full table: "RELEASE DATE: JUNE 14, 2012", "MAY 2012 STATISTICAL REPORT", "CRUSH 000 BU." / "OIL STOCKS 000 LBS." by six regions, current / `*` previous month / `**` year ago, then "TOTALS 138,266 2,312,358", then meal produced, yield and exports. Oil yield (lbs/bu) follows on the oil block.

**[D]** `…/content/stats/TR-NOPA%20Press%20Release%20-%20-01-15-2013.pdf` → 200: "Thomson Reuters and the National Oilseed Processors Association (NOPA) today announced an agreement for Thomson Reuters to serve as the exclusive distributor … From February 2013, the NOPA report will be available monthly via Thomson Reuters Eikon … released … at 12:00 PM Eastern Time." **[I]** That is why the public archive stops in late 2012.

**[D]** `wp-content/uploads/` PDFs on Wayback are release-date calendars only (2018 "Thompson-Reuters", 2023 "Refintiv", 2024 "LSEG", 2025, 2026 "NOPA-ONLY"). No report PDFs.

---

## Cross-check (October and September 2026)

Quotes are verbatim from the page text. "Bare" = curl's default UA.

| Month (release) | Field | Source A | Source B | Source C | Agreement |
|---|---|---|---|---|---|
| **Oct 2026** (Mon 16 Nov 2026) | crush | Barchart/Yahoo, 2026-11-16T18:17Z: "members crushing a total of 234.19 million bushels during October" | UkrAgroConsult (src Profarmer), 2026-11-17: "its members crushed 234.19 mln bushels of soybeans" | Farmers Co-op PDF, "November 16, 2026": "all-time monthly record of 234.191 mbu" | **agree** (234.191 → 234.19) |
| | soyoil stocks | Barchart: "bean oil stocks to 1.17 billion lbs, which was a draw of 1027% from a year ago but up 11.23%" (sic) | UkrAgro: "soybean oil inventories reached 1.171 bln pounds … at the end of October" | Farmers Co-op: "Soyoil stocks rebounded to 1.171 billion lbs" | **agree** (1.171 bn lbs) |
| **Sep 2026** (Thu 15 Oct 2026) | crush | Barchart/Yahoo, 2026-10-15T17:09Z: "a total of just 196.3 mbu of soybeans crushed in September" | UkrAgro (src Reuters), 2026-10-17: "NOPA members crushed 196.3 mln bushels of soybeans in September" | **Oklahoma Farm Report, 2026-10-20: "NOPA reported crush for the month at 196.1 million bushels"** | **disagree**: OKFR 196.1 vs 196.3. MarketScreener's Reuters headline (search snippet) says "196.3". |
| | soyoil stocks | Barchart: "Soybean oil stocks were down 12.35% … at 1.053 billion lbs" | UkrAgro: "fell to 1.053 bln pounds as of September 30, down 12.3% from the end of August (1.201 bln pounds)" | **OKFR: "soybean oil stocks were placed at 1.506 billion pounds, the lowest level for NOPA since November of 2014"** | **disagree**: OKFR 1.506 vs 1.053 |

**[I]** 1.053 is internally consistent: 1.053 × 1.112 ≈ 1.171, matching October's "+11.2%". So 1.506 is very likely an OKFR error. The lesson stands: one of three prose sources printed a wrong number with no correction. Sources A and B are not fully independent of each other: both probably trace to the Reuters/LSEG wire. **[?]** The full-precision September crush (e.g. 196.3xx) was not found. The Reuters body text for September and October was not reachable keylessly.

**Government series, same months [D]** (`cafo1226`, released 2026-12-01): "Soybeans crushed … tons: 7,090,382 [Oct 2025] 5,964,861 [Sep 2026] 7,134,098 [Oct 2026]". Text: "7.13 million tons (238 million bushels) in October 2026 … 5.96 million tons (199 million bushels) in September 2026". "Crude oil on hand end of month … 1,000 pounds: 1,357,635 / 1,068,795 / 1,378,816". **[I]** NASS crude-oil stocks include refiner and offsite holdings, which NOPA's member stocks do not. The two series are not interchangeable. September 2026 is unrevised between `cafo1126` and `cafo1226` (5,964,861 in both).

---

## No NOPA source exists: evidence and what to do instead

1. NOPA itself: zero figures on the site (sitemap, RSS, JSON, resources all checked). Sole distributor LSEG/Refinitiv, $1,200/yr.
2. No structured third party: calendars carry definitions only (Econoday) or block bots (CME, Investing, myfxbook, fxverify, TipRanks). Trading Economics and FXStreet do not list NOPA.
3. Prose only: Reuters (401 direct, 403 MarketScreener, patchy syndication), Barchart (202-empty on own site, 429 bare on Yahoo), trade press (403s, rounding to 1–3 decimals, a wrong September figure at OKFR).
4. No current-era archive. Public PDFs end Oct 2012.

**If NOPA is wanted anyway** (owner call; licence is not a gate), the least-bad options in order:
- **(a) Desk-entered reference file** under `data/reference/`: report month, release date (from `PUBLISHED_DATES["nopa"]`), crush in **thousand bushels**, oil stocks in **thousand lbs**, the quoted source sentence and URL. A human types it in, and a missing month stays blank.
- **(b) LSEG subscription**: the only authoritative feed. **[?]** Delivery format not examined.
- **(c) Not recommended: a news scraper.** If ever built, it must: search for the article (URLs rotate per story); strip `U+200B/U+200C/U+2060`; parse "million bushels"/"mbu"/"mln bushels" and "billion lbs/pounds"; label precision (1.17 vs 1.171); bind the month from the text ("during October", "as of September 30"), never from the publish date; require two outlets to agree before storing; withhold on any disagreement.

## Recommended buildable source: NASS `cafo`, and its traps

- **URL (fixed pattern, no key) [D]:** `https://release.nass.usda.gov/reports/cafo{MM}{YY}.zip`. `{MMYY}` is the **release** month: `cafo1226` = released Dec 2026, data for **October 2026**. ESMIS mirrors it under `release-files/{node-id}/cafo1226.*`, where the node id rotates per release. Use `release.nass.usda.gov`, or resolve the link from the ESMIS publication page.
- **Parse target [D]:** the zip holds `cafo_all_tables.csv` and per-table CSVs. `cafo_p02_t001.csv` has rows like
  `1,"t","Fats and Oils: Oilseed Crushings, Production, Consumption and Stocks: Released December 1, 2026, by the National Agricultural Statistics Service …"`
  `1,"h","Item","","October 2025","September 2026","October 2026"`
  `1,"d","Soybeans crushed","tons",7090382,5964861,7134098`
  `1,"d","Crude oil produced","1,000 pounds",2740993,2309806,2808800`
  `1,"d","Crude oil on hand end of month","1,000 pounds",1357635,1068795,1378816`
  The report month comes from the header row. The release date comes from the "Released …" title row.
- **Units:** crush is in **short tons**, not bushels. **[I]** Bushels = tons × 2000 / 60, which gives 237.80 M bu for Oct 2026 against NASS's own "238 million bushels". The conversion belongs at the one unit site, `pipeline/units.py` (invariant 7). Oil is in **1,000 lbs**. Oil yield is not published. **[I]** It can be derived as crude oil produced ÷ bushels crushed, labelled as derived.
- **Timing [D]:** ESMIS lists "Dec 01 2026 3:00 PM". Barchart's RSS carried "Fats and Oils" at 20:00:12Z, which is 15:00 EST. Release falls on the ~1st business day of month M+2, about 2 weeks after NOPA's mid-month M+1 release.
- **Revisions [I]:** each release repeats the prior month and the year-ago month. Store per (data month, release) and compare. September 2026 was unchanged this time.
- **Withheld cells [D]:** `"(D)"` = "Withheld to avoid disclosing data for individual operations". That is NULL, never 0 (invariant 2).
- **Encoding [D]:** the CSV titles contain a byte that is not valid UTF-8 (the en dash in "Soybean Crushing – United States" shows as `�`). **[I]** It is cp1252. Decode explicitly or hard-fail.
- **Scope:** all US crushers (NASS CAIR census), not NOPA members. The numbers differ: Oct 2026 NASS 238 vs NOPA 234.19 million bushels.

## Alternatives

| Alternative | Status | Traps |
|---|---|---|
| NASS Quick Stats API | alive, **needs key** (401 without) | same data as `cafo`. Adds a key dependency (`--doctor`) for nothing the zip lacks. |
| Census M311J | **dead** since mid-2011 (June or July per source) | historical tables only, on `census.gov/data/tables/time-series/econ/cir/m311j.html` |
| NOPA 2002–2012 PDFs via Wayback | archived, keyless | Wayback CDX was intermittently 503 today. Fixed-width PDF text. Some months are `_Revised` files. Values are in thousand bushels / thousand lbs. Historical only. |
| NASS `cagc` *Grain Crushings* | alive (same Barchart RSS slot, 20:00:13Z) | corn, not soy. Out of scope. |

## Alternative explanations considered

1. **"NOPA posts numbers somewhere we missed."** Checked: sitemap (106 URLs), news RSS and JSON, resources JSON, `/s/` file guesses, Wayback uploads prefix. **[?]** Squarespace `/s/` files are not listed in the sitemap, so an unlinked file could exist. None was found by search.
2. **"An economic calendar has an actuals API."** Calendar pages carrying NOPA (myfxbook, fxverify, TipRanks, Investing, CME/Econoday) all returned 403 except Econoday direct, which has no values. **[?]** Whether the 403 sites publish actuals was not verified.
3. **"Prose agreement is good enough."** Rejected for an automated layer. Two of three outlets agreeing on September was enough to spot the third as wrong here, but a parser cannot tell which outlet is right without a human.
