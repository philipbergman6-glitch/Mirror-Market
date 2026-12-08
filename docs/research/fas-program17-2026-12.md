# FAS flash-sales listing: the program-17 variant (#767)

Date: 2026-12-08. Probes: 70 HTTP requests from one host, 09:02–09:18 UTC, one new connection each, ≥5 s apart, a generic browser User-Agent, `Accept-Encoding: identity` unless stated. CI logs read with `gh run view --log`.

Labels: **[obs]** means seen directly in a response or a file. **[inf]** means my inference from observed data. **[unk]** means not established.

## Question

Edges of `fas-prod.azureedge.us` answer the flash-sales listing request (`world/mods/export_chinaimport.py:559`, `FAS_LIST`) with page 1 of `news_programs:17` + `news_type:10106`. The #750 guard (`export_chinaimport.py:610-643`) rejects that page, so `chinaimport.flash` is withheld. This note answers three questions:

1. Which 10106 items fall outside program 17, and does that rule out (a), accepting the program-17 page as the flash feed?
2. Is there a request that reads a different cache key and gets the unfiltered view?
3. Is the variant persistent or rotating?

## Summary

**Q1.** 15 items are outside program 17. They follow no rule [inf]. Two of them are recent, and both carry no taxonomy terms at all [obs]:

- `/newsroom/export-sales-mexico-41`: an ordinary flash, 25 Jun 2024, FAS-ESR-039-24, corn to Mexico.
- `/newsroom/private-exporters-report-sales-activity-bangladesh-china-egypt-japan-mexico-philippines`: 14 Nov 2025, FAS-ESR-071-25. This is the cumulative announcement for the government-shutdown period, and it lists **China soybean sales**: 100,000 MT on 10/30/2025 and 132,000 MT (corrected) on 11/03/2025.

No item outside program 17 is newer than 19 Nov 2025: the 132 newest items (7 Dec 2026 back to 19 Nov 2025) are the same in both listings [obs]. The other 13 items date from 2011 to Jan 2021. They are mostly China/soybean items that carry region and commodity terms but no program term [obs]. So leaving the program off a flash is an editorial omission that recurred in 2024 and 2025 [inf]. **(a) is not defensible:** it would treat a future untagged flash as absent.

**Q2.** Yes. A **percent-encoded path** reaches the origin, and the origin honours the query. `GET https://fas-prod.azureedge.us/newsroom/%73earch?news%5B0%5D=news_type%3A10106&page=131` returned `TCP_MISS` with `currentQuery {"news":["news_type:10106"],"page":"131"}` [obs, 09:03:30]. I sent 50 requests over 47 distinct encodings of `newsroom/search`. 48 were `TCP_MISS`, each with exactly the requested query (checked by script); the 2 hits were deliberate re-requests of an already-filled encoding [obs].

That encoded path is cached under its own key, and that key also ignores the query. `/n%65wsroom/search?…&page=3` returned `TCP_HIT` with the page-1 render made 14 s earlier [obs, 09:17:20, 09:17:27]. So a *fixed* encoded path only moves the trap. A path encoded differently on each run gets a fresh render [inf].

Everything else failed:

- `/index.php/…` and `/Newsroom/Search` returned 301.
- `/newsroom//search` returned 302.
- `http://` and the `fas.usda.gov` apex returned 302 to `www`, which answers 403 (README:66).
- A gzip request was served the program-17 `TCP_HIT`.
- HEAD has no body.
- `/rss.xml` and `/jsonapi` returned 404.
- `/sitemap.xml` exists but carries no program or type data.

**Q3.** The variant rotates rather than persisting:

- CI logs show the flash withheld with "news_programs:17 x8" on 6 Dec 11:24 and 12:39, 7 Dec 08:07, and 8 Dec 08:42 UTC [obs].
- Runs on 4 Dec 15:16 and 7 Dec 20:06 UTC wrote `chinaimport.json` with no withheld line [obs], so they got the bare page 1 [inf].
- Today the base URL served three program-17 renders, dated 7 Dec 07:58:26, 14:20:03 and 20:55:03 GMT. All three carry the identical `currentQuery` `{"news":["news_programs:17","news_type:10106"],"page":"0"}` [obs]. The repeated explicit `page=0` points to one recurring requester, for example a crawler following pager links, refilling edges after they expire [inf; who it is is unk].
- My first request (09:02:24) hit an expired edge and filled it with the bare listing (`TCP_MISS`) [obs].

So the served variant is whatever request reaches each edge first after expiry [inf].

## Recommendation: (b), with (c) as the fallback

Request the listing through a percent-encoded path, encoded differently on each run (and on each retry). Keep the #750 identity guard, and use the #754 `Last-Modified` dating unchanged.

- **Request:** `GET https://fas-prod.azureedge.us/<encoded path>?news%5B0%5D=news_type%3A10106`. Here `<encoded path>` is `newsroom/search` with a per-run subset of its 14 letters written as `%XX`. For example, `/newsroom/%73earch` worked [obs].
- **Keep failing closed.** Accept the page only when the pager shows page 1, the filter is exactly `news[0]=news_type:10106`, and, as a cheap extra check, `drupalSettings.currentQuery` equals `{"news":["news_type:10106"]}`. A collided key or a normalising CDN then still withholds rather than mislabels.
- **Risk [inf].** This depends on an undocumented Azure Front Door behaviour: it does not normalise percent-encoded unreserved characters in the cache key, while Drupal decodes them. RFC 3986 §6.2.2.2 treats `%73` and `s` as equivalent, so Azure could start normalising at any time. The guard then fails closed and we are back at (c).
- **Load.** Each try becomes one origin render, the same as an uncached visitor. That is roughly what the 8 retries already cost when edges miss.
- **If (b) also fails,** keep withholding. Put this panel line in place of the CDN jargon: "USDA's website served a filtered copy of its flash-sales list; we can't confirm it lists every sale, so flash sales are not shown."

(a) is rejected. Two recent announcements had no program term, and one of them carries China soybean sales. "No outside item since 19 Nov 2025" is a fact about today's data, not a rule that covers the next flash.

## Raw evidence

### Q1: counts (`type 10106` / `program 17` facet counts in the served page)

| Source | 10106 | in prog 17 | outside |
|---|---|---|---|
| Fixture bare listing, 3 Dec (`world/tests/fixtures/fas_listing_2026-12-03_page1.html`, facets from line 489) | 1320 | 1305 | 15 |
| Bare listing, 8 Dec 09:02:24 (`/newsroom/search?news%5B0%5D=news_type%3A10106`, TCP_MISS) | 1322 | 1307 | 15 |
| Bare + `keyword=2026` | 181 | 180 | 1 |
| Bare + `keyword=2025` / `2024` / `2023` / `2022` / `2021` / `2020` | 231/244/248/250/293/244 | 229/243/247/250/290/241 | 2/1/1/0/3/3 |
| Bare + `keyword=correction` | 57 | 55 | 2 |

Both listings grew by 2 between 3 Dec and 8 Dec: the 4 Dec and 7 Dec flashes. So nothing outside program 17 was added in that span [obs].

Facet diff, bare minus program 17, whole feed on 8 Dec:

| Facet | Diff |
|---|---|
| China | 8 |
| East Asia | 9 |
| Japan | 1 |
| South Korea | 1 |
| Mexico | 1 |
| Costa Rica | 1 |
| Western Hemisphere | 2 |
| Soybeans | 11 |
| Oilseeds | 11 |
| Corn | 7 |
| Grains | 7 |
| Topic Exporting | 13 |

Within `keyword=2026/2027` and within `keyword=2024`, the only facet that differs is type (1). So those outside items carry no region, commodity or topic term [obs].

### Q1: position comparison (12 items per page; both listings sorted newest first)

"Offset" is the number of items outside program 17 that rank above a given position in the bare listing.

| Probe (UTC) | Bare page / p17 page | Result |
|---|---|---|
| 09:09:32 / 09:09:41 | 10 / 10 | identical; positions 120–131 (2025-12-17 … 2025-11-19); **offset 0** |
| 09:10:11 / 09:10:20 | 30 / 29 | offset 2 at `export-sales-mexico-25` (2023-10-04) |
| 09:10:28 / 09:10:37 | 55 / 54 | offset 4 at `…-unknown-destinations-282` (2021-01-07); bare position 660 `private-exporters-report-sales-activity-china-267` (2021-01-08) is missing from program 17 → outside [inf, positional] |
| 09:10:46 / 09:10:54 | 80 / 79 | offset 5 at `…-unknown-destinations-241` (2018-04-26) |
| 09:11:03 / 09:11:12 | 100 / 99 | offset 14 at `…-china-168` (2016-06-07) |
| 09:04:00 / 09:04:09 | 110 / 108 | both end on the 2011-06-27 and 2011-07-06 items; offset 15 |

Distribution [inf from offsets]:

| Period | Outside items |
|---|---|
| Nov 2025 – Oct 2023 | 2 |
| Oct 2023 – Jan 2021 | 2 (including china-267) |
| Jan 2021 – Apr 2018 | 1 |
| Apr 2018 – Jun 2016 | 9 |
| Jun 2016 – Jul 2011 | 1 |

Total: 15. The 12 older ones are not named individually here; finding each would take about 2 requests per change point.

### Q1: items identified

| Item | Date | ESR | Taxonomy on item page | How found |
|---|---|---|---|---|
| `/newsroom/private-exporters-report-sales-activity-bangladesh-china-egypt-japan-mexico-philippines`: "CORRECTION: Private Exporters Report Sales Activity for Bangladesh, China, Egypt, Japan, Mexico, Philippines, South Korea, and Unknown Destinations" | 2025-11-14 10:12 ET | FAS-ESR-071-25 | none: no topic, region, commodity or program links (item page, 09:11:45, TCP_MISS) | bare-only on `keyword=2026/2027` page 7 (09:05:59 vs 09:06:07) |
| `/newsroom/export-sales-mexico-41`: "Export Sales to Mexico" (209,931 MT corn, MY 2023/24 + 2024/25) | 2024-06-25 08:36 ET | FAS-ESR-039-24 | none (item page, 09:13:43, TCP_MISS) | bare-only on `keyword=2023/2024` page 0 (09:13:26 vs 09:13:35) |
| `/newsroom/private-exporters-report-sales-activity-china-267` | 2021-01-08 | not fetched | not fetched | positional (table above) |

For contrast, a program-17 item page carries the taxonomy footer. `/newsroom/export-sales-china-116` (09:11:53) links `/topics/exporting`, `/regions/china`, `/data/commodities/soybeans` and `/programs/export-sales-reporting-program` [obs].

### Q2: request variants

All requests went to `https://fas-prod.azureedge.us` unless the path says otherwise. `B` = `news%5B0%5D=news_type%3A10106`.

| UTC | Method | Path / query | Status | x-cache | Last-Modified | Served `currentQuery` / page |
|---|---|---|---|---|---|---|
| 09:02:24 | GET | `/newsroom/search?B` | 200 | TCP_MISS | 08 Dec 09:02:25 | `{"news":["news_type:10106"]}` / 1 (12 items, first `export-sales-unknown-destinations-148` 2026-12-07) |
| 09:03:01 | GET | `/newsroom/search?B&page=131` | 200 | TCP_HIT | 07 Dec 07:58:26 | `{"news":["news_programs:17","news_type:10106"],"page":"0"}` / 1 |
| 09:03:08 | GET | `/index.php/newsroom/search?…` | 301 → `/newsroom/search?…` | TCP_MISS | | |
| 09:03:15 | GET | `/Newsroom/Search?…` | 301 → same | TCP_MISS | | |
| 09:03:22 | GET | `/newsroom//search?…` | 302 → same | TCP_MISS | | |
| 09:03:30 | GET | `/newsroom/%73earch?B&page=131` | 200 | **TCP_MISS** | 08 Dec 09:03:31 | `{"news":["news_type:10106"],"page":"131"}` / 111 (last page) |
| 09:04–09:13 | GET | 46 more distinct encodings (`/n%65wsroom/search`, `/%6E%65wsroom/search`, …) with bare, program-17, `keyword` and `page` queries | 200 | **TCP_MISS ×46** | render time ≈ request time | always exactly the requested query |
| 09:16:38 | HEAD | `/newsroom/search?B` | 200, no body | TCP_MISS | 08 Dec 09:02:25 (the 09:02 render, from origin Varnish) | n/a |
| 09:16:45 | GET | `http://…/newsroom/search?B` | 302 → `https://www.fas.usda.gov/…` | TCP_MISS | | |
| 09:16:52 | GET + `Accept-Encoding: gzip` | `/newsroom/search?B` | 200 | TCP_HIT | 07 Dec 20:55:03 | program 17, page 0 |
| 09:16:59 | GET | `https://fas.usda.gov/newsroom/search?B` (apex 199.134.75.32) | 302 → `www` | | | |
| 09:17:06 | GET | `/n%65wsroom/search?B` | 200 | TCP_MISS | 08 Dec 09:17:07 | bare / 1 |
| 09:17:20 | GET | `/n%65wsroom/search?B&page=3` | 200 | **TCP_HIT** | 08 Dec 09:17:07 | bare / **1** (query ignored at this key too) |
| 09:17:27 | GET | same | 200 | TCP_HIT | 08 Dec 09:17:07 | bare / 1 |
| 09:17:35 | GET | `/sitemap.xml` | 200 | TCP_HIT | 07 Dec 13:36:05 | sitemap index (simple_sitemap), `www` URLs, no taxonomy |
| 09:17:41 | GET | `/rss.xml` | 404 | | | |
| 09:17:49 | GET | `/jsonapi` | 404 | | | |

Other observations:

- DNS (09:02): `fas-prod.azureedge.us` → `fas-prod.afd.azureedge.us` → `afd.msedge.azure.us` (Azure Front Door, Government cloud). `www.fas.usda.gov` → `e1280.dsca.akamaiedge.net` (Akamai).
- The listing page contains no `views/ajax`, `view_name`, JSON:API or RSS reference. Its exposed form has only `keyword` and the hidden `news[0]`.
- Response headers on a miss: `cache-control: max-age=86400, public`, `vary: Cookie,Accept-Encoding`, `x-drupal-cache`, `x-varnish-cache`.

### Q3: base URL served over time (`/newsroom/search?B`, new connection each)

| UTC (8 Dec) | x-cache | Last-Modified | x-azure-ref (prefix) | currentQuery |
|---|---|---|---|---|
| 09:02:24 | TCP_MISS | 08 Dec 09:02:25 | `175f57b49f4tc8…S1SNR` | bare (filled by this probe) |
| 09:03:01 | TCP_HIT | 07 Dec 07:58:26 | `175f57b49f4wh5…S1SNR` | p17, page 0 |
| 09:13:57 | TCP_HIT | 07 Dec 14:20:03 | `1865c55bd55ht8…S1SNR` | p17, page 0 |
| 09:14:33 | TCP_HIT | 07 Dec 14:20:03 | `1865c55bd55ht8…S1SNR` | p17, page 0 |
| 09:15:10 | TCP_HIT | 07 Dec 20:55:03 | `er1dcdbd89b5jq…S1PHX` | p17, page 0 |
| 09:15:47 | TCP_HIT | 07 Dec 14:20:03 | `1865c55bd5557h…S1SNR` | p17, page 0 |
| 09:16:23 | TCP_HIT | 07 Dec 20:55:03 | `er1dcdbd89bxhc…S1PHX` | p17, page 0 |
| 09:16:52 (gzip) | TCP_HIT | 07 Dec 20:55:03 | `er1dcdbd89bwct…S1PHX` | p17, page 0 |

The 07:58:26 render was served as a `TCP_HIT` at 09:03 on 8 Dec, which is more than 86,400 s after it was rendered [obs]. `Last-Modified` is the origin render time; the edge's own fill time is not exposed [unk].

CI `world-edition` runs: `[chinaimport]` lines found with `gh run view <id> --log`. All runs include the #750 guard (merged 2026-12-03T14:34:57Z; `git merge-base --is-ancestor` checked for the 4 Dec and 7 Dec runs).

| Run (UTC) | Run id | Flash |
|---|---|---|
| 2026-12-04 15:16 | 47362569452 | no withheld line; json written (22 KB) |
| 2026-12-06 11:24 | 47643362470 | withheld: p17 ×8 |
| 2026-12-06 12:39 | 47650224870 | withheld: p17 ×8 |
| 2026-12-07 08:07 | 47777155453 | withheld: p17 ×8 |
| 2026-12-07 20:06 | 47906974461 | no withheld line; json written (22 KB) |
| 2026-12-08 08:42 | 48021730139 | withheld: p17 ×8 |

## Not established

- Who sends the program-17 `page=0` request.
- The names of the 12 older outside items.
- Whether Azure documents or guarantees the percent-encoding cache-key behaviour.
- Whether `fas_item` can parse the Nov 2025 cumulative item (its body is a table, not the usual sentence). This is a separate concern if (b) lands, but that item is outside the current 10-business-day window.

## Independent re-check (coordinator tab, 8 Dec 09:20 UTC)

- `GET /newsroom/searc%68?news%5B0%5D=news_type%3A10106` (an encoding the probes above did not use) → 200, `TCP_MISS`, `Last-Modified: Tue, 08 Dec 2026 09:20:56 GMT`, `currentQuery {"news":["news_type:10106"]}` [obs].
- `GET /newsroom/private-exporters-report-sales-activity-bangladesh-china-egypt-japan-mexico-philippines` → 200, `TCP_HIT`; body carries `FAS-ESR-071-25` and "soybeans to China on 11/03/2025. The correct quantity is 132,000 MT" [obs].

## Outcome: (b) built (owner decision, 8 Dec 2026)

- `fas_listing` requests `listing_path()`, a fresh random encoding of `/newsroom/search` on each try, and accepts the page only when it is page 1, its pager filter is exactly `news[0]=news_type:10106`, and `currentQuery` is `{"news":["news_type:10106"]}`.
- **A trap found in the first live run.** `requests` 2.34.2 `prepare()` re-quotes the URL and decodes `%65`/`%73` back to letters (`requote_uri`). Requested with `requests.get`, the run at 09:25 UTC still hit the plain key: all 8 tries returned `page 1 of news[0]=news_programs:17&news[1]=news_type:10106` [obs]. `curl` with the same kind of path got a `TCP_MISS` and the bare query [obs, 09:26:48].
  - Fix: `fas_fetch_exact` resets the prepared URL before `Session.send`.
  - The tests now hook `Session.send`, so the real preparation runs under test.
- **Live run after the fix,** 8 Dec 09:28 UTC:
  - The first try succeeded at `/%6E%65%77s%72oom/se%61%72ch?news%5B0%5D=news_type%3A10106`, `Last-Modified` 08 Dec 09:27:49 GMT.
  - Window 23 Nov–7 Dec, all days checked, FAS-ESR-110-26 to 117-26 with no gaps.
  - 8 soybean sales, 2,155,000 t in total, 1,396,000 t of it to China.
