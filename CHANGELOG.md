# Changelog

Format: human-readable summaries grouped by "run" — a discrete refactor or
feature push. Each run notes the why, the user-visible behaviour change (if
any), and the test/coverage impact.

## Unreleased — accuracy stratum 8: a displayed landed total recomputed against the section-08 stack (#784, 2026-12-09)

- **What.** `verify/landed.py` now recomputes every displayed landed total on `origins.html`: from the route's
  displayed origin price, each rung is re-derived from the section-08 assumption its basis cites, in the
  verifier's own order (flat USD/MT; fraction of the running value; rate × days / 365), and graded on the total
  and on each rung. A fail-closed page is still `nothing to verify`. Identity is a metadata fail: rung order,
  the landed stack and the bridge rungs the printed delivery term owes, component and unit, entered on or before
  the edition and unexpired, one origin and destination key per route, no assumption window ended before the
  requested one, and section 01's cell and verdict against the total.
- **Tolerance.** `verify/tolerances.json` v3: stratum 8 moves from the draft's ±0.05 USD/MT per summed leg to
  the propagated display rounding (≈ ±0.011 on a nine-rung route), as stratum 7. Tightening only.
- **Never a pass.** No leg has a record of its own, so a recompute inside the rounding reads
  `recomputed; legs not yet verified` and names the origin leg and every assumption id.
- **Product.** `("origins", "landed")` joins `VERIFY_LOCATED_BLOCKS` and `VERIFY_OWN_STRATUM_BLOCKS` (stratum 8):
  section 03 gets `data-verify-stratum="8"` and every total row `data-verify-figure="landed-total"`. The census
  check `landed` reads it, so editions built before it are skipped. No visual change.
- Tests: `tests/test_verify_landed.py` (fixture `origins_costed_edition.html`, rendered by the product from
  `tests/fixtures/assumptions_complete`), locator, census and accuracy-page updates.

## Unreleased — accuracy stratum 10: SAFEX soybean JSE MTM vs the JSE's dated MTM file (AL10 #650, 2026-12-08)

- **Re-scope (owner, 2026-12-08).** #650 was written for Grain SA's last-traded table, but since #706 the South
  Africa price block shows the JSE's own MTM. Measured over 59 sessions, Grain SA's last trade equalled the JSE MTM
  of the same contract on 9 (median |Δ| 7 ZAR/MT, max 270), so the stratum now grades the displayed JSE MTM against
  the JSE's dated archive file `AGR<MMDD>.xls`. Grain SA is out of stratum 10.
- **What.** `verify/jse_mtm.py` (`python -m verify jse-mtm`, census check `jse-mtm`, retry cap 48 h): exact at
  0 ZAR + display rounding, the verifier's own xls parser, attribution "JSE (SAFEX MTM file)". Identity: the
  headline month (largest open interest), the file's own session header, and the "JSE MTM" label. A carried-forward
  mark re-stamped with a later date is a metadata fail; a missing file is `not yet published` until 17:00
  Johannesburg + 24 h, then a wrong date (when the previous mark matches) or `not checked` (stale). USD/MT sizing
  uses the verifier's own ECB ZAR cross.
- **Product.** `("south_africa", "price")` joins `VERIFY_LOCATED_BLOCKS` and the new
  `config.VERIFY_OWN_STRATUM_BLOCKS` (stratum 10). The availability basket is unchanged (owner, 2026-12-08):
  a block outside it is located only when a registered census check reads it, as its own stratum or as
  the legs a located FX rate moves (#647). The accuracy ledger's stratum-10 row reads
  "SAFEX soybean JSE MTM (ZAR/MT)".
- **Live.** 2026-12-08, the live Pages edition with AL10's locators added: pass, 9,387.00 vs AGR1207.xls MAR27 9387.
- Tests: `tests/test_verify_jse_mtm.py` (23), census, ci_verify, locator and accuracy-page updates.

## Unreleased — accuracy stratum 4: MAGyP official FOB vs the DINEM circular (AL6 #645, 2026-12-08)

- **What.** `verify/magyp.py` (`python -m verify magyp`, census check `magyp`) grades each located MAGyP leg
  on Argentina's block 01 (soybeans, soy oil, meal, crude sunflower oil) against MAGyP's DINEM HTML circular
  of the displayed date, read by `verify/dinem.py` — a different document from Layer 21's JSON web service.
  Exact at 0 USD/MT (whole dollars): 1 USD/MT is material on beans and meal (0.5), not on the oil legs (1.5).
- **Identity.** Date (the circular's own number and date; a neighbouring circular's value is a wrong date),
  band (a band the circular does not print, or a value from another band, is a metadata fail), product
  position code (the verifier's own NCM + bulk line; a bagged or refined line's value is a metadata fail).
  A match with another row or circular names the cause only when the delta is material on its own; a date
  between two consecutively numbered circulars is a wrong date.
- **Availability.** A circular DINEM has not posted (past the index, inside a numbering gap, or listed with
  an empty page) is `not yet published`, never a discrepancy; the census retries it for 72 h from the
  edition's publication, then the record stands.
- **Locator.** `("argentina", "price")` joins `config.VERIFY_LOCATED_BLOCKS`: each leg card carries
  `data-verify-leg`.
- **Live.** 2026-12-08, against circular 2115 of 2026-12-07: 4 of 4 legs pass.
- Tests: `tests/test_verify_magyp.py` (17), census, ci_verify (72 h cap) and locator additions.

## Unreleased — public accuracy ledger page, accuracy.html (AL2 #641, 2026-12-08)

- **What.** `accuracy.html`, a third dim nav utility beside Briefing and How to read, rendered from the
  committed verification records (`verification/records/`) alone: 01 Summary · 02 Strata · 03 Discrepancies ·
  04 Samples · 05 Tolerance changes · 06 Method. The census's weekly ledger edition `L-YYYY-MM-DD-n`, the
  latest pass `P-YYYY-MM-DD-n` and its records sha256 in the masthead, every past pass and edition indexed. Per-stratum 13-week counts and a 95 % failure-rate bound over
  sessions. "Regime lapsed" after 2 × the 7-day cadence; "No verification pass has run yet." before any.
  Headline section 12 gains a one-line pointer.
- **Pills.** A separate verification pill set (pass / explained / unexplained / unverifiable / not yet
  published / not checked) in the How to read key. DESIGN.md decision row: the spec's default, owner
  approved 2026-12-08.
- **No withholding.** Owner rule 2026-12-01 supersedes the spec's withheld-value caption: every value is
  shown with its verifying publisher's attribution.
- **Gate.** The page is a promotion-contract URL (and so in the public smoke); records it cannot
  read render "ledger refused: <reason>" (owner 2026-12-08), which promotion passes so the site still
  deploys; the build logs an error and a GitHub Actions `::error` annotation. A failing check never fails
  promotion.
- Tests: `tests/test_accuracy_page.py` (21, driven by the AL1 CLI's own records), wayfinding, render and
  promotion additions.

## Unreleased — opportunity wanted side read from the detection (#697, 2026-12-03)

- **Bug.** `scoring._wanted_side` picked the buyer side by a rule-name list, so a
  stronger-currency `currency_shift` row (its detection wants a **buyer**) was scored on its
  sellers: 40–100 for a side it does not need. The page's "find a buyer / seller" label
  read the same function, so it said "find a seller".
- **Fix.** `Opportunity.role_wanted` is required and carried from `Detection`; scoring and
  the page label read it. No rule-name list remains. A side other than buyer or seller is
  refused at construction.
- **Archive.** Every archived row (178, 2026-08-18 → 2026-12-02) keeps its score: all 13
  `currency_shift` rows are weaker-currency (seller under both methods) and every other
  rule's detection side equals the old list. `OPPORTUNITY_METHOD_VERSION` 1.1.0 → 1.2.0,
  because a stronger-currency row now scores differently.
- Tests: scoring (detection → candidate → score), page (label + score), domain (refusal).

## Unreleased — US crush pace: NASS Fats & Oils (Layer 39) and hand-entered NOPA (#708, 2026-12-02)

- **Research.** No public, keyless, parseable NOPA source exists (`research/2026-12-02-issue-708-nopa-crush-source.md`):
  NOPA's report is sold through LSEG/Refinitiv, and press copies are prose that disagreed on September 2026.
- **Layer 39, NASS Fats & Oils.** Every US crusher's monthly soybean crush, oil and meal output and crude oil
  stocks, keyless. NASS's own release calendar (ICS) picks the zip, and the file's printed release date must
  match it. Stored as printed (short tons, thousand lb) through `pipeline/units.py`. `(D)` is NULL plus a
  `withheld` flag, never 0. Budget 95 days on `month_end`.
- **NOPA, hand-entered.** `data/reference/nopa/releases.csv` (bushels, pounds, source URL), validated against
  NOPA's published calendar. A release that is out and not entered is named missing, never filled.
- **Workstation.** New section 05 "US crush pace" after the board crush: NASS labelled "NASS, all US
  crushers" with release dates and derived bushels and oil yield, NOPA in its own card. The calendar's
  NASS and NOPA rows link to the stored value.
- **Fix.** `NOPA_URL` moved to `nopa.org/s/…` (the WordPress path 404s since the site moved to Squarespace).

## Unreleased — licence gates removed (#705, docs #709, 2026-12-02)

Owner rule 2026-12-01: licensing never gates, hides or caveats data. Attribution lines and
software licences stay.

- **Comex Stat unit value.** `COMEXSTAT_PUBLISH_UNIT_VALUE`, the feed's `unit_value_gate` and its
  withheld note are deleted; every block-07 row prints `Unit value, USD/MT` with its trend and the
  "average … not a price" caveat. The globe's Comex Stat note no longer says "withheld".
- **AgRural BRL quote.** A new `AgRural soybean` card shows the raw R$ BRL/MT print with its own date,
  beside the USD and basis cards (`agrural_soy_brl` / `agrural_soy_date`).
- **Verifier withholding.** `verify/licence.py` is gone: every accuracy record keeps `displayed_value`
  and `source_value`. `verify/publishers.py` holds only each publisher's attribution line; an unknown
  publisher still fails with `RecordError`.
- **AFEX reason.** The Nigeria price leg's withdrawal reason no longer cites AFEX's terms; it names the
  switch (`config.AFEX_PUBLISH_RAW`), which stays on.
- **Docs (#709).** Licence-risk wording dropped from README (SEA/SOPA † footnote, which was false since
  2026-10-21, and the AFEX ‡ caveat), `LAYERS.md` (SAGIS, AFEX, Agmarknet) and `ARCHITECTURE.md`
  (SEA/SOPA). The capability table's globe row moves to operationally verified (world-edition run
  46817227046, deploy run 46819351502); README's deploy diagram counts 15 pages.
- **Tests.** `tests/test_brazil_export_flows.py`, `tests/test_agrural_brl_quote.py` and
  `tests/test_verify_record.py` pin the open state in place of the gates.

## Unreleased — globe perf, assets and the last visual gaps (Fix E, 2026-12-02)

- **Plotly self-hosted (M15).** The scan loads a partial Plotly bundle (`assets/plotly-finance-2.35.0.min.js`,
  1.1 MB, MIT, in `PUBLISHED_ASSETS` with `LICENSE.plotly`) instead of the 4.6 MB CDN build; market
  pages, which draw no Plotly figure, load none. Served bytes: scan 1.46 MB → 554 KB, each market page
  ~1.40 MB → ~130 KB, globe 2.87 MB → 1.80 MB. `tests/test_plotly_bundle.py` pins every `go.X` trace
  used to a trace the bundle registers.
- **Globe DOM on demand (M17).** Closed `<details>` bodies are parked as HTML and restored on open;
  a closed room's body is emptied; `facilities.json` and `news.json` load when the reader gets near
  them; the finder's datalist builds on first focus. Elements after one full scroll 4,592 → 2,526.
  Real Earth draws no transparent polygon sides. Throttled phone scroll (390 px, 4× CPU) 27.5 → 46.3 fps,
  frames over 50 ms 12–18 → 4.
- **Textures.** Earth colour and bump maps are WebP (blue marble 674 KB, topology 70 KB); the colour map
  is preloaded from the head and the bump map waits for it.
- **Cheapest-landed labels.** HTML tags placed clear of the route, the card and each other; readable at
  1440, 1024 and 390.
- **Share card.** `assets/og-globe.png` (1200×630, a real-Earth render, no numbers or dates) is the
  globe page's `og:image` / `twitter:image`; `scripts/render_og_card.py` re-renders it. `config.SITE_URL`
  (`MIRROR_SITE_URL` overrides) makes the URL absolute.
- **Origin label.** A room's weather pin outside the market's own ground reads "origin supplying
  <market>" (Paraguay in the Argentina room), derived by point-in-polygon, not a country list.

## Unreleased — globe-first polish from the E2 QA audit, integrated (2026-12-01)

The four fix clusters of the E2 globe-first audit (`/tmp/e2/FINDINGS.md`: 5 severe, 17 major,
17 minor), E1's end-to-end fixes and BCB PTAX (#711), merged into PR #704 and tied together.

- **Globe (cluster A).** Real Earth is the default view, the drawn globe is `?earth=drawn`; story
  and room cards are opaque paper; one brand and one edition line (the site's masthead); rooms and
  the ladder link through to market pages and the scan (S3); `#country=EU` and names open rooms (S4).
- **Data (cluster D).** Currencies in one convention, home currency per USD, with signed moves and
  their direction in words; a Yahoo snapshot's one-session move is withheld with its reason (S1/S2).
  EUR/USD from the ECB (Layer 7) feeds Europe's block 05 and MATIF's USD/MT on the same session
  (M10). The globe's layer health is restamped at site time from the scan's own grading (S5).
  Landed and cyclone room data (M2, M12).
- **Site (cluster C).** Nav groups wrap whole (M7); AA dim and warning tokens (M9); "awaiting
  print" inside a leg's normal gap (M13); one name, the Morning Scan (m10); the briefing in house
  type (M11); meta description, share card and inline SVG favicon on every page (M14); print CSS.
- **Mods (cluster B).** A room lists only its own ports' cyclone check, linked legs behind a closed
  disclosure (M12); landed pins rank or say why (M2); facilities cite OpenStreetMap (m3).
- **Integration.**
  - The globe page takes its meta description from `_base` again.
  - Rooms: no global "no storm threatens New Orleans" line (the cyclone check covers it); the EU
    card prints its withheld basis reason once (m15); an import-origin weather pin reads "origin
    supplying China" (M12).
  - **The EU member list lives in `config.MARKETS["europe"]["region"]`** (invariant 5), validated by
    `app.markets`; `world.json` carries it as `country_regions`; `Market.map_country` replaces
    `export_world`'s market→country table.
  - Every market page links back to its room (`index.html#country=XX`, Europe `#country=EU`). The
    promotion contract reads `#country=XX` on the globe as a route, not an element id, and fails a
    code the registry does not know (`dead globe room`).
  - The site's front page drops the intraday strip (`data-standalone` in `world/index.html`), so
    nothing there requests `data/intraday.json`; the Mac standalone feed is unchanged.
  - #711 follow-ups: the globe's currency `rate_kind`, the intraday feed and the overnight note read
    `config.FX_REFERENCE_PAIRS` (BRL = "BCB PTAX closing rate (venda)", one-session move shipped;
    EUR/USD = "ECB euro reference rate", not a cross); a move the block could not compute ships n/a
    with its reason;
    the Layer 7 label names BCB PTAX; `verify/tolerances.json`'s BRL notes name PTAX (values unchanged).

Tests: `tests/test_market_regions.py`, `tests/test_world_front_links.py` (+2),
`tests/test_world_page.py` (intraday), `world/tests/test_edition_views.py` (regions, PTAX label).

## Unreleased — E1 end-to-end run of the world edition: four fixes (2026-12-01)

A local run of `world-edition.yml`'s build job on the real R2 seed (green, 24/25 mods)
found four ways the first CI runs could go wrong.

- **EU mod time budgets.** EC TAXUD answered 45 s timeouts and HTTP 500s; with 6–8 tries per call
  `export_eu` ran 851 s of `world.build`'s 900 s, and a mod killed at 900 s loses every section.
  Each section now has its own budget (fx 90 + prices 150 + imports 180 + eudr 90 = 510 s worst
  case); a spent budget is that section's n/a with the source's failure. TAXUD reads time out at
  60 s (it answered 1.3 MB in 36 s) and skip last year once this year failed.
  `world/tests/test_eu_budget.py`.
- **A failed mod shows its recorded reason.** `world/data/edition.json` (state and reason per
  exporter, no timings, build-machine paths cut) is published with the page; `MW.json()` throws
  that reason when a failed mod's file is missing, so the options panel reads "no stored option
  book …" instead of "data/options.json 404". Required by the promotion gate.
- **The smoke proves the globe drew.** Under `--disable-gpu` the front page had no WebGL context
  and the smoke still passed. The world template carries `qa-globe` (`pending` → `drawn` /
  `failed: …`, set by `app.js`), `smoke_site` requires `drawn` on `index.html`, and Chrome runs
  `--use-angle=swiftshader --enable-unsafe-swiftshader` (measured on macOS Chrome 158 and Linux
  Chromium 156 within the unchanged 1500 ms budget). `tests/test_smoke_site_globe.py`.
- **A missing world bundle stops the deploy, never the data.** `deploy-dashboard` and
  `refresh-prices` pull the bundle `continue-on-error`; without it they render and gate every page
  but the globe (`--without-world` in `generate_site`, `refresh_prices`, `smoke_site`; the
  promotion contract and the regression gate take `with_world=False`), so the briefing, the
  history commit and the verified seed are saved as on any night. The Pages upload and deploy
  still require the bundle, and the run goes red. `tests/test_persistence_without_world.py`.

## Unreleased — MATIF rapeseed (Layer 37) becomes a public layer (2026-12-01)

Owner decision 2026-12-01: Layer 37 stops being a private desk layer, the
same move PR #570 made for SEA (32) and SOPA (33).

- **CI runs it.** The `MATIF_PRIVATE_FETCH` switch is gone: its catalog
  entry, `fetchers.matif.is_configured` and the layer's `run_if` are
  removed, so `python main.py` fetches it on every deploy and `--doctor` no
  longer lists it. `main.SCRAPER_LAYER_RUN_IF` stays as an empty mechanism.
- **Its history is exported.** `config.MATIF_PUBLISH = True` puts
  `matif_futures` in `HISTORY_TABLES` keyed `(Date, contract_month)`; the
  deploy workflow writes `data/history/matif_futures.csv` on its next run
  (not this PR). Euronext keeps each delayed file a day, so that CSV is the
  only copy of every past session — and of the FIRDS ISIN cache on a fresh
  runner.
- **`config.PRIVATE_LAYERS = ()`.** The public surfaces (manifest, Layer
  Freshness, masthead, MCP freshness) show the layer like any public one,
  and `mirror_mcp` serves `matif_futures` instead of refusing a database
  that holds its rows. The private-layer mechanism stays, tested with a
  synthetic member.
- **`analysis.matif_curve`** answers while the flag is True and withholds if
  it is flipped back (the old rule was the inverse).
- **The R2 seed carries it.** `pipeline/db_snapshot.py` no longer refuses a
  snapshot holding `matif_futures` rows (it would have stalled the seed on
  the first CI run that fetched the layer).
- **Units unchanged.** EUR/t only: no same-day EUR/USD is stored, so no page
  converts it (invariant 7). The Europe basis block's absent reason now says
  that, instead of a licence line.

Tests: `tests/test_matif_private_gate.py` → `tests/test_matif_public_layer.py`
(public contract: no switch, CI history export with a dated freshness row,
MCP serves rows, curve flag). Live check 2026-12-01 from a desk Mac: five ECO
months for session 2026-11-30.

## Unreleased — BRL converts at the BCB PTAX closing rate, not a Yahoo snapshot (2026-12-01)

**#701** ("Yahoo daily FX close"). Yahoo's `BRLUSD=X` daily "close" sits near
the London-day open: on 27 Nov 2026 it read 5.650 BRL per USD against the BCB
PTAX 5.5430 (1.9 % off), and over 27→30 Nov it moved +1.64 % BRL stronger
while PTAX moved 0.13 % weaker. Every Brazil leg on the site converts at this
rate, so the error was a landed-cost error, not just a wrong FX cell.

- **Layer 7 reads BRL/USD from BCB PTAX** (`fetchers/bcb_ptax.py`, the keyless
  Olinda `CotacaoDolarPeriodo` service): Close = 1 / PTAX venda, one closing
  bulletin per Brazilian business day, no Yahoo fallback. The bulletin is final
  when published (~13:00 BRT), so it takes no London-day guard; before it, the
  pair ends at D−1. A holiday has no row and nothing is carried forward.
- **Chosen in config, not in code**: `config.FX_BCB_PTAX_PAIRS`, and
  `config.FX_REFERENCE_PAIRS` (ECB + PTAX pairs → label) is the one list of
  pairs whose stored close is an official reference rather than a feed
  snapshot. The store's holiday eviction, `trust.read_path.V1_SOURCE_DIFFERS`
  and `scripts/reconcile_fx.py` read it.
- **Hard-fails on a malformed answer** (`PtaxShapeError`: not JSON, missing
  field, non-positive rate, compra above venda, weekend or future date, two
  different rates for one day, an empty answer over the window — the API answers
  an ISO-formatted date with HTTP 200 and `[]`). BRL is then withheld and the
  layer names the missing key.
- **No mixed series**: the PTAX window always reaches back to 2003-12-01
  (Yahoo's first BRL bar), so a seeded `1mo` run still replaces every
  Yahoo-era BRL row, and the first save evicts the Yahoo rows on Brazilian
  holidays.
- **Trusted path**: `fx-brl-usd` still ingests Yahoo, so its cutover is now
  refused and its reconciliation is reported "not compared: v1 source differs".
  Two reconcile tests that used BRL as their graded pair now use ZAR.
- **Run states**: a weekday with no bulletin logs "not yet published" before
  18:00 BRT and "no_publication" (a holiday) after; neither fails the layer,
  and the pair keeps its last bulletin for `align_fx` to label or withhold.
- **Not in this PR** (`world/` is PR #704's): the globe's
  `currency_quote(snapshot_feed=…)` still withholds BRL's one-session move.
  The follow-up is to test `pair not in config.FX_REFERENCE_PAIRS` and take
  `rate_kind` from `FX_REFERENCE_PAIRS[pair]` (today it hard-codes "ECB
  reference rate" for every non-snapshot pair); `world/mods/export_intraday.py`
  likewise labels BRL "Yahoo BRLUSD=X daily bar".

Tests: `tests/test_bcb_ptax.py` (27, network-free: live 23 Nov–1 Dec values,
traps, wiring, the A1 rule over PTAX dates), `tests/test_store.py`,
`tests/test_trust_read_path.py`, `tests/test_reconcile_fx.py`,
`tests/test_settlement_guard.py`.

## Unreleased — opportunity board: #675 review follow-ups (2026-11-29)

**#682**, from the independent review of PR #675 (#672).

- **A crush margin keeps its id when its level flips.** The detector takes
  the gross margin when it is ok and the board otherwise; gross names the
  crushers' country as its destination, the board names none (#672), so the
  identity flipped between `crush_margin|beans|-|country:br|-` and
  `crush_margin|beans|-|-|-|subject:br` — a new id, a reset first-seen date, an
  orphaned desk record and a "stopped detecting" row on every flip. Crush
  detections now set `Detection.identity_by_subject`, and are keyed
  `crush_margin|beans|-|-|-|subject:<iso>` at every level. Live ids are
  unchanged: the archived CBOT (board) and Argentina (administered) rows
  already carry those keys since #675, and no Brazil or Dalian crush appears
  in `opportunity_detections`; a future one is minted under the subject key.
- **A desk-promoted signal is scored on its promoted rung.** Score cards were
  built before `workflow.attach`, so a signal the desk marked `contacted` (a
  proposed trade) still printed "n/a · composite withheld: a market signal …"
  and its signal gap. The engine now re-scores and re-ranks the private set
  after `attach`; `attach` clears `signal_gap` above the signal rung, and
  `Opportunity` refuses a `signal_gap` on any non-signal rung, desk-touched or
  not. The archive still holds the detector's (pre-attach) card. A signal the
  desk is only reviewing keeps its withheld composite, its reason and its gap.
  A promoted signal whose desk record has no `next_action` no longer shows
  the detector's "Not a lead until it names a place …"; it says the desk
  marked it, that no `next_action` is recorded, and where to add one.
  `engine.ScoredOpportunity` now refuses a live card that disagrees with its
  rung (withheld on a non-signal, printed on a signal); expired rows keep
  their last card and are exempt.
- **FX buyer gap text.** An origin-only detection wanting a buyer (a stronger
  real or peso) said "no buyer candidate for Brazil". It now names the
  missing end: "no buyer candidate: it names no destination … name the
  destination for beans from Brazil". The mirror case (destination-only,
  wanting a seller) says the same of the origin.
- **Review nits.** A `Detection` whose `role_wanted` is neither buyer nor
  seller raises (every rule read "not a buyer" as "a seller"). A `ScoreCard`
  with a blank `withheld_reason` raises. The opportunities headline carries
  `top_score_withheld_reason`, so a `None` `top_score` from a withheld top
  row is told apart from an empty board. The crush detector classifies its
  legs once (`_MarginBasis`: traded / administered / board) instead of
  passing `board=` and `is_board=`/`is_administered=` side by side, checked
  in opposite orders; a board crush with a decreed leg now raises. The FX
  origin's `psd_country` naming is pinned by a test where it differs from the
  market's `name`.

Tests: `tests/test_opportunity_registry.py` (engine run across a gross →
board → gross flip, every detector clean), `tests/test_opportunities_page.py`
(contacted vs reviewing crush signal through the private render, desk
next action, headline top score), `tests/test_opportunity_rules.py` (both
one-ended gap texts, role refusal), `tests/test_opportunity_scoring.py`
(blank reason, card/rung agreement), `tests/test_opportunity_signals.py`
(psd_country origin, mixed board/decreed legs).

## Unreleased — curve reading names its pair; legacy analyser retired (2026-11-26)

**#671**, from the Codex audit 2026-11-26. On session 2026-11-25 the bean
strip was in carry Jan→Jul (+8.25¢) with only Aug lower, and the briefing
printed "Soybeans curve in backwardation, front–next −0.9%" — "nearby supply
tight relative to deferred". `analysis/forward_curve.py` took last *fetched*
month minus first, labelled it "front–next" and classified by that sign alone.
It is deleted; the briefing drivers, section 14, the snapshot and the headline
forward-curve block now read `analysis.futures.curve` (through the new
`analysis/futures/stored_curves.py`) — the module the workstation already used.

- **Every curve sentence names its pair**: `CalendarSpread.sentence()` →
  `ZSF27 1243.25 / ZSH27 1244.25: Mar +1.00 cents/bu (+0.37 USD/MT) over Jan,
  session 2026-11-25`. Cross-session legs print both prices and "spread not
  struck" (invariant 8). Units come from `pipeline.units.unit_key_label`.
- **Structure is pair-wise**: `contango`/`backwardation` only when every
  consecutive pair agrees, else `nearby carry` / `nearby inversion` / `mixed`;
  `mild contango`/`mild backwardation` are gone. `CurveAnalysis.reading` locates
  each run by month; `is_inverted` now means the *nearby* pair is inverted.
- **Workstation alert** names each inverted pair and the nearby pair; it tells
  a stored position it is unpaid only when a supplied `carry_window`'s own pair
  is inverted (no desk carry period exists today, so it never does), gross of
  storage and financing.
- **Steep-carry driver** now fires on the nearby pair's annualised carry
  (`config.CURVE_STEEP_CARRY_ANNUALISED_PCT` = 5.0) for a strip in carry along
  every pair, replacing the 5% first-vs-last test.
- **Snapshot schema v6**: `forward_curve` archives the one-session legs only
  (components, per the snapshot rule) — the reading is re-derived from them;
  v1–v5 `spread`/`spread_pct`/`structure` are not comparable.
- Headline block 06 cards are Structure / Front / Next / Nearby spread, with
  the named-pair sentence and the located reading as captions.
- The workstation header chip was a front-to-back slope (−0.60 USD/MT per
  month on the 2026-11-25 strip, beside a nearby pair in carry); it is now the
  nearby pair's carry per month, named. `CurveAnalysis.slope_per_month_usd_mt`
  is removed.
- `test_net_inverted_curve_is_backwardation_even_with_up_moves` is replaced,
  not made to pass: it pinned the defect (a four-up, one-down strip as
  backwardation). Its replacement regression is the real 2026-11-25 strip
  (`tests/test_curve_named_pair_671.py`, `tests/test_futures_curve.py`).

## Unreleased — opportunity board: a crush with no physical lane is a market signal, not a lead (2026-11-26)

**#672**, from the Codex audit of 2026-11-26 (finding 4). A live 68.30 USD/MT
CBOT **board** crush scored 83.9 as a *lead* with destination "CBOT":
`crush_margin_detections` built `country_port(iso, market["name"])`, and for
CBOT and Dalian the market's name is the pricing venue. Now:

- The crush detector names a destination only for a physical, non-administered
  margin — the crushers' country by its `psd_country` name. A board crush (three
  futures contracts) and an administered one (three decreed values) carry
  `destination=None` and a `lane_absent_reason`. The margin, its venue and its
  contracts are unchanged.
- One shared rule in `rules.ladder_for`: a detection naming neither a physical
  origin nor a destination is a `market_signal`, whoever could be called. A
  lane-less `Detection` without a reason raises.
- Every detected market signal carries `Opportunity.signal_gap` — the single
  missing fact that would make it a lead ("no physical destination: … name a
  crusher or import port", "no buyer candidate for European Union: research
  one …") — printed on the board card and the detail card; its next action
  names it too.
- A market signal's composite is **withheld** (not capped): the five
  components still print, the board shows "composite withheld", rung-first
  ranking keeps it below every lead, and the archive stores
  `composite_score = NULL` with the reason in `score_json`.
- A lane-less detection's identity is scoped by its signal's `subject`
  (`identity_key(..., subject=...)`, appended only then): without it a CBOT
  and a Dalian board crush both keyed `crush_margin|beans|-|-|-` and one was
  collapsed away. Every lane's identity is byte-identical.
- The board crush's why-now no longer says "a crusher earning that has room
  to bid up for beans"; it says it is a paper margin on three contracts. The
  FX detector names its origin by `psd_country`, never the market's `name`.
- `OPPORTUNITY_METHOD_VERSION` 1.0.0 → 1.1.0. Board and administered crush
  rows' identities change (destination key gone, subject added), so they
  re-detect under new ids and the old ones list once as "stopped detecting".

Out of scope: outcome tracking of leads → quotes/decisions (needs a trial
buyer, A15/A12). Tests: new detector, rules, scoring/rank regression and page
tests in the four `tests/test_opportunit*` files.

## Unreleased — Layer 37: MATIF rapeseed delayed trades, private desk edition only (2026-11-05)

Owner decision 2026-11-05 ("ingest MATIF delayed settlements, private
edition only"). What is free, keyless and machine-readable is Euronext's
MiFIR delayed trade file plus ESMA FIRDS for the instrument map — trades,
not settlements; the DSP sits on a terms-protected route and is not fetched
(`research/2026-11-05-matif-rapeseed-source.md`). New `fetchers/matif.py`
stores one finished Paris session per delivery month of on-book ECO trades
in EUR/t as `board_last_traded`; `analysis/matif_curve.py` prints the curve
to the desk or `data/workspace/`. The licence gate `config.MATIF_PUBLISH =
False` is enforced by `tests/test_matif_private_gate.py`: no history export,
no builder reads it, the layer runs only where `MATIF_PRIVATE_FETCH` is set
(never CI), and `mirror_mcp` now refuses a database whose private-layer
table *holds rows* (an empty schema-created table no longer refuses — the
old rule would have stopped the server on every database this schema
builds). `pipeline.reliability.dead_layers` no longer calls a streak made
only of `skipped_unconfigured` a dead source. `_run_scraper_layer` gained
the DictLayer `run_if`/`skip_msg` pair. Roster 41 layers / 37 groups.

## Unreleased — failed briefing blocks are relayed, not left in the log (2026-10-19)

**B45 #562**, from the review of PR #561 (#558). A block named in the
snapshot's `failed_blocks` left the edition built with that block withheld
and told only the deploy log: `ci_layer_alert.py` runs before the briefing is
built and `ci_deploy_alert.py` means "not promoted". New
`scripts/ci_briefing_blocks.py`, the deploy step "Relay failed briefing
blocks" after "Export history after briefing" (main runs,
`continue-on-error` like the other relays): one `::warning::` annotation per
failed block, and a rolling `ci-briefing-blocks` issue — opened on the first
failing run, commented only when the failed set changes, closed by a run
whose snapshot says `failed_blocks == {}`. It reads the row this run archived
in the runner DB (`generated_at` at or after `PIPELINE_STARTED_AT`); "before"
is the set the open issue last named, via a marker, since deploys run on
every push to `main` and a same-day re-run replaces the row. A run that
archived no row is a failure on the same issue, `(no briefing archived)`: the
orchestrator swallows a whole-snapshot or save failure, so the missing row is
its only trace; a later run that archives a row clears it. A pre-v4 snapshot
without the key (never recorded) leaves the issue untouched with an
annotation — not reported as clean (invariant 2); a v4+ snapshot without the
key raises; an unparseable issue marker reads as nothing on record.
Tests: `tests/test_ci_briefing_blocks.py`, 29 cases over a fixture snapshot
in a temp DB with `gh` stubbed. The workflow step itself is verifiable only
on the first `main` deploy after merge.

## Unreleased — the briefing snapshot withholds an all-sailed Argentina spot (2026-10-19)

**B44 #560**, found by the review of PR #561 (#558). B41 #550 made
`analysis.origins.sources.nearest_open_window` the one rule for a windowed
session's price, but `snapshot._argentina_fob_product` still took
`min(nearest_window_key)`, whose all-sailed fallback is the latest-ending band —
so on a session whose every MAGyP band had ended the archive would file a
sailed quote as that day's spot (invariant 11). The snapshot now uses the rule:
an open session is unchanged; an all-sailed product archives
`{date, withheld: "all_sailed", reason, curve}` — no `spot_*` keys, no fallback to an
older session, the curve kept whole because its bands are real prints. Shape
follows `crush_spread`'s `{withheld, reason}` — `withheld` is a code, named
after the rule's `all_sailed_reason`; it is withheld, not failed, so it
is not named in `failed_blocks`. `SCHEMA_VERSION` 4 → 5: a v1–v4 row may hold a
sailed band as its spot. Readers checked: `scripts/backfill_brazil_spot` reads
only `brazil_basis`, `pipeline.query.read_briefing` decodes generically, and
`read_briefings` and the history CSV round-trip pass the JSON through as text;
nothing reads `argentina_fob` back out of the archive. Latent: 0/1848 stored product-sessions are
all-sailed (#557's replay). Tests: `test_argentina_fob_all_sailed_session_archives_no_spot_and_its_reason`
(new), the open-session spot test asserts no `withheld`/`reason`, and
`test_the_archive_reader_works_on_old_and_new_rows` runs on v3, v4 and v5 rows
through both readers.

## Unreleased — a failed briefing snapshot block is named, not emptied (2026-10-19)

**B43 #558**, found by the review of PR #554 (#549). `snapshot._safe` wrapped
every block builder, caught the failure, logged it at **debug** and returned
`{}`/None — so an archived `briefings` row could not tell a block that raised
from one whose source published nothing (invariant 1). `_safe` now logs at
warning and records `{block: "ExceptionType: message"}` in a new top-level
`failed_blocks` (dotted for nested blocks: `seasonal.Soybeans`,
`brazil_basis.cepea_parana`, `argentina_fob.Soybeans`); `{}` means nothing
raised. `SCHEMA_VERSION` 3 → 4: a v1–v3 row has no key, meaning "never
recorded", not "none failed" (invariant 2). Surfaced to the operator by the
warning in the deploy log and by the archived row; no new rendering, signal
or manifest field. The Argentina block now builds each product under its own
`_safe`, so two rows for one band withhold only that product (as
`crush_spread` withholds only itself) instead of the whole block. Two related
hidden failures closed: the briefing FOB board's Argentina leg withholds with
a reason on two rows for its band instead of taking the first row, and a
leg whose loader raised is printed as `withheld — failed (<reason>)` and
logged at warning instead of dropped at debug; `parse_magyp_window` returns
None for an unreadable `ship_to` instead of a single-month band (every
caller already treats None as unreadable). Both surfaces read a NaN `ship_to` the same way — unreadable — so the board
no longer prices it as a one-month band. Every reason (archived, printed and
logged) comes from `analysis.briefing.failures.failure_reason`: exception type
plus the message's first line, cut before the first path-like token and capped
at 120 characters, because `briefings.csv` and the briefing text are
published. Latent: 0/8514 stored MAGyP rows
have an unreadable band or a duplicate band; no block raises on an empty DB.
Tests: fourteen new (`test_snapshot`: raising builder → entry + warning, nested
dotted name, no leak between snapshots, archive reader on v3 and v4 rows,
Argentina per-product withhold, NaN `ship_to` withhold, four `failure_reason`
cases; `test_window_headlines`: FOB-board duplicate-band withhold, failed leg
named, NaN band end withheld, printed reason carries no path),
the empty-DB skeleton asserts `failed_blocks == {}`, and
`test_magyp_unreadable_bounds_are_none` gains three unreadable-end cases (NaN included).

## Unreleased — the layer run record is byte-append-only (2026-10-19)

**B42 #555**, found by A22 #551. `pipeline.layer_runs._append_csv` read the
existing `layer_runs.csv` / `layer_alerts.csv` body in universal-newline mode
(CRLF → LF) and wrote new rows through `csv.writer`'s CRLF default, so every
record commit rewrote the previous block's endings: 85ba758 showed
`78 +, 39 −` for a 39-row append, indistinguishable in git from a rewritten
row. The body is now copied with `newline=""` (bytes pass through unchanged)
and new rows are LF (`RECORD_LINE_ENDING`). Row content was never affected
and `read_runs()` / the reliability figures read both endings identically.
The committed mixed-ending file is not rewritten (data/history/ is
deploy-only); from the next record commit on, `git diff --numstat` shows 0
deletions. Replay on a copy of the committed record: `39 0` / `1 0`. Tests:
the existing never-rewrites test now compares bytes (it compared
universal-newline text and so could not see the defect); seven new tests —
byte prefix + LF tail for both stores from fresh, mixed-ending and
header-only CRLF seeds (a header-only file is copied, not re-headed), a
fresh store is LF throughout, a body without a final newline only gains
bytes, `git diff --numstat` shows insertions only, and a mixed-ending fixture
reads as the same rows, alerts and reliability figures as its LF twin.

## Unreleased — a session whose every shipment window has sailed is withheld (2026-10-19)

**B41 #550**, from the sixth audit's "repair expired-period selection".
`nearest_window_key` fell back to the latest-ending band when every window a
windowed source (MAGyP, AMS 3147) printed on a session had already ended, so a
quote for a cargo nobody could load became the venue's price and the
loading-month identity reported a roll into the next session's open band. The
one rule is now `analysis.origins.sources.nearest_open_window`: the nearest
open window, or the reason `every shipment window printed on <session> had
ended by that session`. `SessionWindows.on` applies it and `_read_prints`
withholds such a session like one the venue did not print — no price, no roll.
Block 01 names a withheld session newer than the print it shows (one
`.caption`); the briefing's FOB board withholds the leg with the reason;
`shared_crush_band` leads only with open bean bands and never returns a shared
period that ended before the session (it could, with an open bean band).
Latent: 0 all-sailed sessions in stored history (0/1848 MAGyP product-sessions,
0/4546 Gulf), and 0/462 crush results change on replay. Tests: the pinned
fallback test is inverted; six new tests (session withheld, sailed-then-open
→ no roll and no inherited price, newest-withheld note, briefing withhold, two
crush-band cases); three `test_market_blocks` fixtures that seeded a fixed
2026-08 band on today's session — passing only through the fallback — now seed
an open band.

## Unreleased — MAGyP prints compared by loading month (2026-10-19)

**B39 #540**, decided by A20 #536. The nearest open MAGyP band flips
`2026-09` ↔ `2026-09..2026-10` as the circular re-cuts its curve, and every
cross-session surface keyed on the exact band, so beans "rolled" 58 times a
year (median run 2 sessions) and most day-over-day moves were withheld.
`SessionWindows.identity` is now the chosen band's **loading month**
(`ShipmentWindow.loading_month`, start month); band selection is unchanged.
A band change inside the month is like-for-like — the move shows, with
`band Sep → Sep–Oct, same loading month`; a change of month is a roll — the
move is withheld with `loading month rolled Sep → Oct — no like-for-like
change`. One selector for block 01 (moves, signal run), the ledger (move,
range band, drill-down breaks + new band-change ticks), block 04's history
label, the headline ledger and the briefing's FOB board; labels read
`Sep loading (band Sep–Oct 2026)`. The key is venue-neutral, so AMS's
Gulf slot keys on its loading month too and stays on its named contract
(#512): its month changes still roll, but its switches inside a month
(Current ↔ a half-month slot, which AMS prints on one day at different
prices) are now band changes, shown with the note — 59 of 139 exact-slot
changes on Gulf soybeans since 2020-08 (rolls 139 → 80), flagged on #540 for
the owner since A20's like-for-like evidence was measured on MAGyP. The crush range keys on the loading month of B35's three-way shared
period instead of (shared band, bean band), and block 03 names it: `crush for
Oct loading (overlap Oct 2026 of bean Oct / oil Oct / meal Oct–Nov)`.
Retroactive, no stored row changes. Replay over `data/history/argentina_fob.csv`
(462 sessions, 2024-11-01 → 2026-10-16): rolls 114/87/129 → 23 each for
beans/oil/meal (11.8/yr; basis local leg the same), median run 19.5–20
sessions, 0 moves withheld on the 91/64/106 within-month band changes, 23/23
rolls carry the reason; crush key changes 131 → 23. Fixes the "never holds
more than 11 sessions" comment (measured max 21). Tests:
`tests/test_loading_month_identity.py` (the 18–30 Sep 2026 bean circulars
verbatim: one roll, five band changes).
## Unreleased — argentina_fob is keyed on the whole band (2026-10-19)

**B40 #541**, from A20 #536's replay. `argentina_fob` was keyed
`(date, position, ship_from)`, so two bands sharing a start month on one day
(`2026-09` and `2026-09..2026-10`) would `INSERT OR REPLACE` each other and the
history CSV round-trip would keep only the last. The key is now
`(date, position, ship_from, ship_to)` in schema, `save_argentina_fob` and
`HISTORY_TABLES`; `ship_to` is `NOT NULL` (a NULL key part never matches
itself, so a replace would become a duplicate) and a blank band end is
rejected at save. `init_database` rebuilds an old-shape table in one
savepoint: every row or none, and a NULL `ship_to` or two rows on one band
raise `MigrationError` with the table untouched — no survivor is picked, no
end month invented. The MAGyP trusted-reconciliation key gains `ship_to` too
(its frame map collapsed same-key rows silently). On the committed
`argentina_fob.csv` (8,514 rows, no blank `ship_to`, no duplicate start-month
triples) both paths — a fresh CI DB seeded from the CSV, and a local old-shape
DB migrated in place — keep 8,514 rows and re-export the CSV byte-identical,
so the deploy commits no diff. Not fixed here: the briefing snapshot's
Argentina `curve` is still a dict keyed by `ship_from` (briefing code, owned
by B39 #540 in parallel) — follow-up #549. Tests: `tests/test_argentina_fob_key.py`; four
fixtures that seeded a NULL `ship_to` now seed `ship_to = ship_from`.

## Unreleased — the Argentina crush band is one all three legs ship (2026-10-19)

**B35 #532**, from the fifth audit. `shared_crush_band` checked oil and meal
each against the bean's band, never against each other: on 2026-07-22 a
Jul–Sep bean took July oil and Aug–Sep meal, two bands sharing no day, and a
margin was printed for a cargo nobody can ship. Oil and meal are now chosen
as a pair: among pairs sharing at least one day with the bean, the one whose
shared period is nearest by the B30 #504 rule (a tie to the nearer oil, then
the nearer meal — never the dearer), the next bean band where none does, the
existing `NO_SHARED_BAND_REASON` where no bean band works. The old pick took
each product's band overlapping the bean most, which favoured wide product
bands and later cargoes; the nearest shared period is the prompt cargo all
three can ship. `CrushBand.window` is now that three-way shared period, not
the bean's band — 2026-07-22 is a July margin on July oil and July meal,
labelled `2026-07`. Both block 03 and the origins crush page read the one
function. A band printed twice at two prices or under two labels on one
session raises. The headline crush range keeps a session only if both its
shared period and its bean band match the level's — the label alone no
longer names the bean quote; B39 #540 re-keys it on the loading month
(A20 #536). Replay over the stored Argentina history (462 sessions):
selections with no three-way intersection 6 → 0; the pick now equals each
leg's own nearest band on all 462; leg values change on 86 sessions (old
non-prompt picks, 1–6 months later than the nearest shared period, the 6
no-intersection sessions among them); 214 labels change (those 86, plus 128
where the legs are unchanged and the label narrows from the bean's band to
the period all three ship). Newest session 2026-10-16 unchanged (`2026-10`;
its range still draws on the same 11 of the last 60 sessions). Tests:
`tests/test_argentina_crush_band.py`.

## Unreleased — Argentina's crush is struck on one shared band (2026-10-19)

**#507**, found while fixing B30 #504. Block 03's generic crush engine built
its `Source` with no `window_scheme`, so each Argentina leg was its mean
across MAGyP's bands — beans over 3, oil over 5, meal over 6 on circular 2081
(483.0 / 1209.4 / 404.33 against the printed 493 / 1200 / 423): a margin on
three means over three horizons. `config.MARKETS["argentina"]["crush"]` now
declares the price descriptor's `window_scheme`/`window_columns` (validated at
load by the same helper as `Source`), `Crush.as_source()` carries them, and
the session is struck on one band all three products share by
`analysis.origins.crush.shared_crush_band` — the origins page's overlap rule,
extracted so both pages read one rule (bean band leads, nearest first by the
B30 rule; each product at the band overlapping it most, a tie to the nearer,
not the dearer). No shared band on the newest session withholds with a reason
rather than falling back to an older session. The headline card's range is
the level's own band's history only — sessions on another band (a roll) or
with none are dropped, the rule B29 #503 keeps for Dalian months — and the
card names its band. Block 03 prints each leg's band ("window 2026-10") and
the margin card names the band it was struck on. Tests:
`tests/test_argentina_crush_band.py`.

## Unreleased — the Dalian crush is one delivery month (2026-10-18)

**B29 #503.** The Dalian crush was struck on akshare's continuous
`B0`/`Y0`/`M0` series, which roll on their own schedules: on 2026-10-16 the
bean leg was B2611 and the products Y2701/M2701, so the CNY 49 "margin" was a
Nov→Jan calendar spread nobody disclosed (V1 #474; same-month Nov +9.1,
Jan −0.5). Layer 9 now also fetches the next five crush months of B/Y/M into
`dce_contract_bars`, and `analysis.futures.crush.strike_month_crush` strikes
one month all three legs list and traded on the newest common session, chosen
by the descriptor's `month_rule` — for Dalian the main contract, the month
whose thinner oil/meal leg holds the most open interest (owner decision), else
withheld with each skipped month named. Block 03, the headline crush card (now
labelled inline, "Jan-27 crush — B2701 / Y2701 / M2701"), its range (that
month's own history), the Origins board level and the briefing DCE line all
read the one call. It is never placeable: both block 03 and the Origins
`CrushResult` say `hedgeable: False`, and the opportunity board keeps a
`LIQUIDITY_UNPROVEN` blocker, until a DCE last-trading-day calendar is
encoded. `compute_dce_crush_margin` is removed. Tests:
`tests/test_dce_month_crush.py`; Dalian fixtures in four suites moved to named
months; the removed function's seven tests go with it.

## Unreleased — one shipment window, named, never a mean of windows (2026-10-18)

**B30 #504**, from V1 #474. The site read every source through one SQL
`AVG(...) GROUP BY key, date`, so Argentina's headline was the mean of
MAGyP's Oct-26 / Nov–Apr / May–Sep bands (483.0 on 2026-10-16; no circular
published it) and the US Gulf leg the mean of six AMS 3147 slots, Current →
Feb, over three CBOT months. A source now declares `window_scheme` +
`window_columns` (`config.MARKETS` argentina price/basis, cbot basis;
validated at load), and `SiteContext` reads it as the **nearest window
still open on the session** — 493.0 "window 2026-10", Gulf "window Current
(prompt)" — with the session's other windows listed under a `<details>`
on the same block. Rows sharing one window (two barge locations) still
average, labelled. A day-over-day move across a window roll is withheld,
not credited to the market. The ledger row, the landed stack's origin
step and the briefing's FOB board name their window too. An unreadable
stored window raises. Tests: 17 new (`tests/test_window_headlines.py`);
one ledger fixture's fake `ship_from` made real. Glossary: "Shipment
window" and "Labelled blend" added to CONTEXT.md as proposals for V4 #477.

## Unreleased — CNY converts at the ECB cross, not a day-old Yahoo print (2026-10-18)

**B25 #495.** Yahoo `CNYUSD=X` is a once-a-day print one business day
behind its label (ECB D−1 median 0.69 bp vs ECB D 5.74 bp). It matches the
Fed H.10 noon rate of D−1 to four decimals on only 263 of 458 bars since
2025, with 2–7-day stale repeats and 121 unmatched, so relabelling it D−1
could not be proven and was not done. Layer 7 now reads CNY/USD from the ECB
euro reference rates (`fetchers/ecb_fx.py`, keyless SDMX, both legs from
one TARGET day) through the same FX guard. No Yahoo fallback: an outage is
a logged missing key and `align_fx` withholds past its cap. The CNY save
evicts stored Yahoo rows on dates the ECB did not publish. The trusted
`fx-cny-usd` contract is still Yahoo: the read switch refuses it and
`reconcile_fx` reports it under `v1_source_differs`. Tests: 18 new.

## Unreleased — a weekend FX row is a live tick, never a close (2026-10-18)

**B26 #496.** At weekends Yahoo appends a live row stamped at the last tick
(`BRLUSD=X` 2026-10-17T09:58:16Z), yfinance floors it to that tick's London
date, and by Sunday the FX guard's clock counted Saturday as a finished
London day — so a single tick was stored as Saturday's FX close (the
2026-10-18 09:20 UTC run did exactly that: `currencies` observed_at
2026-10-17) and `scripts/reconcile_fx.py` resolved its session to a
Saturday. `SessionRule` gains `session_weekdays`; `FX_SESSION` takes
Monday–Friday (`config.FX_SESSION_WEEKDAYS`; two years × ten pairs carry no
other weekend label). v1's guard and the trusted adapter both drop the row;
`save_currency_data` refuses one arriving and purges one already stored in
the cached DB on the pair's next save. The exchange rule is unchanged.
Tests: 10 new (guard, trusted parser, store, reconciler).

**B28 #502 (measurement only).** `scripts/measure_fx_bar_finalisation.py`
samples the four pairs' newest bars at chosen London times (`--at`) into a
gitignored CSV and lists closes that moved (`--summary`), so the FX close
margin can be set from data. The margin itself is unchanged. 4 tests.

## Unreleased — the briefing stops ranking mixed delivery terms (2026-10-18)

**B27 #501.** Three residues of B21 #483. The briefing section that printed
"CROSS-ORIGIN FOB BOARD … Cheapest origin" over a CIF-barge bid, an on-truck
port bid and an official FOB-vessel price is now "CROSS-ORIGIN PORT LEVELS":
each row names its own delivery term inline, and the ranking is withheld
with the reason the origins page uses — no costed path from each term to FOB
vessel. The trust contract for AgRural is renamed "on-truck port bid" with
`price_type` `physical-port-bid` and rule id `coverage.paranagua`; its
dataset key `paranagua-soybean-fob` and the storage key
`Soybean (AgRural Paranaguá FOB)` stay until one deploy-side history
migration moves them together. Stale "Paranaguá FOB" docstrings and fixture
labels fixed. Tests: 4 new (3 briefing, 1 registry).

## Unreleased — the Paranaguá leg is a port bid, not FOB (2026-10-18)

**B21 #483.** AgRural's Paranaguá number is a gross R$/60 kg *Compra* the
page footnotes as "'sobre rodas' portos" — beans on a truck at the terminal
— yet `ORIGIN_LEGS.br_paranagua` called it FOB vessel, so the landed
builder costed the cargo from a rung it never reached. The leg is now
`DAP truck`, labelled "Brazil Paranaguá port bid (on truck)", and
`INCOTERM_BRIDGE_TO_FOB_VESSEL[("DAP", "truck")]` owes an
`origin_port_costs` desk rung (unload, elevation, terminal margin). No
publisher of record prices that gap, so it is lapsed by default and the
Brazil FOB-equivalent and landed cells withhold with the missing-rung
reason until a named owner enters it. Every rendered "Paranaguá FOB" label
(basis block, venue line, ledger leg, briefing basis headline and
cross-origin board, layer roster) now says "port bid"; the stored
commodity key keeps its historical name so `data/history/` continues.
Tests: 8 new; the readiness test and Brazil-basis assertions updated; the
fixture set gains the bridge entry.

## Unreleased — FX bar closes at the London day end (2026-10-18)

**#482 (B20).** Yahoo's `XXXUSD=X` daily bar is a London calendar day —
chart API `exchangeTimezoneName: Europe/London`, regular period 00:00→23:59
London, bars stamped 00:00 London, labelled by yfinance with the London date
— not the 17:00 New York session the FX settlement guard assumed. The guard
kept the bar labelled D from 21:00/22:00 UTC, 1.5–2.5 h before it finished;
freshness stamps show that bar stored before 23:00 UTC on 2026-10-07, 10-14,
10-15 and 10-16. `FX_SESSION` now closes at 00:00 Europe/London on the label
day + 1 (`SessionRule.close_day_offset`), and `latency.domain`'s FX clock
reads the same constants. The 20:07 UTC refresh therefore carries D−1 FX by
design; the FX latency gate moves to the 23:30 UTC slot (lands 01:11–02:38
UTC). No cron time changed. Labels checked against the ECB reference cross:
the ECB fix for D sits inside Yahoo's bar labelled D on 100/100 days for BRL,
ZAR and INR — no one-day shift. Tests: BST and GMT fixtures for the 23:00Z
bar (open at 22:00Z, closed after the London day end), the shared close
between guard and latency clock, and the FX late-start case.

## Unreleased — the partial streak can reset again (2026-10-18)

**#492.** `layer_partial_streak` rides along in `data/history/`, but
`export_history` refused to write an empty or shrinking table — guards
meant for downloaded history. A success run cleared the streak in the DB
and the CSV kept the old row, so every runner re-imported it: #490 counted
19 consecutive partial runs for weather across a full success (true streak
1). `AUTHORITATIVE_STATE_TABLES` now exports verbatim, header-only
included, once `import_history()` has seeded the table in this process;
an un-imported local DB still cannot clobber the committed state. Four
tests; +0 coverage change of note.

## Unreleased — India captcha gate named; the OHLC rule keeps the close (2026-10-13)

**#449 · #447**, the two source discrepancies the 2026-10-13 quality
assessment left open.

*India (#449).* Agmarknet's report API has answered HTTP 400
`TOKEN_OR_CAPTCHA_REQUIRED` to every request since 2026-10-09; the front end
that issues the captcha 403s outside India, as do the old `.aspx` pages and
data.gov.in, so no public path remains for a runner outside India.
`fetchers/mandi.py` now recognises the gate and fails Layer 16 at once with
that reason — one request, no retries — instead of "HTTP 400 after 3
attempts". Nothing is patched: the India leg runs on held history until its
7-day budget withholds it. Re-opening is an owner decision (India-hosted
relay, or a DMI/NIC conversation), recorded on the ticket.

*FX (#447).* The trusted path rejected the ZAR/USD 2026-10-09 revision
because Yahoo served Close < Low; v1 published it; reconciliation diverged.
Measured at `period="max"` across all 20 Layer 1 + 7 tickers: 12,033 of
~124k bars carry a close outside their own range (PYG/USD 52%, NGN/USD
24%, ZS=F 847 — all pre-2012), so propagating REJECT to v1 would have
deleted the series. The rule is split: `ohlc.complete` still REJECTs a
candle missing a field; `ohlc.relationship` is now a WARNING on the range,
the close is kept on both paths (v1 logs the dated bars), and the
daily-move/plausibility rules remain the guard on the close itself.
`scripts/reconcile_fx.py` reports `revision_findings` — pair, session, rules
per flagged revision — so the next divergence reads from the artifact alone.
Tests: both ZAR candles replayed and reconciled; the v1 and trusted
predicates pinned against each other on the same candles.

## Unreleased — `python main.py --doctor` reports API keys and what each one gates (2026-10-07)

**#354**, from the God's Eye View evaluation (pattern: its `npm run doctor`).
Invariant 1 names skipped-unconfigured as its own state, but a missing key
only ever produced a warning scrolling past the top of a 39-layer log, and
`DATA_GOV_IN_API_KEY` sat absent for weeks. `pipeline/doctor.py` prints, with
no fetch and no DB, every catalogued key as set or missing — never its value
— and for a missing one the layers it **skips** (`run_if`-gated, no freshness
row) or **degrades** (un-gated, the empty return grades as `failed`), with a
signup pointer. Exit 1 when a CI-required key is missing; `MARS_API_KEY` is
optional. `config.API_KEY_LAYERS` is now derived from a structured
`config.API_KEY_CATALOG` (the old string omitted Layer 2b from the USDA key).
`tests/test_doctor.py` pins the catalog against the layer roster, the
`run_if` wiring in `main._build_dict_layers`, and the deploy workflow's
secrets, and proves no value reaches the output. The optional persistence of
skipped-unconfigured as a freshness status is not taken here: gating
Layers 2/2b/3 with `run_if` is a `main.py` edit held back while #309 and
#311 edit the same file.
## Unreleased — success means complete and dated; `usable_partial` is the new amber (2026-10-07)

**#309 (B3)**, enforcing the vocabulary A3 **#300** decided. One status axis
gains one word: `success | usable_partial | incomplete | stale | failed |
no_publication | disabled`, defined once in `pipeline/grading.py`. The gate
order in `main._finalize_layer` is deterministic: empty → `failed` /
`no_publication`; below the `LAYER_MIN_KEYS` floor → `incomplete` (recency
not judged); above the floor but past the age budget → `stale`, even when
also partial; fresh and above the floor → `success` only when every catalog
key answered, else `usable_partial`. A 23/24 weather fetch is no longer a
success. `usable_partial` advances `last_success` (`save_freshness` stamps
`{success, usable_partial}`) and is not a hard failure; the shortfall travels
as the status word, the coverage pair and the named missing keys. **Masthead:**
green counts `success` only; `usable_partial` is a distinct amber "N partial"
tally, never folded into green or red (`DESIGN.md` decision). **Alerts:** the
outage issue is unchanged; a separate `ci-catalog-drift` issue names the
missing keys once a layer has been partial for
`config.USABLE_PARTIAL_ESCALATION_RUNS` (3) consecutive runs — the streak is
the new `layer_partial_streak` table, written on every freshness write and
round-tripped through `data/history/` so an ephemeral runner can count to
three. **Age budgets are universal by default:** `config.validate_age_budgets`
hard-fails at import on a production layer with neither a
`LAYER_MAX_DATA_AGE_DAYS` entry nor a reasoned `LAYER_AGE_BUDGET_EXEMPT`
entry. New budgets: `forward_curve` 7 (on `observation_date`), `cepea` /
`agrural` / `gulf_bids` 7, `magyp_fob` 14, `crush_inspections` 21, `conab`
75, `conab_precos` 21 — the last three via `_finalize_layer`, which their
custom paths now share. Written exemptions: `psd`, `wasde`, `usda`,
`crop_progress`, `sopa_crop`, `cyclones_nhc`, `cyclones_jtwc`. The
`config.py` recency comment that still said a frozen upstream records
`'failed'` now says `'stale'`. Trial drill `partial_key_coverage` runs the
layer three times (full / at floor / under floor) and expects
`success` / `usable_partial` / `incomplete`. Tests:
`tests/test_success_state_vocabulary.py` (gate order, stamping, streak,
drift alert, masthead tally, briefing note, budget-or-exemption rule); five
legacy recency/coverage tests updated from the old "not listed = not
checked" and "at-floor = success" rules.

## Unreleased — the dormant Turso path is deleted (2026-10-07)

**#318**, from the integrity map (#296). The project has one storage
backend, SQLite, but `pipeline/connection.py` carried a second one that
could never run: `libsql` is not a declared dependency and no workflow
sets `TURSO_DATABASE_URL`, so `is_cloud()` was `False` everywhere and
`maybe_sync()` was a no-op. The branch predated the 2026-07-30 no-cloud-DB
decision (invariant 6). Gone: the Turso branch, `TursoUnavailableError`,
`MIRROR_REQUIRE_TURSO`, `maybe_sync()` and its nine call sites, the two
config env constants, the fourteen `if not is_cloud() and …` guards (now
plain `os.path.exists` checks), ~15 test monkeypatches, and the five
Turso integration tests that skipped on every run (`5 skipped` → 0). No
user-visible behaviour change. `tests/test_connection.py` keeps the
`libsql`-not-declared guard from #319 and adds a symbol guard that fails
if any Turso identifier returns outside the history docs. `LAYERS.md`,
`ARCHITECTURE.md`, and `CLAUDE.md` invariant 6 now say "removed, and why".

## Unreleased — venue holidays read `closed`, not breached; technicals figures lose 60 % of their weight (2026-10-07)

Two findings from the post-merge walk of the wayfinding pass (#393).
**#399:** every scoped DCE refresh from 2 to 7 October was red on correct
data — the Dalian exchange was shut for Golden Week and the latency gate
had no way to know. `latency/calendars.py` now carries the DCE's declared
2026 closures from the exchange's own notice; `ObservationClock` names its
`venue`; and an acquisition breach becomes `Verdict.CLOSED` only when the
calendar covers the days, the observed bar is the newest completed
session, and a weekday holiday lies between it and the fetch. Weekends are
not closures, a pipeline breach is never excused, and a year with no
calendar entered still reads `breaches`. The gate ignores `closed`; both
reports print it with its source. **#400:** `index.html` was 1.17 MB after
the briefing moved out, 852 KB of it three inline Plotly figures whose
eleven traces each carried the same 504 dates as 26-character microsecond
timestamps. `app.charts.axis_dates` serialises daily bars as `YYYY-MM-DD`
strings; Plotly draws the same chart from them. Nothing visual changed and
the drawn window (`CHART_WINDOW_SESSIONS`, two years) is untouched.

## Unreleased — technicals ride a named continuous series; near-roll signals suppressed (2026-08-23)

A4 (#301) decided, B4 (#310) built. Three pieces. **Layer 11b
(`contract_bars`)** captures full per-contract daily history for the nine
curve commodities — listed contracts re-fetched daily through the
settlement guard, recently-expired months probed once with a single
attempt, and the table round-trips through `data/history/` because Yahoo
delists expired symbols on no published schedule (measured: ZSN26 gone one
month after expiry, ZSX25 still served nine months after).
**`build_from_bars`** stitches those bars into a ratio-adjusted continuous
series on the package's own roll rule, the roll step struck from the same
session's two closes; a roll with no joinable session drops the older
history with a stated reason rather than gluing.
**`enrich_with_technicals`** (analysis/loaders) is now the one seam
choosing the technical stack's input: the named adjusted series where it
clears the floor, the provider frame — labelled — otherwise, with
`df.attrs["series_kind"]` carrying provenance to every consumer.
`demote_near_roll_signals` is gone: a provider-series technical signal
inside the estimated roll window is **suppressed** (invariant 11), while
signals from the adjusted series pass untouched. The dashboard technicals
section, briefing PRICES note, chart annotation and CSV export all state
which series they rode and name the newest bar's contract; the CBOT price
panel labels its levels "provider front-month — contract not published".
Layer count 31 → 32.

## Unreleased — partial bars are dropped, never filled (2026-08-23)

B1 (#307) from the integrity backlog. `clean_ohlcv` and
`clean_dce_futures` no longer forward-fill partial OHLC bars: a
carried-forward close is an invented observation that RSI/MACD/
daily-change read as a real 0% session and the candlestick chart renders
as a bar nobody printed. Any bar with a missing price value is now
dropped with a logged reason (`_drop_partial_bars`); NaN Volume stays
NaN and never disqualifies a bar. This **supersedes** the "Forward-fill
behaviour pinned by tests" entry below — the blessing test it describes
is replaced by refusal tests, plus a store→analysis→render regression
(`tests/test_no_fabricated_closes.py`) proving a partial bar's date never
reaches `prices.Close`, any derived metric, or a rendered candle.
`clean_fred_series` and `clean_weather` keep their limited fills — those
series' semantics allow carrying a published observation. Interim
drop-vs-quarantine treatment is pending A2 (#299).

## Unreleased — the local env file is actually loaded (2026-08-22)

A populated `.env` sat in the repo root and **nothing read it**: `config.py`
was a bare `os.getenv(...)` per key, no module called `load_dotenv`, and no
doc said the file had to be sourced by hand. So every local run bound
`FAS_API_KEY` and its four siblings to `""` and skipped Layers 2, 3, 10 and
13 while reporting a healthy run — the silent-degradation failure invariant 1
exists to stop, arriving through the configuration instead of a fetcher. It
was found the long way: the M15 reconciliation was reported unrunnable "for
want of a key" that was present all along.

* **Loaded at import, before the constants bind.** A later `load_dotenv()`
  would be a no-op against names already frozen to `""`.
* **The environment outranks the file** (`override=False`). CI sets its keys
  from GitHub secrets and ships no `.env`, so this is inert there; locally, a
  key exported for one run is not silently overruled by a stale file.
* **A degraded run says so at the top.** `config.missing_api_keys()` maps each
  unset key to the layers it gates and `main.py` warns per key before the
  layers run. The per-layer skip messages still exist, but scattered across a
  29-layer run they read as ordinary noise.
* Nothing else in `.env` changes behaviour: the storage backend keys off
  `TURSO_DATABASE_URL`, which the file does not carry, so invariant 6 is not
  reachable from it. `DATABASE_URL` / `DB_BACKEND` in the file are read by
  nothing.
* Adds `python-dotenv~=1.2.3`. Tests: +7 (`tests/test_config_env.py`).

## Unreleased — M15: world stocks-to-use from PSD (2026-08-22)

The world total was already inside the bulk CSVs Layer 6 downloads; the
country filter destroyed it. Summing *before* that filter reconstructs USDA's
own R00 row — verified attribute-by-attribute on 197 (commodity, marketing-year)
pairs 1960→2026 with zero mismatches, and against WASDE-673's printed world
lines (#210 research). Zero extra HTTP, no schema change: the `psd` primary key
already accommodates `country='World'` and `'World Less China'`.

* **The world denominator is Domestic Consumption only.** The repo's US formula
  (consumption + exports) is right for one country and wrong for the world,
  where an export is already inside some importer's consumption — it moves
  soybean stocks-to-use from 29.19% to 20.33%. Both are plausible-looking
  percentages, which is why the denominator now switches on the region instead
  of being a module constant, and why the test pins 29.19% *and* rejects 20.33%.
  PSD ships an attr-195 Stocks-to-Use whose World value makes exactly this
  mistake and lands 17.2 pp from the 63.1% USDA prints for cotton.
* **Rate attributes are gated on the unit, not on a name blocklist.** Summing
  country Yield gives 95.39 MT/HA against USDA's 3.01. A blocklist would miss
  the next rate attribute; only `1000 MT` / `1000 HA` / `1000 480 lb. Bales`
  are summed, and an unrecognised unit is withheld.
* **World Less China carries the *world* import/export gap**, not one
  recomputed from its own trade legs. WASDE subtracts China from the already
  adjusted world use — PSD-derived less-China wheat use is 669,541 and WASDE
  prints 674.61, the same +5,071 as the world row. Recomputing adds China's own
  net import position (+9,430) and yields a figure matching neither WASDE nor
  raw PSD. The two regions also carry two Basis lines: the closed-system
  argument for a consumption-only denominator is the world's, and 113 MMT of
  soybeans leave the less-China region every year.
* **Two guards stand between a partial parse and a plausible world number.**
  Duplicate `(commodity, country, year, attribute)` rows hard-fail — the
  country path survives them on its upsert, a sum would silently double. And a
  group missing countries its siblings report is withheld: `min_count=1` only
  catches an all-NULL group, while 10 of 100 countries still sum to something
  that looks like a world total. `scripts/reconcile_psd_world.py` re-checks the
  sum against USDA's own R00 row on demand (needs `FAS_API_KEY`; deliberately
  not in the pipeline, which is key-free).
* **Cotton ships nothing.** Its consumption line is attr 142 `Domestic Use`,
  which `PSD_TARGET_ATTRIBUTES` does not request, so no cotton ratio — US or
  world — is computable at all today. Pre-existing, surfaced by this run,
  tracked separately.
* Rendered on the briefing's stocks-to-use section and in `snapshot_json`
  (`world_stocks_to_use`), each stating region, denominator, and whether the
  grain adjustment was applied. Tests: +39.
* **Follow-up: the reconciliation script had never been run.** The PSD API
  answers in codes (`attributeId` / `unitId`) where the bulk CSVs answer in
  words, so the first live invocation died on `KeyError:
  'attributeDescription'`. Fixed by resolving both code tables once per run,
  and the comparison now rejects a unit mismatch as well as a value mismatch —
  equal numbers in different units are not agreement. First real run:
  **480 attribute values across 7 commodities × 8 marketing years
  (1970→2026), 0 mismatches** against USDA's own World row.

## Unreleased — M27: the Gulf-bid archive over the MARS API (2026-08-22)

Layer 20 parses *today's* AMS 3147 PDF, and the PDF is only ever today's, so
the US Gulf basis leg had a fortnight of history and no seasonal shape to read
a bid against. USDA's MARS API serves the same report as structured rows back
to **2020-02-24**; this run maps that archive into the table the PDF path
already writes, and gives it a dispatchable workflow to land history with.

* **One report, one table.** The API path (`fetch_gulf_bids_api`) produces the
  identical `gulf_bids` frame, not a shape of its own — otherwise the archive
  and the daily rows become two kinds of number under one set of column names.
  `tests/test_gulf_bids_api.py` pins that against the *same* report in both
  forms (the 2026-08-11 PDF and its API payload, 22 rows, cell for cell), and
  `scripts/backfill_gulf_bids_mars.py` re-runs the comparison against every
  already-stored date **before writing anything** — a disagreement aborts.
* **The live path stays on the keyless PDF.** The API is otherwise the better
  feed — the #196 split-contract quote is native (`basis Min/Max Futures
  Month`), and `published_date` carries a time of day, the stack's first
  observed timestamp (M4) — but switching would make a keyless daily leg
  key-dependent for no rendered gain. Unset `MARS_API_KEY` costs the backfill
  and nothing else; the switch is a one-line change if that trade changes.
* **Everything unmappable raises.** A futures month whose spelled name and CME
  code disagree, a delivery window spanning two months, a half-blank change
  column, an unmapped freight term, and — the trap — a Texas-port row for a
  stored commodity, which under the PDF parser's state-dropping location label
  would merge two markets under one primary key.
* **A pull that hits the 100,000-row allowance is a failure**, since a
  truncated archive is the one failure mode that looks exactly like a complete
  one. History lands via `.github/workflows/backfill-gulf-bids.yml`
  (invariant 6), never in a PR.
* **Two things only the full pull showed**, both caught by the pre-write check
  on the first live run. A *listed slot is not always a bid*: seven rows of
  25,196 carry no basis, no price, no contract and no average — a delivery AMS
  took no bid on. Nothing was observed, so nothing is stored; a partly filled
  quote is neither and raises. And *the PDF we capture can be a prelim*: on
  2026-07-30 both transports agree on the basis and disagree on the flat
  price, because AMS re-issued at 13:13 against a later futures snapshot than
  our midday run caught. The check tells that from a mapping error by backing
  the futures level out of each leg — a re-pricing moves every leg on the date
  by one offset per contract and leaves the basis alone. It is reported
  loudly, the archive row supersedes the prelim, and anything not fitting that
  signature still aborts. Measured over the whole archive: **25,189 rows,
  1,498 report dates, 2020-08-17 → 2026-08-21, zero disagreements** against
  the 256 stored PDF rows.
* **The backfill workflow left the `pages` concurrency group.** Sharing it with
  the deploy read as mutual exclusion and was really exposure: deploy-dashboard
  cancels the group on push, so the first dispatched run (32555346703) was
  killed by the merge push while still queued, before it held a runner —
  history unwritten, nothing but a "cancelled" badge to say so. It now has its
  own group and *waits* for the other history writers instead, where a queue
  cannot become a cancellation, then reads `main` back after pushing and fails
  loudly if a concurrent snapshot shortened the file. A backfill that ends
  green having written nothing is the failure mode this repo exists not to
  have.
* Tests: +33 (`tests/test_gulf_bids_api.py`).

## Unreleased — M16: cross-market crush board, headline section 04 (2026-08-21)

The headline said whether *CBOT* processing was paying, twice, in two shapes:
a "Crush Spread" tile in the key-metrics grid and a chart sub-block below it —
plus a "DCE Board Crush" tile computed a third way. None of the three said what
kind of margin it was. This run replaces them with one board.

* **Four markets side by side, each labelled by kind.** CBOT (board, named
  contracts) · Dalian (board, continuous series) · Brazil · Argentina
  (administered, Ley 21.453), in `config.CRUSH_BOARD` order, each card linking
  to the market page whose block 03 carries the depth. Every card calls the
  same `crush_block` that page does, so the headline and the page cannot print
  two different margins for one market (M7 #149's one engine, enforced by
  reuse rather than by convention).
* **Brazil ships without a number.** No Brazilian oil or meal cash quote is
  ingested — an unbuilt scrape, and additional work rather than a gap this
  ticket could close — so the card carries the registry's own reason in the
  `absent` empty state. Dropping it would read as "Brazil has no crush
  industry".
* **Argentina ships as a full leg.** #162 verified the meal NCM position
  `23040010100B` against dataset 358's labelled series (52 of 52 business days
  exact), so the margin M7 flagged as provisional is no longer caveated.
* **A range is struck by the engine that struck the level, or not at all.**
  Dalian and Argentina restrike their own margin for every stored session —
  one session for all three legs, converted at that row's own date's rate and
  never a later one. CBOT's named-contract margin gets no range: a mean off the
  continuous front-month series would be a range around a different number, and
  the card says so. Under 20 sessions a leg prints its level with "no range
  yet" and the count.
* **Housekeeping.** Headline sections renumber 04→05 … 11→12; the old section
  04 loses its crush sub-block and becomes "Relative Value"; the surviving
  key-metrics crush tile is renamed "CBOT Front-Month Crush" and now declares
  `derived: "crush"` rather than being recognised by its display label, so the
  promotion contract's alignment probe cannot be broken by a rename;
  `.empty-state` CSS moves into `_base.html.j2` beside `.kind`.
* **Tests.** `tests/test_crush_board.py` — 20 tests over kind labelling, engine
  agreement with block 03, the Brazil empty state, both range states, the FX
  rule, and the rendered section (including a guard that the index nav's
  section numbers match the page's).

## Unreleased — Phase 4: opportunity and counterparty engine (2026-08-18)

The players base was a reference document and the market layers were a
briefing. This run joins them into a screen: `analysis/opportunities/` plus
`docs/opportunities.html`, answering who might buy or sell what, where, in
which window, why now, on what evidence, and what to do next. It originates no
data — every detector reads a table another layer already fills, and every
counterparty is a researched players-base entry. Nothing is invented.

* **Six deterministic rules, each reusing an existing module.** Landed-origin
  advantage over a configured threshold (Phase 2's `origins.comparison`), an
  unusual destination share of inspections, an unusual share of outstanding
  export commitments, a buyer region whose stocks-to-use has fallen below its
  own history (`analysis.stocks_to_use`), a favourable origin crush
  (`origins.crush`), and an FX move that changes an origin's competitiveness.
  Every rule's threshold, validity window and stated question lives in
  `config.OPPORTUNITY_RULES`; each detector is isolated, so one raising is
  reported in the run's coverage rather than blanking the page.
* **A price difference is not an arbitrage.** Policy, freight, quality, window,
  liquidity, staleness, our-own-ingest-outage and no-counterparty blockers ride
  on the row. A hard blocker zeroes feasibility *and* caps the rung, and
  ranking sorts by rung before composite — so India's genuine +284 USD/MT mandi
  premium, uncloseable behind the GM import ban, sits in the leads with its
  caveat instead of heading the board. That caveat is reused verbatim from the
  market registry's `basis` descriptor rather than restated.
* **Five scores, shown separately, no single number.** Economic, evidence,
  freshness, counterparty, feasibility — each 0–100 with a note reproducible
  from the figures printed next to it, weighted by
  `config.OPPORTUNITY_SCORE_WEIGHTS` (economics deliberately not on top). One
  design fault was caught in the demo and fixed: the evidence component read
  the *row's* confidence, which is already dragged to `provisional` by
  `inferred` counterparty research — charging one weakness twice and pinning
  the component at 40 almost everywhere. It now reads the evidence's own
  confidences.
* **Private desk workflow, structurally separated.** Status, owner, contact
  dates, notes, feedback and audit come from gitignored YAML under
  `data/reference/opportunities/` and render only into
  `data/workspace/opportunities.html`. Four independent guards: the public
  serialiser never builds the `workflow` key, `EngineResult.public` drops any
  row that has one, `save_opportunity_detections` raises on those column names,
  and the private file is written outside `docs/` and is absent from
  `trust.site_promotion.expected_site_paths()`. Six sentinel strings in the
  demo fixture appear in the private edition and in neither the public HTML nor
  the archived table.
* **Stable identity and expiry.** `identity_key` carries no number at all, so
  re-detecting yesterday's lane keeps its id and first-seen date; the new
  `opportunity_detections` table archives the public projection and
  round-trips through `data/history/`, which is what makes ids survive CI's
  empty database. Lapsed rows are re-stamped `expired` and demoted, then listed
  from the archive as rows rather than re-rendered with stale numbers.
* **A stated ladder.** market signal → lead → actionable → proposed trade →
  completed business. Only the first three are detectable; the last two need a
  human and are private by construction. No routing, no contact channel —
  the output is a next action for a person.
* **Feedback is counted, never learned from.** Dismissals and outcomes are
  reported on the private edition and do not re-weight a rule.
* Tests: 129 new (`tests/test_opportunity_{domain,signals,rules,scoring,`
  `registry,workflow}.py`, `tests/test_opportunities_page.py`, shared
  `tests/opportunity_fixtures.py`), including suppression cases for stale
  evidence, a policy barrier, unknown freight and incompatible windows, and
  end-to-end leak checks over both rendered editions. Suite: 2036 passed,
  5 skipped, 85.6% coverage; ruff clean; the promotion contract passes at 13
  URLs with the 1440/390 viewport pass.

## Unreleased — Phase 3 follow-up: closing four stated gaps (2026-08-18)

The Phase 3 write-up listed what the workstation could not do. Four of those
turned out to be fixable without inventing anything, and this run fixes them.
The fifth — a stitched continuous series below 10 sessions of stored
named-contract history — is only time passing and is left alone.

* **ICE Sugar No. 11 and Cotton No. 2 now have documented expiry rules.** They
  were `NOT_ENCODED` because this project had not read the rules, not because
  none are published. Encoded off the **rulebook**, not a summary page: Sugar
  Rule 11.06(a) (last full trading day of the month preceding delivery, plus a
  January carve-out no listed month reaches) and Cotton Rule 10.02(a) (last
  trading day = 10 business days before last delivery day; last delivery day =
  the 7th-last business day of the month). Cotton's summary page states the
  same rule as "seventeen business days from end of spot month" — 10 + 7 — and
  it is the *pair* that proves the counting convention runs from the last
  business day as 1. Pinned to dated examples: CTZ24 last trades 6 Dec 2024,
  first notice 22 Nov 2024. All nine products are now `DOCUMENTED`, and the
  `NOT_ENCODED` degradation keeps its tests against a purpose-built spec.
* **A contract with no notice day is now distinguishable from one we have not
  encoded.** Sugar No. 11 has no notice-day mechanism at all — Rule 11.06(b)
  attaches the delivery obligation to the close of the last trading day, which
  is *stricter* than an FND. Rendering that as "not encoded" would send a
  hedger looking for a date that does not exist. New `NO_NOTICE_DAY` sentinel,
  rendered with its own explanation.
* **Whole-product open interest is now shown.** Per-contract open interest
  remains NULL and is still never inferred — nothing publishes it per delivery
  month. But `cot.total_open_interest` has been stored all along: the CFTC's
  weekly all-months-combined figure. It is surfaced as its own type
  (`AggregateOpenInterest`) beside the curve, carrying its own report Tuesday,
  never as a field on a quote — that would claim one month holds the product's
  whole open interest, and would date a Tuesday number to the price session.
* **The manual options workflow now has an entry point.** The module has always
  described "type in your broker's quote"; nothing could be typed in.
  `data/reference/options/*.yml` now loads on the same terms as the position
  book (missing directory = empty, malformed = raises). Each row needs a
  `source` naming who quoted it and exactly one of `premium` /
  `implied_volatility`; the other is derived. Also records the measurement
  behind the absent chain: `yfinance.Ticker(t).options` returns `()` for all
  seven tickers checked, including named contracts.
* **`scripts/prune_curve_snapshots.py`** — the operator cleanup for
  forward-curve legs left by a same-day re-run. Dry-run by default. It cannot
  be a PR change: the `history-guard` CI job fails any PR touching
  `data/history/`, so the committed CSV is rewritten by the ordinary export
  under `MIRROR_HISTORY_ALLOW_SHRINK=1` afterwards. The rule is deliberately
  narrow — a group whose legs are *all* undated is legacy pre-column history,
  not duplicates, and is left untouched, because a curve leg cannot be
  re-fetched once deleted.

Tests: 2014 passed, 5 skipped; coverage 85.27% (gate 70%). `ruff` and `mypy`
clean on the changed files.

## Unreleased — Phase 3: futures workstation for delayed-data hedging (2026-08-18)

Turns the futures side of the stack from a price display into something a
physical trader can model a hedge with. New package `analysis/futures/`
(11 modules), new page `docs/workstation.html`, ~180 new tests.

### The gap this closes

The stack had prices but no **contract**. `prices` stores a continuous
front-month series under the label "Soybeans" with no contract column at all;
`forward_curve` stored a Yahoo ticker string and a close. Neither said which
contract a number belonged to, when it stopped trading, or whether it was a
settlement — so nothing downstream could size a hedge, and
`analysis.signals.is_near_roll` existed only to demote indicators a silent
provider roll may have faked.

### What was built

* **Contract identity** (`domain.py`) — exchange, root, month/year, contract
  size, native unit, tick, published expiry rule, first notice day, price type,
  observation date, provider, freshness. Named contracts and continuous series
  are different types and neither substitutes for the other.
* **Curve analytics** (`curve.py`) — calendar spreads, carry annualised on
  business days between *last trade dates* (not month labels), structure,
  spread history with percentiles above a 20-observation floor, hedge-month
  candidates.
* **Hedge calculator** (`hedge.py`) — long/short physical, unit and contract-size
  conversion, hedge ratio, rounding policy, residual exposure, basis and FX
  exposure, meal/oil crush cross-hedge at metric-native yields, and ten warning
  codes including `fnd_inside_pricing_window` and `expiry_not_encoded`.
* **Scenarios** (`scenarios.py`) — futures, basis, FX, crush-yield and
  value-share shocks, combined and attributed separately.
* **Ticket** (`ticket.py`), **positions and P&L** (`positions.py`), **release
  calendar** (`events.py`), **options** (`options.py`), **exposure alerts**
  (`alerts.py`).

### Two data-integrity fixes

* **`forward_curve` accumulated legs across runs on one `fetched_date`.** The PK
  is `(commodity, contract_month, fetched_date)` and nothing deleted, so a
  second run the same day left the earlier run's legs standing beside the new
  ones. Visible in committed history: seven Soybean legs on 2026-08-11, six
  stamped that session and `ZSN27.CBT` undated. Fixed at write time
  (`_replace_curve_snapshot` clears the day's rows before rewriting them) *and*
  re-checked at read time, because the stale leg has a valid key and a plausible
  price.
* **`volume` and `open_interest` columns** added to `forward_curve`. Volume is
  now captured from yfinance and is `None` — not `0.0` — when absent; open
  interest is always NULL, because no ingested source publishes it and a zero
  would read as "nothing open".
* A position document naming an unsizable commodity raised `UnknownContract`,
  which the page's loader did not catch as a position error and rendered as an
  **empty book** — "nothing entered" standing in for "entered wrongly". It now
  raises `PositionError` and fails the page.

### Deliberately not built

No order routing, and no seam for one. No invented settlement, volume, open
interest or option values: the options chain reports *unavailable* with its
reason rather than rendering an empty ladder, and Black-76 refuses to run
without a named human source for its volatility. Sugar and Cotton expiry rules
are left un-encoded. Licensing was out of scope; provider substitution is a
single class behind `QuoteProvider`.

## Unreleased — History persistence: briefings, export sales, regression guards (2026-08-10)

Audit of what actually survives the ephemeral CI runner. `HISTORY_TABLES`
covered 11 of 26 tables; two of the omissions were genuine, unrecoverable
losses, and `export_history()` could silently truncate good history.

### Two tables added to `HISTORY_TABLES`

* **`briefings`** — written every run by `analysis/briefing/orchestrator.py`
  and destroyed with the runner. No upstream serves it: a past day's `text`
  and `snapshot_json` cannot be reconstructed from any source. This was the
  single largest ongoing data loss in the pipeline.
* **`export_sales`** — `fetchers/export_sales` requests only the *current*
  marketing year (`_current_market_year`), so the outgoing year is never
  re-fetched. At the next rollover (Sep 1 for soybeans) the prior year's
  weekly series would have disappeared from CI.

Deliberately **not** added: `crop_progress` (NASS re-fetched from 2020),
`dce_futures` (akshare serves 2005→now), `worldbank_prices` (CMO xlsx serves
1960→now), `prices`/`cot`/`weather`/`psd`/`currencies`/`usda`/`eia_energy`
(all self-healing).

### Workflow ordering — without this the briefings table stays empty forever

Registering `briefings` in `HISTORY_TABLES` was necessary but not sufficient.
`main.py` never generates a briefing; `scripts/generate_html.py` does, via
`generate_briefing()` → `generate_briefing_data(archive=True)` →
`save_briefing()`. In `deploy-dashboard.yml` that step ran *after* both
`main.py` (which calls `export_history()`) and the commit step — so today's
briefing was written to a DB that was already exported and about to be
destroyed, and the CSV would never have gained a row.

No seed CSV ships here: `data/history/` is written only by the daily deploy
workflow (enforced by the `history-guard` job in `ci.yml`), so
`briefings.csv` and `export_sales.csv` are created on the first run after
merge.

Dashboard generation now runs before the data commit, followed by a second
`export_history()` pass that picks up the briefing. The commit step gains
`!cancelled()` so a failed dashboard build no longer costs the day's data
as well. The export is idempotent and its guards make the re-run safe.

### Two export regression guards

The existing empty-table guard was not sufficient. Both new checks log an
error and leave the CSV untouched:

* **Shrink guard** — refuses an export with fewer rows than the committed
  CSV. Triggered in practice by running `export_history()` from a local DB
  without `import_history()` first; would have truncated `brazil_estimates`
  (5970 → 5373), `forward_curve` (486 → 432), `gulf_bids` (107 → 86),
  `argentina_fob` (27 → 14) and `brazil_spot_prices` (294 → 291).
* **Column guard** — refuses an export missing a column present in the
  committed CSV. `CREATE TABLE IF NOT EXISTS` never adds columns to an
  existing table, so a DB predating a schema change exports narrower rows at
  an *unchanged row count*, invisible to the shrink guard. Caught
  `safex_prices.contract` being dropped.

`MIRROR_HISTORY_ALLOW_SHRINK=1` overrides both for a deliberate prune.

Tests: 4 added to `tests/test_history.py` (shrink refused, shrink-with-
override permitted, dropped column refused, briefings round-trip).

### `tests/test_main_exit_code.py` — two fixture defects found while verifying

* **Real history CSVs written from tests.** The fixture patched
  `STORAGE_DIR`/`DB_PATH` to a tmp dir but not `HISTORY_DIR`, and `run()`
  ends with `export_history()` — so every run of this module appended stub
  rows to the repo's *committed* `data/history/*.csv`. Now patched to tmp.
  The new shrink guard is what surfaced it: it started refusing exports that
  should never have been requested in the first place.
* **No guard against the next unstubbed fetcher.** #127 fixed three fetchers
  that had been added to `main.py` without stubs (the "no network" docstring
  had stopped being true; the live data.gov.in call could hang the suite for
  25+ minutes). That was a one-time fix — this makes it permanent with an
  assertion that every `fetch_*` symbol on `main` appears in the patch dict,
  so the same bug cannot return with the next layer.

## Unreleased — Upstream source repairs (2026-05)

Two layers were silently failing on every pipeline run; both are now fixed
or explicitly disabled with diagnostic logging.

### Layer 15 (CONAB) — schema rewrite

CONAB's `SerieHistoricaGraos.txt` switched to a semicolon-separated,
per-UF schema (`ano_agricola; dsc_safra_previsao; uf; produto; id_produto;
area_plantada_mil_ha; producao_mil_t; produtividade_mil_ha_mil_t`) and
the old fetcher silently parsed it as a 1-column DataFrame, so every row
was discarded by the commodity filter. `fetchers/conab.py` now:

* Parses with `sep=";"` directly (no `\t` fallback).
* Targets `{soja, milho, trigo, algodao em pluma}` (no accents, lowercase).
* Aggregates the 27 UF rows to national totals per (year, commodity).
* Recomputes yield in kg/ha from aggregated production/area instead of
  averaging per-state yields.
* Drops coffee — `SerieHistoricaGraos.txt` is grains+oilseeds+cotton only.
* Hard-fails (empty return + `logger.error` listing the columns it got)
  if the required schema columns are missing again.

Self-test now returns 597 rows / 199 (year, commodity) pairs; latest
2025/26 figures match published CONAB totals (Soybeans 179.2 MMT, Corn
139.6 MMT, Cotton lint 3.8 MMT).

### Layer 16 (NCDEX India) — disabled

`ncdex.com` now serves a JavaScript fingerprint interstitial
(`__hd_fingerprint` cookie issued via POST to `/__verify/fp`) on every
URL, including the homepage. Plain `requests.get()` returns a 6.5 KB
HTML error page with `Content-Type=text/html`, regardless of URL. The
silent skip in `fetchers/india_domestic.py` masked this — there's no
URL update that fixes it.

* Diagnostic logging added: status code, Content-Type, and size are now
  logged on every failed fetch attempt, so the anti-bot wall is visible.
* `main.py` short-circuits the layer with `_mark_empty("india_domestic")`
  and an explanatory log line.
* Fetcher code, config templates, and downstream consumers
  (`analysis/briefing/sections/emerging_markets.py`, the dashboard) are
  preserved — they already degrade gracefully when the table is empty.

Re-enabling requires either an alternate India spot-soy source
(AgMarknet, SOPA, NSE) or a Playwright-based bypass that executes the
fingerprint JS and captures the cookie.

### Tests

No test changes — the CONAB output shape `(source, commodity, crop_year,
attribute, value, unit, report_date)` is unchanged, so `clean_conab`,
`save_brazil_estimates`, and the briefing section all keep working.
Full suite still passes: 111 tests green.

## Unreleased — Run 7: Trader-grade analytics

Goal: layer trader-grade signals on top of the existing pipeline —
stocks-to-use tightness, statistical-extreme positioning/weather,
Brazil export basis, and the persistence groundwork to backtest what
the briefing said on any given day.

### Stocks-to-use ratios (US, from PSD)

`analysis/stocks_to_use.py` — computes the classic ending-stocks /
total-use ratio per commodity, with `detect_tight_supply()` flagging
the bottom-decile years that historically precede price spikes. The
ratios are sourced from the PSD frame rather than direct WASDE numbers
because NASS QuickStats does not expose the "ending stocks" and
"total use" line items in a stable, queryable shape — PSD carries
both, country-keyed, with the same definitions used in the WASDE
report. `analysis/briefing/sections/stocks_to_use.py` renders the
section. 12 tests in `tests/test_stocks_to_use.py`.

### Shared z-score helpers

`analysis/zscore.py` — `zscore(series, window)` and
`format_zscore(z)` factored out of two callers that were each rolling
their own. Now used by:

* `analysis/briefing/sections/cot.py` — flags COT positioning at
  statistical extremes (|z| ≥ 2) rather than the previous fixed
  net-position threshold, which missed regime shifts in low-OI
  contracts.
* `analysis/briefing/sections/weather.py` — annotates anomaly
  z-scores alongside threshold breaches so "+5°F" and "+5°F at z=3.1"
  read differently.

8 tests across `tests/test_zscore.py` and
`tests/test_zscore_sections.py`.

### Brazil export basis

`analysis/spreads.py` gained two additions:

* `oil_value_share` — a new column on the crush spread output: the
  fraction of total crush gross revenue contributed by soy oil.
  Crosses the 50% line during biofuel-pull regimes and is the
  cleanest single number for "is the board paying for beans or
  paying for oil right now".
* `compute_brazil_basis()` — Brazil basis as CBOT (USD/MT) vs
  CEPEA/AgRural (USD/MT after BRL FX conversion). Negative basis
  means Brazilian beans are trading below CBOT in dollar terms,
  i.e. export-competitive discount; positive basis means the US
  origin is the cheaper alternative. Pulls FX from
  `analysis/loaders.load_currencies()`.

`analysis/briefing/sections/basis.py` is the new section module that
renders the result, wired into `orchestrator.py`. 12 tests in
`tests/test_brazil_basis.py`.

### Layer 19: AgRural Paranaguá port FOB

`fetchers/agrural.py` — new fetcher scraping Paranaguá port FOB
quotes in BRL/60kg and converting to BRL/MT. Feeds the Brazil basis
section above. The CEPEA/ESALQ index (Layer 17) covers the interior
spot, but the export-basis question is about FOB-at-port, which the
two sources differ on by the inland-freight wedge.

### `fetchers/wasde.py`: extracted from `fetchers/usda.py`

WASDE fetching (Layer 12) moved into its own module. The USDA fetcher
had grown three distinct responsibilities (crop, crop progress,
WASDE) and the WASDE branch had its own `source_desc=FORECAST` query
shape, its own MoM revision logic, and its own retry/empty handling.
Splitting it makes the per-layer ownership obvious and lets each
side evolve independently. Called from `main.py:440`. Tests in
`tests/test_fetcher_wasde.py`.

### Briefing archive

The briefing is now persisted on every run, not just printed.

* `pipeline/schema.py` — new `briefings` table keyed by run timestamp,
  with `text` and `snapshot_json` columns.
* `pipeline/store.py` — `save_briefing(text, snapshot_json)`.
* `pipeline/query.py` — `read_briefing(timestamp)` for a single run,
  `read_briefings(limit, since)` for a range.
* `analysis/briefing/snapshot.py` — distills `BriefingData` into a
  compact structured payload for `snapshot_json`. Initial shape
  covers prices+technicals, crush, and COT positioning; future
  sections plug in incrementally without a schema migration.

Why: enables backtesting questions like "what did we say last
Tuesday when the dollar broke 105?" without re-running the pipeline
against a database that has since moved on. Also unblocks the
"signal recall@N" analysis we want to run before promoting new
signal rules to `alert` severity.

### Tests, coverage, types

* **314 → 394 passing (+80).** New: `test_stocks_to_use.py` (12),
  `test_brazil_basis.py` (12), `test_zscore.py` + `test_zscore_sections.py`
  (8), `test_fetcher_wasde.py` and the new briefing-archive query
  paths.
* **Coverage 72% → 72.93%.** New code is fully covered; the headline
  number is flat because the codebase grew at roughly the same rate
  as the tests.
* `mypy analysis/ pipeline/` and `ruff` remain clean.

### Deferred to v3.1 — continuous contract roll

`scripts/spike_back_contracts.py` is the Phase 2 spike: validates
that yfinance returns usable history for the back contracts we'd
need to construct a Panama-adjusted series. Phase 3 (the actual
implementation) requires an `adj_close` schema column on `prices`
and the dual-column read pattern documented in `CLAUDE.md` (Known
Limitations) — technicals read `adj_close`, spreads/basis stay on
raw `Close`. Not in this run; see the plan file referenced in
`CLAUDE.md`.

---

## Unreleased — Run 6: Organization & Polish

Goal: make the codebase navigable, remove duplication between the daily
briefing and the dashboard, and bring documentation back in line with the
code.

### `analysis/loaders.py`: shared, cached price/currency loaders

Extracted the two zero-arg loaders that both `analysis/briefing/` and
`analysis/soy_analytics.py` were maintaining their own copies of:

* `load_prices(*, with_technicals=False)` — `read_prices()` + DatetimeIndex
  setup, optionally applies `compute_all_technicals` so the dashboard's
  cached technicals call stays a single pass.
* `load_currencies()` — `read_currencies()` + DatetimeIndex setup.

Both are `@lru_cache`d (two slots for `load_prices` — with and without
technicals). `clear_loader_cache()` resets both between pipeline runs.
`analysis/soy_analytics._load_soy_prices` and `_load_currency_data` are now
thin filters over the shared loaders.

### `analysis/briefing/`: package split

The 1,492-LOC `analysis/briefing.py` monolith is now a package:

```
analysis/briefing/
    __init__.py             # exposes generate_briefing, generate_briefing_data, BriefingData
    orchestrator.py         # loads shared data, calls sections, assembles text
    types.py                # BriefingData dataclass
    sections/
        freshness.py        prices.py        crush.py
        economic.py         usda.py          crop_progress.py
        wasde.py            export_sales.py  inspections.py
        dce.py              forward_curve.py eia.py
        conab.py            currencies.py    cot.py
        weather.py          psd.py           worldbank.py
        emerging_markets.py correlations.py  seasonal.py
        market_drivers.py   signals.py
```

Each section module exposes a `format(...)` function and is independently
testable. The largest section (`market_drivers.py`) is 261 LOC; most are
under 50.

### Typed structured output: `BriefingData`

New `analysis.briefing.generate_briefing_data() -> BriefingData`.
`BriefingData` is a frozen dataclass with:

* `text` — the joined briefing text (what `generate_briefing()` returns)
* `section_texts` — `dict[name, str]` for consumers that want to render
  one section at a time
* `signals`, `enriched`, `price_data`, `currency_data` — the structured
  pieces the orchestrator already passes between sections

`generate_briefing()` is now a thin wrapper that returns
`BriefingData.text`. Existing callers continue to work unchanged.

### Documentation pass

* `README.md` — new "Required vs Optional Layers" matrix; explicit "What
  runs with zero API keys" (11 of 18 layers); updated Project Structure
  for the `briefing/` package and `loaders.py`; corrected the
  zero-key layer count in the "How to Run" section.
* `CLAUDE.md` — updated Analysis Layer section to reflect the new package
  structure and the shared loaders.
* `ARCHITECTURE.md` — new single-page diagram of fetch → clean → store →
  analyze → render, with the module dependency graph and the "stores
  native units, converts at display" rule called out.
* `CHANGELOG.md` — this file; formalised the per-run structure.

### Tests

Total: 314 passing (was 301 at start of run), 5 skipped (Turso integration
suite, gated on env vars). New tests:

* `tests/test_loaders.py` — 7 tests covering the shared loaders
  (empty DB, populated DB, with/without technicals, cache slot isolation,
  `clear_loader_cache()` semantics).
* `tests/test_briefing.py` — 6 tests covering the orchestrator wiring:
  empty-DB run emits every expected section header, populated-DB runs
  exercise non-empty paths across every briefing section,
  `generate_briefing()` agrees with `generate_briefing_data().text`,
  `BriefingData.section()` returns "" for unknown names.

### Coverage & types

* Project test coverage: **38% → 72%** (target was 60%). The shared
  loaders, the briefing orchestrator, every section module, and the
  `BriefingData` API are all covered.
* `mypy analysis/ pipeline/` is **clean** (0 errors, 45 source files).
  Fixed: missing type annotations on `signals: list[dict]` /
  `issues: list[dict]` / etc.; `dict[str, Any]` annotations on aggregate
  result dicts in `analysis/soy_analytics.py`; `str | None` annotation on
  `prior_success` in `pipeline/store.save_freshness`; None-narrowing
  guard on RSI divergence operands in `analysis/signals.py`.

### Bug fix uncovered by mypy

`analysis/soy_analytics.emerging_markets_analysis` was calling
`compute_crush_spread(prices_df)` with a single long-format DataFrame
when the function expects three indexed frames (beans, oil, meal). The
call was wrapped in a try/except so the error was silently swallowed —
the India CBOT-crush comparison block never actually ran. The call now
splits `prices_df` into the three legs before invoking
`compute_crush_spread`.

---

## Unreleased — Run 5: Scraper hardening + cleaner test coverage

Goal: stop letting HTML-scraper sources fail silently, and lock in
cleaner behaviour with regression tests so future refactors can't
quietly drift.

### `ScraperShapeError` adoption across HTML scrapers

`fetchers/cepea.py`, `fetchers/india_domestic.py`, `fetchers/safex.py`,
and the USDA inspections parser in `fetchers/usda.py` now raise
`ScraperShapeError` (from `pipeline/results.py`, see Run 3) instead
of returning empty DataFrames when the upstream page no longer
matches the expected structure — missing required header column,
zero rows beneath a valid header, no `<table>` elements (typical for
JS-rendered pages), etc. The fetcher wrappers catch the error,
log it as "the upstream site changed", and continue; the dashboard
can now distinguish "no data this week" from "the scraper is broken".

### `pipeline/connection.py`: opt-in strict Turso mode

New `MIRROR_REQUIRE_TURSO=1` env flag. When set, a failed Turso
connection raises `TursoUnavailableError` instead of silently
falling back to local SQLite. Default behaviour is unchanged.
Intended for CI/production deploys where the local fallback would
mask a config bug. `tests/test_connection.py` covers both modes.

### `pipeline/query.py`: narrowed exception handlers

Replaced bare `except Exception:` blocks in five `read_*` functions
with explicit `(sqlite3.OperationalError, pd.errors.DatabaseError)`,
so unrelated bugs (e.g. a typo in a column name) raise instead of
being swallowed as "table doesn't exist".

### `pipeline/schema.py`: freshness schema extended

`data_freshness` table grew two columns: `last_attempt` (timestamp
of most recent run regardless of outcome) and `status` (`'success'`
or `'failed'`, default `'success'`). `last_success` is now nullable.
This is what enables the dashboard's "last good run was X days ago"
display when a layer has been failing for a while.

### Tests

* `tests/test_scrapers.py` — 12 tests against committed HTML
  fixtures in `tests/fixtures/` (no network). Parser-level coverage
  for SAFEX, CEPEA, India NCDEX, and USDA inspections. Each suite
  includes a "header renamed → `ScraperShapeError`" test so the
  alert path is exercised, not just the happy path.
* `tests/test_clean.py` — full cleaner coverage: happy path +
  no-mutation invariants for every cleaner (`clean_ohlcv`,
  `clean_fred_series`, `clean_cot`, `clean_weather`, `clean_psd`,
  `clean_dce_futures`, `clean_export_sales`, `clean_forward_curve`,
  `clean_wasde`, `clean_eia`, `clean_inspections`, `clean_conab`,
  `clean_india_domestic`, `clean_brazil_spot`, `clean_safex`,
  `clean_worldbank`).
* `tests/test_query.py` — 13 tests: empty table, missing DB file,
  missing table, datetime hydration on `Date`/`week_ending`, and
  the `status`-column backfill path for older databases that
  pre-date the freshness schema change.
* `tests/test_connection.py` — 8 tests covering `is_cloud()`,
  `_require_turso()`, fallback-to-SQLite without Turso env, and
  the `MIRROR_REQUIRE_TURSO` raise path.

---

## Unreleased — Run 4: Performance & Storage refactor

### `pipeline/store.py`: executemany + generic upsert helper

Replaced 19 per-row `iterrows` writers with a single batch `executemany`
helper. Each `save_*` function now reshapes its DataFrame and delegates
to `_save`, which calls `upsert_dataframe` inside a transaction.

**Microbenchmark** (10,000 rows on a temp SQLite, median of 3 runs):

| save_* function    | Before     | After    | Speedup |
|--------------------|-----------:|---------:|--------:|
| `save_price_data`  | 236.7 ms   | 31.6 ms  | **7.5×** |
| `save_cot_data`    | 264.6 ms   | 31.1 ms  | **8.5×** |
| → throughput       | ~40k rps   | ~320k rps | ~8× |

Reproduce with `python scripts/benchmark_store.py`.

**LOC reduction**: `pipeline/store.py` 979 → 471 (**52% smaller**).
The remaining ~120 lines beyond the bare migration are the freshness
functions (`save_freshness`, `update_commodity_freshness`) and the
`save_wasde` defaulting logic — both intentionally kept verbatim
because they have non-trivial business rules.

### Index discipline

Added explicit `CREATE UNIQUE INDEX IF NOT EXISTS` for every PK column
set across all 22 tables (`pipeline/schema.py:UNIQUE_INDEXES`). Wired
into `init_database()`. SQLite already creates an implicit unique
index for each declared `PRIMARY KEY`, but the explicit indexes are
belt-and-suspenders for any older user DB that may pre-date the
current PK constraints. Migration-safe — the `IF NOT EXISTS` guard
means existing databases are upgraded in place on next `init_database()`.

### Cached analyst loaders

`analysis/soy_analytics._load_soy_prices` and `_load_currency_data` are
now `@lru_cache(maxsize=1)`. Each is called by 5+ analysts per dashboard
run; the cache collapses 5× redundant `read_prices()` + 25× redundant
`compute_all_technicals` invocations into one. A new
`clear_loader_cache()` helper resets both caches between runs.
(Run 6 hoisted these into `analysis/loaders.py` to dedupe with briefing.)

### Forward-fill behaviour pinned by tests

`clean_ohlcv`'s `ffill(limit=3)` is preserved. Two new tests
(`tests/test_clean.py`) lock the documented behaviour in:

1. Rows with all-NaN OHLC are **dropped** before the ffill step, so
   weekend/holiday bars are never silently filled.
2. Rows with partial-NaN OHLC are ffilled, and RSI computed on a
   filled bar treats it as a zero-delta day (does not skip it). This
   is intentional — keeps index alignment stable — but a future change
   to reorder dropna/ffill or to skip-on-fill would now break the test.

### Turso integration test

New `tests/integration/test_turso.py`. Skipped unless both
`TURSO_DATABASE_URL` and `TURSO_AUTH_TOKEN` are set in env. Exercises
the full `save_* → read_*` path against a real libsql connection:

* `save_price_data` → `read_prices` roundtrip
* INSERT OR REPLACE upsert semantics
* `save_cot_data` numeric values
* `save_psd_data` INTEGER NOT NULL key column
* `save_freshness` failed-status preserves prior `last_success`

All test rows use sentinel commodity names (`TEST_TURSO_<uuid>`) and
clean up in `finally` blocks, so the integration suite is safe to run
against a shared DB.

### Test suite

All 298 existing tests + 53 new (51 clean, 5 Turso skipped, plus
existing) pass. Run with `pytest tests/`.

---

## Unreleased — Run 3: Typed fetch results & retry hygiene

Goal: give every fetcher one consistent vocabulary for "succeeded /
returned-nothing / actually-failed", and stop each fetcher rolling
its own retry-sleep formula.

### `pipeline/results.py`: `FetchResult` + `ScraperShapeError`

New `FetchResult(data, status, error)` frozen dataclass with a
`Literal["ok", "empty", "failed"]` status. Three constructors —
`FetchResult.ok(data)`, `.empty(reason)`, `.failed(error)` — plus
`total_rows` / `has_rows` properties. `ScraperShapeError` subclasses
`ValueError` so existing `except ValueError` blocks still catch it,
but callers can distinguish a shape problem from a generic value
error. The three states matter because they each demand a different
freshness row: `success` with rows, `success` with zero rows, or
`failed`. Conflating them was the original sin behind "the
dashboard says everything is green but no exports loaded".

### `fetchers/_backoff.py`: shared retry-sleep helper

`retry_sleep(attempt)` — exponential backoff capped at 30s, plus
0–1s of jitter, sourced from `config.RETRY_DELAY`. Single formula
across all fetchers replaces nine copies of `time.sleep(RETRY_DELAY)`
with no jitter. Jitter matters because the 18-layer pipeline
otherwise produces synchronised retry storms against shared
upstreams (USDA, FRED, EIA).

### Fetcher rollout

`akshare.py`, `conab.py`, `cot.py`, `eia.py`, `export_sales.py`,
`fred.py`, `psd.py`, `weather.py`, `worldbank.py`, `yfinance.py`,
and `usda.py` all now import `retry_sleep`. Bonus cleanup as part
of the same pass: each fetcher's broad `except Exception:` was
narrowed to the actual transport+parse exceptions
(`requests.RequestException`, `ValueError`, `KeyError`,
`AttributeError`) so unrelated bugs (e.g. a `NameError` from a
refactor) surface as crashes instead of silent empty DataFrames.

### Tests

* `tests/test_results.py` — 5 tests covering each constructor's
  status/error/data invariants, `has_rows` when every frame is
  empty, and `ScraperShapeError` IS-A `ValueError`.

---

## Unreleased — Run 2: Critical-layer exit code + empty/failed freshness

Goal: make the pipeline's exit code meaningful for CI, and make
freshness tracking honest about what actually happened.

### Critical-layer exit code

`main.py` now declares `CRITICAL_LAYERS = ("prices", "fred")` and
returns `1` if either fails. Non-critical layer failures continue
to be logged but no longer poison the deploy. The script is now
invoked via `sys.exit(run())` so the exit code propagates to
GitHub Actions / cron.

### `_mark_empty` vs `_mark_failed`

Two new helpers in `main.py`:

* `_mark_failed(layer)` writes a freshness row with
  `status='failed'`, preserving any prior `last_success`. This
  is what powers the dashboard's "last good run was N days ago"
  badge.
* `_mark_empty(layer)` writes a freshness row with
  `status='success', rows_fetched=0`. This is the legitimately-empty
  case (no inspection report this week, no contract trades) — it
  is NOT a failure and should not show a stale-data warning.

Before Run 2, the only signal was "row exists in freshness" — empty
was indistinguishable from never-ran, and failed was
indistinguishable from succeeded.

### Tests

* `tests/test_main_exit_code.py` — 4 tests: exit 0 when both critical
  layers succeed, exit 1 when `prices` fails, exit 1 when `fred`
  fails, and a failed layer writes a `status='failed'` freshness
  row that preserves the prior `last_success`. Fetchers are stubbed
  with `monkeypatch`, so the test runs in ~50ms with no network.

---

## Unreleased — Run 1: Dev tooling, test harness, fast wins

Goal: get the project a real dev loop — type checker, linter,
tests with coverage — so the larger refactors that follow can move
with confidence. Plus a handful of standalone correctness fixes.

### Tooling

* `pyproject.toml` — pytest config (`pythonpath = ["."]`,
  `testpaths = ["tests"]`), coverage scoped to `pipeline`,
  `analysis`, `app`, ruff (E/F/I/UP/B/SIM/DTZ003, line-length 120,
  py310 target), mypy (`strict_equality`, `warn_unused_ignores`,
  `ignore_missing_imports`, py310 target, scripts/data/docs excluded).
* `requirements-dev.txt` — `pytest`, `pytest-cov`, `responses`,
  `ruff`, `mypy`.
* `.github/workflows/ci.yml` — runs on every push to `main` and
  every PR: lint + type-check (`analysis pipeline`) + tests with
  `--cov-fail-under=60`. Concurrency group cancels superseded runs.

### `tests/conftest.py`: shared fixtures

* `synthetic_ohlcv` — 300 business days of seeded random-walk OHLCV.
  Long enough for 200-day MA, MACD warm-up, and the 120-day
  Bollinger squeeze lookback. Seed is fixed so tests are deterministic.
* `tmp_db` — temp on-disk SQLite with every project table created.
* `patched_db` — temp DB plus monkeypatched `get_connection`,
  `DB_PATH`, `STORAGE_DIR`, and `is_cloud` in both `pipeline.store`
  and `pipeline.query`, so `save_*`/`read_*` transparently target
  the temp DB without the test having to do any plumbing.

### Initial test modules

`test_units.py`, `test_spreads.py`, `test_signals.py`,
`test_technical.py`, `test_usda_year_range.py` — covering unit
conversion (cents/bu → USD/MT etc.), the soybean crush spread, MA
crossovers / volume spikes / RSI extremes / divergence / MACD
crossovers / Bollinger squeeze, MA + RSI + MACD + Bollinger +
volatility math, and the dynamic-year-end behaviour of the USDA
fetchers.

### Correctness fixes shipped alongside

* **Seasonal sample-size guard** — `monthly_seasonal` now requires
  `SEASONAL_MIN_YEARS_PER_MONTH=5` observations per calendar month
  before reporting an average; otherwise returns empty. To make
  that bar achievable, `DEFAULT_HISTORY_PERIOD` bumped from `"2y"`
  to `"15y"`. Reason: a 2-year mean confounds trend with seasonality
  and was being reported as a "seasonal norm".
* **Mutable-default-arg cleanup** — `analysis/technical.py`'s
  `add_moving_averages` and `calculate_volatility` had
  `windows=[20, 50, 200]` / `[20, 60]` mutable defaults; now
  `windows: list[int] | None = None` with an explicit `if None`
  guard.
* **Dead-code removal** — `OPTIONS_COMMODITIES` in `config.py` and
  the `options_sentiment` table in `pipeline/schema.py` were never
  wired into the pipeline. Both deleted.
