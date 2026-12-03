# Mirror World mods: the contract every tab works under

Five tabs build five modules in parallel, each in its own git worktree of this folder. Modules own **disjoint files**, so the branches merge without conflicts. Break the file rule and the merge breaks.

## You own (and may edit) ONLY
- `mods/<name>.js`: register via `window.MW_MODS.push({ name, init(MW) })`. Runs once after the globe and core panels exist.
- `mods/<name>.css`: every selector is scoped under `#mod-<name>` or prefixed `.mod-<name>-`.
- `mods/export_<name>.py`: starts with `import _edition as E` (after `sys.path.insert(0, str(Path(__file__).parent))`), uses repo builders, ends with `E.write("<name>", payload)`. Read an earlier exporter's file from `E.DATA`, never from a path of your own; put any file you generate for yourself under `E.WORK`; call `E.refresh` only when `E.NO_REFRESH` is false (it raises otherwise). A mod that compares against the last edition keeps that history with `E.read_state` / `E.write_state` (never by reading its own previous `data/` file) and records `E.prior_note`.
- `data/<name>.json`: the output of your exporter (gitignored; `python -m world.build` writes it into its `--out` dir).
- `mods/<name>.NOTES.md`: your report (see below).
- In `index.html`, only the text between your `<!-- mod:<name> -->` markers.
- The overnight and landed tabs only: their two camera rows between `// mod:<name> camera` markers in `app.js`.

Everything else is read-only: `app.js`, `world.css`, `index.html` outside your markers, `export_world.py`, `data/world.json`, `vendor/`, `lab/walk.mjs`, other mods. If you need a core change, **do not make it**. Write it under "Core change requests" in your NOTES.md, with the exact diff you want.

## The MW API (window.MW, passed to init)
- `MW.D` is `data/world.json` (markets, ledger, crush_board, flows, hedge, freshness, players, countries, country_regions). `country_regions` is `{EU: {name, home, members, market}}`, from `config.MARKETS[slug]["region"]`: a mod never keeps its own member list.
- `MW.json('<name>')` fetches `data/<name>.json`. When the file is missing because the mod failed in the build, it throws with the reason the build recorded (`data/edition.json`), so the mod's n/a can show it.
- `MW.G` is the globe.gl instance. Core uses polygons, htmlElements and arcs. **Only cyclones** may use `pathsData`, `ringsData` and `pointsData`, and must not touch core layers.
- `MW.wp` (current waypoint id), `MW.room` (open country ISO2 or null), `MW.narrow` (phone layout), `MW.REAL` (real-Earth variant), `MW.RM` (reduced motion), `MW.hosted` (true on the site's front page, where no live feed such as `mods/intraday_feed.py` runs beside the page; false standalone).
- Standalone-only files: an element in `index.html` marked `data-standalone` (the intraday strip's stylesheet, slot and script) is dropped from the site's front page by `app/world_page.read_source`, so a mod whose data only a local feed writes never requests it there.
- `MW.on('wp', id => …)`, `MW.on('room', iso => …)`.
- `MW.h.*` holds the core formatters: `esc tidy dShort dLong monthName f0 f1 fx ok usd kt chip age signed withheldLine home homeNum layerName unitLabel edition contract`. Use them so numbers look identical everywhere.
  - `home(value, unit)` / `homeNum(value, unit)`: the one home-quote formatter (decimals by unit: cents/bu and cents/lb 2, $/short ton 1, BRL/MT 2, CNY INR ZAR NGN /MT 0).
  - `dShort`/`dLong` join day and month with a no-break space, so dates never wrap. `tidy` also turns ISO dates in prose into "27 Nov".
  - `layerName(slug)`: a readable name for a repo layer slug (`conab_precos` reads "Paraná farm prices"). Never print a raw slug.
  - `unitLabel(u)`: plain unit for a repo table-header unit (`(1000 MT)` reads `kt`; a label change, never a conversion).
  - `contract(slug, legKey)`: the listed contract behind a price leg, from `data/contracts.json` (`{status: matched|unmatched|not_listed, contract: {code, label, month}, reason}`).
- `MW.edition` (also `MW.h.edition()`) is the one edition stamp, the masthead's: `{ date, session, label }`, e.g. `{ date: '2026-11-29', session: '2026-11-27', label: 'Edition of Sun 29 Nov 2026' }`. A mod never prints its own export time as an edition or a "read" date; if it must date its own retrieval, call it "retrieved", not "edition".
- URLs: every stop has a hash (`#flow`, `#hedge` …) and every room one, on load and on hashchange. `#country=` takes an ISO2 code (`#country=BR`, any case), a country name (`#country=brazil`) or a region code (`#country=EU`, from world.json's `country_regions`). A value that names no country, or several, is refused out loud and the open room is closed. Opening a room pushes a history entry (Back closes it). Use `MW.openRoom` / `MW.closeRoom` / `MW.go`; never write `location.hash` or call `history.*` yourself.
- Hidden stops are `inert`. A mod never sets `tabindex` to make content in a hidden stop reachable.
- The masthead's height is the CSS variable `--mast-h` (it changes when the intraday strip shows or hides). Position against it, never against a fixed pixel offset.
- Origin and ring sub-panels: each `.sub` (us br ar in za ng eu) ends with an empty `#slot-<sub>`. A mod that owns a sub-panel addition APPENDS its own `<div class="mod-<name>-<sub>">` there in init. Never edit core sub content.
- Globe notes (#710): `#globe-notes` is a plate over the globe for what is drawn on it today. clouds renders its dated caption (or why it is withheld) into `#mod-clouds`; cyclones renders its one-line storm check and the card a click on a storm pins into `#mod-cyclones-globe`, shown only where its layers are. An exporter that ships a file beside its JSON (clouds: `data/clouds.webp`) is listed in `world/build.py` `COMPANIONS`.
- Country rooms: on `MW.on('room', iso => …)` (iso is null on close) a mod may APPEND its own `<section class="mod-<name>-room">` to `#room-body`. Never edit core sections. A price section sets `data-place="price"`; core then moves it next to the room's Prices (or to the top). Globe markers: `MW.globe.setHtml(name, [{ lat, lng, el, alt? }])`, never with class `pin`.
- Globe layers: core owns polygons, htmlElements and arcs. cyclones owns paths, rings and points. clouds (#710) owns one cloud shell, a child of the globe mesh made from the globe's own three.js constructors (real Earth only; it never takes a raycast). landed draws its stop tags through `MW.globe.setHtml('landed', …)` (screen-space HTML, placed clear of the route, the card and each other). Nobody else touches `MW.G` layers.
- Closed `<details>` are parked: core holds a closed body of 6+ elements as an HTML string and restores it on the first open (summary click or `toggle`), in `#copy` and in `#room-body`. Bind inside a closed body by delegation on an ancestor, never on the body's own nodes; a node you hold a reference to may be detached until the reader opens it. Ctrl-F does not find text inside a closed parked body.
- Heavy data loads on demand: `facilities.json` when a room opens or the reader reaches the `flow` stop, `news.json` on the first stop past orbit (or 2.5 s after load). A closed room's body is emptied. A mod that reads either file waits for its own load, never assumes it at init.
- `MW.country(iso)`, `MW.marketFor(iso)`, `MW.openRoom(iso)`, `MW.remeasure()` (call this after your content changes the page height).
- If init throws, core renders "n/a: this section failed to load" in your slot. Do not rely on that; handle missing data yourself.

## Product rules (from Mirror-Market CLAUDE.md, non-negotiable)
1. **Nothing invented.** Every number comes from the repo's own builders or stored tables, through your exporter. If a value is missing, render `n/a` with the reason. A blank is never a zero.
2. **One price vocabulary.** Use the `pricing/semantics.py` kinds and labels. No forbidden wording (`pricing/policy.py`); run its scan over your rendered text.
3. **Spreads and crushes are one session's number.** All legs on a session where every leg printed. No cross-day arithmetic.
4. **Units.** The repo's builders already convert; your exporter never converts units itself. A leg shows the venue's unit.
5. **Data:** use any public data you need: anything the repo can fetch (including MATIF layer 37 via `E.refresh("matif")` and Comex Stat unit values) and any new public source. Licensing is not part of this work. Privacy stays: never read client records (`data/workspace/`, `data/reference/{positions,options,clearing}`). `E.write` runs `assert_no_client_records`.
6. **The repo is read-only.** Your exporter writes only to this worktree. Never edit `~/Documents/Coding_Projects/Mirror-Market`, never touch its `data/history/`, never open a PR there.
7. Every number carries its unit, as-of date and kind chip. A stale value gets an age chip.
8. House style: no em dashes in visible text, no "scroll" cues, calm and premium, and the Morning Scan tokens in `world.css` (`--ink --paper --green --bean --muted --rule`, Archivo / Inter / Plex Mono).

## Verify before you report
- Serve your worktree on your own port: `node ~/.claude/plugins/cache/nateherk/nateherk-design/0.2.0/skills/scrollcraft/scripts/serve.mjs --root . --port <yours> &`
- Walk it: `node lab/walk.mjs --url http://localhost:<port>/ --out lab/<name>-desk`, plus `--width 390 --height 844` (phone), `--reduced`, and `?earth=real`. Read the screenshots at your waypoint. Zero JS errors except the favicon 404, no hScroll, and phone panels never overflow the viewport.
- Commit on your branch (`git add -A && git commit`). Do not merge into main and do not touch other branches.

## NOTES.md (your report)
What you built, the data sources (repo function names), what is n/a and why, the screenshots you checked, what you could not verify, and core change requests.

## landed: freight sources and their traps (#742)
- **World Perspectives (primary).** "Grain Vessel Market Indications" in the weekly Transportation Perspectives PDF; budget `FREIGHT_MAX_ISSUE_AGE_DAYS` (14). The listing (`worldperspectives.com/publications/transportation-perspectives`) is read first and names the newest issue. Traps: the listing's date is the *post* date, sometimes a day after the issue (listed 4 Sep, titled "3 September", PDF `-3sep2026.pdf`), so the issue date comes from the title. The PDF is filed under the dated name (`-19nov2026.pdf`, day not zero-padded) or a revision (`-12nov2026v2.pdf`); an unlocked article links its PDF, a locked one does not, though the dated URL still serves it. Order tried: article link, dated URL, dated `v2`. A listed issue with none of them withholds WP freight with "World Perspectives lists <date> but no public PDF at <urls>"; it never falls back to the older issue. A format change in the listing, a PDF or its vessel table withholds WP freight the same way, with the reason (the CDFI can still price its route; EC FOB and duty context still publish). WP skips some weeks (9 Jul, 17 Sep, 26 Nov 2026) and posts Thursday's issue after the 09:00 UTC build.
- **Shanghai Shipping Exchange CDFI (second source).** `en.sse.net.cn/currentIndex?indexName=cdfi` answers JSON: `currentDate`, `lastDate` and every route's value (history needs a login). Soybean routes to North China: `CDFI_CD23` Mississippi (US Gulf) 66,000 t, `CDFI_CD11` Tacoma (PNW) 63,000 t, `CDFI_CD30` Santos 66,000 t. Traps: the retired 55,000 t Gulf (`CD12`) and 60,000 t Santos (`CD10`) lines are still listed with null values, so a route is matched by code AND label, and a renamed label is a format change (the CDFI goes n/a with that reason; WP freight and the boards are untouched); a null value is "no value that day", never 0. Cadence: one value per Shanghai business day, none on Chinese public holidays, so budget `CDFI_MAX_AGE_DAYS` (7) carries weekends and short holidays; Spring Festival and Golden Week withhold it. It names no loading window, so its entry is route-wide (no window). Role: a cross-check on every route it covers while WP is current (gap and dates, no verdict: sizes, days and methods differ); while WP is withheld, the freight on the ranked routes it covers (today only US Gulf to North China: PNW has no FOB on this basis, Santos is not Paranaguá), labelled with its source and date. `landed.json` `freight_fallback` carries it; `world/build.py` `check_landed` fails a fallback past its budget.
- **Never a substitute:** USDA AMS GTR Layer 26 (Gulf/PNW to Japan, monthly) is a benchmark route (LAYERS.md, Layer 26).
