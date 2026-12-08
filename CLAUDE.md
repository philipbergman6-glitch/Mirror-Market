# CLAUDE.md

## Mission

**Public-data soy intelligence and private desk decision support for physical buyers making daily cargo, basis, origin, and hedge decisions.**

That sentence is canonical (map #296) and pinned verbatim by `tests/test_docs_claims.py`.

The soy complex (beans, oil, meal) priced across every venue that matters to a cargo: CBOT, Dalian, Brazil, Argentina, India, Europe, South Africa, Nigeria. Competing crops (palm, rapeseed, sunflower, corn) are carried *because* soy buyers price against them, not as scope creep. The cadence is the product: a daily refresh with honest timestamps, not a screen that ticks.

**What this product does not claim to be.** Each is deliberately out of scope — say so plainly rather than half-building it:

| Not | Because |
|---|---|
| An **execution terminal** | Nothing here is orderable. No blotter, no ladder, no executable quote state. |
| A **real-time market feed** | Measured: the fastest possible CBOT-settlement-to-reader path is **9 h 45 m** (`LATENCY.md` §9). One exception: workstation contract rows link out to TradingView and Barchart; nothing third-party renders on this site (`DESIGN.md` → "Contract-row chart panel"). |
| A **CTRM** | No contract lifecycle: no L/Cs, GAFTA/FOSFA clause handling, washouts, arbitration, or hedge accounting. |
| An **authoritative settlement service** | See invariant 3. |
| A **live counterparty market** | No firm bids/offers, no counterparty terms, no broker network. Desk-entered records are one desk's notes, not a market. |

The Bloomberg-class ambition is **deferred and priced** in `ROADMAP.md` as a commercially-triggered track — not a reason to build toward it speculatively.

The build: fetch → clean/validate → store (SQLite) → analysis → a static site on GitHub Pages + a daily briefing. `config.PRODUCTION_LAYERS` is the authoritative layer roster — count from it, never from prose. All prices display in **USD/MT**.

## Reference docs — read before touching the relevant area

- **`LAYERS.md`** — every data layer: units, cadence, API keys, and every source's known traps. **Mandatory before editing any fetcher.**
- **`ARCHITECTURE.md`** — opens with the **capability-status table**, the one place that says what is specified / implemented / tested / deployed / operationally verified, each cell an evidence pointer.
- **`DESIGN.md`** — all visual/UI decisions. Read before any visual change; never deviate without explicit user approval.
- **`LATENCY.md`** — the data-age vocabulary and objectives.
- **`ROADMAP.md`** — what is deliberately deferred, and the commercial trigger that would reopen it.
- **`CONTEXT.md`** — domain words (weather, hazards, desk terms).
- `data/reference/*/README.md` — desk-entered files.

## Commands

```bash
python main.py                           # full pipeline (all layers)
python main.py --fast                    # prices/FX/curve only, ~1 min
python main.py --doctor                  # every API key set/missing + the layers it gates; exit 1 if a CI-required key is missing

python -m analysis.briefing              # daily market briefing

python scripts/generate_site.py --world-bundle DIR   # whole static site → docs/;
                                         # DIR = world bundle (default $MIRROR_WORLD_BUNDLE, else world/out)
python scripts/generate_site.py --only cbot   # one page (world | scan | accuracy | players |
                                         # origins | workstation | opportunities | <slug>)
```

## Invariants — never break these

1. **Silent failures are worse than crashes.** Hard-fail on invalid/ambiguous input. Run states (`stale`, `failed`, `no_publication`, skipped-unconfigured, …) are distinct, each with its own meaning (`LAYERS.md` → "Layer run states and grading").
2. **Nothing is invented.** NULL means "never learned", 0 means "asked and got nothing", a blank is never a zero, absence never becomes an assumption. Withhold with a reason rather than patch, pad, or substitute.
3. **Price semantics are one shared vocabulary** (`pricing/semantics.py` + `policy.py`) — never a parallel one. Nothing here is a settlement: `PROVEN_SETTLEMENT_SOURCES` is empty; confidence is derived from price type, never asserted, and no number is over-claimed.
4. **The privacy boundary is structural.** Client records (positions, options, clearing, desk workflow, desk assumptions under `data/reference/assumptions/private/`) are gitignored files, never DB tables; private editions go to `data/workspace/`, never `docs/`; public is the only legal default audience. A table in `HISTORY_TABLES` is published as a committed CSV, so a client-record table is one line from publishing the book.
5. **The market is a parameter, never a code path.** Per-market variation lives in the `config.MARKETS` registry descriptor. `if market == "india"` in a builder is the exact drift the contract exists to prevent.
6. **No cloud DB.** CI persistence is git-committed CSVs in `data/history/` (decision 2026-07-30; do not reintroduce Turso/Supabase as a CI requirement); the R2 seed is a *file* copy of the SQLite DB, never queried (`ARCHITECTURE.md` → "Durable DB seed"). **Never edit `data/history/` in a PR** — the `history-guard` CI job fails it; only workflows on main write there (the daily deploy and the manual `backfill-*.yml` runs).
7. **Unit conversion has two sites in the product only**: `pipeline/units.py` and `Source.to_usd_mt`. A `home_per_mt` leg never converts at a later-dated FX rate, and an aligned conversion never satisfies invariant 8 (`ARCHITECTURE.md` → "FX alignment"). Labels have one site too: `Source.quote_unit` (`ARCHITECTURE.md` → "The static site contract"). The verifier (`verify/`) holds its own independently derived constants and imports no product code; if it ever must, its independence is nominal and its tolerances move to `config.py` (`ARCHITECTURE.md` → "Accuracy ledger and the verifier").
8. **Spreads and crushes are one session's number.** All legs struck on a session where every leg printed — no cross-day arithmetic, ever.
10) **Rotating-URL trap** (World Bank, CIRCABC, SAGIS): resolve download links from the landing page each run — a stale deep link serves frozen data at HTTP 200. Fixed-URL sources need a `LAYER_MAX_DATA_AGE_DAYS` budget for the same reason, from the other side.
11) **A wrong number is worse than a gap.** The settlement guard drops unfinished bars; a run before the venue close publishes D−1. That trade is intended.

## Key patterns

- Analysis expects DataFrames with a `Close` column and DatetimeIndex.
- Technicals never compute on raw front-month `Close`: `analysis.loaders.enrich_with_technicals` is the one seam (`LAYERS.md` → roll-day discontinuities).
- Product thresholds live in `config.py`; verifier tolerances live in `verify/tolerances.json`.
- Before investing in `trust/`, read `docs/plans/trusted-path-decision-2026-11-25.md` (checkpoint 2027-03-01, default excise).
- Tests are sandboxed by `tests/_guards.py`: a write inside `data/history/` and any outbound connect both raise. Point `pipeline.history.HISTORY_DIR` at `tmp_path`, stub the fetcher, or mark the test `@pytest.mark.network`.
