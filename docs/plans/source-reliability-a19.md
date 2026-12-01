# Source reliability record for the A11 re-audit

**A19 · [#518](https://github.com/philipbergman6-glitch/Mirror-Market/issues/518)** on map "The narrowed A" [#296](https://github.com/philipbergman6-glitch/Mirror-Market/issues/296). Input to **A11 · engineering re-audit** [#315](https://github.com/philipbergman6-glitch/Mirror-Market/issues/315), next to `ops-requirements-a11.md` (A9). Evidence as of **2026-10-19**, `main` at a392717. Counts come from code, config, git history and the tracker, never from prose.

This is a requirements note. It changes no code or workflow. The store and the computation are one `backlog:integrity` ticket (§2), which blocks the Integrity readiness gate (#314).

**Why it exists.** The fourth audit (2026-10-19, finding 4) found the 2026-10-18 edition published with 34 of 39 layers successful under a green deploy badge, and SAFEX dead for five runs. A3/B3 made the masthead amber. Nothing tells a one-run blip from a dead source, and no availability or recovery figure exists over time. The audit asks for a 30-trading-session record before an A.

**Bar inherited from A9, not reopened:** drift is reported on the page, never paged. A dead source is an outage, not drift, so the bar allows it to reach the owner, but only through the existing rolling-issue channel (§4).

## 1. The availability basket

**Decision.** The availability basket is the set of layers that **accuracy basket v1** (map #472, charted 2026-10-13) reads from. One basket, two questions: is the number right (#472), and was it there (here). A layer whose absence makes a page thinner but leaves every cargo, basis, origin or hedge decision possible is outside the basket. Its availability is reported, but it never decides A11.

**Labelled pre-buyer**, owner-defined, the same way basket v1 is. A12 (#406) gets a **revise-the-basket hook, not a block**: when buyers name a leg they cannot decide without, or one they never use, the basket changes and the 30-session window restarts for any layer that joined.

| Basket v1 stratum | Layer (`config.PRODUCTION_LAYERS` key) | Cadence |
|---|---|---|
| 1 CBOT ZS/ZL/ZM named-contract closes | `forward_curve` (curve snapshot); `contract_bars` (Layer 11b per-contract closes, B37 #534) | Daily |
| 2 DCE beans/meal/oil | `dce` | Daily |
| 3 AgRural Paranaguá + CEPEA indicator | `agrural`, `cepea` | Daily |
| 4 MAGyP official FOB | `magyp_fob` | Daily |
| 5 US Gulf basis (AMS 3147) | `gulf_bids`; board leg `contract_bars` | Daily |
| 6 FX BRL/CNY/INR/ZAR | `currencies` | Daily |
| 7 Board crush (CBOT named) + DCE crush | none. Available when strata 1 and 2 are | — |
| 8 One landed origin→destination row | none. Available when strata 1, 3–6 are (the assumption stack is desk-entered, not a layer) | — |
| 9 US processor cash oil/meal (AMS 3511) | `us_processor_cash`; board leg `contract_bars` | Weekly |

**Nine layers** (eight as first drawn; `contract_bars` joined with B37 #534, below). Derived strata (7, 8) get no availability figure of their own. A derived number is available exactly when every leg is, which follows from invariant 8 (one session's number, every leg printed).

**Deliberately outside**, each with its reason:

- `prices` (CBOT continuous front month): not in basket v1 because named contracts carry a month. It is already in `main.CRITICAL_LAYERS`, so its failure fails the pipeline's exit code. That is a stronger rule than this one.
- India (`india_domestic`, `sea_india`, `sopa_crop`): out of v1 for the same reason as accuracy (private edition, geo-block, Agmarknet dead #449). They join when #472's India strata do.
- `safex`, CONAB, Comex Stat, weather, macro, balance sheets, freight, rivers, cyclones: each degrades a market page or the context frame. None is a leg of a basket number.

**A layer is in the basket because a basket number reads it, not because its name matches a stratum** (B37 [#534](https://github.com/philipbergman6-glitch/Mirror-Market/issues/534), fifth audit finding 1). The basket was first drawn as eight layers, with `contract_bars` outside as "history for charts and technicals". Then #512 (PR #525) moved the Gulf basis (stratum 5) onto the AMS-named contract's own Layer 11b close, read through `close_history`. The AMS 3511 cash legs (stratum 9) were already struck that way. So the basket could read 100 % available while block 04 withheld for want of a close. `contract_bars` joined, and the 30-session window restarts for it.

The rule is now tested, not just stated. `config.AVAILABILITY_BASKET_BLOCKS` names the basket-grade market blocks, each with its stratum. `app.markets.block_reads` reads off each block's descriptor the tables it reads and the layer that writes each one. `tests/test_availability_basket.py` fails when any of those layers is outside the basket. Every basket-grade builder is also run, struck end to end, against SQLite with an authorizer that records every table read (`tests/test_market_blocks.py`; tighter fixtures for the Gulf basis in `tests/test_availability_basket.py` and the cash-leg panel in `tests/test_processor_cash.py`). A read the derivation omits fails too: that is how the FX rule was found to follow the market's currency pair, not the leg's unit (Argentina's USD-native price block still reads `currencies`). Block 04 is basket-grade only for the Gulf. Brazil's, Argentina's and Dalian's basis is struck over the provider front month (`prices`), which basket v1 excludes, so those spreads are not basket numbers. AgRural's level (stratum 3) appears only as the local leg of Brazil's block 04. "Leg available, spread withheld" is calculation availability, which belongs to A12 (#406), not to this basket.

**There is already a second list.** `config.TRIAL_CRITICAL_LAYERS` (config.py:4368, 12 layers, read by `analysis/trial/metrics.py` and `scripts/trial.py day`) measures "critical source availability" for the Phase 5 trial. It holds `fred`, `export_sales`, `psd`, `weather` and `prices`, which are context rather than legs, and it lacks `us_processor_cash`. Its comment still says "all 27". Two availability baskets is the parallel-vocabulary drift invariant 3 warns about. **Requirement 1.1:** one tuple, `config.AVAILABILITY_BASKET`, holding the layers above (eight as built by B34, nine since B37). The trial reads it in place of `TRIAL_CRITICAL_LAYERS`, which is deleted, so the trial and A11 measure one thing. A test pins it to basket v1's strata.

## 2. Where the record comes from

**What is persisted today:**

| Source | What it holds | Usable as the record? |
|---|---|---|
| `data/history/data_freshness.csv` | **Current state only**: one row per layer (PK `layer_name`, `pipeline/history.py:52`), overwritten each run. Has `status`, `observed_at`, `last_success`, `keys_returned/expected` | No as a table. **Yes as git history**: 68 snapshot commits since 2026-08-23 can be replayed (§3, preliminary record) |
| `data/history/layer_partial_streak.csv` | The current open `usable_partial` streak per layer (A3 #300 §6), in `AUTHORITATIVE_STATE_TABLES` | No. It is a current-state table, not a log. **Empty means no streak is open now.** It does not mean nothing was recorded |
| `manifest.json` `coverage` | Per-layer `status` + `observed_at` per edition (`app/manifest.py:65`) | No. Overwritten each deploy, not archived (A9 2.2 gap) |
| `ci-alert` issue comments (#398 and 16 predecessors) | Failing layers per run, with run URL | No. Lists hard failures only (no success, partial or `no_publication` rows), and is split across issues closed by each green run. It is the right **surfacing check** (§3 T4), not the store |
| `scripts/trial.py day` | Critical-layer count per day, written to the private trial dir | No. Manual, private, success-only (counts `usable_partial` as down) |

**Why the git replay is not enough:**

1. It captures **the day's final state only**. On 2026-10-13 the deploy ran 7 times and `gulf_bids` failed in two of them, but the final snapshot shows `success`.
2. A run that died before the history commit leaves no trace. That is where "no edition today" ought to show up.
3. It depends on `[skip ci]` snapshot commits never being squashed, and it needs git archaeology for every computation.

**Decision: yes.** The store is a committed, **append-only** `data/history/layer_runs.csv`, written only by the workflows that already write `data/history/` (deploy and retry), per invariant 6. One row per (run, layer):

| Column | Meaning |
|---|---|
| `run_id`, `workflow`, `run_started_at` | GitHub run identity. Shared with A9 2.1's manifest SHA/run-id requirement, so one id joins edition to record |
| `session_date` | The CBOT session the run's edition serves (the date the settlement guard resolved to), not the runner's calendar day |
| `layer_name` | A key in `config.PRODUCTION_LAYER_KEYS` |
| `status` | The `pipeline/grading.py` state as graded, unchanged: `success` / `usable_partial` / `incomplete` / `stale` / `failed` / `no_publication`, plus `skipped_unconfigured` and `not_run`. No new state words (A9 §4) |
| `observed_at` | The publication date observed (the row's `data_freshness.observed_at`) |
| `rendered_at` | That edition's manifest `generated_at`, blank if no edition was promoted |

**Derived, never stored:** age at render (`rendered_at − observed_at`), streaks, recovery sessions. Storing a derived value next to its inputs invites the two to disagree (invariant 2).

**Constraints on the build:**

- **Privacy:** layer states are public (the Layer Freshness table already publishes them). Private layers (`config.PRIVATE_LAYERS`; empty since 2026-12-01 — `sea_india` and `sopa_crop`, named here when this plan was written, became public under A18 on 2026-10-21, and `matif`, private from 2026-11-05, on 2026-12-01) carry only `layer_name` + `status`, and so does every other public surface: the manifest, the Layer Freshness table and the MCP tools read them through `pipeline.public_view`, and a dated freshness row for one is refused by the MCP everywhere and by the history export inside GitHub Actions, the only committer of `data/history/`; a desk export proceeds with one WARNING (#567, option B). No client record touches this table (invariant 4).
- **Not a snapshot table.** `HISTORY_TABLES` export is "PK-keyed snapshot". This needs an append path that refuses to rewrite an existing `(run_id, layer_name)` row.
- **A missing run must not look like a quiet day.** A weekday session with no row at all is `no_run` in the computation, counted as unavailable for every basket layer. Absence never becomes an assumption (invariant 2).
- **Size:** 39 rows × ~2 runs/day × ~260 sessions ≈ 20k rows/year. Fine for a committed CSV.
- **Backfill:** the git replay may seed the store, but every backfilled row carries `run_id = reconstructed:<commit>` so it is never mistaken for a logged run.

**Graduated as [B34 · Source reliability record](https://github.com/philipbergman6-glitch/Mirror-Market/issues/520)** (`backlog:integrity`), natively blocking #314.

## 3. The evidence A11 must see

The computation is one function over `layer_runs.csv` (A9 §4's rule: computed once, existing states only). Its output goes in `manifest.json` beside `coverage` and `latency`, so A11 reads it from the edition and not from a side script.

**Window:** the last **30 weekday CBOT sessions** that ended before the audit, counted on `session_date`. Weekend dispatches add runs, never sessions. The window never reaches back across a gap T1 does not tolerate: the last gap of more than 2 sessions with no run anywhere in the record **restarts** it at the first logged session after that gap, and every figure below — T1 to T4 — is computed over the restarted window (`manifest.json` → `reliability.window.restarted_at`, with `restart_gap` and `evidence_sessions`). Taking the last 30 first and measuring the gap inside the cut would trim the gap instead of enforcing it (#533). While such a gap is still open at the window's end there is no evidence yet: the block's state is `restarting`, its figures are absent, and `data` still states the gap (`record_started`, `gap_first_session`, `restart_gap`) and `T1_continuous.met: false`.

**Per basket layer:**

| Figure | Definition |
|---|---|
| Sessions | The layer's own denominator: the window's sessions from the layer's first row in the whole record (all of them for a layer with no row at all). Since 2026-11-25 (#638, below) |
| Logged sessions | Sessions in the window with at least one row for the layer |
| Availability % | Sessions on which **any** run graded `success`, `usable_partial` or `no_publication` ÷ the layer's own sessions (÷ 30 until 2026-11-25, see "Rule change, 2026-11-25: availability from the layer's first row"). `stale`, `failed`, `incomplete`, `disabled`, `skipped_unconfigured`, `not_run` and `no_run` count as unavailable. Until 2026-11-25 this was the session's **last** run (see "Rule change, 2026-11-25" below) |
| First-run availability % | The same, on each session's **first** run, over the same denominator. Shows how much the retry is carrying |
| Failed runs | Runs that asked the source and did not deliver (`failed`, `stale`, `incomplete`, `not_run`), and how many of them fell on a session that is still available. Keeps run-level failures visible under the any-success rule |
| Longest unavailable streak | Consecutive sessions unavailable |
| Median recovery | Median length, in sessions, of the closed unavailable streaks |
| Open at window end | Whether the layer is unavailable on the last session |
| Surfaced within one run | Share of failing runs (any layer) with a `ci-alert` comment from that same run naming the layer |

Non-basket layers get the same figures, reported, never gating. Edition level: share of weekday sessions with a promoted edition, reported (A9 0.4 already declines a same-day threshold).

**Thresholds below which A11 cannot pass** (pre-buyer, owner-revisable at A12, same status as basket v1):

| # | Threshold | Why this number |
|---|---|---|
| T1 | The record is **continuous**: 30 consecutive weekday sessions logged by the store, with **no gap of more than 2 sessions without a run**, else the window restarts at the first logged session after the gap and T1 waits for 30 weekday sessions from there. Shorter gaps stay in the window as `no_run` and count against T2 | A record with holes is not a record. The 2026-09-08→09-18 deploy outage would have reset it |
| T2 | Every basket layer **≥ 90 %** available (≤ 3 of 30 sessions down), over **30 sessions of its own** (session floor, #638) | One bad session a fortnight on a decision leg, retries included. Today's replay sits at 93–100 % for the basket, so this is a floor to hold, not a stretch |
| T3 | Every basket layer's **longest streak ≤ 5 sessions**, over **30 sessions of its own** (session floor, #638), and every streak of ≥ 3 sessions raised a dead-source alert (§4) | Five sessions is one desk week. Past that a buyer has priced a week of cargoes without the leg. The alert clause tests that the dead-source rule fires, not just exists |
| T4 | **Surfaced within one run = 100 %**, all 39 layers | Invariant 1. One unsurfaced failure is a silent failure |

No paging SLO. Nothing here wakes anyone or reddens a run (A9 bar).

### Rule change, 2026-11-25: a session is available if any run succeeded

**Owner decision on [#518](https://github.com/philipbergman6-glitch/Mirror-Market/issues/518), 2026-11-25** (raised in PR #615). Until then a session's verdict was its **last** run's word, so a later failed re-run erased earlier successes: push run 44526078466 (a merge, 12:50 UTC on 2026-11-19) failed `magyp_fob` after two successful runs for session 2026-11-18, and the session counted as a miss (`magyp_fob` 85.7 % over the 7-session window). Now a session is available if **any** of its runs graded available.

- Run-level failures stay visible as their own figure: `failed_runs` per layer (`failed`, `stale`, `incomplete`, `not_run`) and `failed_runs_on_available_sessions`, beside first-run % and surfaced %.
- The dead-source relay (§4) reads the same session rule. A session whose every run failed still extends a streak; one with any success breaks it, because the source answered. A session counts as "only skipped" (never dead, Layer 37 on CI) only when every run on it was `skipped_unconfigured`, not just its newest.
- The desk cutoff report (`decision_cutoff_report`) asks a different question, whether the whole basket was in one promoted edition by the cutoff, and is per edition, so it is unchanged.
- **What would reverse this:** evidence that a failed re-run changes what is rendered, i.e. a number withheld, not just a status mark. Then last-run-wins returns. Measured in the wave-4 review (2026-11-25, rebuilt 44526078466 edition): **partly met.** Market pages and the headline changed only in status marks, but two readers reacted to the latest run alone — the opportunity board's `ingest_outage` blocker (Argentina crush 78.2 → 67.2, "cannot be worked today") and block 07's customs-exports withhold. The owner chose **option B** over reverting: keep any-success, and narrow those two readers.
- **Option B (#632):** both readers now fire only when the latest run graded an outage **and** no usable run (`success` / `usable_partial`, the words that advance `last_success`) stored rows on the session it served. `pipeline.reliability.recovered_in_session` is the one rule, read from `data_freshness` (`last_success` vs `last_attempt`, each mapped by `layer_runs.session_date_for`); a session whose every run failed still blocks and withholds. The failed run stays visible as a status mark and in the manifest's `failed_runs`.

### Rule change, 2026-11-25: availability from the layer's first row, with a session floor

**Owner decision on [#638](https://github.com/philipbergman6-glitch/Mirror-Market/issues/638), 2026-11-25** (adopting an independent advisory review). #649 had already started a layer's *streaks* at its own first row (`pipeline.reliability.streak_sessions`); availability % still divided by the whole window, so a layer that joined mid-window carried the weekdays before the roster had it as `no_run` misses. At the 2026-11-10 cut afex read 11.1 % (2 of 18), 14 of its 16 misses from before it existed.

- Availability % and first-run availability % now divide by the layer's own `sessions`: the window from the layer's first row in the whole record (never a window's first row for it). afex at 11-10: 50.0 % (2 of 4). This is §1's "the window restarts for any layer that joined", applied to the percentages.
- A layer with **no row at all** keeps the whole window, so it reads 0 %, never blank: silence over the whole record is the layer going dark, not a later start (the same rule `streak_sessions` applies to streaks).
- **Session floor.** T2 and T3 are `met: false` while any basket layer has fewer than `RELIABILITY_WINDOW_SESSIONS` (30) sessions of its own, and say so (`reason` names each short layer, `floor_sessions` the target). Without it a basket layer that joined two sessions ago reads 2 of 2 = 100 % with no streak and would pass both. The floor is the target window, not the cut's length, so a restarted window holds T2 and T3 back too.
- **This is the third rule change this week that can only raise a figure** (any-success, streak start, now availability start). Each is right on its own merits; the floor is what stops this one reading as flattering, and it lowers a verdict today: on the 2026-11-24 cut (window restarted at 11-13, 8 of 30 sessions) T2 and T3 went from met to not met. Replayed over every session cut 2026-10-16→11-24: no basket figure changes; afex's availability and first-run % change on the 11-05→11-10 cuts only; T2 and/or T3 change from met to not met on every cut that has figures (the two `restarting` cuts, 11-11 and 11-12, have none), because no window in the record has yet reached 30 sessions.
- **What would reverse this:** a buyer or auditor who wants one fixed window for every layer. Then the whole-window figure returns as primary, with the own-record figure beside it.

### Preliminary record (git replay, not the A11 evidence)

`git log` over `data/history/data_freshness.csv`, last snapshot per UTC day, last 30 snapshot days (2026-08-25 → 2026-10-18). That covers **40 weekday sessions, 12 of which have no snapshot at all** (2026-08-27, 09-08→09-18 deploy outage, 10-01, 10-02), and one Sunday dispatch (10-18). **It fails T1 by construction.** It is shown to calibrate T2/T3, and as the backfill seed.

| Basket layer | Snapshots | Avail. % | Longest streak | Down on |
|---|---|---|---|---|
| `forward_curve` | 30 | 100 | 0 | — |
| `dce` | 30 | 100 | 0 | — |
| `agrural` | 30 | 97 | 1 | 10-06 |
| `cepea` | 30 | 100 | 0 | — |
| `magyp_fob` | 30 | 97 | 1 | 09-04 |
| `gulf_bids` | 30 | 93 | 1 | 09-24, 10-16 (and two intraday failures on 10-13 the final-state replay hides) |
| `currencies` | 30 | 100 | 0 | — |
| `us_processor_cash` | 11 (layer added 2026-10-05) | 100 | 0 | — |

Outside the basket: `india_domestic` 27 % (open streak 7, #449), `safex` 80 % (open streak 4 snapshot days / 7 runs, B32 #515), `conab`/`conab_precos` 90 % (open, #517), `comexstat` 82 % of 11. `weather` is 77 % `success` but 100 % available (7 `usable_partial` days).

**T4 check, done by hand for the #398 era:** every snapshot from 2026-10-08 on that carried a failed layer (19 runs) had a same-day #398 comment naming every failed layer. 19/19, nothing unsurfaced. The automated figure must reproduce this per run, not per day.

## 4. Does a dead source need a second rule?

**Yes.** The per-run #398 comment fired correctly on every SAFEX failure (§3). The failure was not silence. It was **sameness**: a dead source and a blip produce identical comments, and the only way to see "dead for 5 sessions" is to diff a thread by eye. A3 already solved the same problem for partials. `ci-catalog-drift` opens a distinct rolling issue after `USABLE_PARTIAL_ESCALATION_RUNS = 3` consecutive `usable_partial` runs (config.py:2538, `scripts/ci_layer_alert.py`). Outages need the same treatment.

**Rule (requirement 4.1):**

- **Trigger:** a layer unavailable (§3 definition) on **3 consecutive sessions**. Counted in sessions, not runs: 2026-10-13 had 7 runs, so a run count would call a one-morning blip dead.
- **Scope:** **all 39 layers**, with basket layers marked *decision-impairing* in the issue. The motivating case (SAFEX) is outside the basket. The rule costs the same either way, and a dead non-basket source is still an outage someone has to fix.
- **Channel:** one rolling issue, label `ci-dead-source`, distinct from `ci-alert`. **Commented only on a state change**: a layer crosses 3 sessions, or a dead layer recovers (with its streak length). It is closed when no layer is dead. This adds no per-run notification, so on a bad week the owner gets fewer messages, not more.
- **Computed from `layer_runs.csv`**, not from a second streak table. The streak is a derived value (§2). `layer_partial_streak` stays as A3 built it, and folding it into the record is the build ticket's call, not this one's.
- **Never reddens a run.** It is a relay, like `ci_layer_alert.py`: `continue-on-error`, so a broken alerter never blocks a deploy.

The per-run #398 comment stays as it is. It is T4's evidence.

## Checklist for A11 (one line each)

- [ ] 1.1 one `AVAILABILITY_BASKET` tuple (9 layers: basket v1 strata + `contract_bars`, B37 #534); `TRIAL_CRITICAL_LAYERS` retired into it; test pins it; every table a basket-grade block reads is written by a basket layer (tested)
- [ ] 2 `data/history/layer_runs.csv` append-only, deploy/retry only, one row per (run, layer), `no_run` sessions detected; backfill rows labelled `reconstructed`
- [ ] 3 reliability figures computed once into `manifest.json`; 30 weekday sessions logged
- [ ] T1 record continuous (no gap > 2 sessions)
- [ ] T2 every basket layer ≥ 90 % available
- [ ] T3 every basket layer's longest streak ≤ 5 sessions; every streak ≥ 3 raised a dead-source alert
- [ ] T4 every failing run surfaced in the same run (100 %)
- [ ] 4.1 `ci-dead-source` rolling issue, 3-session trigger, state-change comments only, never a red run
