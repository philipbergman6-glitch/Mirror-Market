"""
Mirror Market configuration.

Ticker symbols, API keys, and shared settings live here so every
module can import them from one place.
"""

import logging
import os
from dataclasses import dataclass
from datetime import date as _date
from pathlib import Path
from typing import Any, TypedDict

from dotenv import load_dotenv


# ---------------------------------------------------------------------------
# API keys — load the local env file before anything reads os.getenv
# ---------------------------------------------------------------------------
# Every key below is an `os.getenv(...)` at import time, so the file has to be
# in the environment *before* this module finishes importing — a later
# load_dotenv() would be a no-op against constants already bound to "".
#
# `override=False` is the point: a variable already in the environment wins.
# CI sets its keys from GitHub secrets and has no env file at all, so this is
# inert there; locally it is the difference between a run that fetches and a
# run that skips every keyed layer while looking healthy. Before this, nothing
# in the repo loaded the file, so a populated .env still left FAS_API_KEY ==
# "" and Layers 2/3/10/13/16 quietly degraded (#237 follow-up).
def _load_env_file(path: Path) -> bool:
    """Put `path`'s variables in the environment. True if the file existed."""
    if not path.is_file():
        return False
    load_dotenv(path, override=False)
    return True


ENV_FILE = Path(__file__).resolve().parent / ".env"
ENV_FILE_LOADED = _load_env_file(ENV_FILE)


# ---------------------------------------------------------------------------
# Logging — call setup_logging() once at startup (in main.py)
# ---------------------------------------------------------------------------
def setup_logging(level=logging.INFO):
    """
    Configure the root logger with a clean, timestamped format.

    Every module that does `logger = logging.getLogger(__name__)` will
    inherit this format automatically — no per-file setup needed.

    Levels (from most to least verbose):
        DEBUG   → fine-grained diagnostic info
        INFO    → confirmation that things are working
        WARNING → something unexpected but not fatal
        ERROR   → something failed
    """
    logging.basicConfig(
        level=level,
        format="[%(asctime)s] %(levelname)s — %(name)s — %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S",
    )


# ---------------------------------------------------------------------------
# Network settings
# ---------------------------------------------------------------------------
REQUEST_TIMEOUT = 30    # seconds — used by every fetcher's HTTP calls
MAX_RETRIES = 3         # how many times to retry a failed request
# A 429's Retry-After is honoured up to this many seconds. Asked to wait longer, a fetcher gives up at
# once with the reason: retrying sooner only draws another 429, and waiting longer stalls the run (#834).
RETRY_AFTER_MAX_S = 120
# AKShare (Layer 9) calls requests.get with no timeout, so a hung Sina answer
# would block until the job's own timeout kills the run (#689: run 45802035610,
# 2026-11-26, 15 min on DCE Y0). Each call gets a wall-clock deadline, and each
# fetch a budget: 23 calls (8 continuous + 3 products × 5 months) × MAX_RETRIES × the deadline would otherwise still
# outlast the 15-minute refresh job when Sina is down outright.
AKSHARE_CALL_TIMEOUT = REQUEST_TIMEOUT   # seconds per attempt
DCE_FETCH_BUDGET_S = 180                 # seconds per fetch_dce_* call

# Minimum non-empty keys for a multi-key layer to count as fully healthy.
# Below the floor the layer is recorded as failed freshness ("partial") —
# 1 of 13 currencies is an outage, not a success. Layers not listed here
# succeed with any non-empty key.
# Counts in the trailing comments are derived, not authoritative — the
# denominator each layer is actually graded against lives in
# LAYER_KEY_CATALOGS below, and tests/test_layer_coverage.py asserts every
# floor here fits inside its catalog.
LAYER_MIN_KEYS = {
    "prices": 8,       # of 10 tickers
    "currencies": 8,   # of 11 pairs
    "fred": 8,         # of 9 series
    "weather": 18,     # of 24 regions (M14 #207 remapped the set)
    "cot": 7,          # of 10 commodities
    "psd": 5,          # of 10 commodities
    "dce": 3,          # of 14 frames (6 DCE + 2 CZCE continuous, 6 named-month products)
    "usda": 2,         # of 3 stats (production, area harvested, yield)
    "export_sales": 4,  # of 6 commodities
    "forward_curve": 7,  # of 9 commodities
    "contract_bars": 7,  # of 9 commodities — same roster as forward_curve
    "eia": 2,          # of 3 series
    # Both GTR legs demand *every* key. Each layer has exactly two, they come
    # out of one workbook in one download, and there is no such thing as one
    # route publishing while the other does not — so a missing key is a parse
    # fault, never an off-day, and a floor of 1 would let half a layer go dark
    # while the run stayed green.
    "gtr_ocean_freight": 2,  # of 2 routes
    "gtr_vessels": 2,        # of 2 port regions
    # Beans, meal and oil come back in one Comex Stat response. Brazil exports
    # all three every month, so a missing product is a parse or filter fault,
    # never a quiet month.
    "comexstat": 3,          # of 3 products
    # NASS Fats & Oils (Layer 39): four items out of one table in one zip.
    # A missing item is a renamed row, never a month NASS skipped.
    "nass_fats_oils": 4,     # of 4 items
    # Both Mississippi gauges come out of the same NWPS API on the same run.
    # One gauge answering while the other does not is our transport or a
    # renamed LID, never "that stretch of river had nothing to report" — a
    # river always has a level. A floor of 1 would let the Memphis leg, which
    # is the one the basis trades off, go dark behind a green St. Louis.
    "river_us": 2,           # of 2 gauges
    # Three keys from two EPA surfaces (a CSV and the Qlik app). Each answers
    # a different question — how much was made, what it is worth, what is
    # required — so losing any one leaves the block unable to say what it is
    # for. Every key is required.
    "epa_rfs": 3,            # of 3 keys
}

# Systemic-outage backstop: exit non-zero when more than this many active
# (non-disabled) layers fail in one run, even if the critical layers passed.
MAX_FAILED_LAYERS = 5
RETRY_DELAY = 2         # seconds between retries

# Authoritative operational inventory. The public masthead, About Data table,
# pipeline summary, and smoke contract all consume this catalog so their
# denominator cannot drift. Some numbered groups carry independently runnable
# sub-layers (``15`` and ``15b``), so the layer count exceeds the group count;
# count both from this tuple, never from prose (tests/test_docs_claims.py).
PRODUCTION_LAYERS = (
    ("prices", "1", "Yahoo Finance (CME/CBOT/ICE)", "Daily", "10 commodity futures"),
    ("usda", "2", "USDA NASS QuickStats", "Annual", "US production, area and yield"),
    ("crop_progress", "2b", "USDA NASS QuickStats", "Weekly/seasonal", "US crop progress and condition"),
    ("fred", "3", "Federal Reserve (FRED)", "Daily/Monthly", "Dollar, CPI, rates and yields"),
    ("cot", "4", "CFTC", "Weekly", "10 commodities positioning"),
    ("weather", "5", "Open-Meteo", "Daily + forecast", "19 growing regions"),
    ("psd", "6", "USDA FAS (PSD)", "Monthly", "10 commodities × 28 countries + World"),
    ("currencies", "7", "Yahoo Finance (FX); ECB reference rates (CNY, EUR); BCB PTAX (BRL)", "Daily",
     "11 currency pairs"),
    ("worldbank", "8", "World Bank Pink Sheet", "Monthly", "Palm and rapeseed oil benchmarks"),
    ("dce", "9", "AKShare (DCE/CZCE)", "Daily", "Chinese oilseed futures"),
    ("export_sales", "10", "USDA FAS (Export Sales)", "Weekly", "6 commodities and buyers"),
    ("forward_curve", "11", "Yahoo Finance (Contracts)", "Daily", "9 commodity forward curves"),
    ("contract_bars", "11b", "Yahoo Finance (Contracts)", "Daily", "Named-contract daily bar history"),
    ("wasde", "12", "USDA WASDE", "Monthly", "Supply and demand forecasts"),
    ("eia", "13", "EIA", "Weekly/Monthly", "Ethanol, biodiesel and diesel"),
    ("crush_inspections", "14", "USDA NASS + AMS", "Monthly/Weekly", "Crush and export inspections"),
    ("conab", "15", "CONAB", "Monthly", "Brazil crop estimates"),
    ("conab_precos", "15b", "CONAB", "Weekly", "Paraná farmgate prices"),
    ("india_domestic", "16", "NCDEX spot · MSAMB", "Daily", "Indore spot and Maharashtra mandi soy"),
    ("cepea", "17", "CEPEA/ESALQ", "Daily", "Brazil soy indicators"),
    ("safex", "18", "JSE SAFEX via Grain SA", "Daily", "South Africa soy futures, last traded"),
    ("jse_mtm", "18b", "JSE (daily MTM file)", "Daily", "South Africa soy and sunflower MTM by contract month"),
    ("agrural", "19", "AgRural", "Daily", "Paranaguá port soy bid"),
    ("gulf_bids", "20", "USDA AMS", "Daily", "CIF NOLA Gulf bids"),
    ("magyp_fob", "21", "Argentina MAGyP", "Daily", "Official FOB beans, oil and meal"),
    ("ec_oilseeds", "22", "European Commission", "Weekly", "EU Moselle rapeseed FOB"),
    ("sagis", "23", "SAGIS", "Weekly", "South Africa producer deliveries"),
    ("sagis_smd", "24", "SAGIS", "Monthly", "South Africa soy supply and demand"),
    ("cec", "25", "Crop Estimates Committee (SA)", "Monthly", "Official crop estimates"),
    ("gtr_ocean_freight", "26", "USDA AMS (Grain Transport Report)", "Monthly", "Gulf and PNW to Japan ocean freight"),
    ("gtr_vessels", "26b", "USDA AMS (Grain Transport Report)", "Weekly", "Gulf and PNW grain vessel lineups"),
    ("river_us", "27", "NOAA NWPS (stage via USACE/USGS)", "Daily + forecast", "Mississippi at Memphis and St. Louis"),
    ("river_ar", "28", "Argentina INA (Prefectura reading)", "Daily", "Paraná at Rosario"),
    ("epa_rfs", "29", "US EPA (Renewable Fuel Standard)", "Monthly", "RIN generation, RIN prices and RVOs"),
    ("us_processor_cash", "30", "USDA AMS (MARS, report 3511)", "Weekly", "US processor cash soybean oil and meal"),
    ("comexstat", "31", "MDIC/SECEX Comex Stat", "Monthly", "Brazil soy, meal and oil exports"),
    ("sea_india", "32", "SEA India (weekly rate sheet)", "Weekly", "India bean, meal and oil rate sheet"),
    ("sopa_crop", "33", "SOPA (state-wise crop estimate)", "Annual", "India soybean crop by state"),
    ("cyclones_nhc", "34", "NOAA NHC", "Per advisory, read daily",
     "Tropical-cyclone forecast tracks and wind radii — Atlantic, East/Central Pacific"),
    ("cyclones_jtwc", "35", "JTWC", "Per advisory, read daily",
     "Tropical-cyclone forecast tracks and wind radii — West Pacific, Indian Ocean, Southern Hemisphere"),
    ("afex", "36", "AFEX (Africa Exchange)", "Daily", "Nigeria soybean reference price"),
    # Public since 2026-12-01 (owner decision): runs in CI like every layer.
    # A "(private)" description is what PRIVATE_LAYERS is derived from
    # (tests/test_reliability.py); none carries it now.
    ("matif", "37", "Euronext MiFIR delayed trades + ESMA FIRDS", "Daily",
     "MATIF rapeseed (ECO) last trade by contract month"),
    ("anec", "38", "ANEC (Cargonave line-up data)", "Weekly",
     "Brazil soy, meal and corn shipments and line-up by port"),
    ("nass_fats_oils", "39", "USDA NASS Fats & Oils", "Monthly",
     "US soybean crush, oil and meal output and oil stocks — all US crushers"),
)
PRODUCTION_LAYER_KEYS = tuple(layer[0] for layer in PRODUCTION_LAYERS)
# Layers whose rendered output is the private desk edition only. Their dates
# are private too (owner decision on #567, 2026-11-25): every public surface
# shows the layer name and its status and nothing else — the run record
# (data/history/layer_runs.csv), the manifest, the Layer Freshness table and
# the MCP tools, all through pipeline.public_view. A dated freshness row for
# one raises PrivateLayerLeak: always at MCP startup (its image is built in
# CI), and at the history export only inside GitHub Actions — the one place
# that commits data/history/; a desk run of a private layer proceeds with
# one WARNING (owner decision on #567, option B).
# Empty: SEA (32) and SOPA (33) were opened on 2026-10-21, and MATIF (37),
# private from 2026-11-05, on 2026-12-01 by owner decision. The mechanism
# stays for the next private source.
PRIVATE_LAYERS: tuple[str, ...] = ()

# ---------------------------------------------------------------------------
# Fast refresh — the price-only path (`python main.py --fast`)
#
# The daily build re-downloads every layer, and the measured cost of that is
# dominated by one thing: DEFAULT_HISTORY_PERIOD is 15 years, and a 15-year
# yfinance pull benchmarked at 24-32 s per ticker against 1-3 s for a short
# window (2026-08-19, see LATENCY.md). Twenty tickers of history is most of the
# 6m02s the 2026-08-18 production run spent inside its layers.
#
# The fast path exists because the numbers a trader reprices on intraday are a
# small, cheap subset of that: the board, its curve, and the FX every
# `home_per_mt` leg converts through. Everything else on the site — a weekly
# CFTC report, a monthly WASDE, a crop estimate — cannot have changed between
# two runs on the same day, so re-fetching it would buy nothing and cost the
# whole runtime.
#
# Three deliberate exclusions, each of which looks like it belongs here:
#   dce           — the DCE closes 15:00 CST, i.e. before any refresh we would
#                   schedule; a second fetch the same day re-reads one file.
#   the physical  — cepea/agrural/gulf_bids/magyp_fob publish once a day. They
#     origin legs   would be legitimate additions to a *second* daily build,
#                   but they are scrapers against unfriendly upstreams and
#                   running them more often trades their reliability for
#                   freshness they do not have (Layer 16's 2026-08-11 rate-limit
#                   blackout is the standing example).
#   india_domestic— shares that hazard, and re-reads a month per call.
#
# contract_bars (Layer 11b) is here by owner decision 2026-12-09 (#795): the
# Gulf basis strikes on the named contract's own close, so a fast edition
# without it showed the crush on session D and withheld the basis for want of
# the same contract's D close. It re-reads each listed contract in full
# (period="max", not the short window): that is how the layer self-heals, and
# its cost on this path is measured in LATENCY.md §4.
#
# So: what moves, and only what moves.
FAST_REFRESH_LAYERS = ("prices", "currencies", "forward_curve", "contract_bars")

# History is already stored and re-downloading it is the entire cost above. A
# month covers any weekend-plus-holiday gap the fast path could need to backfill
# while staying inside the cheap window; INSERT OR REPLACE makes the overlap
# free. The daily build uses it too, but only when its run started from a
# restored R2 seed no older than SEED_SHORT_WINDOW_MAX_AGE_DAYS — the seed is
# the history the window would otherwise re-download (measured 2026-11-17 at
# 6–13 s for Layers 1+7 together — the benchmark above is from 2026-08 and the
# gain today is seconds, plus fewer 15-year Yahoo requests). Any other start (no seed,
# failed restore, stale seed) pulls DEFAULT_HISTORY_PERIOD, as every daily build
# did before the seed existed.
FAST_REFRESH_HISTORY_PERIOD = "1mo"

# The oldest R2 seed (by its built-at stamp) that may skip the full history
# download. A "1mo" yfinance window reaches back ~30 calendar days; 21 leaves
# 9 days of overlap, so a seed this old still meets the window with no gap
# between its newest stored bar and the oldest fetched one. The quick refresh
# refuses an older seed outright (it has no full-history fallback).
SEED_SHORT_WINDOW_MAX_AGE_DAYS = 21

# ---------------------------------------------------------------------------
# Layer 1 — yfinance ticker symbols (data sourced from CME / ICE / CBOT)
#
# Core commodities (soybean complex) PLUS competing/rotation
# crops and downstream demand. Without corn, wheat, sugar, and livestock
# the analysis would be misleading — these directly drive soybean acreage
# decisions and feed demand.
# ---------------------------------------------------------------------------
COMMODITY_TICKERS = {
    # ── Soybean complex (core) ──
    "Soybeans":     "ZS=F",   # CME/CBOT — benchmark global soybean price
    "Soybean Oil":  "ZL=F",   # CME/CBOT — cooking oil + biodiesel
    "Soybean Meal": "ZM=F",   # CME/CBOT — animal feed protein

    # ── Competing/rotation crops ──
    # Corn is THE #1 driver of soybean acreage: when corn is more profitable,
    # farmers plant less soy. Missing corn = missing the biggest supply signal.
    "Corn":         "ZC=F",   # CBOT — largest US crop, soybean rotation partner
    "Wheat":        "ZW=F",   # CBOT — competes for acreage, food inflation proxy
    "Sugar":        "SB=F",   # ICE — competes with ethanol, affects biofuel demand
    "Cotton":       "CT=F",   # ICE — competes for acreage in US South, Brazil, India

    # ── Downstream demand (feed) ──
    # Soybean meal IS animal feed. Not tracking livestock = blind to demand side.
    "Live Cattle":  "LE=F",   # CME — beef herd expansion = more meal demand
    "Lean Hogs":    "HE=F",   # CME — hog cycle drives meal consumption globally

    # ── Substitute oils ──
    # Palm oil is the #1 substitute for soy oil — daily tracking shows real-time competition
    # CME USD Malaysian Crude Palm Oil Calendar swap — marked off Bursa FCPO
    # settlements, natively USD/MT, settlement-marked (volume ≈ 0 by design)
    "Palm Oil (CME)": "CPO=F",

    # ICE canola (RS=F) — verified DEAD on yfinance 2026-08-08 (X1 go/no-go):
    # zero rows on every period (1mo/6mo/2y/max) and individual contract
    # tickers (RSF26.NYB etc.) 404. The daily rapeseed benchmark is CZCE
    # Rapeseed Oil (Layer 9, CNY/MT). Revisit if Yahoo restores ICE
    # Canada coverage — a CAD/USD pair + pipeline/units.py leg would then
    # be needed (canola quotes CAD/MT).
}

# How far back to pull historical data (yfinance period strings)
# 15y gives ~15 monthly observations per calendar month — enough to extract
# real soy seasonality (US harvest pressure, SA harvest, summer weather rallies)
# without bleeding into structural regime changes (pre-2010 ethanol ramp).
DEFAULT_HISTORY_PERIOD = "15y"

# Minimum observations per calendar month for a seasonal average to be reported.
# Below this we return None rather than a noisy short-window mean.
SEASONAL_MIN_YEARS_PER_MONTH = 5

# Settlement guard (see fetchers/_settlement.py).
#
# yfinance returns a row for the *current* session as soon as trading opens.
# Before the venue settles, that row is an unfinished bar — a real observed
# case stored ZS=F 2026-08-07 at 1181.25 when the settlement was 1156.50, a
# 2.1% error published as that day's close. Anything below the >10% move
# warning in pipeline/clean.py passes silently, so the guard is structural:
# the current session's bar is dropped until the venue has settled.
#
# The venue timezone. CBOT settles 13:15 CT; the trusted CBOT path dates its
# sessions in it and the cargo board reads "today" in it.
SETTLEMENT_TIMEZONE = "America/Chicago"

# B47 (#622): when Yahoo's *futures* bar labelled D is finished. Not at the
# settlement: at 00:00 America/New_York on D+1. Until then the row labelled D
# holds D's day-session last trade (14:30-19:00 CT) or, once the overnight
# session opens at 19:00 CT, live trades of trade date D+1 folded into D —
# Yahoo serves no D+1 row before New York midnight, so there is nothing
# labelled D+1 to drop. Measured over the 89 committed snapshots of
# data/history/contract_bars.csv, every venue we pull through yfinance:
#   CBOT ZS/ZL/ZM/ZC/ZW, CME LE/HE   revised up to 29 min before NY midnight;
#                                    0 values still served after it ever
#                                    changed (worst stored error: ZLZ26
#                                    2026-08-27, +31.97 USD/MT)
#   ICE US cotton (CT), sugar (SB)   unfinished before NY midnight too, and
#                                    NOT always final after it — necessary
#                                    there, not sufficient; ICE has its own
#                                    rule below (B48 #626)
#   CME palm (CPO=F)                 front month only, no named-contract
#                                    history to measure; the later cutoff is
#                                    the safe direction (invariant 11)
# The old cutoff, 14:30 CT, was "after the latest settlement we pull"; Yahoo
# does not honour settlement time, so it stored 855 soy values that a later
# run changed. Expressed in New York local time so US DST is zoneinfo's job.
EXCHANGE_BAR_TIMEZONE = "America/New_York"
EXCHANGE_BAR_CLOSE_LOCAL = (0, 0)  # (hour, minute) in EXCHANGE_BAR_TIMEZONE ...
EXCHANGE_BAR_CLOSE_DAY_OFFSET = 1  # ... on the label date plus this many days

# B48 (#626): ICE US softs. Yahoo's ICE bar labelled D is final at the same
# New York midnight as above, but one *weekday* later — 00:00 New York
# ending the next weekday after D (Fri -> Tue 00:00, Thu -> Sat 00:00).
# Measured over the 90 committed snapshots of contract_bars.csv
# (2026-08-23 -> 2026-11-25), a value counted as served only when that run
# re-saved the row (fetched_date = the commit's UTC date):
#   19 values in 3 sessions (Fri 08-21, Mon 10-05, Fri 10-16; deferred and
#   front months, cotton and sugar) were served after NY midnight D+1 and
#   revised later. Latest serve of a pre-final value: Tue 10-06 13:47 EDT
#   for the Mon 10-05 bar (CTV27 78.30 -> 79.10 by 14:36 EDT) — 10 h before
#   this rule's cutoff. 0 of 1,011 (contract, session) pairs served after
#   the cutoff differs from today's stored value.
#   The issue's other 5 "post-midnight" values were last served before NY
#   midnight and carried because Yahoo left the bar out of the next frames;
#   the B47 rule already drops them.
# Weekdays, not ICE sessions: the guard owns no holiday calendar, and no
# measured case crosses an ICE holiday, so a label whose next weekday is a
# holiday (Wed 2026-11-25 -> Thanksgiving) is final at the end of that
# holiday — unmeasured (#626).
# Which tickers are ICE US: named contracts carry Yahoo's exchange suffix
# below; the continuous Layer 1 ticker is the COMMODITY_TICKERS entry of
# every FORWARD_CURVE_CONTRACTS commodity listed on that exchange
# (fetchers._settlement.exchange_rule_for).
ICE_US_YAHOO_EXCHANGE = "NYB"
ICE_US_BAR_CLOSE_WEEKDAY_OFFSET = 1  # weekdays past the label, before the day offset above

# #681: a futures bar's *volume* is final later than its close. Once the
# bar labelled D is kept (New York midnight, above), Yahoo serves D-1's
# volume on it: the newest bar equals the prior bar's volume on 607 / 612
# CBOT, 247 / 251 CME and 161 / 166 ICE US observations captured 9.5-29.5 h
# after the session close, across the 101 committed snapshots of
# contract_bars.csv (2026-08-23 -> 2026-12-02). On Sundays Friday's bar is a
# partial (~94 % of final) instead. Final first seen 30 h after the close,
# but carries were still served at 32.3 h (2026-08-28 02:37 UTC), so 19:00
# CT the next day is no cutoff. The measured one: 00:00 New York ending the
# next weekday after D (the ICE close rule's instant). Volumes published
# under it: 11,070, of which 60 differ from final, all 2+ bars back and
# revised days later; no newest-bar carry.
EXCHANGE_BAR_VOLUME_WEEKDAY_OFFSET = 1
# Across a holiday the next weekday is not a session (Thanksgiving: the
# 11-25 bar was still a carry at 11-27 02:20 UTC, final by 11-28 02:14 UTC),
# so while the bar is the newest and younger than this many weekdays (to New
# York midnight), a volume equal to the prior bar's is withheld too. Bounded,
# because an expired contract's last bar stays the newest forever and an
# equal pair there is its own history.
EXCHANGE_BAR_VOLUME_CARRY_WEEKDAYS = 2

# B47 (#622): how far back, by fetched_date, a stored forward_curve leg is
# corrected to its contract's final bar once contract_bars holds it
# (pipeline.store.repair_forward_curve). Steady state needs two or three
# days: a leg captured on D is final-checkable from D+2. The rest of the
# window is for the snapshots stored before the guard was corrected — the
# first observation-dated one is 2026-08-11 — so the first deploys after the
# fix repair the committed history themselves (a PR never edits
# data/history/). 120 days covers all of it until 2026-12-09.
FORWARD_CURVE_REPAIR_LOOKBACK_DAYS = 120

# Spot FX has no settlement, so the exchange cutoff above is the wrong
# question for Layer 7 and answering it there stored a partial bar as an FX
# close — measured live on 2026-08-19 at 03:45 UTC, when BRL=X returned a
# bar labelled 2026-08-19 with High == Open and Low == Close, an FX day less
# than four hours old, while Chicago local time was already past 14:30.
#
# B20 (#482): a Yahoo `XXXUSD=X` daily bar is a *London calendar day*, not
# a 17:00 New York session. Measured from the chart API (BRL, ZAR, CNY, INR
# — 2026-10-13 and again 2026-10-18): exchangeTimezoneName Europe/London,
# currentTradingPeriod.regular 00:00 -> 23:59 London, daily bars stamped
# 00:00 London (23:00 UTC in BST), and yfinance labels each bar with that
# London date. So the bar labelled D is unfinished until London midnight
# ending D — 23:00 UTC in BST, 00:00 UTC in GMT. The close therefore falls
# on the day *after* the label: 00:00 London, one day on. Expressed in
# venue-local time so UK DST is handled by zoneinfo.
FX_SESSION_TIMEZONE = "Europe/London"
FX_SESSION_CLOSE_LOCAL = (0, 0)  # (hour, minute) in FX_SESSION_TIMEZONE ...
FX_SESSION_CLOSE_DAY_OFFSET = 1  # ... on the label date plus this many days

# B26 (#496): the London-day FX bar exists Monday-Friday only (Python
# weekday numbers). At weekends Yahoo appends a *live row* stamped at the
# last tick (BRLUSD=X 2026-10-17T09:58:16Z on the chart API), and yfinance
# floors it to that tick's London date — a Saturday- or Sunday-labelled
# single tick that the clock above counts as a finished day once that day
# has ended. Measured 2026-10-18: two years of daily bars for all ten
# CURRENCY_TICKERS pairs (519 rows each) carry no weekend label apart from
# that live row. The raw stamp cannot be kept instead: yfinance discards it
# (scrapers/history.py rebuilds a daily index from `.date`).
FX_SESSION_WEEKDAYS = (0, 1, 2, 3, 4)

# A1 (#298) / B2 (#308) — the one FX-date rule. A `home_per_mt` leg converts
# at its own date's FX close, else at the newest *prior* close at most this
# many calendar days older, else renders blank with reason `fx_gap_exceeded`.
# Three covers a weekend plus one holiday (the real calendar-divergence case)
# without letting a frozen FX feed keep converting; past it the reason doubles
# as a frozen-feed alarm. Never a later-dated rate. One policy for every
# surface, public and desk: `pricing.fx_alignment.align_fx` is the only site
# that applies it.
FX_ALIGNMENT_MAX_GAP_DAYS = 3

# B8 #402 — a cross-venue spread is one session's number (invariant 8): both
# price legs on the latest session *both* printed. That common session must
# be no more than this many calendar days behind the newer leg's own latest
# print, or the spread is withheld with the reason and each leg keeps its own
# dated price. Three days is a weekend plus one holiday; a week-long closure
# (Golden Week) is a gap, not a number.
CROSS_VENUE_SPREAD_MAX_SESSION_LAG_DAYS = 3

# ---------------------------------------------------------------------------
# Layer 2 — USDA NASS QuickStats API
# Sign up: https://quickstats.nass.usda.gov/api
# ---------------------------------------------------------------------------
USDA_API_KEY = os.getenv("USDA_API_KEY", "")
USDA_BASE_URL = "https://quickstats.nass.usda.gov/api/api_GET/"

# Commodities to fetch crop condition/progress for (weekly USDA data)
USDA_CROP_PROGRESS_COMMODITIES = ["SOYBEANS", "CORN"]

# ---------------------------------------------------------------------------
# Layer 3 — FRED (Federal Reserve Economic Data)
# Sign up: https://fred.stlouisfed.org/docs/api/api_key.html
#
# The yield curve (2Y/10Y/30Y) matters because:
#   - Rising rates strengthen the dollar (headwind for commodities)
#   - Rising rates increase storage/carry costs for physical commodities
#   - An inverted yield curve signals recession (demand destruction)
#   - Ethanol PPI tracks biofuel costs (soybean oil competes with ethanol)
# ---------------------------------------------------------------------------
FRED_API_KEY = os.getenv("FRED_API_KEY", "")
FRED_BASE_URL = "https://api.stlouisfed.org/fred/series/observations"

FRED_SERIES = {
    # ── Macro context ──
    "US Dollar Index": "DTWEXBGS",   # Trade-weighted dollar index (broad)
    "CPI":             "CPIAUCSL",   # Consumer Price Index
    "Fed Funds Rate":  "FEDFUNDS",   # Federal funds effective rate

    # ── Yield curve ──
    "Treasury 2Y":     "DGS2",       # 2-year Treasury yield
    "Treasury 10Y":    "DGS10",      # 10-year Treasury yield
    "Treasury 30Y":    "DGS30",      # 30-year Treasury yield

    # ── Energy/biofuel ──
    "Ethanol PPI":     "WPU06140341",  # Producer Price Index: Ethanol
    # WPU0612 was discontinued by BLS (FRED 400s "series does not exist").
    # Replaced 2026-07 with the industry PPI for crude soybean oil, degummed
    # (monthly, history from 1988-05). NOTE: different index base than
    # WPU0612 — store.save_fred_data wipes old rows for this display name
    # so stored history never mixes the two bases.
    "Soybean Oil PPI": "PCU31122431122431",  # PPI Industry: Soybean/Oilseed Processing — Crude Soybean Oil, Degummed
    "Diesel Price":    "GASDESW",       # US diesel retail (biodiesel competition)
}

# ---------------------------------------------------------------------------
# Layer 4 — CFTC Commitment of Traders (COT)
# No API key needed — uses the cot_reports library to fetch from CFTC.gov
# Published weekly (Fridays), data from previous Tuesday
# ---------------------------------------------------------------------------
COT_REPORT_TYPE = "legacy_futopt"   # Legacy Futures-and-Options Combined

# CFTC contract market names (must match exactly what CFTC uses)
COT_COMMODITIES = {
    # ── Soybean complex ──
    "Soybeans":     "SOYBEANS - CHICAGO BOARD OF TRADE",
    "Soybean Oil":  "SOYBEAN OIL - CHICAGO BOARD OF TRADE",
    "Soybean Meal": "SOYBEAN MEAL - CHICAGO BOARD OF TRADE",

    # ── Competing crops ──
    "Corn":         "CORN - CHICAGO BOARD OF TRADE",
    "Wheat":        "WHEAT-SRW - CHICAGO BOARD OF TRADE",
    "Sugar":        "SUGAR NO. 11 - ICE FUTURES U.S.",
    "Cotton":       "COTTON NO. 2 - ICE FUTURES U.S.",

    # ── Livestock ──
    "Live Cattle":  "LIVE CATTLE - CHICAGO MERCANTILE EXCHANGE",
    "Lean Hogs":    "LEAN HOGS - CHICAGO MERCANTILE EXCHANGE",

    # ── Cross-oilseed ──
    # ICE canola positioning — the price feed itself has no free daily
    # source (RS=F dead on yfinance), but CFTC still publishes the COT.
    "Canola":       "CANOLA - ICE FUTURES U.S.",
}

# ---------------------------------------------------------------------------
# Layer 5 — Weather data via Open-Meteo (free, no API key)
#
# M14 #207 (built by M24 #271) replaced "every major growing region" with one
# standing rule: **every rendered price leg gets the weather that prices it,
# and weather with no rendered price leg downstream is not fetched.** Every pin
# below is therefore traceable to a leg on some page — a market page's own
# regions, or the headline's competing-oil strip (palm, canola).
#
# Dropped by that rule in M14: Ivory Coast (cocoa, no leg), China Jilin (its
# own comment said corn/feed proxy, not soy) and Thailand Surat Thani
# (Indonesia + Malaysia ≈ 85% of world palm and both are pinned). Their
# historical rows stop accruing; that is the intended cost.
# ---------------------------------------------------------------------------
OPENMETEO_FORECAST_URL = "https://api.open-meteo.com/v1/forecast"
# Our own quota (#637, owner decision 2026-11-25): Open-Meteo's free quota is
# shared per outgoing IP, and a GitHub runner's IP is shared with strangers,
# so Layer 5 can route through a free Cloudflare Worker (infra/openmeteo-
# worker/), which Open-Meteo counts on its own. Both variables or neither:
# one without the other hard-fails (fetchers/weather.py). Unset, the layer
# goes direct on the shared quota — the pre-#637 path, logged as such.
# Deployed by the owner with scripts/setup_openmeteo_worker.sh. The free API
# is non-commercial; a paid customer key replaces the Worker before selling
# (ROADMAP.md → "Open-Meteo customer key").
OPENMETEO_PROXY_URL_ENV = "OPENMETEO_PROXY_URL"
OPENMETEO_PROXY_TOKEN_ENV = "OPENMETEO_PROXY_TOKEN"
# The Worker paths it forwards; anything else is refused at the Worker.
OPENMETEO_FORECAST_PATH = "/v1/forecast"
# Open-Meteo intermittently stops answering GitHub runners (shared Azure IPs)
# for minutes at a time — every coordinate, read timeout with no response
# (measured 2026-11-16: 8 consecutive 40 s timeouts, then 0.1 s replies).
# One random region per run lost all three retries (Riau, Madhya Pradesh,
# Mpumalanga…), grading the layer usable_partial for weeks (#577) and
# lighting "1 data critical" on every masthead. Regions still empty after
# the first pass get one more pass after this pause.
WEATHER_SECOND_PASS_DELAY_S = 60
# A batched Open-Meteo answer (#637) is matched to the pins by position; each
# entry's returned coordinates must also sit within this many degrees (lat and
# lon each) of its pin, or the batch hard-fails. Open-Meteo answers the centre
# of the model grid cell, "a few kilometres away" (open-meteo.com/en/docs):
# the recorded 2026-11-25 batch snaps at most 0.052°. The closest two pins are
# 2.6° apart, so a cell can never match two pins (pinned by test).
OPENMETEO_GRID_MATCH_MAX_DEG = 0.5
# What a Layer 5 row is (B15 #455). Open-Meteo's forecast endpoint serves
# weather-model output for its past days too — model analysis, not station
# readings — so every row, elapsed or ahead, is an estimate. Same honesty as
# the footprint build's "day-1 estimate · ECMWF 00z" (footprint spec §7):
# never "observed". `is_forecast` still splits elapsed from ahead.
OPENMETEO_BASIS = "model estimate · Open-Meteo"

GROWING_REGIONS = {
    # ── US Soybean Belt (CBOT) ──
    "US Midwest (Iowa)":          {"lat": 42.03,  "lon": -93.47},
    "US Illinois":                {"lat": 40.12,  "lon": -89.30},   # #1 soybean state
    # IA+IL is ~30% of the crop and one climate zone; the classic US
    # divergence is east vs west (2023: IL fine, western belt burning).
    "US Nebraska":                {"lat": 40.90,  "lon": -98.40},   # western-belt pin

    # ── South America ──
    "Brazil Mato Grosso":         {"lat": -12.64, "lon": -55.42},   # #1 Brazil soy state
    "Brazil Parana":              {"lat": -24.04, "lon": -51.46},   # #2 Brazil soy state
    # ~20 Mt swing state with a failure mode MT does not share: La Niña
    # drought (-41% 2019/20, >50% loss 2021/22) and the May 2024 floods.
    "Brazil Rio Grande do Sul":   {"lat": -28.50, "lon": -53.50},
    "Argentina Pampas":           {"lat": -33.95, "lon": -60.33},   # Soy belt
    "Argentina Cordoba":          {"lat": -31.42, "lon": -64.18},   # #2 Argentina soy province
    # Sunflower, not soy — it prices the MAGyP sun-oil leg the Argentina page
    # renders (M5 #162). 2025/26 was a record 6.6 Mt crop centred here.
    "Argentina Buenos Aires (sunflower)": {"lat": -38.40, "lon": -60.30},
    # M14 #207: the old "Paraguay Chaco" pin (-22.35,-59.95) was in Boquerón —
    # cattle country. The soy belt is Alto Paraná–Itapúa–Canindeyú (>80% of
    # the crop), and 75–85% of its exports barge to the Rosario crush.
    "Paraguay Alto Parana":       {"lat": -25.90, "lon": -55.30},

    # ── Europe (rapeseed, not soy — the EC Moselle leg) ──
    "France Champagne (Grand Est)":    {"lat": 48.70, "lon": 4.30},  # ~4.6 Mt, EU #1
    "Germany Mecklenburg-Vorpommern":  {"lat": 53.60, "lon": 12.70},  # ~4.0 Mt, EU #2
    "Romania Baragan (Danube plain)":  {"lat": 44.60, "lon": 27.00},  # ~2.8 Mt, fastest-growing

    # ── Canada (canola — the ICE canola leg on the headline strip) ──
    "Canada Saskatchewan (Saskatoon)": {"lat": 52.10, "lon": -106.70},
    "Canada Alberta (central)":        {"lat": 53.00, "lon": -112.80},

    # ── Asia ──
    "Indonesia Riau (Sumatra)":   {"lat": 0.29,   "lon": 101.71},  # #1 palm oil belt
    "Malaysia Sabah (Borneo)":    {"lat": 5.42,   "lon": 116.80},  # #2 palm oil state
    "India Madhya Pradesh":       {"lat": 22.72,  "lon": 75.86},   # India soybean capital
    "India Maharashtra":          {"lat": 19.75,  "lon": 75.71},   # #2 India soybean state
    "China Heilongjiang":         {"lat": 47.36,  "lon": 127.76},  # China domestic soybean belt

    # ── Emerging Markets (soy deep dive) ──
    "South Africa Free State":    {"lat": -29.12, "lon": 26.21},   # SA #1 soy province
    "South Africa Mpumalanga":    {"lat": -25.47, "lon": 30.00},   # SA #2 soy province
    "Nigeria Benue":              {"lat": 7.73,   "lon": 8.52},    # Nigeria soy belt
    "Nigeria Kaduna":             {"lat": 10.52,  "lon": 7.43},    # Nigeria soy belt
}

WEATHER_DAILY_VARS = "temperature_2m_max,temperature_2m_min,precipitation_sum"

# ---------------------------------------------------------------------------
# Layers 27 / 28 — river gauges (M25 #272, M26 #273)
#
# River water is tradeable weather, which is why these sit beside
# GROWING_REGIONS rather than in a transport section: the number is a stage
# reading, and the trade it moves is the barge freight inside a cash bid.
#
#   27  Mississippi (NOAA NWPS)  — Memphis prices the barge freight inside the
#       `us_gulf:cif` ledger leg. The 2022 low took St. Louis barge rates from
#       ~$20 to ~$106/ton and US Gulf soybean basis to a record +$3.00/bu, and
#       it repeated in 2023 and 2024.
#   28  Paraná at Rosario (INA)  — ~80% of Argentine ag exports move on it. The
#       2021 low (0.06 m against a 2.92 m 24-year median, a 77-year record) cut
#       cargo sizes ~5,500-7,000 t and Rosario soy exports by more than two
#       thirds.
#
# TWO PROVIDERS, ONE SHAPE. Every gauge lands in one `river_levels` table with
# one set of columns, so the market stays a parameter (invariant 5) — but the
# providers are graded as two layers because a quiet Argentine endpoint must
# not take the Mississippi leg down with it, and vice versa.
#
# `unit` is `ft` or `m` and is stored on every row. This is the one series in
# the stack that is not a price: it never passes through `to_usd_mt`, and the
# two rivers must never share a unit label (invariant 7's neighbourhood, from
# the other side — a metre rendered as a foot parses perfectly).
#
# `timezone` is declared here rather than read off the payload. A stage series
# is bucketed into days in the *gauge's* local time — NWPS stamps every reading
# in UTC, so a 02:00Z reading belongs to the previous river day, and bucketing
# by UTC date would file half of every evening under tomorrow. NWPS does
# publish its own zone, but as a POSIX string (`CST6CDT`) rather than an IANA
# name, and mapping one to the other is a guess this file would rather state.
#
# `low_water` is a DECLARED trade threshold with a named basis, never an
# inferred one. St. Louis carries None deliberately: it is here as the
# barge-rate reference, and no threshold for it is sourced — inventing one to
# fill the column is exactly what invariant 2 forbids. A gauge with no
# threshold renders its level and its direction and raises no flag.
# ---------------------------------------------------------------------------
NWPS_GAUGE_URL = "https://api.water.noaa.gov/nwps/v1/gauges/{gauge_id}/stageflow"
INA_OBSERVATIONS_URL = "https://alerta.ina.gob.ar/a5/obs/puntual/series/{series_id}/observaciones"

# How much history each provider is asked for on every run. NWPS serves a
# rolling ~30-day observed window and nothing older, so the Mississippi legs
# depend on the `data/history/` round-trip; INA serves back to 1884, so the
# Paraná leg self-heals on an empty CI database for the window asked for here.
RIVER_NWPS_LOOKBACK_DAYS = 30
RIVER_INA_LOOKBACK_DAYS = 730

# Sanity band per unit. A stage outside it is a parse fault (a flow value read
# as a stage, a sentinel that escaped), not a river — NWPS prints -999/-9999
# for "no value" in the very same field.
RIVER_STAGE_BOUNDS = {"ft": (-60.0, 80.0), "m": (-5.0, 25.0)}

RIVER_GAUGES: dict[str, dict[str, Any]] = {
    "Mississippi at Memphis": {
        "provider": "nwps",
        "gauge_id": "MEMT1",
        "river": "Mississippi",
        "unit": "ft",
        "timezone": "America/Chicago",
        # DTN treats Memphis below -5 ft as the basis-moving regime. This is a
        # *trade* threshold and deliberately not NWPS's own `lowThreshold`
        # (-8 ft), which answers a navigation question, not a basis one.
        "low_water": -5.0,
        "low_water_basis": "DTN's basis-moving regime for the Memphis gauge",
        "attribution": "NOAA/NWS National Water Prediction Service — stage courtesy of USACE and USGS",
        "url": "https://water.noaa.gov/gauges/MEMT1",
        "note": (
            "the trade-watched gauge; stage is on the local Memphis gauge datum, "
            "which is why the record low reads -10.81 ft rather than an elevation"
        ),
    },
    "Mississippi at St. Louis": {
        "provider": "nwps",
        "gauge_id": "EADM7",
        "river": "Mississippi",
        "unit": "ft",
        "timezone": "America/Chicago",
        "low_water": None,
        "low_water_basis": None,
        "attribution": "NOAA/NWS National Water Prediction Service — stage courtesy of USACE and USGS",
        "url": "https://water.noaa.gov/gauges/EADM7",
        "note": "the barge-rate reference point, upstream of the Ohio confluence",
    },
    "Paraná at Rosario": {
        "provider": "ina",
        # INA a5 series 34 — station "Rosario" (id_externo 280, PNA), table
        # `alturas_prefe`: the daily Prefectura Naval reading, 53,677 values
        # back to 1884-01-02 (probed live 2026-08-21).
        "gauge_id": "34",
        "river": "Paraná",
        "unit": "m",
        "timezone": "America/Argentina/Buenos_Aires",
        # INA's own `nivel_aguas_bajas` for this station, read off the series
        # metadata rather than chosen here.
        "low_water": 1.64,
        "low_water_basis": "INA's own nivel de aguas bajas for the Rosario station",
        "attribution": "Instituto Nacional del Agua (INA) — reading by Prefectura Naval Argentina",
        "url": "https://alerta.ina.gob.ar/pub/mapa",
        "note": (
            "observed only — INA's forecast trace for this station (series 3387) "
            "answered empty on every probe, so the Paraná leg carries no forecast"
        ),
    },
}

# Per-layer catalogs. Keyed by provider so each layer is graded on its own
# gauges; the merged registry above is what the site reads.
RIVER_GAUGES_NWPS = {
    name: spec for name, spec in RIVER_GAUGES.items() if spec["provider"] == "nwps"
}
RIVER_GAUGES_INA = {
    name: spec for name, spec in RIVER_GAUGES.items() if spec["provider"] == "ina"
}

# ---------------------------------------------------------------------------
# Layers 34 / 35 — tropical-cyclone forecasts (S2 #374, slice 1 #387)
#
# Storm wind is tradeable weather for the same reason river water is: a
# hurricane over the lower Mississippi or a typhoon off Qingdao stops the
# loading that a cash bid prices. These layers only *read* the agencies'
# active-storm forecast tracks and quadrant wind radii; grading a port against
# them is analysis/hazards.py's job (slice 3), not the fetcher's.
#
#   33  NOAA NHC — North Atlantic, East and Central Pacific
#   34  JTWC     — West Pacific, North Indian, all Southern Hemisphere (and a
#                  duplicate of every East/Central Pacific storm NHC carries)
#
# TWO LAYERS, NOT ONE, on the Layer 27/28 precedent: the sources fail
# independently, and a JTWC outage must not turn the US Gulf reading `failed`.
# Both are US-government sources with the same 1-minute wind convention, so
# one threshold vocabulary works globally — never mix in an agency that
# averages winds differently (JMA, BoM and La Réunion use 10 minutes).
#
# Every wind is knots and every radius nautical miles, exactly as published.
# Nothing here is a price and nothing passes through `to_usd_mt`.
# ---------------------------------------------------------------------------
CYCLONE_NHC_INDEX_URL = "https://www.nhc.noaa.gov/CurrentStorms.json"
# `{product}` is `5day` (track points) or `fcst` (wind radii). `_latest` is an
# alias of the newest numbered advisory, so the advisory number inside each zip
# is asserted against the index's — a half-published advisory must not pair a
# new index with an old track (spec §12 trap 7).
CYCLONE_NHC_PRODUCT_URL = (
    "https://www.nhc.noaa.gov/gis/forecast/archive/{storm_id}_{product}_latest.zip"
)
CYCLONE_JTWC_INDEX_URL = "https://www.metoc.navy.mil/jtwc/rss/jtwc.rss"
CYCLONE_JTWC_PRODUCT_URL = "https://www.metoc.navy.mil/jtwc/products/{storm_id}.tcw"

# Stamped on every stored status and storm row. JTWC is DoD guidance, not the
# WMO regional centre for any basin, and must never read as a national warning.
CYCLONE_ATTRIBUTION = {
    "NHC": "NOAA National Hurricane Center",
    "JTWC": "Joint Typhoon Warning Center (JTWC) — US military guidance, not a national warning",
}

# ATCF basin codes either agency can issue. `sh` (JTWC Southern Hemisphere) was
# not observed live — the basin was out of season when the sources were
# researched — so an id outside this set hard-fails, naming itself, rather
# than landing as a storm no basin claims.
CYCLONE_ID_PREFIXES = ("al", "ep", "cp", "wp", "io", "sh")

# Sanity bands: a value outside one is a parse fault, not a storm.
CYCLONE_MAX_WIND_KT = 250
CYCLONE_MAX_RADIUS_NM = 1000
CYCLONE_MAX_TAU_H = 240

# ---------------------------------------------------------------------------
# Layer 6 — USDA FAS PSD (global supply/demand, bulk CSV, no API key)
# Covers: soybeans, soybean oil, soybean meal, palm oil — every country
#
# Added corn and cotton for rotation crop tracking, and grains category
# for wheat coverage.
# ---------------------------------------------------------------------------
PSD_URLS = {
    "oilseeds": "https://apps.fas.usda.gov/psdonline/downloads/psd_oilseeds_csv.zip",
    "grains":   "https://apps.fas.usda.gov/psdonline/downloads/psd_grains_pulses_csv.zip",
    "cotton":   "https://apps.fas.usda.gov/psdonline/downloads/psd_cotton_csv.zip",
}

PSD_TARGET_COMMODITIES = {
    # ── Core ──
    "Soybeans":     "2222000",
    "Soybean Oil":  "4232000",
    "Soybean Meal": "813100",
    "Palm Oil":     "4243000",
    # ── Competing crops ──
    "Corn":         "440000",
    "Wheat":        "410000",
    "Cotton":       "2631000",
    # ── Cross-oilseed (rapeseed complex — Canada is the #1 canola origin) ──
    # Codes verified against the 2026 oilseeds bulk CSV. pandas reads
    # Commodity_Code as int, so leading zeros are stripped — Rapeseed Meal
    # is 0813600 ("Meal, Rapeseed") in the raw file, "813600" after read
    # (same convention as Soybean Meal 0813100 → "813100").
    "Rapeseed":      "2226000",
    "Rapeseed Oil":  "4239100",
    "Rapeseed Meal": "813600",
}

# Every country that materially affects our tracked commodities
PSD_TARGET_COUNTRIES = [
    # ── Americas ──
    "United States", "Brazil", "Argentina", "Paraguay",
    "Uruguay", "Bolivia", "Colombia", "Mexico",
    "Canada",  # #1 canola (rapeseed) origin
    # ── Asia ──
    "China", "India", "Indonesia", "Malaysia",
    "Thailand", "Vietnam", "Japan", "South Korea",
    "Pakistan", "Bangladesh",
    # ── Europe ──
    "European Union",
    # ── Africa ──
    "Ethiopia", "Nigeria", "South Africa",
    "Ivory Coast", "Tanzania", "Uganda", "Kenya",
    # ── Oceania ──
    "Australia",
]

PSD_TARGET_ATTRIBUTES = [
    "Production", "Imports", "Exports", "Crush",
    "Ending Stocks", "Domestic Consumption",
    "Domestic Use",  # 142 — cotton's consumption line; see below (#238)
    "Beginning Stocks", "Total Supply", "Total Distribution",
]

# The PSD attribute that is a commodity's total domestic consumption. PSD
# names it "Domestic Consumption" (125) for every oilseed and grain and
# "Domestic Use" (142) for cotton — cotton has no 125 row at all, so an
# attribute filter on the single name dropped cotton's consumption silently
# and no cotton stocks-to-use could ever print (#238). Verified attribute by
# attribute against the Sep-2026 bulk CSVs for all ten commodities.
#
# Explicit per commodity on purpose: a coalesce ("whichever of the two
# exists") would quietly pick a wrong column the day PSD adds one. A
# commodity missing here, or mapped to a name the fetcher does not request,
# fails at import.
PSD_CONSUMPTION_ATTRIBUTE = {
    "Soybeans":      "Domestic Consumption",
    "Soybean Oil":   "Domestic Consumption",
    "Soybean Meal":  "Domestic Consumption",
    "Palm Oil":      "Domestic Consumption",
    "Corn":          "Domestic Consumption",
    "Wheat":         "Domestic Consumption",
    "Cotton":        "Domestic Use",
    "Rapeseed":      "Domestic Consumption",
    "Rapeseed Oil":  "Domestic Consumption",
    "Rapeseed Meal": "Domestic Consumption",
}
if set(PSD_CONSUMPTION_ATTRIBUTE) != set(PSD_TARGET_COMMODITIES):
    raise ValueError(
        "PSD_CONSUMPTION_ATTRIBUTE must name a consumption attribute for "
        "exactly the PSD_TARGET_COMMODITIES — mismatch: "
        f"{sorted(set(PSD_CONSUMPTION_ATTRIBUTE) ^ set(PSD_TARGET_COMMODITIES))}"
    )
if not set(PSD_CONSUMPTION_ATTRIBUTE.values()) <= set(PSD_TARGET_ATTRIBUTES):
    raise ValueError(
        "PSD_CONSUMPTION_ATTRIBUTE maps to an attribute PSD_TARGET_ATTRIBUTES "
        "does not request: "
        f"{sorted(set(PSD_CONSUMPTION_ATTRIBUTE.values()) - set(PSD_TARGET_ATTRIBUTES))}"
    )

# ---------------------------------------------------------------------------
# Layer 7 — Currency pairs via yfinance (export competitiveness)
#
# Every major producer/consumer currency. Without these, you can't tell
# whether a price move is a real commodity move or just a currency effect.
# ---------------------------------------------------------------------------
CURRENCY_TICKERS = {
    # ── South America ──
    "BRL/USD": "BRLUSD=X",   # Brazilian Real — THE most important soybean currency
    "ARS/USD": "ARSUSD=X",   # Argentine Peso — #3 soybean exporter
    "PYG/USD": "PYGUSD=X",   # Paraguayan Guarani — #4 soybean exporter

    # ── Asia ──
    "CNY/USD": "CNYUSD=X",   # Chinese Yuan — #1 soybean importer
    "IDR/USD": "IDRUSD=X",   # Indonesian Rupiah — #1 palm oil producer
    "MYR/USD": "MYRUSD=X",   # Malaysian Ringgit — #2 palm oil producer
    "INR/USD": "INRUSD=X",   # Indian Rupee — major soybean/palm oil consumer
    "THB/USD": "THBUSD=X",   # Thai Baht — #3 palm oil producer

    # ── Africa ──
    "ZAR/USD": "ZARUSD=X",   # South African Rand — emerging soy producer
    "NGN/USD": "NGNUSD=X",   # Nigerian Naira — emerging soy market (may have limited data)

    # ── Europe ──
    # Read from the ECB, never Yahoo (FX_ECB_CROSS_PAIRS); the ticker stays for the trusted pilot.
    "EUR/USD": "EURUSD=X",   # Euro — MATIF rapeseed (Layer 37) quotes EUR/t
}

# B25 (#495): pairs Layer 7 reads from the ECB euro reference rates instead of
# Yahoo, as the cross USD-per-unit = (USD per EUR) / (unit per EUR), both legs
# from the same TARGET day. Yahoo CNYUSD=X is not a London-day bar: it is a
# once-a-day print (79% of 2026 bars O=H=L=C) that matches the *previous*
# business day — ECB D vs Yahoo-labelled D median 5.74 bp, ECB D-1 0.69 bp;
# Fed H.10 noon rate D-1 matches to the 4th decimal on 263 of 458 bars since
# 2025, but on 74 the print is 2-7 business days stale and on 121 it matches
# no H.10 day, so no fixed relabel is honest. The ECB rate for D (published
# ~16:00 CET on D) is genuinely D. Yahoo is not a fallback: an ECB outage leaves the pair
# unrefreshed and pricing.fx_alignment withholds past its gap cap. Value is
# the ECB currency code. The ticker in CURRENCY_TICKERS stays for the trusted
# pilot, which still ingests the Yahoo series (see trust.read_path).
# EUR/USD (QA M10, 2026-12-01) is the ECB's own USD-per-euro series (no cross): the rate MATIF's
# EUR/t converts at, same day only (analysis/matif_curve.py), and Europe's block 05.
FX_ECB_CROSS_PAIRS = {"CNY/USD": "CNY", "EUR/USD": "EUR"}
FX_ECB_CROSS_LABEL = "ECB reference cross (EUR legs)"
# The euro's own pair is the ECB's USD-per-euro series itself, not a cross of two legs.
FX_ECB_EURO_LABEL = "ECB euro reference rate"
ECB_EXR_URL = "https://data-api.ecb.europa.eu/service/data/EXR/D.{series}.EUR.SP00.A"

# #701: BRL/USD is the BCB PTAX closing rate (venda), the official daily
# reference the Brazilian physical market contracts at — not Yahoo BRLUSD=X,
# whose daily "close" sits near the London-day open (27 Nov 2026: Yahoo 5.650
# vs PTAX 5.543 BRL per USD; 27->30 Nov Yahoo +1.64 % BRL stronger, PTAX
# 0.13 % weaker). Keyless Olinda OData; traps in LAYERS.md -> Layer 7. No
# Yahoo fallback, as for the ECB pairs. The ticker in CURRENCY_TICKERS stays
# for the trusted pilot (trust.read_path refuses its cutover).
FX_BCB_PTAX_PAIRS = frozenset({"BRL/USD"})
FX_BCB_PTAX_LABEL = "BCB PTAX closing rate (venda)"
BCB_PTAX_URL = (
    "https://olinda.bcb.gov.br/olinda/servico/PTAX/versao/v1/odata/"
    "CotacaoDolarPeriodo(dataInicial=@dataInicial,dataFinalCotacao=@dataFinalCotacao)"
)
# Every Layer 7 pair whose stored close is an official daily reference rate,
# with the label that says whose. A pair outside it is a Yahoo once-a-day
# feed snapshot, whose one-session move can disagree in sign with the fix.
FX_REFERENCE_PAIRS: dict[str, str] = {
    **{pair: FX_ECB_EURO_LABEL if code == "EUR" else FX_ECB_CROSS_LABEL
       for pair, code in FX_ECB_CROSS_PAIRS.items()},
    **{pair: FX_BCB_PTAX_LABEL for pair in FX_BCB_PTAX_PAIRS},
}

# ---------------------------------------------------------------------------
# Layer 8 — World Bank Pink Sheet (monthly Palm Oil, Rapeseed Oil, etc.)
# The xlsx deep link contains a GUID that rotates yearly, and stale links
# keep returning HTTP 200 with frozen data (the 2025 GUID silently served
# Dec-2025 data through mid-2026). The fetcher therefore resolves the
# current link from the landing page first; WORLDBANK_PRICES_URL is only
# the fallback when the landing page is unreachable.
# ---------------------------------------------------------------------------
WORLDBANK_CMO_LANDING_URL = "https://www.worldbank.org/en/research/commodity-markets"
WORLDBANK_PRICES_URL = (
    "https://thedocs.worldbank.org/en/doc/"
    "74e8be41ceb20fa0da750cda2f6b9e4e-0050012026/related/"
    "CMO-Historical-Data-Monthly.xlsx"
)

# ---------------------------------------------------------------------------
# Layer 26 / 26b — USDA AMS Grain Transportation Report (no API key)
#
# The transport legs the stack was missing: what it costs to move a cargo
# (26, ocean freight) and whether the boats are actually moving (26b, vessel
# lineups). Both come off the same weekly AMS publication, whose supporting
# tables are posted as standalone workbooks carrying the *whole* series —
# 1996 for freight, 1995 for vessels — so each run re-reads the full history
# and the layer self-heals on an empty CI database. Nothing here needs a
# data/history/ round-trip.
#
# The two are separate run units (the 2b/15b convention) because their
# cadences differ by an order of magnitude: freight is monthly, vessels are
# weekly, so one recency budget cannot grade both.
#
# The links are stable filenames under /sites/default/files/media/ rather
# than rotating GUIDs, so there is no landing-page resolution step here —
# but a frozen workbook is still the live risk, and LAYER_MAX_DATA_AGE_DAYS
# is what catches it.
# ---------------------------------------------------------------------------
GTR_DATASETS_LANDING_URL = (
    "https://www.ams.usda.gov/services/transportation-analysis/gtr-datasets"
)
GTR_OCEAN_FREIGHT_URL = (
    "https://www.ams.usda.gov/sites/default/files/media/GTRFigure20.xlsx"
)
GTR_VESSEL_ACTIVITY_URL = (
    "https://www.ams.usda.gov/sites/default/files/media/GTRTable19_Figure19.xlsx"
)

# Column index → route, read off the Figure 20 `Data` sheet. Indices are used
# because that sheet has no single header row (the labels are split across two
# banner rows), but they are never *trusted*: _parse_ocean_freight checks the
# published spread column against gulf - pnw on every row, so a column shift
# fails the parse instead of restating one route as the other.
GTR_OCEAN_ROUTES = {
    1: "US Gulf to Japan",
    3: "PNW to Japan",
}
GTR_OCEAN_SPREAD_COLUMN = 5

# Bulk-grain vessel freight, assessed by a broker and republished by USDA —
# it is not a USDA measurement and not an exchange print.
GTR_OCEAN_CADENCE = "monthly"
GTR_OCEAN_QUOTE_KIND = "freight assessment"
GTR_OCEAN_ATTRIBUTION = (
    "USDA AMS Grain Transportation Report (rates: O'Neil Commodity Consulting)"
)
# Ocean bulk grain freight has traded roughly $10-$120/MT since 1996. The band
# is deliberately wide: it is here to catch a column shift or a unit change,
# not to have an opinion on the freight market.
GTR_OCEAN_MIN_USD_MT = 3.0
GTR_OCEAN_MAX_USD_MT = 250.0

# The Figure 20 workbook contains a data-entry error its own sequence
# exposes: seven 2019 months are stored as datetimes in **1919** (Jun-Dec),
# sitting between "May '19" and 2020-01. The neighbours prove the intent, but
# rewriting a published year is inventing data, and storing 1919 would put a
# century-old row at the front of every chart and every "earliest
# observation" read. So an implausible year is rejected and named: seven
# months of 2019 are a visible, documented gap rather than a wrong number.
GTR_MIN_OBSERVATION_YEAR = 1990

# The published-arithmetic checks (Figure 20's spread, Table 19's in-port
# identity) exist to detect a **column shift**, not to audit the publisher.
# Measured 2026-08-19 against the live files: 0 of 367 freight months and 8
# of 1,649 vessel weeks fail, the latter scattered across 2018-2026 and off
# by 1-12 vessels — upstream noise, not a mapping fault. So an individual
# failure drops that row (its own components contradict it, and we cannot
# know which side is right) while a failure *rate* above this threshold
# means the mapping moved and the whole workbook is discarded.
GTR_MAX_ARITHMETIC_FAILURE_RATE = 0.05

# Table 19 columns, same deal: pinned by index, verified by the sheet's own
# arithmetic (in port = loading + waiting to load) wherever all three print.
# Vancouver (columns 15-17) is deliberately absent — it stopped being
# reported and every recent row is blank, so demanding it would fail the
# layer over a discontinued series.
GTR_PORT_REGIONS = {
    "US Gulf": {"loading": 2, "waiting_to_load": 3, "in_port": 4,
                "loaded_7day": 6, "due_10day": 8},
    "Pacific Northwest": {"loading": 10, "waiting_to_load": 11, "in_port": 12,
                          "loaded_7day": 13, "due_10day": 14},
}
GTR_VESSEL_CADENCE = "weekly"
GTR_VESSEL_UNIT = "vessels"
GTR_VESSEL_ATTRIBUTION = "USDA AMS Grain Transportation Report"
# A count of ships in a port region. Zero is legal (a holiday week); a
# hundred-plus is a parse fault, not a queue.
GTR_VESSEL_MAX_COUNT = 200

# ---------------------------------------------------------------------------
# Layer 22 — European Commission Oilseeds Market Observatory (no API key)
#
# The EU rapeseed leg of the Europe market page. The MATIF (ECO) board is
# Layer 37 below (last trades in EUR/t, never settlements); no basis sets it
# against this USD leg yet (see MARKETS["europe"]). `Rapeseed - EU Moselle` is the Commission's weekly
# physical FOB assessment for the same commodity in the same region,
# CC BY 4.0, sourced by the EC from the International Grains Council.
#
# Same GUID trap as the Pink Sheet above: the CIRCABC deep link is opaque
# and a rotated-away link serves a frozen workbook with HTTP 200, so the
# fetcher resolves it from the landing page by *link text* each run (never
# the filename, which carries an upstream typo, "oliseeds"). There is no
# pinned fallback: an unresolvable link fails the layer (#810).
# ---------------------------------------------------------------------------
EC_OILSEEDS_LANDING_URL = (
    "https://agriculture.ec.europa.eu/data-and-analysis/markets/overviews/"
    "market-observatories/crops/oilseeds-and-protein-crops_en"
)

# Workbook column header → our series label.
#
# Scope is deliberately one series (#163). The same sheet also carries
# Soyabeans Argentina/Brazil/US Gulf/Ukraine, Rapeseed AU/CA/UA and
# Sunflowerseed EU Bordeaux/Ukraine — all parsed by the same code, so
# widening is an edit to this dict alone. They are left out under the
# standing preference carried from #130: only add a series that feeds a
# rendered line. (The soybean FOB columns are a licence-clean independent
# check on Layers 19/20/21 and are logged as fog on map #142, not built
# here. Sunflower enters the stack on the oil leg only, per #147, and this
# is seed.)
EC_OILSEEDS_SERIES = {
    "Rapeseed - EU Moselle": "EU Rapeseed (Moselle)",
}

# Every row in this layer is a weekly physical FOB assessment. Stored on the
# rows themselves rather than kept in a display-layer lookup, because map
# #142 carries a standing risk that board / physical / administered /
# assessment quotes get collapsed into one "price" line — a label that
# travels with the data cannot be lost by a consumer that forgets to look
# it up.
EC_OILSEEDS_CADENCE = "weekly"
EC_OILSEEDS_QUOTE_KIND = "physical FOB assessment"

# ---------------------------------------------------------------------------
# Layer 37 — Euronext MATIF rapeseed (ECO) delayed trades.
#
# Public layer since 2026-12-01 (owner decision; private desk layer from
# 2026-11-05). It runs in CI like every other layer, with no switch, and
#
#   MATIF_PUBLISH = True  →  matif_futures is in pipeline/history.py's export,
#   so the deploy workflow commits data/history/matif_futures.csv, the R2 seed
#   and the MCP image carry its rows, and analysis/matif_curve.py answers.
#   Flipping it False withholds the CSV from the next export and makes the
#   curve reader withhold; tests/test_matif_public_layer.py pins both halves.
#
# Source: the MiFIR Article 13 delayed post-trade file (keyless, ~15 min
# delay, kept ~24 h) plus ESMA FIRDS to resolve each ISIN to a contract.
# What arrives is trades, so every row is `board_last_traded` and never a
# settlement — the DSP sits on a page this layer does not call
# (research/2026-11-05-matif-rapeseed-source.md). Stored in EUR/t; USD/MT is
# printed only at the ECB EUR/USD rate of the same session (Layer 7, QA M10
# 2026-12-01; analysis/matif_curve.py), never another day's (invariant 7).
# ---------------------------------------------------------------------------
MATIF_PUBLISH = True
MATIF_CONTRACT = "ECO"
MATIF_VENUE_MIC = "XMAT"
MATIF_PRODUCT = "RPSD"                      # FIRDS drvcmd_further_sub_product
MATIF_QUOTE_KIND = "board_last_traded"      # pricing.semantics vocabulary; never "settlement"
MATIF_TRADES_URL = (
    "https://marketdata.euronext.com/data-reporting-service/trades-file/download/"
    "COMMODITY_DERIVATIVES/{selection}/PAR"
)
# Both each run: D-1 is complete, D is complete after 20:15 Paris. Together
# they let one missed desk run self-heal; two missed runs are a hole, because
# Euronext keeps each file "at least 24 hours" and no longer.
MATIF_TRADES_SELECTIONS = ("PREVIOUS_TRADING_DAY", "CURRENT_TRADING_DAY")
MATIF_FIRDS_URL = "https://registers.esma.europa.eu/solr/esma_registers_firds/select"
MATIF_FIRDS_BATCH = 15                      # a broad RPSD listing 504s; 15-ISIN batches answer in 1-7 s
# Contract spec: Feb/May/Aug/Nov delivery; the session labelled D ends 20:15
# Europe/Paris on D (10:45-20:15 CET since 13 April 2026; the DSP range is
# the two minutes before 18:30 CET, which this layer does not reconstruct).
MATIF_DELIVERY_MONTHS = (2, 5, 8, 11)
MATIF_SESSION_TIMEZONE = "Europe/Paris"
MATIF_SESSION_CLOSE_LOCAL = (20, 15)
MATIF_SESSION_WEEKDAYS = (0, 1, 2, 3, 4)

# ---------------------------------------------------------------------------
# Layer 39 — USDA NASS Fats & Oils: Oilseed Crushings (no API key, #708)
#
# The government's monthly US crush: every US crusher, not NOPA's members, and
# published about two weeks after NOPA (research/2026-12-02-issue-708-nopa-
# crush-source.md). NOPA's own figures are not public; they are hand-entered
# in data/reference/nopa/ and never mixed with these.
#
# Which file is due comes from NASS's own release calendar (a fixed-URL ICS,
# one "Fats & Oils" event per release at 15:00 ET), never a business-day rule:
# the newest release already out names the zip (cafo{MM}{YY} = release month),
# and the "Released <date>" line inside it must match. A zip the calendar says
# is out and the server 404s is a failed run, not a quiet one.
# ---------------------------------------------------------------------------
NASS_FATS_OILS_CALENDAR_URL = "https://www.nass.usda.gov/data-and-statistics/calendar/release-calendar.ics"
NASS_FATS_OILS_CALENDAR_TITLE = "Fats & Oils"
NASS_FATS_OILS_ZIP_URL = "https://release.nass.usda.gov/reports/cafo{mm:02d}{yy:02d}.zip"
NASS_FATS_OILS_RELEASE_TZ = "America/New_York"
NASS_FATS_OILS_LABEL = "NASS, all US crushers"
NOPA_LABEL = "NOPA members, entered by the desk"
# NOPA's monthly crush is not public; the desk types each release in here
# (bushels and pounds, with the URL it was read from). Read by
# analysis/us_crush_pace.py, which hard-fails on anything ambiguous.
NOPA_RELEASES_FILE = "data/reference/nopa/releases.csv"   # as named on pages
NOPA_RELEASES_PATH = os.path.join(os.path.dirname(__file__), *NOPA_RELEASES_FILE.split("/"))
# The one item map, in display order: stored key → (the exact NASS row label,
# the unit NASS must print beside it, the label shown on pages, the stored
# unit key in pipeline.units.UNIT_KEY_LABELS). The fetcher hard-fails when a
# row label or unit differs from this; the workstation reads the same map.
NASS_FATS_OILS_ITEMS: dict[str, tuple[str, str, str, str]] = {
    "soybeans_crushed": ("Soybeans crushed", "tons", "Soybeans crushed", "short_tons"),
    "crude_oil_produced": ("Crude oil produced", "1,000 pounds", "Crude oil produced", "thousand_lb"),
    "meal_produced": ("Cake and meal produced", "tons", "Cake and meal produced", "short_tons"),
    "crude_oil_stocks": (
        "Crude oil on hand end of month", "1,000 pounds", "Crude oil stocks, end of month", "thousand_lb",
    ),
}

# ---------------------------------------------------------------------------
# Layer 31 — Brazil customs exports, MDIC/SECEX Comex Stat (no API key, #351)
#
# Monthly soybean, meal and oil exports by destination country and by state
# of production. The API, not the bulk CSV: on 2026-10-05 both answered from
# a GitHub Actions runner, but the bulk host (balanca.economia.gov.br) serves
# an expired leaf certificate with no intermediate, and fetching it would
# mean turning TLS verification off — a wrong number is worse than a gap.
# The API sits behind Cloudflare with a valid chain. It rate-limits hard
# (HTTP 429 "tente novamente em 10 segundos", but 10 s is not enough — 12 s
# and 65 s retries still drew 429), so the layer makes one data request per
# run and waits out a 429 on the schedule below. HEAD and body-less requests
# get a Cloudflare 403; only GET dates/updated and POST general are used.
# ---------------------------------------------------------------------------
COMEXSTAT_GENERAL_URL = "https://api-comexstat.mdic.gov.br/general"
COMEXSTAT_UPDATED_URL = "https://api-comexstat.mdic.gov.br/general/dates/updated"

# First calendar year requested. Five-plus years gives every month a same-
# month-last-year comparison and a multi-season unit-value trend; the whole
# window is ~26k rows / ~6 MB in one request, re-downloaded every run (self-
# healing, so no data/history/ round-trip). A *year*, not a month, because the
# API reads `period` as years × months-of-year, not as a continuous range:
# from 2021-01 to 2026-08 returns Jan–Aug of every year and silently drops
# Sep–Dec of 2021–2025 (live, 2026-10-05). The request therefore always
# spans whole years, January of this one to December of MDIC's declared year.
COMEXSTAT_START_YEAR = 2021

# Seconds to wait before each retry of a rate-limited (429) data request.
COMEXSTAT_RATE_LIMIT_WAITS = (15, 30, 60, 120)

# 8-digit NCM → product. Verified against MDIC's NCM.csv descriptions and
# numerically against the bulk CSV (exact kg/FOB agreement, Jul+Aug 2026).
# 12011000 (beans *for sowing*) is deliberately absent — seed trade, not the
# crush/feed cargo a buyer prices. Both meal codes are meal: 23040010 is
# "farinhas e pellets", 23040090 "bagaços e outros resíduos sólidos", and
# Brazil ships most of its meal under the second. All four oil codes are
# soybean oil: crude/degummed, then three refined lines.
COMEXSTAT_NCM = {
    "12019000": "Soybeans",
    "23040010": "Soybean Meal",
    "23040090": "Soybean Meal",
    "15071000": "Soybean Oil",
    "15079011": "Soybean Oil",
    "15079019": "Soybean Oil",
    "15079090": "Soybean Oil",
}
COMEXSTAT_PRODUCTS = ("Soybeans", "Soybean Meal", "Soybean Oil")

# The API names destinations in the requested language rather than by code
# (?language=en); "China" is CO_PAIS 160 in the bulk files (verified equal).
# Hong Kong, Macau and Taiwan are separate destinations and are not folded in.
COMEXSTAT_LANGUAGE = "en"

# CC BY-ND 3.0 on MDIC's site (bulk-data page and FAQ footer). Attribution
# is mandatory and travels with every rendered number.
COMEXSTAT_ATTRIBUTION = "Source: MDIC/SECEX — Comex Stat (CC BY-ND 3.0)"

# The customs unit value (FOB USD ÷ net tonnes) is our arithmetic on MDIC's
# figures, computed at read time and published (owner rule 2026-12-01:
# licensing never gates data). It is an average over every contract that
# cleared in the month, so the page labels it that way, never as a price.

# Customs export feeds a market page can name (descriptor key
# "customs_exports"). A registry, like RIVER_GAUGES, so the block builder
# reads a pointer and never learns which country it is drawing (invariant 5).
# Rendered inside block 07 beside the PSD balance sheet: monthly, stamped as
# monthly, never a ledger row (M10 #151 — the ledger is daily-only).
CUSTOMS_EXPORTS: dict[str, dict[str, Any]] = {
    "comexstat": {
        "layer": "comexstat",
        "table": "brazil_exports",
        "label": "Customs exports",
        "publisher": "MDIC/SECEX Comex Stat",
        "products": COMEXSTAT_PRODUCTS,
        # The one destination split out against the rest of the world.
        "focus_destination": "China",
        "attribution": COMEXSTAT_ATTRIBUTION,
        "revision_note": (
            "MDIC revises every month of the current year until its February re-issue."
        ),
        # Months of unit-value history carried.
        "trend_months": 13,
    },
}

# ---------------------------------------------------------------------------
# Layer 38 — ANEC weekly Brazil port shipments by port (#707, reopens #73)
#
# ANEC republishes Cargonave line-up data as a weekly PDF: tonnes by port for
# last week (shipped) and the current week (scheduled — the line-up). The
# route was re-probed 2026-12-02: WordPress, a statistics listing, one PDF
# per article. Resolved from the listing every run (invariant 10). Traps:
# fetchers/anec.py and LAYERS.md → Layer 38.
ANEC_LISTING_URL = "https://anec.com.br/estatisticas/"
# The custom post type is not in the WP REST API; its sitemap carries each
# article's lastmod, which decides whether a stored read is still current.
ANEC_SITEMAP_URL = "https://anec.com.br/wp-sitemap-posts-cpt_biblioteca-1.xml"
# PDF header label → stored commodity name, in the order the table prints
# them (each half of the table repeats the six).
ANEC_COMMODITIES: dict[str, str] = {
    "Soybean": "Soybeans",
    "Soybean meal": "Soybean Meal",
    "Maize": "Maize",
    "Wheat": "Wheat",
    "DDGS": "DDGS",
    "Sorghum": "Sorghum",
}
ANEC_ATTRIBUTION = (
    "Source: ANEC (Associação Nacional dos Exportadores de Cereais), from Cargonave line-up data"
)

# Weekly port flows a market page can name (descriptor key "port_flows"). A
# registry like CUSTOMS_EXPORTS, so the block builder never learns which
# country it is drawing (invariant 5). Rendered in block 07 beside the
# customs exports, stamped weekly.
PORT_FLOWS: dict[str, dict[str, Any]] = {
    "anec": {
        "layer": "anec",
        "table": "brazil_port_flows",
        "label": "Port shipments and line-up",
        "publisher": "ANEC",
        # The soy buyer's rows; wheat, DDGS and sorghum are stored, not drawn.
        "commodities": ("Soybeans", "Soybean Meal", "Maize"),
        # How each basis is named wherever it shows. "scheduled" is never
        # called shipments (#707).
        "basis_labels": {"shipped": "shipped", "scheduled": "scheduled (line-up)"},
        "attribution": ANEC_ATTRIBUTION,
        "revision_note": (
            "ANEC re-issues past weeks (its compilations); the newest issue of a week replaces it."
        ),
        # The monthly export projection: the starred month of ANEC's "Monthly
        # shipments" page, a forecast (shipped so far plus the line-up). Its
        # own table, drawn beside — never inside — the shipped rows.
        "projections": {
            "table": "brazil_export_projections",
            # The same page's shipped month totals, once ANEC closes a month.
            "shipments_table": "brazil_monthly_shipments",
            "label": "Export projection vs shipped",
            "basis_labels": {"projected": "projected", "shipped": "shipped"},
            # How many projected months to draw, newest first; months after
            # the newest projection, up to today's, are drawn as missing.
            "months": 3,
            "projection_note": (
                "Projected: ANEC's \"monthly total based on shipment schedule\" — shipped so far "
                "plus the line-up, a forecast each issue revises; the newest issue of each month "
                "is shown, as of its week and line-up."
            ),
            "shipped_note": (
                "Shipped: once ANEC closes a month, its shipped month total from the newest issue "
                "that prints it; for the open month, shipped so far — ANEC's weekly shipped tonnes "
                "summed over ports and over the Sunday–Saturday weeks lying wholly inside the "
                "month (a week spanning two months is left out), a floor, not the month's total."
            ),
        },
    },
}

# ---------------------------------------------------------------------------
# Layer 32 — SEA India weekly comparative rates (no API key, #72)
#
# The Solvent Extractors' Association of India publishes a weekly PDF,
# "Comparative rate as registered as on <date>", carrying the India legs no
# other source in the stack has: soymeal FAS Kandla in USD (the export price
# India's meal competes on) and crude degummed soy oil CIF Mumbai in USD (the
# import price domestic oil competes against), beside the domestic INR legs.
#
# Read the PDF, never the HTML post. The post "Weekly Comparative Rate as of
# <date>" is rewritten in place under a 2020 slug, and on 2026-10-06 its table
# carried the PDF's *month-ago* figures (soybean Indore ₹59,000 vs the PDF's
# ₹55,000, degum CIF $1,310 vs $1,300) under the current title. Each PDF stays
# in the WordPress media library, so the listing is the archive (2018 →).
#
# Identity is the date printed inside the PDF, never the file name: names
# flipped from DRddmmyy (DR020525 = 2 May 2025) to DRyymmdd (DR261001), and
# DR250102 holds 2 Jan 2026. SEA re-uploads: 27 Mar 2026 exists three times,
# and of the two 26 Jun 2026 files one has a blank current column with every
# change printed as -100.00 — the "-1" re-upload is the correction. Validated
# 2026-10-06 over 64 files (57 dates, 2025-09 → 2026-10): every date parsed,
# every printed % change reproduced from its own columns, every duplicate
# identical, each sheet's week-ago column equal to the previous sheet's value
# on 55/56 weeks (the miss a sheet comparing against a different date).
#
# Published (SEA_PUBLISH below): the table is in pipeline/history.py's
# export and the headline's India panel renders it with SEA_ATTRIBUTION.
# Each run re-reads the trailing window; SEA keeps every past sheet online.
# ---------------------------------------------------------------------------
SEA_MEDIA_URL = "https://seaofindia.com/wp-json/wp/v2/media"
# WordPress full-text search over media titles; the title pattern below is
# what actually decides membership.
SEA_MEDIA_SEARCH = "DR"
SEA_TITLE_PATTERN = r"DR\d{6}(?:-\d+)?"

# Days of sheets re-read each run (13 weekly sheets). A local run can pass a
# longer window to fetch_sea_rates() to backfill from the archive.
SEA_LOOKBACK_DAYS = 91

# A sheet is uploaded on or within days after its "as on" date (0-3 days
# observed; Friday sheets often land the next Monday). A file further from
# its upload than this is a different document filed under a DR title.
SEA_MAX_UPLOAD_LAG_DAYS = 7

# Series key → where it sits on the sheet. ``section`` is a regex over the
# section heading, which also states the unit — so a unit change moves the
# heading and the parse fails instead of storing rupees as dollars.
# ``label`` is matched ignoring whitespace, exactly as printed (SEA's own
# spelling; the FAS and FOR meal lines differ only in punctuation).
SEA_SERIES: dict[str, dict[str, str]] = {
    "Soybean Indore": {
        "section": r"I\.\s*OILSEEDS\s*\(Rs\./M\.T\)",
        "label": "Soyabean seed (Indore)",
        "unit": "INR/MT",
    },
    "Soybean Meal Ex-Indore": {
        "section": r"\(A\)\s*LOCAL EX-MILL\s*\(Rs\./MT\)",
        "label": "Soya Ext.( Ex-Indore) 48/2.5",
        "unit": "INR/MT",
    },
    "Soybean Meal FAS Kandla": {
        "section": r"\(B\)\s*EXPORT\s*\(FAS\)\s*\(US\$\s*/\s*MT\)",
        "label": "Soyabean Ext(Bulk)Yellow (Ex-Kandla)48/2.5",
        "unit": "USD/MT",
    },
    "Soybean Meal FOR Kandla": {
        "section": r"\(C\)\s*EXPORT\s*\(FOR\)\s*Ports\s*\(Rs\./MT\)",
        "label": "Soyabean Ext.(Bulk)Yellow(Ex-Kandla) 48/2.5",
        "unit": "INR/MT",
    },
    "Soybean Oil CIF Mumbai": {
        "section": r"V\.\s*INTERNATIONAL OILS\s*\(US\$/M\.T\)",
        "label": "Soya Degum Oil(Crude) CIF Mumbai",
        "unit": "USD/MT",
    },
    "Soybean Oil Ex-Mumbai": {
        "section": r"\(b\)\s*Imported Oils\s*\(Rs\./M\.T\.\)",
        "label": "Crude Degummed Soybean Oil (Ex-Mumbai)",
        "unit": "INR/MT",
    },
    "Soybean Oil SE Indore": {
        "section": r"VII\.\s*SOLVENT EXTRACTED OILS\s*\(Rs\./MT\.\)",
        "label": "SE Soyabean Oil (Indore)",
        "unit": "INR/MT",
    },
    "Soybean Oil Refined": {
        "section": r"VIII\.\s*REFINED OIL\s*\(Excl\.ST\)\s*\(Rs\./MT\)",
        "label": "Refined Soyabean Oil",
        "unit": "INR/MT",
    },
}

SEA_ATTRIBUTION = (
    "Source: The Solvent Extractors' Association of India (SEA), weekly comparative rates"
)

# Publish switch, on since 2026-10-21 (owner decision). True puts the table
# in the public history export and on the headline's India panel with
# SEA_ATTRIBUTION; tests/test_fetcher_sea.py pins the export half.
SEA_PUBLISH = True

# ---------------------------------------------------------------------------
# Layer 33 — SOPA all-India state-wise soybean crop estimate (no API key)
#
# The Soybean Processors Association of India's kharif estimate — sowing
# area, expected yield and estimated production by state (MP/MH division and
# district detail beneath) — on one page per crop year. Years 2007 → are
# online. Probed 2026-10-07 from a non-India address: keyless, no geo-block,
# User-Agent-insensitive, robots.txt permits. Every response opens with an
# injected <style>/<script> preamble before the doctype; the table is
# selected out of the document, never read off its head. wp-json carries
# nothing for the page — only the HTML has the table.
#
# No unit is printed: the columns are lakh ha, kg/ha and lakh t, and the
# parser proves it on every row (area × yield / 1000 = production to the
# printed rounding) before storing anything.
#
# The page is overwritten in place — kharif 2025 opened at 105.36 lakh t and
# read 110.267 on 2026-10-07 — so each run's reading is kept under its own
# fetched_date. The next kharif is presented at the Soy Conclave (Indore,
# 16-17 Oct 2026); until then its page has no table and SOPA's own
# "Found 0 posts" comment, which is no_publication, not a failure.
#
# Published since 2026-10-21 (owner decision): the raw table is in
# pipeline/history.py's export, which is also what keeps the revision
# snapshots on the ephemeral CI database, and the headline's India panel
# renders the read with SOPA_ATTRIBUTION.
# ---------------------------------------------------------------------------
SOPA_URL = "https://sopa.org/all-india-state-wise-soybean-area-production-and-productivity/"

# Kharifs read each run, ending in the current calendar year: the one being
# revised and the one about to be estimated. Pass a longer tuple of years to
# fetch_sopa_estimates() to backfill the archive locally.
SOPA_YEARS_READ = 2

# The label the all-India total row is stored under (SOPA prints "Total").
SOPA_ALL_INDIA = "All India"

SOPA_ATTRIBUTION = (
    "Source: The Soybean Processors Association of India (SOPA), kharif crop estimate"
)

# Publish switch, on since 2026-10-21 (owner decision). True puts the raw
# table in the public history export; tests/test_fetcher_sopa.py pins the
# export half.
SOPA_PUBLISH = True

# India's effective import duty on crude soybean oil: (in force from, rate,
# source). Basic customs duty + 5% AIDC + a 10% Social Welfare Surcharge on
# the two. Before the first entry the duty is not modelled and parity is
# withheld rather than struck at a guessed rate. India assesses duty on
# CBIC's fortnightly *tariff value*, not the invoice; applying the rate to
# SEA's CIF is the conventional trade approximation and is labelled as one.
INDIA_CRUDE_SOY_OIL_DUTY: tuple[tuple[_date, float, str], ...] = (
    (_date(2025, 5, 31), 0.165, "BCD 20% → 10% from 31 May 2025 (+ AIDC 5%, SWS 10%)"),
    (_date(2026, 9, 24), 0.11, "Notification 31/2026-Customs: BCD 10% → 5% from 24 Sep 2026"),
)

# ---------------------------------------------------------------------------
# Layer 9 — DCE (Dalian Commodity Exchange) futures via AKShare (no API key)
# China is the world's largest soybean importer; DCE is the main exchange
# ---------------------------------------------------------------------------
# Two DCE bean contracts, and they are NOT interchangeable. No.1 (A) is the
# domestic non-GMO, food-grade bean (tofu/soymilk) and carries a ~700-1,100
# CNY/MT food premium; Chinese crushers do not crush it. No.2 (B) is the
# imported/GMO deliverable bean — the crush bean, and the only honest
# counterpart to CBOT for an import-parity comparison. The board crush and
# the vs-CBOT premium both key off No.2 (the Dalian crush descriptor's bean leg).
DCE_CONTRACTS = {
    "DCE Soybean No.1": "A0",   # Soybean No.1 continuous — domestic non-GMO food bean
    "DCE Soybean No.2": "B0",   # Soybean No.2 continuous — imported/GMO crush bean
    "DCE Soybean Meal": "M0",   # Soybean Meal continuous
    "DCE Soybean Oil":  "Y0",   # Soybean Oil continuous
    "DCE Palm Oil":     "P0",   # Palm Oil continuous
    "DCE Corn":         "C0",   # Corn continuous — China feed demand
    # CZCE rapeseed complex — same Sina feed, different exchange. The only
    # free *daily* rapeseed benchmark (Matif ECO has no free feed);
    # substitute-oil signal for the soy oil book.
    "CZCE Rapeseed Oil":  "OI0",  # Rapeseed Oil continuous
    "CZCE Rapeseed Meal": "RM0",  # Rapeseed Meal continuous
}

# B29 #503: the Dalian crush legs as *named delivery months*, so the margin is
# struck on one month. The continuous B0/Y0/M0 series roll on their own
# schedules — on 2026-10-16 B0 was B2611 while Y0/M0 were Y2701/M2701, and the
# block printed a Nov-bean/Jan-product calendar spread as a margin (V1 #474).
# Sina symbol = root + YYMM ("B2611"). Listed months as Sina served them on
# 2026-10-18: No.2 every month (B2612, B2702, B2704 present); meal and oil
# 1/3/5/7/8/9/11/12 (M2702, Y2702 absent). A crush month is one all three
# list — derived below, never typed out a second time.
DCE_CRUSH_MONTH_ROOTS: dict[str, tuple[str, tuple[int, ...]]] = {
    "DCE Soybean No.2": ("B", tuple(range(1, 13))),
    "DCE Soybean Oil": ("Y", (1, 3, 5, 7, 8, 9, 11, 12)),
    "DCE Soybean Meal": ("M", (1, 3, 5, 7, 8, 9, 11, 12)),
}
# The months all three legs list — the only months a one-month crush can be.
DCE_CRUSH_MONTHS: tuple[int, ...] = tuple(sorted(
    set.intersection(*(set(months) for _, months in DCE_CRUSH_MONTH_ROOTS.values()))
))
if not DCE_CRUSH_MONTHS:
    raise ValueError(
        "DCE_CRUSH_MONTH_ROOTS share no delivery month — a one-month crush cannot exist"
    )
# How many crush months ahead Layer 9 fetches per leg. Five keeps the next
# main contract (01/05/09) in the window all year: in July the next five are
# Aug/Sep/Nov/Dec/Jan, and Jan takes the main from Sep around August.
DCE_CRUSH_MONTHS_AHEAD = 5
# #746: every continuous Sina leg the site measures moves on needs the named
# month it printed on (app.contract_roll.leg_contract), not only the crush
# legs. Listed months as Sina served them on 2026-12-03: No.1 and CZCE
# rapeseed oil 1/3/5/7/9/11 (A2602, OI2608 absent), CZCE rapeseed meal
# 1/3/5/7/8/9/11 (RM2610 absent). Keys are the `dce_futures` commodity
# whose continuous series each root names.
DCE_NAMED_MONTH_ROOTS: dict[str, tuple[str, tuple[int, ...]]] = {
    **DCE_CRUSH_MONTH_ROOTS,
    "DCE Soybean No.1": ("A", (1, 3, 5, 7, 9, 11)),
    "CZCE Rapeseed Oil": ("OI", (1, 3, 5, 7, 9, 11)),
    "CZCE Rapeseed Meal": ("RM", (1, 3, 5, 7, 8, 9, 11)),
}
if not set(DCE_NAMED_MONTH_ROOTS) <= set(DCE_CONTRACTS):
    raise ValueError(
        "DCE_NAMED_MONTH_ROOTS names a product with no continuous leg in DCE_CONTRACTS: "
        f"{sorted(set(DCE_NAMED_MONTH_ROOTS) - set(DCE_CONTRACTS))}"
    )
# Layer 9 fetches every listed month from the current delivery month through
# this many calendar months ahead, every run. Measured 2026-12-03 over
# 2024-12 → 2026-11 (#746): Sina's continuous A0/B0/Y0/M0/OI0/RM0 sat 1–6
# months ahead of the session, never in its own delivery month. Eight also
# covers the crush's next DCE_CRUSH_MONTHS_AHEAD crush months in every
# month of the year (eight months ahead from December).
DCE_NAMED_MONTHS_AHEAD = 8
# Listed months up to this many calendar months back are probed while the
# store holds no bar for them. Sina serves an expired contract's whole life
# (Y2411, B2402, A2501 all answered 2026-12-03), but only a month that is
# asked for comes back, and dce_contract_bars is not a history table.
# Twenty-four months covers every session of a two-year window.
DCE_NAMED_MONTHS_BACK = 24
# Back-probes run after the forward roster under their own budget, so the
# months the crush and today's moves need are never starved by a backfill.
DCE_NAMED_BACKFILL_BUDGET_S = 120
# Layer 9 frame key for one product's named months — its own catalog key, so a
# product whose named months all failed is a named gap in coverage, not a
# silent one.
DCE_NAMED_MONTH_KEYS: dict[str, str] = {
    f"{name} · named months": name for name in DCE_NAMED_MONTH_ROOTS
}

# ---------------------------------------------------------------------------
# Layer 10 — USDA FAS Export Sales Reporting (ESR)
# Sign up: https://apps.fas.usda.gov/opendataweb/home
# Weekly export sales — the #1 indicator of Chinese buying pace
# ---------------------------------------------------------------------------
FAS_API_KEY = os.getenv("FAS_API_KEY", "")
# New api.data.gov-fronted host (2026 ESRQS migration). The legacy
# apps.fas.usda.gov/OpenData host returns 500 for every key.
FAS_BASE_URL = "https://api.fas.usda.gov/api/esr"

# USDA FAS commodity codes for Export Sales Reporting
# Codes sourced from /api/esr/commodities endpoint
# ESR uses its own small-integer commodity codes (see /api/esr/commodities),
# NOT the 7-digit GATS/PSD codes. The API returns 500 on unknown codes.
EXPORT_SALES_COMMODITIES = {
    "Soybeans":     "801",
    "Soybean Oil":  "902",
    "Soybean Meal": "901",   # ESR name: "Soybean cake & meal"
    "Corn":         "401",
    "Wheat":        "107",   # ESR name: "All Wheat"
    "Cotton":       "1404",  # ESR name: "All Upland Cotton"
}

# Marketing-year start month per ESR commodity. Requesting every commodity
# with the September grain year is wrong for part of the calendar: wheat's
# MY starts Jun 1 and cotton's Aug 1, so from June/August onward those two
# must roll to the next market year before the soy complex does.
EXPORT_SALES_MY_START_MONTH = {
    "Wheat": 6,
    "Cotton": 8,
}
EXPORT_SALES_DEFAULT_MY_START = 9

# ---------------------------------------------------------------------------
# Layer 11 — Forward Curve (individual contract months via yfinance)
#
# The forward curve shows contango (future > spot = oversupply) vs
# backwardation (spot > future = tight supply). Essential for understanding
# carry costs and market sentiment.
#
# Ticker format: {root}{month_code}{2-digit year}.{exchange}
# Month codes: F=Jan, G=Feb, H=Mar, J=Apr, K=May, M=Jun,
#              N=Jul, Q=Aug, U=Sep, V=Oct, X=Nov, Z=Dec
# ---------------------------------------------------------------------------
MONTH_CODES = {
    1: "F", 2: "G", 3: "H", 4: "J", 5: "K", 6: "M",
    7: "N", 8: "Q", 9: "U", 10: "V", 11: "X", 12: "Z",
}

# root symbol, exchange suffix, and which calendar months trade
class CurveSpec(TypedDict):
    root: str
    exchange: str
    months: list[int]


FORWARD_CURVE_CONTRACTS: dict[str, CurveSpec] = {
    "Soybeans":     {"root": "ZS", "exchange": "CBT", "months": [1, 3, 5, 7, 8, 9, 11]},
    "Soybean Oil":  {"root": "ZL", "exchange": "CBT", "months": [1, 3, 5, 7, 8, 9, 10, 12]},
    "Soybean Meal": {"root": "ZM", "exchange": "CBT", "months": [1, 3, 5, 7, 8, 9, 10, 12]},
    "Corn":         {"root": "ZC", "exchange": "CBT", "months": [3, 5, 7, 9, 12]},
    "Wheat":        {"root": "ZW", "exchange": "CBT", "months": [3, 5, 7, 9, 12]},
    "Sugar":        {"root": "SB", "exchange": "NYB", "months": [3, 5, 7, 10]},
    "Cotton":       {"root": "CT", "exchange": "NYB", "months": [3, 5, 7, 10, 12]},
    "Live Cattle":  {"root": "LE", "exchange": "CME", "months": [2, 4, 6, 8, 10, 12]},
    "Lean Hogs":    {"root": "HE", "exchange": "CME", "months": [2, 4, 5, 6, 7, 8, 10, 12]},
}

# ---------------------------------------------------------------------------
# Layer 12 — WASDE Monthly Estimates (USDA OCE — oce-wasde-report-data.xls)
# THE most market-moving USDA report — monthly supply/demand projections.
# NASS QuickStats does not serve WASDE forecast rows, so this layer pulls
# the canonical XLS artifact directly from USDA OCE.
# ---------------------------------------------------------------------------
WASDE_COMMODITIES = ["SOYBEANS", "CORN", "WHEAT", "COTTON"]

# URL template — USDA OCE publishes one .xls per month as
# https://www.usda.gov/oce/commodity/wasde/wasdeMMYY.xls
WASDE_URL_TEMPLATE = "https://www.usda.gov/oce/commodity/wasde/wasde{mm:02d}{yy:02d}.xls"

# Fallback archive — USDA-ESMIS at the National Agricultural Library.
# usda.gov keeps only the last few months at the canonical path (older files
# 404), and reissued reports get a "v2" filename (wasde0526v2.xls) the
# template cannot construct. This keyless JSON API indexes every release with
# its exact per-release file URLs; one page (25 releases) covers ~2 years.
WASDE_ESMIS_API_URL = (
    "https://esmis.nal.usda.gov/api/v1/release/findByIdentifier/wasde?latest=false"
)

# How many monthly XLS files to attempt on first run. After backfill the
# pipeline still re-downloads the latest file every run, but historical
# rows are idempotent (INSERT OR REPLACE on the wasde PK).
WASDE_BACKFILL_MONTHS = 12

# Where each commodity's balance-sheet table lives inside the XLS.
# Sheets are named "Page N" (matching the PDF page numbers). Some sheets
# contain multiple sub-tables stacked vertically; `header_text` is the
# col-0 label that marks the start of the section. None means "the entire
# sheet is one table" (Wheat and Cotton each have their own page).
# "sheet" is only a fast-path hint — the parser locates each table by its
# "title" text (e.g. "U.S. Wheat Supply and Use"), so a USDA repagination
# (tables drifting to a different "Page N") doesn't silently break parsing.
WASDE_LAYOUT: dict[str, dict[str, str | None]] = {
    "WHEAT": {
        "sheet": "Page 11", "header_text": None,
        "title": "U.S. Wheat Supply and Use",
    },
    "CORN": {
        "sheet": "Page 12", "header_text": "CORN",
        "title": "U.S. Feed Grain and Corn Supply and Use",
    },
    "SOYBEANS": {
        "sheet": "Page 15", "header_text": "SOYBEANS",
        "title": "U.S. Soybeans and Products Supply and Use",
    },
    "SOYBEAN_OIL": {
        "sheet": "Page 15", "header_text": "SOYBEAN OIL",
        "title": "U.S. Soybeans and Products Supply and Use",
    },
    "SOYBEAN_MEAL": {
        "sheet": "Page 15", "header_text": "SOYBEAN MEAL",
        "title": "U.S. Soybeans and Products Supply and Use",
    },
    "COTTON": {
        "sheet": "Page 17", "header_text": None,
        "title": "U.S. Cotton Supply and Use",
    },
}

# ---------------------------------------------------------------------------
# Layer 13 — EIA Biofuel/Energy Data
# Sign up: https://www.eia.gov/opendata/register.php
# Soybean oil increasingly goes to renewable diesel (~40% of US soy oil demand)
# ---------------------------------------------------------------------------
EIA_API_KEY = os.getenv("EIA_API_KEY", "")
EIA_BASE_URL = "https://api.eia.gov/v2/"

EIA_SERIES = {
    "Ethanol Production": {
        "route": "petroleum/sum/sndw/data",
        "series": "W_EPOOXE_YOP_NUS_MBBLD",
        "frequency": "weekly",
    },
    "Biodiesel Production": {
        # EIA retired the sndm route; monthly S&D now lives under snd
        # EPOORDB is biodiesel (renewable diesel is the sibling EPOORDO) —
        # verified against EIA's series page 2026-08
        "route": "petroleum/sum/snd/data",
        "series": "M_EPOORDB_YNP_NUS_MBBLD",
        "frequency": "monthly",
    },
    "Diesel Retail Price": {
        "route": "petroleum/pri/gnd/data",
        "series": "EMD_EPD2D_PTE_NUS_DPG",
        "frequency": "weekly",
    },
}

# ---------------------------------------------------------------------------
# Layer 29 — EPA Renewable Fuel Standard (RIN generation, RIN prices, RVOs)
#
# Layer 13 measures how much biodiesel is made; this layer carries the policy
# lever that makes it worth making. Three keys, one layer:
#
#   rin_generation — EMTS RINs generated per production month by D-code.
#       A monthly CSV whose URL rotates (`/system/files/other-files/<YYYY-MM>/
#       rindata_<mon><yyyy>.csv`), so it is resolved from the landing page
#       every run (invariant 10). Every file carries the full history back to
#       July 2010, so the layer self-heals and needs no data/history/ CSV.
#   rin_prices     — weekly volume-weighted average price of separated RINs,
#       USD per RIN. EPA publishes it only inside a Qlik Sense app; the fetcher
#       asks that app's engine for the same measure its own chart draws.
#   rvo            — the final-rule volume requirements below, cross-checked
#       against the obligation EPA's app reports for the same year.
#
# Probed 2026-10-05 (#353): rindata_aug2026.csv sat in the 2026-09 folder;
# the Qlik app was last reloaded 2026-09-21 with transfer weeks to 2026-08-24.
# ---------------------------------------------------------------------------
EPA_RFS_GENERATION_LANDING_URL = (
    "https://www.epa.gov/fuels-registration-reporting-and-compliance-help/"
    "spreadsheet-rin-generation-and-renewable-fuel"
)
EPA_RFS_QLIK_BASE = "https://edap.epa.gov/public"
EPA_RFS_QLIK_APP_ID = "73b2b6a5-70c6-4820-b3fa-186ac094f10d"
# EPA's own "RIN Price Trend" chart measure, read off the app on 2026-10-05.
# Fetching this expression (rather than re-aggregating raw trades ourselves)
# keeps the stored number EPA's number, outlier filters included.
EPA_RFS_PRICE_MEASURE = (
    'Sum({$<[Price_FUEL_CD]={"3","4","5","6"}>}Price_INTERMEDIATE_PRICE)'
    '/Sum({$<[Price_FUEL_CD]={"3","4","5","6"}>}Price_TOTAL_RINS)'
)
EPA_RFS_ATTRIBUTION = "US EPA, Renewable Fuel Standard public data (EMTS)"

# D-codes carried. D4 is the soy-oil lever (biomass-based diesel); D6 is the
# conventional (corn ethanol) RIN it is priced against; D5 is advanced. D3 and
# D7 (cellulosic) are stored by the generation file but not rendered.
EPA_RFS_D_CODES = ("D3", "D4", "D5", "D6", "D7")

# EPA filters each D-code's prices to a band before averaging (D4/D5/D6 to
# $0.05-$3.00 since 2020, D3 to $3.50, D6 down to $0.01 before 2020), so a
# value outside this envelope is a changed field or a unit change, not a
# trade — it fails the fetch rather than being stored.
EPA_RFS_PRICE_BOUNDS_USD_PER_RIN = (0.0, 3.5)

# Per-key age budgets. The layer-wide recency check in main.py dates a layer
# by its *newest* row, so a frozen price feed would hide behind a fresh
# generation file; each key is therefore aged on its own in the fetcher and
# dropped when stale, and the LAYER_MIN_KEYS floor turns that into a failure.
#   generation: month M is stamped to its first day and published around the
#     middle of M+1, so it is ~45 days old on arrival and ~80 the day before
#     the next file. 100 leaves a slack fortnight.
#   prices: refreshed monthly with a ~4-week lag (the 2026-09-21 reload ended
#     on the week of 2026-08-24), so ~60 days old before the next reload.
EPA_RFS_KEY_MAX_AGE_DAYS = {
    "rin_generation": 100,
    "rin_prices": 75,
}

# Final-rule volume requirements, in RINs. Only rules published as FINAL in
# the Federal Register belong here — a proposal is never entered (#353).
#
# BBD is denominated in RINs only from 2026 (91 FR 16388: "we are specifying
# the BBD volume requirement in RINs, rather than gallons ... in contrast to
# establishing the 2025 BBD volume requirement at 3.35 billion physical
# gallons"). An earlier year's BBD number is gallons and is not comparable
# with D4 RIN generation, which is why 2025 and earlier are not entered.
#
# `total` = base requirement + the 70% reallocation of 2023-2025 small
# refinery exemptions finalized in the same rule (EPA, "Final Renewable Fuel
# Standards for 2026 and 2027"). EPA has said it will propose a further
# reallocation of 2025 exempted volumes into 2026-2027; if that is finalized
# the obligation EPA's app reports will move off `total`, the cross-check in
# fetchers/epa_rfs.py fails the rvo key, and these rows need the new rule.
EPA_RFS_RVO_RULE = {
    "citation": "91 FR 16388",
    "title": "RFS Program: Standards for 2026 and 2027 (Set 2)",
    "status": "final",
    "published": "2026-04-01",
    "effective": "2026-06-15",
}
EPA_RFS_RVO_REFERENCE = {
    # year: {category: (base RINs, SRE reallocation RINs, total RINs)}
    2026: {
        "Cellulosic biofuel": (1.36e9, 0.0, 1.36e9),
        "Biomass-based diesel": (8.86e9, 0.21e9, 9.07e9),
        "Advanced biofuel": (10.82e9, 0.28e9, 11.10e9),
        "Total renewable fuel": (25.82e9, 0.99e9, 26.81e9),
    },
    2027: {
        "Cellulosic biofuel": (1.43e9, 0.0, 1.43e9),
        "Biomass-based diesel": (8.95e9, 0.25e9, 9.20e9),
        "Advanced biofuel": (10.98e9, 0.34e9, 11.32e9),
        "Total renewable fuel": (25.98e9, 1.04e9, 27.02e9),
    },
}
# Qlik RVO_T2 column → category, in the order the engine returns them
# (AB, BD, CB, RF — read off the app on 2026-10-05).
EPA_RFS_QLIK_RVO_COLUMNS = {
    "RVO_T2_AB": "Advanced biofuel",
    "RVO_T2_BD": "Biomass-based diesel",
    "RVO_T2_CB": "Cellulosic biofuel",
    "RVO_T2_RF": "Total renewable fuel",
}
# EPA rounds its published volumes to 0.01 billion; anything further apart
# than half of that is a different number, not a rounding difference.
EPA_RFS_RVO_TOLERANCE_RINS = 0.005e9

EPA_RFS_KEYS = {
    "rin_generation": "EMTS RIN generation by D-code (monthly)",
    "rin_prices": "Separated-RIN weekly VWA price (USD/RIN)",
    "rvo": "Final-rule renewable volume obligations",
}

# ---------------------------------------------------------------------------
# Layer 14 — USDA Crush/Processing + Export Inspections
# Crush = domestic demand, Inspections = actual export shipments
# ---------------------------------------------------------------------------
INSPECTIONS_URL = "https://www.ams.usda.gov/mnreports/wa_gr101.txt"

# ---------------------------------------------------------------------------
# Layer 15 — CONAB Brazil Crop Estimates
# Brazil's official crop agency — often differs from USDA by millions of tonnes
# ---------------------------------------------------------------------------
CONAB_URL = "https://portaldeinformacoes.conab.gov.br/downloads/arquivos/SerieHistoricaGraos.txt"
# The portal's file server (MinIO) answers HTTP 403 to the default
# python-requests User-Agent and 200 to any other (measured 2026-11-16 from a
# GitHub runner and a residential address; dark from 2026-10-20). Both
# CONAB fetchers send this header.
CONAB_HEADERS = {"User-Agent": "Mozilla/5.0 (compatible; MirrorMarket/1.0)"}
# The certificate CONAB's Apache front end presents to a client that sends no
# SNI (probed 2026-11-25) — its default vhost. A TLS hostname mismatch is
# attributed to that vhost only when this is the name actually served (#613).
CONAB_DEFAULT_VHOST_CERT_NAME = "www.conab.gov.br"

# ---------------------------------------------------------------------------
# Layer 15b — CONAB weekly producer (farmgate) prices
# Cross-check series for the CEPEA/ESALQ Paraná indicator (Layer 17).
# Semicolon-separated, latin-1, comma decimal, R$/kg by UF and week.
# Stored under its own commodity key — NEVER spliced into the CEPEA series
# (farmgate vs wholesale; a ~10-14% spread is expected and is the signal).
# ---------------------------------------------------------------------------
CONAB_PRECOS_URL = "https://portaldeinformacoes.conab.gov.br/downloads/arquivos/PrecosSemanalUF.txt"
CONAB_FARMGATE_PRODUCT = "SOJA"
# dsc_nivel_comercializacao is truncated to 20 chars in the file; this prefix
# selects "producer price received" (farmgate) rows.
CONAB_FARMGATE_LEVEL_PREFIX = "PREÇO RECEBIDO"
CONAB_FARMGATE_UF = "PR"          # Paraná — same state as the CEPEA indicator
CONAB_FARMGATE_SERIES = "Soybean (CONAB PR farmgate)"

# ---------------------------------------------------------------------------
# Layer 16 (retired source) — NCDEX India domestic soy prices
# NCDEX Bhav Copy: daily settlement prices in INR/quintal or INR/MT
#
# Dormant since 2026-05 (fingerprint anti-bot wall on the spot pages) and
# superseded 2026-08 by the Agmarknet mandi feed below: NCDEX soy
# derivatives are SEBI-suspended to at least 2027-03-31, so the bhavcopy
# carries no soy contracts even where it downloads. Constants kept for
# fetchers/india_domestic.py, the dormant fallback module.
# ---------------------------------------------------------------------------
NCDEX_BHAVCOPY_URL_TEMPLATES = [
    "https://www.ncdex.com/bdocuments/bhavcopy/bhavcopy_{date}.csv",
    "https://www.ncdex.com/Downloads/Bhavcopy/ncdex_bhavcopy_{date}.csv",
]

# Maps our commodity name → list of NCDEX symbol aliases to search for in CSV
NCDEX_SOY_SYMBOLS = {
    "Soybean (NCDEX)":     ["SYBEANIDR", "SOYBEAN", "SOYBEANIDR"],
    "Soybean Oil (NCDEX)": ["SYOIL", "REFSOLOIL", "SOYOIL"],
    "Soybean Meal (NCDEX)":["SOYMEAL", "SYBEANMEAL"],
}

# Multiplier to convert NCDEX native unit → INR/MT
# Soybeans/meal are typically Rs/quintal (100 kg) → ×10 = INR/MT
# Soy oil is typically Rs/10kg → ×100 = INR/MT
NCDEX_UNIT_MULTIPLIER = {
    "Soybean (NCDEX)":     10.0,
    "Soybean Oil (NCDEX)": 100.0,
    "Soybean Meal (NCDEX)": 10.0,  # Rs/quintal → INR/MT, same as beans
}

# ---------------------------------------------------------------------------
# Layer 16 — India domestic soy spot from Agmarknet 2.0 (Directorate of
# Marketing & Inspection, Ministry of Agriculture), read from the keyless
# report API behind agmarknet.gov.in.
# Bean-only: Agmarknet has no soy meal commodity and its soy-oil rows
# carry inconsistent units across mandis, so the old NCDEX oil/meal legs
# (and the India crush margin built on them) are retired until NCDEX
# derivatives return (SEBI suspension runs to at least 2027-03-31).
#
# Re-sourced 2026-10-05. The 2026-08 build read the same Agmarknet feed as
# republished on data.gov.in; from ~2026-09-24 api.data.gov.in refuses TCP
# from every non-Indian address (US runners, Israel, check-host US/IL nodes
# all refused; Mumbai/Rajpura accepted), and even from India its shared
# sample key hangs >55 s. This endpoint answers from anywhere (US/IL/IN all
# HTTP 200, no key, no special headers) — only the agmarknet.gov.in site
# itself and the API host's bare root 403 outside India.
# ---------------------------------------------------------------------------
MANDI_API_URL = (
    "https://api.agmarknet.gov.in/v1/prices-and-arrivals/date-wise/specific-commodity"
)
MANDI_COMMODITY = "Soyabean"      # Agmarknet's spelling, as the report title prints it
MANDI_COMMODITY_ID = 13           # Agmarknet commodity id (/v1/daily-price-arrival/filters)
# Agmarknet state ids, keyed by the name its report title prints. An unknown
# id is NOT rejected: it answers success:true for "State/UT : N/A" with no
# markets (probed 2026-10-05) — which is why the fetcher checks the title.
MANDI_STATE_IDS = {
    "Madhya Pradesh": 19,
    "Maharashtra": 20,
}
# Every run re-reads this many trailing days (as whole months), so a mandi
# that uploads after a run is picked up by the next one rather than lost,
# and a missed run backfills itself. The API serves far older months than
# the window reads: MP soybean answered for every month probed back to
# Oct 2020 (2026-10-07).
MANDI_LOOKBACK_DAYS = 31
# An arrival date is stored only once it is at least this many Indian
# calendar days old: 1 = yesterday and earlier. The current IST day fills
# mandi by mandi until late evening (#243: MP 95 → 115 mandis between
# 17:08 and 23:37 IST), so storing it is storing an unfinished median.
# Late uploads for yesterday are repaired by the next run's lookback; 2
# would trade a day of latency for never publishing a revisable day.
MANDI_MIN_AGE_DAYS = 1
# The unit the report must declare on its modal-price column. A different
# label is a unit change and fails the layer rather than restating the level.
MANDI_PRICE_UNIT = "Rs./Quintal"
# The unit the report must declare on its arrivals column. Quintals would
# parse as valid floats 10× too large, so a different label fails the layer.
MANDI_ARRIVALS_UNIT = "Metric Tonnes"
# Unit guard, ₹/quintal. ``modal_price`` is quoted per quintal (100 kg) and
# multiplied by 10 into INR/MT; a source that switched to ₹/kg (~67) or
# ₹/MT (~67,000) would still parse cleanly and silently restate the level
# 10–100×. Validated 2026-08-11 at ₹6,725/qtl MP against three independent
# quotes (#206), and the band is wide enough for any real market: India's
# 2021 record was ~₹10,000/qtl and the 2008 low ~₹2,200/qtl.
MANDI_MODAL_MIN_INR_QUINTAL = 1_000
MANDI_MODAL_MAX_INR_QUINTAL = 20_000
# Minimum Support Price for soybean (yellow): (marketing season opens, INR/MT,
# season, source). The kharif marketing season runs October → September, so a
# mandi date reads the season in force on that date. Kept in INR/MT — the
# ₹/quintal figure ×10, written out here so no runtime conversion exists —
# because that is the unit the mandi series is stored in. MSP is a floor the
# government defends only through procurement (PSS) or a price-deficit
# payment (MP's Bhavantar), not a traded price; it is shown as a reference
# beside the mandi median, never as a quote. Before the first entry the MSP
# is not modelled and the comparison is withheld.
INDIA_SOYBEAN_MSP: tuple[tuple[_date, float, str, str], ...] = (
    (_date(2025, 10, 1), 53_280.0, "2025-26",
     "PIB/CCEA 28 May 2025: ₹5,328/quintal (+₹436)"),
    (_date(2026, 10, 1), 57_080.0, "2026-27",
     "CCEA 13 May 2026: ₹5,708/quintal (+₹380)"),
)
# Fresh series keys — mandi farmgate spot is a different instrument from the
# retired NCDEX futures series and must never be spliced onto it.
MANDI_SERIES = "Soybean (Mandi MP)"     # headline: Indore is the crush-industry pricing hub
MANDI_SERIES_MH = "Soybean (Mandi MH)"  # Maharashtra — #1 producing state since 2025-26
# One median series per state, fetched from the same resource. SOPA Kharif
# 2025 estimates: Maharashtra 52.2 vs Madhya Pradesh 43.2 lakh tonnes —
# MP alone is ~39% of the crop; MP + MH cover ~86% (issue #44 research).
MANDI_STATES = {
    "Madhya Pradesh": MANDI_SERIES,
    "Maharashtra": MANDI_SERIES_MH,
}

# ---------------------------------------------------------------------------
# Layer 16 sources since 2026-11-17 — Agmarknet's report API demands a
# captcha (#449), so the layer reads two publishers that answer an
# unattended fetch from outside India (probed IL, check-host US/DE):
#
# * MSAMB (Maharashtra State Agricultural Marketing Board) — the per-APMC
#   arrivals and modal prices Agmarknet republishes for Maharashtra; every
#   one of 202 MSAMB market-days carried the same modal as Agmarknet
#   (2026-10, LAYERS.md Layer 16). Same measurement → same series key.
# * NCDEX polled spot, Indore — the exchange's daily spot poll for the
#   Indore delivery centre. A *different* measurement from a mandi median
#   (it ran 3–8% above MSAMB's Akola modal and SEA's weekly Indore quote,
#   2026-11-06 → 11-17), so it gets its own key and is never spliced onto
#   "Soybean (Mandi MP)", whose history stays as stored.
# Agmarknet (fetchers/mandi.py) stays on disk, dormant, for the day the
# captcha lifts.
# ---------------------------------------------------------------------------
MSAMB_GRID_URL = "https://www.msamb.com/ApmcDetail/DataGridBind"
MSAMB_PAGE_URL = "https://www.msamb.com/ApmcDetail/APMCPriceInformation"
MSAMB_SOYBEAN_CODE = "04017"     # सोयाबिन in the page's commodity list (2026-11-17)
# The quantity unit a row must carry to be read: rows in नग (pieces) price a
# different unit and are excluded, never pooled.
MSAMB_QUINTAL_UNIT = "क्विंटल"
# #621: an MSAMB day keeps gaining APMC lots through the whole of the next IST
# day, so a day read fewer than this many IST days after it is stored but
# flagged `filling` and never rendered as the latest day. Measured from the
# 2026-11 history snapshots: 10 of 11 D+1 reads were short of the final count
# (by 3–29%, one as late as 17:30 IST: 11-16, 128 → 132), and every read on
# D+2 or later matched it. No hour inside D+1 was ever shown complete.
MSAMB_FILL_DAYS = 2
# #370 (owner decision 2026-11-25, option 2 — label only, never drop or patch):
# an MH day is labelled `thin day · N lots (typical weekday ~M)` when its lot
# count is under MSAMB_THIN_DAY_RATIO × the median count of the trailing
# MSAMB_THIN_DAY_WINDOW weekdays (Mon–Fri) before it, read only from the
# MSAMB count break on (LAYERS.md Layer 16, #371: no threshold may span a
# break). Under MSAMB_THIN_DAY_MIN_DAYS baseline weekdays there is no label.
# Calibration (11-10 → 11-23): weekdays 108–142, Saturdays 83–86 (not thin),
# Sundays 17–18 (thin). Review on #370 after six weeks (owner).
MSAMB_COUNT_BREAK = _date(2026, 11, 10)
MSAMB_THIN_DAY_RATIO = 0.5
MSAMB_THIN_DAY_WINDOW = 20      # four weeks of weekdays
MSAMB_THIN_DAY_MIN_DAYS = 5     # one week of weekdays
NCDEX_SPOT_PAGE_URL = "https://www.ncdex.com/markets/spotprices"
NCDEX_SPOT_DATA_URL = "https://www.ncdex.com/spotprices/get_data"
NCDEX_SPOT_SERIES = "Soybean (NCDEX Indore spot)"
# Series → (NCDEX spot symbol, delivery centre the rows must name).
NCDEX_SPOT_SYMBOLS: dict[str, tuple[str, str]] = {
    NCDEX_SPOT_SERIES: ("SYBEANIDR", "Indore"),
}
# NCDEX serves only about a month of polls (earliest 2026-10-15 on
# 2026-11-17); every run re-reads this trailing window so a missed run
# repairs itself through the (Date, commodity) upsert.
NCDEX_SPOT_LOOKBACK_DAYS = 31
# Active Layer 16 series, headline first.
INDIA_DOMESTIC_SERIES: tuple[str, ...] = (NCDEX_SPOT_SERIES, MANDI_SERIES_MH)

# ---------------------------------------------------------------------------
# Layer 17 — CEPEA/ESALQ Brazil soy indicators (free, no API key)
# Read from CEPEA itself since 2026-11-16 (fetchers/cepea.py): one page
# carries both indicators, each under its own label, in R$ per 60 kg sack.
# The Paranaguá indicator is NOT the AgRural port bid — see Layer 19.
# ---------------------------------------------------------------------------
CEPEA_SOYBEAN_URL = "https://www.cepea.org.br/br/indicador/soja.aspx"
CEPEA_COMMODITIES = ["Soybean (CEPEA)"]
# Stored commodity key → the page label heading that indicator's table.
# Keys are the historical names so stored history continues unbroken.
CEPEA_INDICATORS = {
    "Soybean (CEPEA)": "INDICADOR DA SOJA CEPEA/ESALQ - PARANÁ",
    "Soybean (ESALQ/B3 Paranaguá)": "INDICADOR DA SOJA CEPEA/ESALQ - PARANAGUÁ",
}

# Notícias Agrícolas republishes the same CEPEA/ESALQ indicators. It was
# the live Layer 17 source 2026-07-30 → 2026-11-08 (while cepea.org.br was
# Turnstile-walled) until it began serving a Cloudflare JS challenge to
# every client. Kept for its dated archive pages only: appending
# /YYYY-MM-DD returns that date's ~10 sessions (scripts/backfill_cepea_gap.py).
NOTICIAS_AGRICOLAS_URLS = {
    # CEPEA/ESALQ Paraná — the classic farm-gate CEPEA soy indicator
    "Soybean (CEPEA)": (
        "https://www.noticiasagricolas.com.br/cotacoes/soja/"
        "indicador-cepea-esalq-soja-parana"
    ),
    # ESALQ/B3 Paranaguá — port-side indicator, cross-check for the AgRural port bid
    "Soybean (ESALQ/B3 Paranaguá)": (
        "https://www.noticiasagricolas.com.br/cotacoes/soja/"
        "soja-indicador-cepea-esalq-porto-paranagua"
    ),
}

# ---------------------------------------------------------------------------
# Layer 20 — US Gulf export basis bids (USDA AMS report 3147, no API key)
# Daily "Louisiana and Texas Export Bids" PDF — CIF Gulf (NOLA barge)
# export-elevator bids for soybeans/corn/wheat, basis in cents/bu over the
# named CBOT contract. The legacy mnreports .txt grain bid endpoints froze
# in 2020-2022 after the MARS migration; this PDF is the live keyless feed.
# ---------------------------------------------------------------------------
AMS_GULF_BIDS_URL = "https://www.ams.usda.gov/mnreports/ams_3147.pdf"

# The same report over USDA's MARS API (#283): structured rows back to
# 2020-02-24, where the PDF above is only ever *today's* report — the archive
# is the whole reason this second transport exists. HTTP Basic with the key as
# the username; the prices live in the "Report Detail" section, since the base
# /reports/<slug> endpoint answers with report metadata only.
#
# Deliberately not the live path. The PDF is keyless, so an absent or rotated
# MARS_API_KEY costs the backfill and never the daily leg — the same degraded
# contract Layer 16 has, read at call time via
# fetchers.gulf_bids.is_api_configured().
# Annotated rather than bare: `NAME_API_KEY = <call>` is the literal-assignment
# shape the pre-commit secret scanner blocks on, and this reads an env var.
MARS_API_KEY: str = os.getenv("MARS_API_KEY", "")


# ---------------------------------------------------------------------------
# Key visibility — a degraded run must say so at the top, not only per layer
# ---------------------------------------------------------------------------
# Every env var any layer reads, with what it gates. One catalog, two readers:
# `missing_api_keys()` warns at the top of a run, and `pipeline.doctor`
# (`python main.py --doctor`, #354) reports it without fetching anything.
# Read at call time rather than off the constants above, so a key exported
# after import counts.
#
# A missing key does one of two things downstream, and the catalog says which
# because invariant 1 makes them different states:
#   skips    — the layer is `run_if`-gated in main.py: it never fetches and
#              writes no freshness row ("skipped-unconfigured").
#   degrades — the layer is not gated: it runs without the keyed part.
#              Since #424 the only such layer is crush_inspections (Layer
#              14), whose keyless inspections half still grades it; a
#              DictLayer listed here would run its fetcher, get nothing,
#              and grade `failed` under the #175 rules. tests/test_doctor.py
#              pins the split against main._build_dict_layers so it cannot
#              drift.
# `required_in_ci` is the deploy contract: `main.py --doctor` lists the keys the daily
# run cannot do without. MARS is the exception — Layer 30 is designed to
# withhold with a reason when it is absent (LAYERS.md → API keys).
@dataclass(frozen=True)
class ApiKeySpec:
    name: str
    unlocks: str
    skips: tuple[str, ...] = ()
    degrades: tuple[str, ...] = ()
    # Layers that run either way but take a different route without it — no
    # skip, no degraded part (the Open-Meteo Worker pair, #637: unset, Layer 5
    # goes direct on the shared quota). `also` says what the fallback is.
    routes: tuple[str, ...] = ()
    required_in_ci: bool = True
    # False for a switch CI must never be able to set: the deploy workflow does
    # not export it, so no secret can turn the layer on there (Layer 37).
    ci_exports: bool = True
    signup: str = ""
    # Consumers outside PRODUCTION_LAYERS (a backfill script), named in prose.
    also: str = ""

    @property
    def layers(self) -> tuple[str, ...]:
        return self.skips + self.degrades + self.routes


# A tuple built into the dict below, not a dict literal: `"NAME_API_KEY": …`
# is the assignment shape the pre-commit secret scanner blocks on.
_API_KEY_SPECS: tuple[ApiKeySpec, ...] = (
    ApiKeySpec(
        name="USDA_API_KEY",
        unlocks="USDA NASS QuickStats: US production, area, yield, crop progress and crush",
        skips=("usda", "crop_progress"),
        # Layer 14 is a custom block, not a DictLayer: only its crush call
        # needs the key, and the keyless inspections half still grades the
        # layer. "Degrades" here means "runs without its crush frame".
        degrades=("crush_inspections",),
        signup="https://quickstats.nass.usda.gov/api",
    ),
    ApiKeySpec(
        name="FRED_API_KEY",
        unlocks="FRED: dollar index, CPI, Fed funds, Treasury yields, energy PPIs",
        skips=("fred",),
        signup="https://fred.stlouisfed.org/docs/api/api_key.html",
    ),
    ApiKeySpec(
        name="FAS_API_KEY",
        unlocks="USDA FAS OpenData: weekly export sales by commodity and buyer",
        skips=("export_sales",),
        signup="https://apps.fas.usda.gov/opendataweb/home",
    ),
    ApiKeySpec(
        name="EIA_API_KEY",
        unlocks="EIA: ethanol, biodiesel and diesel series",
        skips=("eia",),
        signup="https://www.eia.gov/opendata/register.php",
    ),
    ApiKeySpec(
        name="MARS_API_KEY",
        unlocks="USDA AMS Market News (MARS): processor cash oil and meal, Gulf-bid archive",
        skips=("us_processor_cash",),
        required_in_ci=False,
        signup="https://mymarketnews.ams.usda.gov/mars-api/getting-started",
        also="Layer 20b Gulf-bid backfill (scripts/backfill_gulf_bids_mars.py); the daily Layer 20 PDF leg is keyless",
    ),
    # A pair, not a key: the Cloudflare Worker that gives Layer 5 its own
    # Open-Meteo quota (#637). Both or neither — one alone hard-fails the
    # layer (fetchers/weather.py). Optional: unset, the layer still runs,
    # direct, on the runner IP's shared quota, which is the pre-#637 path.
    # The signup is Cloudflare's; the wizard does the rest.
    ApiKeySpec(
        name=OPENMETEO_PROXY_URL_ENV,
        unlocks="Open-Meteo Worker URL: Layer 5 weather on its own free quota, not the runner IP's shared one",
        routes=("weather",),
        required_in_ci=False,
        signup="https://developers.cloudflare.com/workers/get-started/guide/",
        also="unset, goes direct to api.open-meteo.com on the shared quota; scripts/setup_openmeteo_worker.sh",
    ),
    ApiKeySpec(
        name=OPENMETEO_PROXY_TOKEN_ENV,
        unlocks="Open-Meteo Worker shared secret: sent in a header so the Worker is not an open proxy",
        routes=("weather",),
        required_in_ci=False,
        signup="https://developers.cloudflare.com/workers/get-started/guide/",
        also="set with OPENMETEO_PROXY_URL or not at all; scripts/setup_openmeteo_worker.sh generates it",
    ),
)
API_KEY_CATALOG: dict[str, ApiKeySpec] = {spec.name: spec for spec in _API_KEY_SPECS}

# Layer key → the number printed on the site ("2b", "30"), off the roster.
LAYER_NUMBERS: dict[str, str] = {layer[0]: layer[1] for layer in PRODUCTION_LAYERS}


def _layers_label(spec: ApiKeySpec) -> str:
    numbers = [LAYER_NUMBERS[key] for key in spec.layers]
    label = f"Layer {numbers[0]}" if len(numbers) == 1 else f"Layers {', '.join(numbers)}"
    return f"{label}; {spec.also}" if spec.also else label


# The flat {name: "Layers 2, 2b, 14"} view the startup warning prints.
API_KEY_LAYERS: dict[str, str] = {name: _layers_label(spec) for name, spec in API_KEY_CATALOG.items()}


def missing_api_keys() -> dict[str, str]:
    """The keys that are unset, as {name: the layers it gates}."""
    return {
        name: layers
        for name, layers in API_KEY_LAYERS.items()
        if not os.getenv(name)
    }


MARS_BASE_URL = "https://marsapi.ams.usda.gov/services/v1.2/reports"
# MARS `published_date` is AMS's own clock, Mountain time, printed with no zone
# in Report Detail; the keyless /v3.1/public/listPublishedReport names it
# ("2026-10-16 12:50:09 MDT" = epoch 18:50:09 UTC, probed 2026-10-18, #486).
MARS_PUBLISHED_TIMEZONE = "America/Denver"
MARS_GULF_BIDS_SLUG = 3147
# First report date slug 3147's *metadata* lists (probed 2026-08-21, #253) —
# the walk floor, not a promise of data. `Report Detail` answers HTTP 200 with
# zero rows for the early ones: 1,498 dates carry detail against 1,671 listed,
# and the first date that carries any is 2020-08-17 (measured 2026-08-22 over
# a full archive pull — every listed date before it answers empty).
# A per-date walk from here therefore logs a run of non-publications that are
# really the archive not reaching back as far as its own index claims.
MARS_GULF_BIDS_ARCHIVE_START = "2020-02-24"
# One pull of 6.5 years is tens of megabytes assembled server-side, which the
# 30s REQUEST_TIMEOUT every daily fetcher uses would cut off mid-archive —
# a timeout is the right answer for a daily leg and the wrong one here.
MARS_ARCHIVE_TIMEOUT = 600

# ---------------------------------------------------------------------------
# Layer 30 — US processor cash soybean oil and meal (AMS 3511 over MARS, #352)
# ---------------------------------------------------------------------------
# "National Grain and Oilseed Processor Feedstuff Report": weekly processor
# ask ranges per trade location, flat price and basis over a named CBOT month.
# Report Detail answers a `commodity=` filter (one value per request — a
# `;`-joined list is HTTP 400), so the layer pulls its two commodities' whole
# archive (2022-02-07 →, ~3,400 rows, ~1.6 s per request measured 2026-10-05)
# on every run. That makes the table self-healing on an empty CI database, the
# way Layers 22 and 26 are, and keeps it out of data/history/.
#
# The monthly sibling, report 3668, is deliberately not used: it starts later
# (2022-03) than the weekly report it would back-fill, and it carries no basis
# fields at all, so it adds neither history nor the premium over the board.
MARS_PROCESSOR_CASH_SLUG = 3511
PROCESSOR_CASH_COMMODITIES = ("Soybean Oil", "Soybean Meal")
# The rows are AMS's survey of processor *asks*: an offer range a reporter
# collected over the week, not a trade and not a settlement. Stamped on every
# row like Layers 22 and 26, so the label travels with the number.
PROCESSOR_CASH_CADENCE = "weekly"
PROCESSOR_CASH_QUOTE_KIND = "weekly processor ask"
# Same-contract rows must reconcile their own arithmetic: price_low - basis_low
# and price_high - basis_high are the same futures level when both legs name
# one contract. 2.6% of 2,947 such rows fail that in the archive (measured
# 2026-10-05, clustered on expiry months — AMS's own, not ours). A pull above
# this rate means the basis unit or the column mapping moved, and the whole
# pull is discarded: under a moved mapping the rows that happen to reconcile
# are no more trustworthy than the ones that do not (the GTR rule, Layer 26).
PROCESSOR_CASH_MAX_RECONCILE_FAILURE_RATE = 0.10

# ---------------------------------------------------------------------------
# Layer 21 — Argentina official FOB prices (MAGyP, free JSON, no API key)
# Daily "Precios FOB Oficiales" web service of the Secretaría de Agricultura
# (SAGyP/MAGyP): official minimum FOB export values in USD/t, published per
# NCM tariff position with shipment-window columns. Business days only; the
# ?Fecha=dd/mm/yyyy parameter also serves historical dates (backfill-capable).
#
# POSITION → PRODUCT MAPPING IS CROSS-CHECKED NUMERICALLY, NEVER INFERRED.
# The service publishes no `descripcion` field — only the NCM code — and 3 of
# 4 meal codes inferred from the nomenclature were wrong the first time this
# was checked (#147), which invalidated part of M7. Every code below is
# verified against the *labelled* datos.gob.ar mirror of the same circular
# (sspm dataset 358, "Precios FOB oficiales"), which carries a Spanish
# description per series.
#
# Verification method (2026-08-12, re-run over 2024-11-01 → 2025-01-21, the
# window before the mirror stops at 2025-01-21):
#   For each of 52 business days, the labelled value must equal one of the
#   *shipment-window* prices this position published that day. Result: 312 of
#   312 product-days matched exactly, zero exceptions.
#
# THE MIRROR IS NOT WINDOW-ALIGNED WITH US, so a naive "labelled == nearest
# window" test under-reports badly and must not be used: the mirror tracks a
# campaign window, which is the nearest one only in-season. On 2024-11-04 the
# labelled bean price 390 was the 2025-03/2025-10 window while the nearest
# window printed 416; that test scores beans 15/52 and looks like a bad code.
# Membership in the day's window set is the honest check — hence 312/312.
#
# Bulk ("granel") positions are the benchmark legs; the bagged ("embolsado")
# sub-positions run ~$20 over and are not stored.
# ---------------------------------------------------------------------------
MAGYP_FOB_URL = (
    "https://www.magyp.gob.ar/sitio/areas/ss_mercados_agropecuarios"
    "/ws/ssma/precios_fob.php"
)
# Verified against these labelled dataset-358 series:
#   12019000190C → 358.1_HABAS_SOJAADO__52 "Habas de soja ... A granel"
#   15071000100Q → 358.1_ACEITE_SOJNEL__18 "Aceite de soja, a granel"
#   23040010100B → 358.1_TORTAS_EXPXTR__56 "... Harina de soja, Pellets, de
#                  harina de extracción"  (was the open unverified code; the
#                  Argentina crush is no longer provisional — see MARKETS)
#   15121110310E → 358.1_ACEITE_GIRNEL__21 "Aceite de Girasol, a granel"
#
# Sunflower enters on the OIL LEG ONLY (#147): the seed (1206.00.90) and meal
# (2306.30) positions are administered step-functions that sat unchanged for
# months, so they render as levels, not lines, and are deliberately absent.
# Refined sunflower oil (1512.19) is a different good and is not the veg-oil
# board's leg — 15121919110H (refined granel) ran ~$170/MT over crude and
# maps to a separate labelled series, 358.1_ACEITE_GIRNEL__36.
#
# CRUDE SUNFLOWER OIL IS PUBLISHED UNDER THREE SIM LINES CARRYING ONE PRICE:
# 15121110310E, 15121110911P and 15121110919G were byte-identical on all 66
# published circulars 2026-05-01 → 2026-08-11 and on the 2024-11 → 2025-01
# window. Only 310E is mapped, so one economic number stores one row (the
# `position` column is part of both the primary key and the git-committed
# history CSV — mapping all three would triple the row and a later change of
# canonical code would fork the series). `_parse_posts` guards both halves of
# that assumption: it hard-fails if a mapped product goes missing from a
# published circular, and if the unmapped siblings ever quote a *different*
# price than the mapped line.
MAGYP_FOB_POSITIONS = {
    "12019000190C": "Soybeans",      # habas de soja, las demás — granel
    "15071000100Q": "Soybean Oil",   # aceite de soja en bruto — granel
    "23040010100B": "Soybean Meal",  # pellets de soja, harina de extracción
    "15121110310E": "Sunflower Oil",  # aceite de girasol en bruto — granel
}
# The other two SIM lines carrying the crude-sunflower-oil price. Not stored;
# watched, so a split between them cannot pass silently as agreement.
MAGYP_SUNFLOWER_OIL_SIBLINGS = ("15121110911P", "15121110919G")
# Walk back this many calendar days to find the latest published circular
# (weekends + Argentine holidays publish nothing).
MAGYP_FOB_LOOKBACK_DAYS = 7
# The trusted reconciler (scripts/reconcile_magyp_fob.py) records and skips at
# most this many transport-failed days on its lookback walk; the next one ends
# the walk as fetch_failed. Each failed day costs up to MAX_RETRIES ×
# REQUEST_TIMEOUT plus backoff (~97 s), and reconcile-trusted's 10-minute
# budget also carries the CBOT and FX reconciliations (#527, #615 review).
MAGYP_RECONCILE_MAX_TRANSPORT_FAILURES = 1

# A reconcile pilot that is `unavailable` (exit 2, or its step timed out) this
# many relay runs in a row opens the rolling ci-reconcile-divergence issue as
# `<pilot>:unavailable`: the detector is blind (#668). Runs, not days, because
# the streak is read from prior runs' relay records (scripts/ci_reconcile_alert.py).
# Why 3, from `gh run list --workflow deploy-dashboard.yml` + the jobs API,
# 2026-08-11 → 2026-11-28 (264 reconcile jobs, 193 with the MAGyP step run):
# - 5 exit-2 runs, all MAGyP (09-04, 10-05, 10-19 ×2, 11-19), and every one
#   was isolated: the next run that reached MAGyP graded. Longest streak = 1.
# - Cadence floor is one scheduled run per weekday; push bursts add up to
#   9–12 runs on merge days (11-25, 11-26), some minutes apart. N = 2 is one
#   above the observed maximum but a ~30-minute MAGyP blip across two
#   back-to-back merge-train runs would trip it; N = 3 needs three.
# - On the floor cadence N = 3 alarms on the third weekday run of an outage —
#   acceptable for a detector that gates nothing (#239) and is not urgent.
RECONCILE_UNAVAILABLE_ALARM_RUNS = 3
# How many earlier completed main runs the relay lists when looking for that
# streak. Runs with no record (job skipped by `needs: check`, cancelled, an
# expired artifact) are skipped, so this is headroom over the N - 1 records
# needed; 41 of 264 jobs were skipped and 30 cancelled over the window above.
RECONCILE_UNAVAILABLE_LOOKBACK_RUNS = 20

# ---------------------------------------------------------------------------
# Layer 18 — SAFEX/JSE South Africa domestic soy prices (free, no API key)
# JSE agricultural *last traded* prices in ZAR/MT via Grain SA — not the MTM.
# The Grain SA table carries no MTM column. Since #706 the South Africa page
# reads Layer 18b (the JSE's own MTM file, below); Grain SA keeps ingesting as
# the fallback (not wired to fall over by itself: LAYERS.md Layer 18 lists the
# edits that restore it). See fetchers/safex.py.
# ---------------------------------------------------------------------------
# The table is server-rendered in this page itself — there is no download
# file to resolve. Grain SA moved it to a WordPress site in Oct 2026; the old
# /pages/industry-reports/safex-feeds address 301s to a 404 (#515).
SAFEX_STATS_URL = "https://grainsa.co.za/applied-economics/safex-feeds/"
# Display names stored by fetchers/safex.py; the JSE contract-code mapping
# (SOYB/SUNS) lives in the fetcher itself.
SAFEX_COMMODITIES = (
    "Soybean (SAFEX)",
    "Sunflower (SAFEX)",
)

# ---------------------------------------------------------------------------
# Layer 18b — the JSE's own daily mark-to-market file (#706; free, no API key)
# "DOMESTIC FUTURES PRICES <dd-Mon-yyyy>": every listed agricultural month
# with its MTM, volume and open interest, ZAR/MT. The JSE's mark, published
# by the JSE — quote kind `board_mtm` (pricing.semantics), labelled "JSE MTM",
# never an official settlement (invariant 3). See fetchers/jse_mtm.py.
# ---------------------------------------------------------------------------
# A FIXED filename that always serves the newest file — the rotating-URL trap
# from the other side (invariant 10), so every run checks the file's own date
# header against the expected session. www.jse.co.za 301s here (a redirect
# cached for 14 days), so the client portal host is called directly.
JSE_MTM_URL = (
    "https://clientportal.jse.co.za/_layouts/15/DownloadHandler.ashx"
    "?FileName=/Safex/amdmtm/NEW%20DAYAGR.xls"
)
# The dated archive (2009 → today): one AGR<MMDD>.xls per session, listed on a
# per-year page. A day with no file answers HTTP 200 with an HTML page, never
# a 404 — only the .xls magic bytes prove a file came back. The www host's
# listing is Cloudflare-blocked; the client portal's is not (2026-12-02).
JSE_MTM_ARCHIVE_LISTING_URL = (
    "https://clientportal.jse.co.za/downloadable-files"
    "?RequestNode=/Safex/agriculture.stats/{year}"
)
JSE_MTM_ARCHIVE_FILE_URL = (
    "https://clientportal.jse.co.za/Reports/Downloadable-Files/Download"
    "?filepath=Safex/agriculture.stats/{year}/AGR{month:02d}{day:02d}.xls"
)
# When the file for session D is out, Johannesburg time. The MTM itself is
# struck at 12:00 SAST and released ~12:45 (research/2026-08-10-issue-146),
# but the downloadable file for 2026-12-01 was written at 16:27 (its own OLE
# timestamp). 17:00 is that plus a margin; a file that lands earlier than
# this is accepted, never refused (fetchers/jse_mtm.py).
JSE_MTM_TIMEZONE = "Africa/Johannesburg"
JSE_MTM_PUBLISHED_LOCAL = (17, 0)
JSE_MTM_QUOTE_KIND = "board_mtm"      # pricing.semantics vocabulary; never "settlement"

# ---------------------------------------------------------------------------
# Layer 19 — AgRural Paranaguá port soy bid (free, no API key)
# Trade-convention Brazil basis benchmark: daily Paranaguá port buy price
# in BRL per 60kg bag, converted to BRL/MT downstream. It is a "sobre rodas"
# bid (beans on truck at the terminal), not an FOB-vessel level, and no
# publisher of record exists for a Paranaguá FOB premium (B21 #483). The
# commodity key below keeps its historical "FOB" so stored history continues.
#
# Publication disposition (CONTEXT.md): ``open`` — licensing never gates
# data (owner rule 2026-12-01). Raw BRL/MT rows sit in the
# ``brazil_spot_prices`` history export, i.e. in the public repo (the
# earlier "stored locally only" promise was false, B19 #469), and the public
# page renders the raw BRL/MT quote beside the derived USD/MT basis.
# ``tests/test_agrural_disposition.py`` fails if this flag and the export
# roster ever disagree again.
# ---------------------------------------------------------------------------
AGRURAL_PUBLICATION_DISPOSITION = "open"
AGRURAL_URL = "https://agrural.com.br/precossojaemilho/"
AGRURAL_COMMODITIES = ["Soybean (AgRural Paranaguá FOB)"]

# ---------------------------------------------------------------------------
# Layer 36 — AFEX Nigeria soybean reference price (free, no API key)
# Nigeria's only feedable soy price. See research/2026-08-10-nigeria-price-source.md.
#
# What this series IS: a daily *reference* price published every calendar
# day — including weekends, which is how we know it is not a session
# settlement (74% of changes are day-over-day; no weekday clustering).
# quote_kind "exchange_reference"; label it that way, never "settlement".
#
# Published since 2026-11-05 (owner decision; licensing never gates data,
# owner rule 2026-12-01). AFEX_PUBLISH_RAW is the one switch: False
# withholds the table from the history export and the Nigeria price leg from
# every page (app/markets.py reads it).
# ---------------------------------------------------------------------------
AFEX_PRICE_URL = "https://api-md.afexnigeria.com/AFEXMD/api/v1/securities/price"
# The endpoint 401s without this Origin and 200s with it (isolated by
# controlled test, 2026-08-10; still true 2026-11-05). We send AFEX's own
# site as Origin because that is what the endpoint requires; flagged in the
# research note as the one detail to raise with AFEX rather than rely on
# indefinitely.
AFEX_ORIGIN = "https://africaexchange.com"
# Feed key → our commodity name. 'S'-prefixed keys are NGN/kg spot;
# the 'D'-prefixed twin (DSBS) carries the same number ×1000, which is
# what corroborates the NGN/MT reading rather than assuming it.
AFEX_SERIES = {
    "SSBS": "Soybean (AFEX Nigeria)",
}
AFEX_COMMODITIES = tuple(AFEX_SERIES.values())
# The request shape AFEX's own front end sends (2026-11-05): one security
# per request, bounded by dates. The bare URL stopped carrying the soybean
# series between 2026-08 and 2026-11 — it now answers 30 days of maize only.
# date_from is the earliest date the SSBS series has ever carried a non-zero
# price (2021-01-23 is the first row at all; earlier rows read 0.0).
AFEX_HISTORY_START = "2021-01-01"
# The feed stamps rows in Nigeria's calendar day. The current day is
# published while it may still change and the feed does not say when it is
# final, so only days at least this many days old are stored — the same
# shape as MANDI_MIN_AGE_DAYS (Layer 16). The full history is re-read every
# run, so a revised day repairs itself through the (Date, commodity) upsert.
AFEX_TIMEZONE = "Africa/Lagos"
AFEX_MIN_AGE_DAYS = 1
# Longest flat run observed across the full 2021-2026 history is 26 days
# (24 runs >= 7d, 4 runs >= 14d). A plateau below this is normal market
# behaviour, not a stall — the default freshness threshold would false-alarm
# several times a year. Above it, warn loudly.
AFEX_MAX_FLAT_DAYS = 26
# Owner decision 2026-11-05 (A18 stance extended). False withholds the raw
# series from data/history/ and the Nigeria price leg from every page.
AFEX_PUBLISH_RAW = True
AFEX_ATTRIBUTION = "Source: AFEX (Africa Exchange) daily reference price — not a settlement"

# ---------------------------------------------------------------------------
# Layer 23 — SAGIS weekly producer deliveries (free, no API key)
#
# South Africa's first *physical flow* series: tonnage delivered by producers
# into commercial storage each week — the SA analogue of USDA export
# inspections (Layer 14), and a better fit for a physical-buyer product than
# the SAFEX price leg, a last-traded print (#157 → #202).
#
# Attribution: SAGIS asks that its information be reproduced "with the
# acknowledgement of the source". SAGIS_ATTRIBUTION below is the string every
# surface must render.
#
# We take the machine-readable `DT-SWP-<Commodity>_<year>_<week>.xlsx` export,
# not the `ProdProgressive-*` presentation workbook: the DT file is a flat
# 9-column table needing no header sniffing, and it carries *all* seasons
# (2018–2026 as of week 22/2026, 440 rows) rather than one season per file.
#
# The URL is week-stamped, never rolling, so it MUST be resolved from the
# listing page on every run. A hardcoded deep link would serve a frozen week
# at HTTP 200 forever — the same trap as the World Bank CMO GUID in Layer 8.
# ---------------------------------------------------------------------------
SAGIS_WEEKLY_DATA_URL = "https://www.sagis.org.za/sagis-weekly-data/"
SAGIS_ATTRIBUTION = "Source: SAGIS (South African Grain Information Service)"
# Filename commodity token → the commodity key stored in `sagis_deliveries`.
# Renaming a key here forks the series in data/history/sagis_deliveries.csv,
# where the old key would be re-seeded forever — treat these as frozen.
SAGIS_COMMODITIES = {
    "Soybeans": "Soybeans (SAGIS)",
    "Sunflower": "Sunflower Seed (SAGIS)",
}

# ---------------------------------------------------------------------------
# Layer 24 — SAGIS monthly soybean supply & demand (free, no API key)
#
# SA2 (#203) was filed for SAGIS's *weekly* imports/exports and its 8-week
# forward intentions. Verified live 2026-08-12: those two products exist for
# **maize and wheat only** — the weekly page's own section header reads
# "Weekly Imports & Exports … MAIZE | WHEAT", and the only files are
# `Intended-{MAIZE,WHEAT}-WeekEnding_*.xlsx` and
# `IMP-EXP_Progressive_{Mielies,Koring}_*`. There is no soybean or sunflower
# trade file on the weekly page at all, so the forward series the ticket was
# filed for does not exist for the soy complex.
#
# South African soybean trade *does* exist, monthly, on the SMD (Supply and
# Demand) page — and it carries more than trade: imports, exports split
# border-posts vs harbours, **tonnes processed** (SA's crush volume) and
# closing stock split storers-vs-processors. M7 ruled out an SA crush
# *margin* (SAFEX is seed-only and the JSE meal/oil contracts are
# cash-settled CBOT); a crush *volume* is a different quantity and is not
# barred by that finding.
#
# Which file: the **season-progressive** workbook
# `Sojabone<season><season+1>_<pubdate>[_F].xlsx`, which carries all twelve
# months of one March–February season in one sheet. The per-month
# announcement files (`Sojabone<YYYYMMDD>.xlsx`) hold only two months each
# and would need one request per month of history.
#
# Both the URL *and* the set of published seasons rotate: the current
# season's file is re-published every month under a new filename, and only
# the current season plus the two most recent finals are listed. Resolve
# from the landing page every run (Layer 8 / Layer 23 trap), and round-trip
# the table through data/history/ so a season that rolls off the page is not
# lost from an ephemeral CI database.
#
# Attribution: as Layer 23 — SAGIS_ATTRIBUTION must be rendered wherever
# these numbers appear.
# ---------------------------------------------------------------------------
SAGIS_MONTHLY_DATA_URL = "https://www.sagis.org.za/sagis-monthly-data/"
# Filename commodity token (Afrikaans on this page) → stored commodity key.
# Deliberately the same key string Layer 23 stores, so the two SAGIS tables
# join on commodity. Frozen for the same history-CSV reason as above.
SAGIS_SMD_COMMODITIES = {
    "Sojabone": "Soybeans (SAGIS)",
}

# ---------------------------------------------------------------------------
# Layer 25 — Crop Estimates Committee (CEC), South Africa (free, no API key)
#
# South Africa's official area/production estimate, revised monthly through
# the season. Structurally the SA analogue of Layer 15 (CONAB) — but *not* an
# independent second opinion: USDA's PSD carries the CEC's final figure
# verbatim at PSD year = CEC year − 1 (2,770,000 / 1,848,000 / 2,800,000 t for
# the 2023 / 2024 / 2025 crops are exact ties). What the layer buys is the
# in-season revision path and the lead on the PSD number, not a divergence
# between two agencies, so nothing here renders as "CEC vs USDA" (#204).
#
# Issuer: the Crop Estimates Committee of the national Department of
# Agriculture. Fetched from the SAGIS mirror because the issuer is the weaker
# host — dalrrd.gov.za no longer resolves (2026-08-12) and its replacement,
# nda.gov.za, publishes no parseable CEC listing. A mirror that silently
# stops updating is caught by the recency budget below, since every release
# carries its own date.
#
# Attribution: an official government statistic, carried via SAGIS, which
# asks for "the acknowledgement of the source". CEC_ATTRIBUTION names both.
# ---------------------------------------------------------------------------
CEC_REPORTS_URL = "https://www.sagis.org.za/crop-estimates-committee-2/"
CEC_ATTRIBUTION = (
    "Source: Crop Estimates Committee, Department of Agriculture (South "
    "Africa), via SAGIS"
)
# Crop label as printed in the CEC summary table → the stored commodity key.
# Renaming a key here forks the series wherever it is already stored.
CEC_CROPS = {
    "Soybeans": "Soybeans (CEC)",
    "Sunflower seed": "Sunflower Seed (CEC)",
}
# Releases before this date are legacy binary .doc files (2013–2024) or
# layouts from a different decade. Inside the window every PDF must parse.
CEC_HISTORY_START = _date(2025, 1, 1)
# CEC commodity → the PSD commodity holding USDA's view of the same crop,
# and the year offset between the two calendars. The CEC dates a crop by the
# calendar year it is harvested in (2026 = the 2025/26 season); PSD keys the
# same crop to the marketing year that starts in the *previous* calendar year,
# so PSD year = CEC season − 1. Verified on three exact ties of the CEC final
# crop against PSD Production (2,770,000 / 1,848,000 / 2,800,000 t for the
# 2023 / 2024 / 2025 crops).
#
# Sunflower seed has no PSD counterpart in PSD_TARGET_COMMODITIES, so it
# carries no USDA comparison — which is correct rather than a gap: the line
# only exists where both agencies publish the same crop.
CEC_PSD_COUNTERPARTS = {"Soybeans (CEC)": "Soybeans"}
CEC_PSD_YEAR_OFFSET = -1
# Implied-yield sanity band (t/ha) for the tracked crops. Observed 2024–2026:
# soybeans 1.57–2.51, sunflower seed 1.28–1.53. Wide enough not to fire on a
# drought or a record, tight enough to catch a column mix-up.
CEC_YIELD_BAND_T_HA = (0.3, 5.0)

# ---------------------------------------------------------------------------
# Analysis thresholds — configurable per-commodity where appropriate
# ---------------------------------------------------------------------------

# RSI levels (industry standard 70/30, but can be tuned)
RSI_OVERBOUGHT = 70
RSI_OVERSOLD = 30

# Market-drivers narrative rules (#404). Each threshold gates an
# *interpretation*; the observation prints regardless.
#
# "Crowded" positioning needs a historical extreme, not just a sign and an
# RSI: the latest spec net must rank at or above this percentile of the
# trailing window (longs) or at or below its mirror (shorts). Under the
# observation floor the rule is withheld — a 3-week history has no extreme.
COT_CROWDED_PERCENTILE = 90
COT_CROWDED_LOOKBACK_DAYS = 365 * 3
COT_CROWDED_MIN_OBSERVATIONS = 26

# Briefing "steep carry" driver (#671): fires only for a strip in carry along
# every listed pair, on the *nearby* pair's carry annualised over the business
# days between the two contracts' last trade dates (analysis.futures.curve). It
# replaced a 5% first-against-last-fetched-month test whose number moved with
# the strip's length; 5%/yr keeps the old order of magnitude on a named pair.
CURVE_STEEP_CARRY_ANNUALISED_PCT = 5.0

# "China buying pace strong" needs two things a one-week share cannot give:
# the latest week's absolute China net sales above this multiple of the
# trailing mean (prior weeks, at least the floor of them), AND total
# commitments running at or ahead of the year-ago share of the WASDE export
# forecast. Share of one week's total is printed as an observation only.
CHINA_PACE_LOOKBACK_WEEKS = 8
CHINA_PACE_MIN_WEEKS = 4
CHINA_PACE_STRONG_MULTIPLE = 1.5

# Sessions the named ratio-adjusted continuous series must hold before the
# technical stack adopts it over the provider front-month frame (A4 #301).
# The constraint is measured, not aesthetic: the 2023-25 front contracts
# are already delisted, so the stitched front-month series starts at
# 2026-08-07 and grows one session per day — at 11 sessions (live,
# 2026-08-23) every indicator on it is NaN, and a screen of NaNs teaches
# less than the labelled, roll-suppressed provider series. 60 sessions
# makes MA_50, RSI-14 and HV_20 real; the switch then happens on its own
# as history accrues. Distinct from analysis.futures.continuous
# MIN_SESSIONS (10), which is the floor for the series *existing* at all.
TECHNICALS_MIN_SESSIONS = 60

# Volume spike: multiple of 20-day average volume to flag as unusual
VOLUME_SPIKE_MULTIPLIER = 2.0

# Soybean crush yield factors — one 60-lb bushel of beans yields ~11 lbs
# of oil (priced in cents/lb) and ~44 lbs of meal (priced in $/short ton,
# hence 44/2000*100 = 2.2 in cents/bu terms). Board-crush convention;
# shared by the CBOT crush spread and every domestic crush-margin
# comparison so a yield-assumption change is a one-line edit.
CRUSH_OIL_FACTOR = 11.0
CRUSH_MEAL_FACTOR = 2.2

# Weather alert thresholds
WEATHER_HEAVY_RAIN_MM = 20      # mm precipitation to flag
WEATHER_EXTREME_HEAT_C = 38     # degrees C to flag as crop stress
WEATHER_DRY_THRESHOLD_MM = 1    # below this = "dry conditions"

# Agronomic alerting (observed rows only — forecast rows are excluded)
# Pod-fill heat stress: soy yield loss starts well below the generic 38C
# extreme-heat bar. During pod fill, sustained days >34C abort pods.
WEATHER_POD_FILL_HEAT_C = 34
# Soy regions with their pod-fill months (US: Jul-Aug; South America: Jan-Feb).
# Keys must match GROWING_REGIONS names.
WEATHER_SOY_POD_FILL_MONTHS = {
    "US Midwest (Iowa)":         (7, 8),
    "US Illinois":               (7, 8),
    "US Nebraska":               (7, 8),
    "Brazil Mato Grosso":        (1, 2),
    "Brazil Parana":             (1, 2),
    "Brazil Rio Grande do Sul":  (1, 2),
    "Argentina Pampas":          (1, 2),
    "Argentina Cordoba":         (1, 2),
    "Paraguay Alto Parana":      (1, 2),
}

# Growing-season calendar (M14 #207, built by M24 #271). Same key shape as
# WEATHER_SOY_POD_FILL_MONTHS: keys must match GROWING_REGIONS names, and the
# completeness of the map is pinned by a test — a pin with no season would
# silently render as "in season" all year.
#
# Months are declared **in planting order**, so `months[0]` is the planting
# month and the out-of-season tag can name it ("planting ~Oct") without a
# second field. Southern-hemisphere seasons are therefore the wrap-around
# ones. Perennials (palm) and the Aug-sown/Jul-harvested EU rapeseed crop are
# in the ground all twelve months by construction, not by omission.
#
# What the calendar does NOT do: hide or collapse a card. September Iowa rain
# is real data that prices harvest logistics; the tag prices it, the card
# still renders. Agronomic alerts stay gated where they already were.
_ALL_YEAR = (1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12)
WEATHER_GROWING_SEASON_MONTHS = {
    # US soy: planted May, harvested Oct.
    "US Midwest (Iowa)":         (5, 6, 7, 8, 9, 10),
    "US Illinois":               (5, 6, 7, 8, 9, 10),
    "US Nebraska":               (5, 6, 7, 8, 9, 10),
    # Brazil soy: sown from Oct, harvested Feb–Mar.
    "Brazil Mato Grosso":        (10, 11, 12, 1, 2, 3),
    "Brazil Parana":             (10, 11, 12, 1, 2, 3),
    "Brazil Rio Grande do Sul":  (10, 11, 12, 1, 2, 3),
    # Argentina soy: sown Nov, harvested Apr–May.
    "Argentina Pampas":          (11, 12, 1, 2, 3, 4, 5),
    "Argentina Cordoba":         (11, 12, 1, 2, 3, 4, 5),
    # Argentine sunflower runs ahead of soy: sown Oct, harvested Feb–Mar.
    "Argentina Buenos Aires (sunflower)": (10, 11, 12, 1, 2, 3),
    # Paraguay sows ahead of Argentina, from September.
    "Paraguay Alto Parana":      (9, 10, 11, 12, 1, 2),
    # EU rapeseed: sown Aug, harvested the following Jul — always in ground.
    "France Champagne (Grand Est)":    _ALL_YEAR,
    "Germany Mecklenburg-Vorpommern":  _ALL_YEAR,
    "Romania Baragan (Danube plain)":  _ALL_YEAR,
    # Prairie canola: seeded May, harvested Sep.
    "Canada Saskatchewan (Saskatoon)": (5, 6, 7, 8, 9),
    "Canada Alberta (central)":        (5, 6, 7, 8, 9),
    # Oil palm is perennial — it is never out of season, it is only stressed.
    "Indonesia Riau (Sumatra)":  _ALL_YEAR,
    "Malaysia Sabah (Borneo)":   _ALL_YEAR,
    # India soy is a kharif crop: sown with the monsoon in Jun, harvested Oct.
    "India Madhya Pradesh":      (6, 7, 8, 9, 10),
    "India Maharashtra":         (6, 7, 8, 9, 10),
    # Heilongjiang: sown May, harvested Sep–Oct.
    "China Heilongjiang":        (5, 6, 7, 8, 9, 10),
    # South African soy: sown Nov, harvested Apr–May.
    "South Africa Free State":   (11, 12, 1, 2, 3, 4, 5),
    "South Africa Mpumalanga":   (11, 12, 1, 2, 3, 4, 5),
    # Nigerian soy follows the middle-belt rains: sown Jun, harvested Oct–Nov.
    "Nigeria Benue":             (6, 7, 8, 9, 10, 11),
    "Nigeria Kaduna":            (6, 7, 8, 9, 10, 11),
}

# Competing-oil weather strip (M14 #207) — the headline's Oilseed Complex
# section. Palm and canola price legs render on the four-oil board and nowhere
# else, so under M14's standing rule their weather belongs there too: **a
# strip, one line per belt, not a block and not region cards.** M2 #144 took
# the region cards off the headline and this does not put them back.
COMPETING_OIL_WEATHER_BELTS = (
    {
        "belt": "Palm",
        "leg": "palm oil",
        "regions": ("Indonesia Riau (Sumatra)", "Malaysia Sabah (Borneo)"),
        # Stated on the strip, always: palm weather does not price palm today.
        "note": (
            "palm yield lags weather by 9–12 months — today's stress prices "
            "next year's crop, not this week's board"
        ),
    },
    {
        "belt": "Canola prairies",
        "leg": "ICE canola",
        "regions": ("Canada Saskatchewan (Saskatoon)", "Canada Alberta (central)"),
        "note": "prairie weather moves the ICE canola leg within the season",
    },
)
# Consecutive-dry-day spell: days with precip < WEATHER_DRY_THRESHOLD_MM.
WEATHER_DRY_SPELL_ALERT_DAYS = 10
# 30-day precipitation deficit vs the region's trailing norm. The norm is the
# mean daily precip over the baseline window immediately preceding the 30-day
# window; we require a minimum number of baseline days before trusting it.
WEATHER_PRECIP_DEFICIT_WINDOW_DAYS = 30
WEATHER_PRECIP_DEFICIT_BASELINE_DAYS = 90
WEATHER_PRECIP_DEFICIT_MIN_BASELINE_OBS = 45
# The 30-day window has a floor too (B17 #457), and it is the whole window:
# the total is a sum, so every missing day understates it — in the direction
# that fires the deficit alert. A partial sum is withheld, never scaled up.
WEATHER_PRECIP_DEFICIT_MIN_RECENT_OBS = WEATHER_PRECIP_DEFICIT_WINDOW_DAYS
WEATHER_PRECIP_DEFICIT_ALERT_PCT = 40   # alert when 30d total ≥40% below norm

# Data freshness: warn if a layer hasn't updated in this many days.
# FRESHNESS_WARNING_DAYS is the default for daily layers; layers with a
# slower publication cadence get their own threshold below — otherwise
# weekly COT (Friday release of Tuesday data) and monthly WASDE/PSD would
# warn permanently and train the reader to ignore the freshness block.
FRESHNESS_WARNING_DAYS = 7
FRESHNESS_WARNING_DAYS_BY_LAYER = {
    # Weekly publications — allow a missed week before warning.
    "cot": 12,
    "export_sales": 12,
    "crop_progress": 12,
    "crush_inspections": 12,
    "sagis": 12,
    "ec_oilseeds": 12,
    "gtr_vessels": 12,
    "us_processor_cash": 12,
    "sea_india": 12,
    # Dated on the shipped week's last day (#775), a week before the line-up
    # week it used to be dated on: three weeks past it is a missed week, warned
    # before the 28-day budget (the same real-time tolerance as before).
    "anec": 21,
    # Monthly publications — allow ~6 weeks.
    "gtr_ocean_freight": 42,
    "comexstat": 42,
    "nass_fats_oils": 42,
    # Monthly publications — allow ~6 weeks.
    "sagis_smd": 42,
    "wasde": 42,
    "psd": 42,
    "conab": 42,
    "cec": 42,
    "worldbank": 42,
    "eia": 42,
    "epa_rfs": 42,
    "usda": 400,  # annual NASS crop data
    # One kharif estimate a year (mid-October), revised in place over the
    # following months. The newest reading is re-stamped on every run that
    # finds the table, so the budget here only has to outlast the gap
    # between the page going dark and the next release.
    "sopa_crop": 400,
}


def freshness_limit_days(layer: str) -> int:
    """Days a layer may go without a successful run before it reads stale.

    Single source for the three surfaces that judge run-freshness — the
    briefing warning block, the dashboard Layer Freshness table, and
    `analysis.health` — so a cadence added above reaches all of them at
    once. The sidebar drifted onto a hardcoded 7 and spent months calling
    healthy monthlies "old" (issue #176).
    """
    return FRESHNESS_WARNING_DAYS_BY_LAYER.get(layer, FRESHNESS_WARNING_DAYS)

# Recency budget for "success" (audit F3). FRESHNESS_WARNING_DAYS_BY_LAYER
# above measures when we last *ran*; this measures how old the newest
# observation we *received* is allowed to be. Without it a frozen upstream
# — one that answers 200 OK with last month's file every day — stamps a
# fresh last_success forever and no surface downstream can tell.
#
# A layer whose newest observation exceeds its budget is recorded with
# status='stale' (main._mark_stale), which preserves the previous
# last_success. That is the mechanism: last_success stops advancing, so the
# layer ages out of its FRESHNESS_WARNING_DAYS_BY_LAYER window on its own
# and shows up stale on every surface that already reads freshness. The
# word is 'stale', not 'failed': the vocabulary is pipeline/grading.py (A3
# #300) and a frozen upstream is a distinct state from a broken one.
#
# Budgets are calendar days from the newest observation date and are sized
# to survive the layer's normal quiet periods (weekends, exchange holidays,
# publication lag) — a threshold that cries wolf gets ignored, which is the
# failure mode this whole block exists to avoid.
#
# EVERY PRODUCTION LAYER IS LISTED HERE OR IN LAYER_AGE_BUDGET_EXEMPT
# (A3 #300 §7, enforced by validate_age_budgets below at import time). The
# old rule, "not listed = not checked", let a new layer ship with no recency
# verdict by omission; now an unlisted layer is a config error, and a layer
# that genuinely has no measurable observation date has to say so in
# writing. The exemptions and their reasons are in LAYER_AGE_BUDGET_EXEMPT.
LAYER_MAX_DATA_AGE_DAYS = {
    # Daily exchange/market data — a long weekend plus a holiday.
    "prices": 7,
    "currencies": 7,
    # Named-contract bars are the same venue and cadence as prices; the
    # budget is what catches a run of listed tickers all going quietly
    # stale while the layer keeps answering with old history.
    "contract_bars": 7,
    # The forward curve's rows are keyed by *contract month* — dates in the
    # future — which is why it was exempt for a year. It is dated by the
    # session every leg was observed on instead (`observation_date`, one per
    # curve, enforced by fetchers/forward_curve.py and last in
    # main._DATE_COLUMNS), and that is a board session date on the same
    # venue and cadence as prices: same long-weekend-plus-holiday budget
    # (A3 #300 §7).
    "forward_curve": 7,
    # Daily physical quote legs. Each is one page or one PDF a day that
    # re-serves (or 404s) on a quiet day; a frozen page answers 200 with
    # last week's number forever, which is exactly what the budget catches.
    # Long weekend plus a holiday, like the exchange legs (A3 #300 §7).
    "cepea": 7,       # CEPEA/ESALQ indicators (cepea.org.br)
    "agrural": 7,     # AgRural Paranaguá port bid
    "gulf_bids": 7,   # AMS 3147 Gulf export bids (daily PDF)
    # MAGyP publishes the official FOB daily but posts it with an official
    # lag of several working days, and skips Argentine holidays; 14 is that
    # lag plus a long weekend (A3 #300 §7).
    "magyp_fob": 14,
    # FGIS export inspections are weekly: the Monday report covers the week
    # ending the previous Thursday, so the newest week_ending is ~4 days old
    # at release and ~11 the day before the next one. 21 tolerates one
    # missed release (a federal holiday Monday) and fails on two.
    "crush_inspections": 21,
    # CONAB's monthly survey; `report_date` is the file's own publication
    # date (HTTP Last-Modified), so the newest row is 0 days old at release
    # and ~35 the day before the next one. 75 is that worst case plus one
    # missed survey, the same shape as the other monthlies below.
    "conab": 75,
    # CONAB's weekly farmgate sheet (PrecosSemanalUF.txt) is dated by the
    # week it covers and posted the following week, so the newest Date is
    # ~2-9 days old on a normal week. 21 tolerates one missed sheet.
    "conab_precos": 21,
    # SAFEX is a *stale-serving* page: on a non-trading day Grain SA re-serves
    # the previous session's rows rather than emptying (verified 2026-08-02 and
    # 2026-08-08). So "rows came back" says nothing about whether the JSE/BVG
    # feed is still moving — if it froze, the same rows would return forever
    # and the layer would stay green. Same long-weekend-plus-holiday budget as
    # the other daily exchange legs (#157).
    "safex": 7,
    # The JSE MTM file is a fixed filename that always serves the newest file
    # (Layer 18b, #706), so a frozen file would return the same rows forever;
    # fetchers/jse_mtm.py checks its header against the expected session and
    # this budget is the backstop for a freeze the archive check cannot see.
    "jse_mtm": 7,
    # AFEX publishes a dated row every calendar day, flat or not, so a row
    # older than a week means the feed, not the market, has stopped (#166).
    "afex": 7,
    # MATIF ECO session rows (Layer 37): one row per finished Paris session
    # per contract month, same long-weekend-plus-holiday budget as the other
    # daily exchange legs. Euronext keeps each delayed file ~24 h, so a
    # pipeline that stops running goes stale within the week.
    "matif": 7,
    # Agmarknet mandi spot. Each run re-reads a trailing month of completed
    # days, so the newest Date normally trails today by one Indian day; a
    # frozen or silently-emptied upstream leaves it standing still while the
    # layer keeps returning 200. Same long-weekend-plus-holiday budget as the
    # other daily legs. Two enforcement points off one number: main.py stops
    # stamping last_success, and app/markets.py's tier probe demotes the India
    # page to a brief within the week rather than on the 14-day default (M19
    # #222).
    #
    # Diwali risk (#212), measured 2026-10-07 and retired: the festival week
    # (Dhanteras through Bhai Dooj — 17–23 Oct in 2026) was feared to blank
    # both states for 5+ days and fire a false stale. Agmarknet's own record
    # of Diwali 2025 (15–31 Oct) shows no blackout at all — every day carried
    # rows in both states, the thinnest MP 4 lots (25 Oct) and MH 3 (21 Oct).
    # The newest date never ages, so 7 holds. What the week does
    # produce is *thin* medians, the same caveat as a Sunday (#370).
    "india_domestic": 7,
    # River gauges. Both are fixed-URL sources — nothing rotates, so a feed
    # that stops being refreshed answers 200 forever with the same stage and
    # nothing else in the payload marks it frozen (invariant 10 from the other
    # side). A river has a level every single day, so unlike a market leg
    # there is no weekend, no holiday and no quiet day to tolerate: 7 days is
    # already generous and exists only to absorb a run of failed fetches.
    #
    # The NWPS frame also carries forecast rows, and `_latest_observation_date`
    # drops them before dating the layer — otherwise a dead observed feed would
    # pass this budget on a 14-day forecast trace alone.
    "river_us": 7,
    "river_ar": 7,
    "fred": 10,        # 1-day publication lag on the daily series
    "weather": 10,     # includes forecast rows, so age is normally negative
    "dce": 21,         # Spring Festival / Golden Week close the DCE for ~2 weeks
    # Weekly publications — observation lag on top of the weekly cadence,
    # plus room for one missed release.
    "cot": 18,         # Friday release reports the *previous Tuesday*
    "export_sales": 21,
    "eia": 21,
    # SAGIS publishes producer deliveries at 12:00 on the 3rd working day of
    # each week, and the observation it stamps is the *previous* week's end
    # date — so the newest week_end is already ~5 days old the moment it
    # lands, and ~12 days old the day before the next release. 21 days is
    # that normal worst case plus one missed publication; anything tighter
    # fires on an ordinary public-holiday week. The DT export is also a
    # candidate for freezing (a week-stamped URL that keeps resolving), which
    # is exactly what this budget is here to catch.
    "sagis": 21,
    # SAGIS's monthly SMD lands around the 24th–27th and reports through the
    # *previous* calendar month, so the newest month_end is ~25 days old at
    # publication and ~55 days old the day before the next release. 90 days
    # is that worst case plus one missed publication. The season file's URL
    # rotates monthly, so a frozen link is a live risk here too.
    "sagis_smd": 90,
    # Comex Stat publishes month M on a set calendar date early in month M+1 —
    # 2026: 4 Sep (Aug), 6 Oct (Sep), 6 Nov, 4 Dec — so the newest month_end
    # is ~4 days old at release and ~37 the day before the next one. 75 is
    # that worst case plus one missed release; the data is bounded by MDIC's
    # own declared month (fetchers/comexstat.py), so the unreleased month is
    # never stored as a zero and the lag alone can never grade this stale.
    "comexstat": 75,
    # NASS Fats & Oils publishes month M around the 1st of M+2 (2026: 2 Jan,
    # 2 Feb, 2 Mar, 1 Apr, ... 1 Dec, all 15:00 ET, from NASS's own calendar),
    # so the newest month_end is ~31 days old at release and ~63 the day
    # before the next one. 95 is that worst case plus one missed release.
    # A release the calendar says is out and the server lacks already fails
    # the run (fetchers/nass_fats_oils.py); this budget is what catches the
    # calendar itself going quiet — e.g. no 2027 dates posted — while the
    # layer keeps re-reading December's file.
    "nass_fats_oils": 95,
    # Wednesday-dated assessment published the following day, so the newest
    # row is normally 1-8 days old. 21 tolerates exactly one missed release
    # and fails on two — and the cadence has never actually missed one:
    # all 397 gaps across 2018-12-26 → 2026-08-05 are exactly 7 days.
    "ec_oilseeds": 21,
    # The CEC publishes monthly, but only Jan-Nov carry a summer-crop table:
    # the December release covers winter cereals alone, so the soybean series
    # has one legitimate ~61-day gap a year (27 Nov 2025 -> 27 Jan 2026). 70
    # days is that gap with a little slack; anything tighter would fail the
    # layer every January for a source behaving exactly as it should.
    "cec": 70,
    # GTR vessel lineups. The report lands Thursday and the newest week it
    # carries is the one that ended the *previous* Thursday, so the freshest
    # possible row is already ~7 days old and is ~14 days old the day before
    # the next release (measured 2026-08-19: newest week_ending 2026-08-06).
    # 21 is that worst case plus one missed publication. The workbook lives at
    # a fixed filename, which is exactly the World Bank / CIRCABC trap — a
    # file that stops being refreshed keeps answering 200 forever — so this
    # budget is the only thing standing between a frozen link and a layer
    # that reports success on 2026 numbers in 2027.
    "gtr_vessels": 21,
    # AMS 3511 is weekly: asks collected Monday-Friday, published Friday
    # afternoon, keyed here by the Friday (`week_end`). The newest row is 0-6
    # days old on a normal week. 21 tolerates two missed releases, because AMS
    # does miss them and catches up: the weeks ending 2026-08-21 and 08-28 were
    # both published on 2026-09-03, which left the newest week_end 19 days old
    # the day before. Anything tighter fails the layer on an AMS backlog that
    # resolves itself; anything looser lets a dead key-gated feed sit green.
    "us_processor_cash": 21,
    # SEA's weekly sheet is dated on its "as on" day and uploaded 0-3 days
    # later, so the newest row is 0-10 days old on a normal week. 17 tolerates
    # one missed sheet and fails on two (the 57 sheets from 2025-09 to 2026-10
    # never skipped a week; the widest gap was 8 days).
    "sea_india": 17,
    # ANEC (Layer 38) dates on the newest *shipped* week's week_end (#775).
    # It used to date on the scheduled (line-up) week, which ends a few days
    # after the article posts, so observed_at ran ahead of the run date. The
    # cadence is irregular since the 2026 WordPress move: week 45 posted
    # 2026-11-19 after a gap since the 10-30 compilation (weeks 42–44 never
    # posted alone). 21 days past the line-up week (coordinator, #707) lets a
    # skipped week pass and fails on a three-week silence; the shipped week
    # ends 7 days before its line-up week, so that tolerance is 28 here.
    "anec": 28,
    # GTR ocean freight is monthly and the month is stamped to its first day,
    # so the newest row is ~30 days old the moment it publishes and ~60 the
    # day before the next one. 75 is that worst case plus a little slack, and
    # it is the same frozen-workbook guard as above rather than an opinion
    # about how often freight moves.
    "gtr_ocean_freight": 75,
    # Monthly publication. 100 days matches the identical guard inside
    # fetchers/worldbank.py — the CMO deep link rotates yearly and the old
    # GUID keeps serving a frozen file with HTTP 200. One number, one
    # meaning, two enforcement points.
    "worldbank": 100,
    # The layer-wide guard is the loosest per-key budget; the per-key budgets
    # in EPA_RFS_KEY_MAX_AGE_DAYS are enforced inside fetchers/epa_rfs.py.
    "epa_rfs": max(EPA_RFS_KEY_MAX_AGE_DAYS.values()),
}

# Layers with NO recency budget, each with the reason "newest observation
# date" is not a measurable quantity for it. Being listed here is a
# decision, not an omission: validate_age_budgets refuses a production layer
# that is in neither map, and one that is in both.
LAYER_AGE_BUDGET_EXEMPT: dict[str, str] = {
    "psd": (
        "keyed by marketing year with no date column (verified against the live "
        "schema); covered by the run-cadence window, not by data recency"
    ),
    "wasde": (
        "keyed by marketing year with no date column; covered by the run-cadence "
        "window, not by data recency"
    ),
    "usda": (
        "NASS annual statistics keyed by crop year with no date column; covered by "
        "the run-cadence window, not by data recency"
    ),
    "crop_progress": (
        "seasonal by design: NASS publishes nothing between roughly December and "
        "March, so any budget short enough to be useful fires every winter; the "
        "off-season records no_publication instead"
    ),
    "sopa_crop": (
        "one kharif estimate per crop year, keyed by crop_year with no observation "
        "date — the page is re-read whole each run and a frozen estimate is "
        "indistinguishable from the published one until the next Soy Conclave"
    ),
    "cyclones_nhc": (
        "the status frame is dated today by construction, so a day budget would "
        "pass trivially and prove nothing; each advisory's age is graded in hours "
        "by analysis/hazards.py (docs/specs/cyclone-hazard-flags.md)"
    ),
    "cyclones_jtwc": (
        "same as cyclones_nhc: today-dated status frame, advisory age graded in "
        "hours by the hazard assessment"
    ),
}

# A3 #300 §6: a layer graded usable_partial for this many consecutive runs
# is a catalog-drift alert (a delisted contract, a renamed region — the fix is
# a catalog edit), not a transient. Below it, amber is informational only.
USABLE_PARTIAL_ESCALATION_RUNS = 3


def validate_age_budgets(
    production_layers: tuple[str, ...] | None = None,
    budgets: dict[str, int] | None = None,
    exemptions: dict[str, str] | None = None,
) -> None:
    """Every production layer carries a budget XOR a written exemption (A3 §7).

    Runs at import time against the real registries; the arguments exist so
    the rule itself can be tested against a synthetic roster. Invariant 1:
    a layer that would ship with no recency verdict is a hard fail here, not
    a quiet pass in main._check_layer_recency.
    """
    layers = PRODUCTION_LAYER_KEYS if production_layers is None else production_layers
    budget_map = LAYER_MAX_DATA_AGE_DAYS if budgets is None else budgets
    exempt_map = LAYER_AGE_BUDGET_EXEMPT if exemptions is None else exemptions
    unlisted = [k for k in layers if k not in budget_map and k not in exempt_map]
    if unlisted:
        raise ValueError(
            "LAYER_MAX_DATA_AGE_DAYS: unlisted production layer(s) "
            f"{unlisted} — add a recency budget or a written exemption in "
            "LAYER_AGE_BUDGET_EXEMPT (A3 #300 §7: not listed is not allowed)"
        )
    both = sorted(set(budget_map) & set(exempt_map))
    if both:
        raise ValueError(
            f"layer(s) {both} are both budgeted and exempt — a layer has one "
            "recency rule, not two"
        )
    unreasoned = [k for k, why in exempt_map.items() if not isinstance(why, str) or len(why) <= 20]
    if unreasoned:
        raise ValueError(
            f"LAYER_AGE_BUDGET_EXEMPT: exemption(s) {unreasoned} carry no written reason"
        )
    bad_budget = [k for k, v in budget_map.items() if not isinstance(v, int) or v <= 0]
    if bad_budget:
        raise ValueError(f"LAYER_MAX_DATA_AGE_DAYS: non-positive budget(s) for {bad_budget}")


validate_age_budgets()

# Standing access gates: a documented, source-side reason a layer cannot be
# fetched unattended, printed beside our own ingest verdict on the site. The
# run state alone says "failed upstream", which is true and tells a reader
# nothing about why — `data_freshness` keeps no error text. Appended ONLY
# while the layer's latest verdict is failed/stale/incomplete
# (`app.markets._ingest_status`), so a healthy run never carries it; when the
# gate lifts, delete the entry. Each entry cites the issue holding the probe
# evidence (LAYERS.md carries the detail).
LAYER_STANDING_GATES: dict[str, str] = {}

# Key coverage (#182): which config catalog each multi-key layer iterates.
# `keys_expected` is len(catalog), so adding a ticker/region/series moves a
# layer's expected count with no second edit — the trailing counts in
# LAYER_MIN_KEYS are comments and two of them had already drifted.
#
# The denominator cannot come from the payload: every per-key fetcher
# inserts into its results dict only *after* a successful fetch, so a
# weather run that lost 6 of 24 regions returns an 18-key dict and would
# self-report 18/18 — exactly the outage coverage exists to expose. A layer
# absent from this map records NULL coverage rather than falling back to
# that self-reported length. Single-key and scraper layers are deliberately
# absent: 1/1 is noise, not information.
LAYER_KEY_CATALOGS: dict[str, dict] = {
    "prices": COMMODITY_TICKERS,
    "currencies": CURRENCY_TICKERS,
    "fred": FRED_SERIES,
    "weather": GROWING_REGIONS,
    "cot": COT_COMMODITIES,
    "psd": PSD_TARGET_COMMODITIES,
    "dce": {**DCE_CONTRACTS, **DCE_NAMED_MONTH_KEYS},
    "export_sales": EXPORT_SALES_COMMODITIES,
    "forward_curve": FORWARD_CURVE_CONTRACTS,
    "contract_bars": FORWARD_CURVE_CONTRACTS,
    "eia": EIA_SERIES,
    "gtr_ocean_freight": GTR_OCEAN_ROUTES,
    "gtr_vessels": GTR_PORT_REGIONS,
    # river_ar is deliberately absent: one gauge, and 1/1 is noise.
    "river_us": RIVER_GAUGES_NWPS,
    "epa_rfs": EPA_RFS_KEYS,
    "comexstat": dict.fromkeys(COMEXSTAT_PRODUCTS),
    "nass_fats_oils": dict.fromkeys(NASS_FATS_OILS_ITEMS),
}


def layer_expected_keys(layer: str) -> int | None:
    """How many keys `layer` should return, or None if coverage is undefined.

    None means "not a coverage-bearing layer" and is recorded as NULL —
    distinct from 0, which would read as "expected nothing".
    """
    catalog = LAYER_KEY_CATALOGS.get(layer)
    return len(catalog) if catalog is not None else None


# analysis/health.py runs the same cadence question one level down: per
# commodity/region row inside a stored table rather than per layer. Tables
# whose source publishes slower than daily map to their layer above so the
# two checks can never disagree — weekly COT and monthly World Bank rows
# would otherwise be flagged STALE on every single run. Tables absent from
# this map are daily and keep the tighter health default.
HEALTH_TABLE_LAYERS = {
    "cot": "cot",
    "worldbank_prices": "worldbank",
}

# Which pipeline layer(s) write each table analysis/health.py inspects.
# The dashboard masthead counts layers, health counts commodities inside
# tables; without this map a layer that wrote *something* reads "fresh"
# while DATA HEALTH lists its commodities as MISSING. A health critical
# demotes every layer that writes the offending table (issue #58).
# brazil_spot_prices has three writers (Layers 15b/17/19) — a critical
# there can't be pinned to one, so all three lose the fresh badge.
HEALTH_TABLE_WRITER_LAYERS = {
    "prices": ("prices",),
    "cot": ("cot",),
    "weather": ("weather",),
    "currencies": ("currencies",),
    "dce_futures": ("dce",),
    "forward_curve": ("forward_curve",),
    "worldbank_prices": ("worldbank",),
    "india_domestic_prices": ("india_domestic",),
    "brazil_spot_prices": ("cepea", "agrural", "conab_precos"),
    "safex_prices": ("safex",),
    "jse_mtm_prices": ("jse_mtm",),
    "nigeria_spot_prices": ("afex",),
}

# ---------------------------------------------------------------------------
# The public site's address
# ---------------------------------------------------------------------------
# Only what must be absolute uses it: a share card's og:image / twitter:image
# (Facebook, LinkedIn and X do not resolve a relative URL). Every link between
# pages stays relative. MIRROR_SITE_URL overrides it (the workflows' PAGES_URL
# variable names the same site). A value that is not an https:// URL is
# refused at import: a card pointing at nothing would fail silently.
def _site_url(raw: str | None) -> str:
    url = (raw or "https://philipbergman6-glitch.github.io/Mirror-Market").strip()
    if not url.startswith("https://") or " " in url:
        raise ValueError(f"MIRROR_SITE_URL must be an https:// URL, got {url!r}")
    return url.rstrip("/") + "/"


SITE_URL = _site_url(os.environ.get("MIRROR_SITE_URL"))

# ---------------------------------------------------------------------------
# Storage
# ---------------------------------------------------------------------------
STORAGE_DIR = os.path.join(os.path.dirname(__file__), "data", "storage")
DB_PATH = os.path.join(STORAGE_DIR, "mirror_market.db")

# Git-committed CSV snapshots of snapshot-only tables (AgRural, SAFEX,
# forward curve, ...). CI runs on an ephemeral DB; these files are the
# persistence layer — imported at pipeline start, exported at pipeline end,
# committed back to the repo by the workflow. See pipeline/history.py.
HISTORY_DIR = os.path.join(os.path.dirname(__file__), "data", "history")

# How far a price may be revised, against the value already stored under the
# *same primary key*, before the store layer quarantines it instead of letting
# INSERT OR REPLACE overwrite (T19 · F9, #67). See pipeline/divergence.py.
#
# 20% matches the trust ledger's DAILY_MOVE_QUARANTINE_THRESHOLD, and the
# choice is conservative twice over: that number is already above CBOT's own
# *expanded* daily limits, and this rule compares two readings of the SAME
# session rather than two consecutive sessions — a re-print of one day's close
# that moves a fifth is not a correction any venue publishes. Erring high is
# deliberate: a threshold that catches real revisions would suppress the
# corrections this project depends on, and a suppressed correction is the same
# silent wrongness the guard exists to prevent (invariant 11 cuts the other
# way here — the stored value is not a gap).
SAME_PK_DIVERGENCE_QUARANTINE_THRESHOLD = 0.20

# The same 20% also governs the day-over-day rule on a *fresh* date (A2 #299,
# built by B5 #311): a move past it against the latest earlier accepted
# session cannot be a legitimate session either, so it is held with no
# stored same-PK contradiction needed. One threshold, one semantic, both
# paths — the trust ledger's DAILY_MOVE_QUARANTINE_THRESHOLD is this number.
#
# Confirmation release (the one carve-out from evidence-only release): a
# later, independent fetch that re-serves a held value within this relative
# tolerance of it is a second observation agreeing against one stored value,
# and the held value stores. 0.1% absorbs float round-off and a provider's
# own re-rounding; it does not let a *different* bad value confirm the first.
QUARANTINE_CONFIRMATION_TOLERANCE = 0.001

# ---------------------------------------------------------------------------
# MARKETS — the site's market registry (M8 #150, built by M17 #213)
#
# Market identity was previously scattered across COMMODITY_TICKERS,
# GROWING_REGIONS, CURRENCY_TICKERS, DCE_CONTRACTS, MANDI_STATES,
# MAGYP_FOB_POSITIONS, SAFEX_COMMODITIES and NOTICIAS_AGRICOLAS_URLS, and
# nothing in the repo named "Dalian" or "Argentina" as a *market* at all.
# This dict is the union of those: one place to read what a market IS.
#
# THREE RULES, all load-bearing:
#
# 1. POINTERS, NEVER VALUES. Every entry names a table, a column and a key —
#    never a price, a tier or a date. M1 #143 constraint 3 computes the tier
#    from what the DB holds on the day of generation; a hard-coded answer
#    here would freeze today's outage into the site forever.
# 2. KEY ORDER IS NAV ORDER IS LEDGER ORDER. Declared once (M8), consumed by
#    the masthead nav and by M2's eight-row headline ledger, so the two can
#    never disagree. The order is role in the trade: the board everything is
#    priced off, the buyer, the two exporters, then the domestic markets.
# 3. THE MARKET IS A PARAMETER, NEVER A CODE PATH. Anything a block builder
#    would otherwise branch on (`if market == "india"`) belongs in the
#    descriptor. See app/markets.py for the typed view and the tier rule.
#
# `quote_kind` is M3 #145 constraint 4 / M7 #149 finding 5: this stack spans
# traded board prices, physical export assessments, administered official
# minimums and weekly assessments. Collapsing those into one "price" label is
# the easiest way to make the product dishonest, so the kind rides on the
# descriptor and is rendered on the block.
#
# `cadence` gates the propagation ledger: it is daily-only (M10 #151), so a
# weekly leg renders in a cadence-stamped context band instead of a strip row
# that would read as an outage.
#
# `arbitrage` is required on every basis descriptor (M19 #222). A basis is a
# number a trader can work only where trade actually connects the two legs;
# India's mandi bean prints +66% over CBOT because GM imports are banned
# behind a tariff wall, and there is no cargo that closes it. Rendering that
# beside the Paranaguá port bid with the same treatment invites a trade that cannot be
# taken. `policy_blocked` therefore *requires* a `caveat` — enforced at load in
# app/markets.py, so the spread cannot ship unlabelled.
# ---------------------------------------------------------------------------
MARKETS: dict[str, dict[str, Any]] = {
    "cbot": {
        "name": "CBOT",
        "venue": "CME Group / CBOT (Chicago)",
        "home_currency": "USD",
        "currency_pair": None,          # the numeraire — no conversion
        "price": {
            "layer": "prices",
            "table": "prices",
            "date_column": "Date",
            "key_column": "commodity",
            "keys": ["Soybeans", "Soybean Oil", "Soybean Meal"],
            "headline_key": "Soybeans",
            # A4 #301 display contract: a level whose contract the source
            # does not name must say so. `prices` is Yahoo's ZS=F family —
            # the provider does not publish which delivery month a bar
            # belongs to, and inferring one would assert a fact the source
            # refuses to state (same refusal as `named_board_crush`).
            "key_labels": {
                "Soybeans": "provider front-month — contract not published",
                "Soybean Oil": "provider front-month — contract not published",
                "Soybean Meal": "provider front-month — contract not published",
            },
            "cadence": "daily",
            "quote_kind": "board",
            "value_column": "Close",
            "unit": "native_exchange",
        },
        # NAMED CONTRACTS, not the continuous front-month series. `prices`
        # holds Yahoo's ZS=F/ZM=F/ZL=F, which name no delivery month and roll
        # silently on the provider's own schedule — three of them make a margin
        # nobody can reproduce and nobody can hedge. `contracts: "named"` routes
        # this descriptor to `analysis.futures.crush`, which strikes the margin
        # on ZSU26/ZMU26/ZLU26 out of `forward_curve` and withholds it when
        # those cannot be had on one session.
        "crush": {
            "kind": "board",
            "contracts": "named",
            "layer": "forward_curve",
            "yield_set": "soy_board",
            "table": "forward_curve",
            "date_column": "observation_date",
            "key_column": "commodity",
            "legs": {"bean": "Soybeans", "oil": "Soybean Oil", "meal": "Soybean Meal"},
            "value_column": "close",
            "unit": "native_exchange",
        },
        # CIF NOLA barge bids over the named CBOT contract (Layer 20).
        "basis": {
            "layer": "gulf_bids",
            "table": "gulf_bids",
            "date_column": "report_date",
            "key_column": "commodity",
            "keys": ["Soybeans"],
            "reference": "cbot",
            "label": "US Gulf CIF over CBOT",
            # A cash bid for physical barge freight-on-board, not a board
            # settlement. Required because this descriptor is also the
            # `us_gulf:cif` ledger leg, and M3 #145 constraint 4 does not let an
            # unlabelled quote onto a surface beside a board price.
            "quote_kind": "physical",
            # AMS 3147 prints a flat CIF price in $/bu (the basis column is
            # cents/bu over the named contract); several barge locations and
            # delivery windows print on one report date. B30 #504: every
            # surface reads the nearest delivery slot, named — never their mean.
            "value_column": "average",
            "unit": "usd_per_bushel",
            "window_scheme": "ams_delivery",
            "window_columns": ("delivery",),
            # #512: AMS quotes each slot as a basis over a NAMED contract (low
            # and high leg, #196). Block 04 strikes the slot against that
            # contract's own Layer 11b close on the session, never against the
            # continuous front month, or withholds with the reason.
            "contract_board": "Soybeans",
            "contract_columns": ("futures_month", "futures_month_high"),
            "arbitrage": "open",
        },
        # (region, role) — the role says why this pin is on this page. M14 #207
        # / M24 #271: a label, never a code path.
        "weather_regions": [
            ("US Midwest (Iowa)", "domestic crop"),
            ("US Illinois", "domestic crop"),
            ("US Nebraska", "domestic crop — western belt"),
        ],
        # M25 #272. Water is this page's freight leg: the Memphis gauge prices
        # the barge freight inside the `us_gulf:cif` ledger leg, and St. Louis
        # is the barge-rate reference point above the Ohio confluence. Rendered
        # inside block 06 rather than as a tenth block — the nine ids are the
        # contract, and river water is tradeable weather.
        "river_gauges": ["Mississippi at Memphis", "Mississippi at St. Louis"],
        "psd_country": "United States",
        "players_country": "US",
    },
    "dalian": {
        "name": "Dalian",
        "venue": "Dalian Commodity Exchange (DCE)",
        "home_currency": "CNY",
        "currency_pair": "CNY/USD",
        # No.2 (B0) is the imported/GMO crush bean. No.1 (A0) is the domestic
        # non-GMO food bean and is NOT this market's benchmark — #152 shipped
        # the wrong one into both the crush and the vs-CBOT premium.
        "price": {
            "layer": "dce",
            "table": "dce_futures",
            "date_column": "Date",
            "key_column": "commodity",
            # No.1 last (M13a #249): the crush triplet stays contiguous and the
            # standalone food bean wraps onto its own grid row. It gets no
            # ledger row and no A0−B0 spread — a China food-demand level only.
            "keys": [
                "DCE Soybean No.2",
                "DCE Soybean Oil",
                "DCE Soybean Meal",
                "DCE Soybean No.1",
            ],
            "headline_key": "DCE Soybean No.2",
            "key_labels": {
                "DCE Soybean No.2": "imported/GMO crush bean",
                "DCE Soybean No.1": "domestic non-GMO food bean",
            },
            "cadence": "daily",
            "quote_kind": "board",
            "value_column": "Close",
            "unit": "home_per_mt",
        },
        # Named delivery months (B29 #503), struck on ONE month all three legs
        # traded on one session — `analysis.futures.crush.strike_month_crush`.
        # It was the continuous B0/Y0/M0 series, whose legs roll on their own
        # schedules: the 2026-10-16 margin was Nov beans against Jan products.
        # `month_column` is what says the table carries a delivery month per
        # row; the CBOT descriptor has none and keeps its forward-curve engine.
        # `month_rule` (owner decision on #503): the main contract — the
        # eligible month whose thinner product leg holds the most open
        # interest. Ranked on oil/meal, not beans: on 2026-10-16 No.2's open
        # interest peaked in B2611 (122,705) while oil and meal sat in Jan
        # (Y2701 549,171, M2701 2,321,910 vs Y2611 79,923), so a three-leg
        # minimum picks Nov and a desk reads Jan. Beans must still have traded.
        "crush": {
            "kind": "board",
            "contracts": "named",
            "layer": "dce",
            "yield_set": "soy_board",
            "table": "dce_contract_bars",
            "date_column": "Date",
            "key_column": "commodity",
            "contract_column": "contract",
            "month_column": "delivery_month",
            "volume_column": "Volume",
            "crush_months": DCE_CRUSH_MONTHS,
            "provider_display": "Sina Finance via AKShare",
            "month_rule": "max_min_open_interest",
            "open_interest_column": "Open_Interest",
            "open_interest_legs": ("oil", "meal"),
            "legs": {
                "bean": "DCE Soybean No.2",
                "oil": "DCE Soybean Oil",
                "meal": "DCE Soybean Meal",
            },
            "value_column": "Close",
            "unit": "home_per_mt",
        },
        # Import parity vs CBOT, computed from the two price legs above.
        "basis": {
            "layer": "dce",
            "table": "dce_futures",
            "date_column": "Date",
            "key_column": "commodity",
            "keys": ["DCE Soybean No.2"],
            "reference": "cbot",
            "label": "DCE No.2 over CBOT (import parity)",
            # Board against board — the one basis on the map whose two legs are
            # the same animal, and it is stated for exactly that reason.
            "quote_kind": "board",
            "value_column": "Close",
            "unit": "home_per_mt",
            # China imports the bean this contract deliveries against, so the
            # spread is worked by real cargoes — bounded by freight, tariff
            # (3%) and VAT (9%), not closed to zero.
            "arbitrage": "open",
        },
        # Dalian is the one market whose weather is half somebody else's: the
        # domestic crop prices No.1, and Brazil (73.6% of China's 111.8 Mt
        # 2025 imports) prices No.2 and meal. Jilin was dropped — corn/feed.
        "weather_regions": [
            ("China Heilongjiang", "domestic crop — prices No.1"),
            ("Brazil Mato Grosso", "import origin — prices No.2 and meal"),
        ],
        "psd_country": "China",
        "players_country": "CN",
    },
    "brazil": {
        "name": "Brazil",
        "venue": "CEPEA/ESALQ Paraná · Paranaguá port bid",
        "home_currency": "BRL",
        "currency_pair": "BRL/USD",
        "price": {
            "layer": "cepea",
            "table": "brazil_spot_prices",
            "date_column": "Date",
            "key_column": "commodity",
            "keys": ["Soybean (CEPEA)", "Soybean (ESALQ/B3 Paranaguá)"],
            "headline_key": "Soybean (CEPEA)",
            # AL5 #644: each card names its indicator in visible text, as
            # CEPEA names it. "Soybean (CEPEA)" alone never said Paraná, so
            # neither a reader nor the verifier (spec #639: identity is read
            # from visible labels, never from a locator) could tell the two
            # CEPEA indicators apart except by elimination.
            "key_labels": {
                "Soybean (CEPEA)": "CEPEA/ESALQ Paraná indicator",
                "Soybean (ESALQ/B3 Paranaguá)": "CEPEA/ESALQ Paranaguá indicator",
            },
            "cadence": "daily",
            "quote_kind": "physical",
            "value_column": "price_brl",
            "unit": "home_per_mt",
        },
        # M7 #149: computable only with one named Paranaguá oil/meal scrape
        # that does not exist yet. Absent, not broken — the block says so.
        "crush": None,
        "crush_absent_reason": (
            "no Brazil oil/meal cash quote is ingested — the Paranaguá premium "
            "trio is an unbuilt scrape (M7 #149)"
        ),
        "basis": {
            "layer": "agrural",
            "table": "brazil_spot_prices",
            "date_column": "Date",
            "key_column": "commodity",
            "keys": ["Soybean (AgRural Paranaguá FOB)"],
            "reference": "cbot",
            "label": "Paranaguá port bid over CBOT",
            "quote_kind": "physical",
            "value_column": "price_brl",
            "unit": "home_per_mt",
            "arbitrage": "open",
        },
        "weather_regions": [
            ("Brazil Mato Grosso", "domestic crop"),
            ("Brazil Parana", "domestic crop"),
            ("Brazil Rio Grande do Sul", "domestic crop — the La Niña swing state"),
        ],
        "psd_country": "Brazil",
        # Layer 15 (#403): the official national crop estimate and how its
        # crop-year label maps onto USDA's PSD Market_Year, so a CONAB-vs-USDA
        # line compares one crop, never CONAB's newest label against PSD's
        # newest projection. CONAB labels a crop by its agricultural year
        # ("2025/26" = planted Sep–Dec 2025, harvested Jan–May 2026); PSD keys
        # the same crop to the *first* year of that label (Market_Year 2025 =
        # USDA's "2025/26"), so the offset is 0. Verified on the 2026-10-07
        # bulk file: CONAB 2025/26 = 180,463.5 kt vs PSD MY2025 = 180,500 kt,
        # while PSD MY2026 (186,000 kt) is the 2026/27 projection CONAB will
        # not label until its first survey. The South Africa analogue is
        # CEC_PSD_YEAR_OFFSET = −1, because the CEC labels by harvest year.
        "crop_estimates": {
            "layer": "conab",
            "table": "brazil_estimates",
            "agency": "CONAB",
            "source": "CONAB",
            "psd_year_offset": 0,
        },
        # Layer 31 (#351): where Brazil's cargo actually went, by month.
        "customs_exports": "comexstat",
        # Layer 38 (#707): what loaded at each port last week and what is
        # scheduled (line-up) this week — weekly, beside the monthly customs.
        "port_flows": "anec",
        "players_country": "BR",
    },
    "argentina": {
        "name": "Argentina",
        "venue": "MAGyP official FOB (up-river)",
        "home_currency": "ARS",
        "currency_pair": "ARS/USD",
        # Ley 21.453 official minimum export values: natively USD/MT and
        # administered, not traded. Never label this a market price.
        "price": {
            "layer": "magyp_fob",
            "table": "argentina_fob",
            "date_column": "date",
            "key_column": "product",
            # Sunflower oil is an Argentine leg like the other three, not a
            # complex page of its own (#151) — it renders here, and feeds the
            # headline veg-oil board as the fourth oil.
            "keys": ["Soybeans", "Soybean Oil", "Soybean Meal", "Sunflower Oil"],
            "headline_key": "Soybeans",
            "cadence": "daily",
            "quote_kind": "administered",
            # Natively USD/MT, and several shipment windows print per day.
            # B30 #504: the nearest window, named — their mean (483.0 on
            # 2026-10-16) was a price no circular published.
            "value_column": "price_usd_mt",
            "unit": "usd_per_mt",
            "window_scheme": "magyp_months",
            "window_columns": ("ship_from", "ship_to"),
        },
        "crush": {
            "kind": "administered",
            "contracts": "administered",
            "yield_set": "soy_board",
            "table": "argentina_fob",
            "date_column": "date",
            "key_column": "product",
            "legs": {"bean": "Soybeans", "oil": "Soybean Oil", "meal": "Soybean Meal"},
            "value_column": "price_usd_mt",
            "unit": "usd_per_mt",
            # #507: each product prints its own set of bands (3/5/6 on circular
            # 2081). Struck on one band all three share — the origins page's
            # rule — never on three means over three horizons.
            "window_scheme": "magyp_months",
            "window_columns": ("ship_from", "ship_to"),
            # No longer provisional (#162). The meal position 23040010100B was
            # the inferred leg M7 #149 flagged; it is now cross-checked against
            # dataset 358's labelled "Harina de soja, Pellets, de harina de
            # extracción" — 52 of 52 business days matched exactly. All three
            # crush legs are verified, so the margin is no longer caveated.
        },
        "basis": {
            "layer": "magyp_fob",
            "table": "argentina_fob",
            "date_column": "date",
            "key_column": "product",
            "keys": ["Soybeans"],
            "reference": "cbot",
            "label": "Argentina official FOB over CBOT",
            # The sharpest case on the map for naming the kind: a Ley 21.453
            # minimum export value is set by decree. Beside the CBOT board on
            # block 04 an unlabelled one reads as a traded Argentine price,
            # which does not exist.
            "quote_kind": "administered",
            "value_column": "price_usd_mt",
            "unit": "usd_per_mt",
            "window_scheme": "magyp_months",
            "window_columns": ("ship_from", "ship_to"),
            # Administered minimum, but on physical cargoes that do move —
            # export duty and the FX regime widen it, they don't block it.
            "arbitrage": "open",
        },
        "weather_regions": [
            ("Argentina Pampas", "domestic crop"),
            ("Argentina Cordoba", "domestic crop"),
            ("Paraguay Alto Parana", "crushed in Rosario — 75–85% of the crop barges down"),
            ("Argentina Buenos Aires (sunflower)", "sunflower — prices the sun-oil leg"),
        ],
        # M26 #273. ~80% of Argentine ag exports move down the Paraná, and the
        # draft at Rosario sets how much of a cargo each vessel can lift.
        "river_gauges": ["Paraná at Rosario"],
        "psd_country": "Argentina",
        "players_country": "AR",
    },
    "india": {
        "name": "India",
        "venue": "NCDEX Indore spot · MSAMB mandi (MH)",
        "home_currency": "INR",
        "currency_pair": "INR/USD",
        # Bean-only. NCDEX derivatives are suspended to >=2027-03-31, so there
        # is no Indian futures curve and no India crush margin.
        "price": {
            "layer": "india_domestic",
            "table": "india_domestic_prices",
            "date_column": "Date",
            "key_column": "commodity",
            "keys": [NCDEX_SPOT_SERIES, MANDI_SERIES_MH],
            "headline_key": NCDEX_SPOT_SERIES,
            "cadence": "daily",
            "quote_kind": "physical",
            "value_column": "Close",
            "unit": "home_per_mt",
            # #621: MSAMB's newest day is read while still filling; the MH leg
            # shows the last complete day (`MSAMB_FILL_DAYS`). NCDEX rows carry
            # NULL (one poll, no fill window) and are unaffected.
            "filling_column": "filling",
            # #621 owner decision: the ledger leg names why its shown day is
            # not the newest stored one, in these words; block 01 never does.
            "filling_reason": "MSAMB fills through D+1",
            # #370: a median over few lots is labelled, never hidden.
            "thin_day": {
                "keys": [MANDI_SERIES_MH],
                "count_column": "Volume",
                "count_noun": "lots",
                "since": MSAMB_COUNT_BREAK,
                "ratio": MSAMB_THIN_DAY_RATIO,
                "window": MSAMB_THIN_DAY_WINDOW,
                "min_days": MSAMB_THIN_DAY_MIN_DAYS,
            },
        },
        "crush": None,
        "crush_absent_reason": (
            "no Indian oil or meal leg is ingested — Layer 16 carries beans "
            "only; NCDEX's polled spot page also lists Indore soymeal and "
            "refined soy oil, not yet wired as crush legs"
        ),
        # Unblocked by #206: the +66% is real, cross-checked against SOPA's own
        # Indore oil and meal quotes (not Agmarknet-derived). Struck on the
        # Indore hub alone — the price block's own headline key; since
        # 2026-11-17 that is NCDEX's polled Indore spot (Agmarknet's MP median
        # is captcha-gated, #449). MH is carried as the second price leg, not
        # as a second basis.
        "basis": {
            "layer": "india_domestic",
            "table": "india_domestic_prices",
            "date_column": "Date",
            "key_column": "commodity",
            "keys": [NCDEX_SPOT_SERIES],
            "headline_key": NCDEX_SPOT_SERIES,
            "reference": "cbot",
            "label": "Indore spot over CBOT (policy spread)",
            # A polled cash spot, like the price leg it is struck on.
            "quote_kind": "physical",
            # Same stored column and unit as the price leg it is struck on —
            # INR/MT through the INR/USD rate, converted only by to_usd_mt.
            "value_column": "Close",
            "unit": "home_per_mt",
            # The whole reason this line needed a decision (#222): no trade
            # route connects these two legs, so the spread is not a basis a
            # trader can work — see ARBITRAGE_KINDS.
            "arbitrage": "policy_blocked",
            "caveat": (
                "India bans GM soybean imports behind a tariff wall, so no "
                "arbitrage connects this bean to CBOT — this is a policy "
                "spread, not a freight-and-quality one. It reached ~2x in 2021 "
                "and a wide print is its normal state, not a data error."
            ),
        },
        "weather_regions": [
            ("India Madhya Pradesh", "domestic crop — kharif, monsoon-timed"),
            ("India Maharashtra", "domestic crop — kharif, monsoon-timed"),
        ],
        "psd_country": "India",
        "players_country": "IN",
    },
    "europe": {
        "name": "Europe",
        "venue": "EC Oilseeds Observatory (EU Moselle rapeseed)",
        "home_currency": "EUR",
        # QA M10 (2026-12-01): the ECB EUR/USD reference rate (Layer 7, FX_ECB_CROSS_PAIRS).
        # The EC workbook still publishes USD/MT itself, so the price leg below converts
        # nothing; block 05 shows the euro, and MATIF's USD/MT uses the same series.
        "currency_pair": "EUR/USD",
        # Weekly physical assessment, not the MATIF futures curve (Layer 37,
        # EUR/t last trades, daily; analysis/matif_curve.py prints them).
        "price": {
            "layer": "ec_oilseeds",
            "table": "ec_oilseed_prices",
            "date_column": "Date",
            "key_column": "series",
            # Stored under the display label from EC_OILSEEDS_SERIES, not the
            # workbook's own column header.
            "keys": ["EU Rapeseed (Moselle)"],
            "headline_key": "EU Rapeseed (Moselle)",
            "cadence": "weekly",
            "quote_kind": "weekly_assessment",
            # USD is the authoritative column; the workbook derives its own EUR
            # from it at a sometimes-stale ECB rate (Layer 22).
            "value_column": "price_usd",
            "unit": "usd_per_mt",
        },
        "crush": None,
        "crush_absent_reason": "no EU rapeseed oil or meal assessment is ingested",
        "basis": None,
        "basis_absent_reason": (
            "no EU board basis is built yet: it would set the Moselle FOB against MATIF's print "
            "of the FOB's own Wednesday, at that day's ECB EUR/USD"
        ),
        # M14 #207 filled the empty block on the page whose leg is the most
        # locally weather-driven one on the map. These pins are RAPESEED, not
        # soy, and the role label is what says so on the page.
        "weather_regions": [
            ("France Champagne (Grand Est)", "rapeseed, not soy — EU #1"),
            ("Germany Mecklenburg-Vorpommern", "rapeseed, not soy — EU #2"),
            ("Romania Baragan (Danube plain)", "rapeseed, not soy — the risk FR/DE miss"),
        ],
        "psd_country": "European Union",
        "players_country": None,
        # One room on the globe for the whole EU (world/app.js reads it from
        # world.json, never a list of its own). `home` is where the globe pins
        # the market; membership is geography, not a market of its own.
        "region": {
            "code": "EU",
            "name": "European Union",
            "home": "FR",
            "members": (
                "AT", "BE", "BG", "HR", "CY", "CZ", "DK", "EE", "FI", "FR", "DE", "GR", "HU", "IE",
                "IT", "LV", "LT", "LU", "MT", "NL", "PL", "PT", "RO", "SK", "SI", "ES", "SE",
            ),
        },
    },
    "south_africa": {
        "name": "South Africa",
        "venue": "JSE/SAFEX (JSE MTM file) · SAGIS deliveries",
        "home_currency": "ZAR",
        "currency_pair": "ZAR/USD",
        # The JSE's own daily MTM (Layer 18b, #706) — the exchange's mark,
        # labelled "JSE MTM" and never a settlement. The month shown is the
        # one with the largest open interest, named on the page. Grain SA's
        # last-traded table (Layer 18, `safex_prices`, quote_kind
        # board_last_traded) keeps ingesting as the fallback — not automatic,
        # and more than this descriptor: LAYERS.md Layer 18 lists the edits.
        "price": {
            "layer": "jse_mtm",
            "table": "jse_mtm_prices",
            # The headline month rolls as open interest moves (Dec-26 → Mar-27
            # on 2026-11-24): moves and signals never cross a change in it.
            "contract_column": "contract",
            "date_column": "Date",
            "key_column": "commodity",
            "keys": ["Soybean (SAFEX)", "Sunflower (SAFEX)"],
            "headline_key": "Soybean (SAFEX)",
            "cadence": "daily",
            "quote_kind": "board_mtm",
            "value_column": "Close",
            "unit": "home_per_mt",
        },
        # M7 #149 finding 4: SAFEX is seed-only and the JSE meal/oil products
        # are cash-settled CBOT in rand, so a "margin" off them is an FX
        # translation, not local crush economics. Established dead end.
        "crush": None,
        "crush_absent_reason": (
            "SAFEX is seed-only; JSE meal/oil are cash-settled CBOT in rand, so "
            "a margin off them is an FX translation, not crush economics (M7 #149)"
        ),
        "basis": None,
        "basis_absent_reason": "no South African export assessment against a board is ingested",
        # SA's physical-flow leg — the reason this is a flow page, not a price
        # page (#157 -> #202). SAGIS_ATTRIBUTION must render wherever it shows.
        "flows": {
            "layer": "sagis",
            "table": "sagis_deliveries",
            "date_column": "week_end",
            "key_column": "commodity",
            "keys": ["Soybeans", "Sunflower Seed"],
            "cadence": "weekly",
            # Tonnage, not a price — no currency conversion applies.
            "value_column": "week_total",
            "unit": "tonnes",
        },
        "weather_regions": [
            ("South Africa Free State", "domestic crop"),
            ("South Africa Mpumalanga", "domestic crop"),
        ],
        "psd_country": "South Africa",
        "players_country": "ZA",
    },
    "nigeria": {
        "name": "Nigeria",
        "venue": "AFEX (Africa Exchange) daily reference price",
        "home_currency": "NGN",
        "currency_pair": "NGN/USD",
        # Layer 36 (X4 #134 → PR #166, published 2026-11-05 by owner decision
        # under the A18 stance). An EXCHANGE REFERENCE PRICE, not a settlement
        # and not a trade: AFEX publishes one number per calendar day, weekends
        # included, with no session and no volume behind it. The leg is the
        # first Nigerian price in the stack; AFEX_PUBLISH_RAW=False withdraws
        # it again (app/markets.py reads the flag so the page says why).
        "price": {
            "layer": "afex",
            "table": "nigeria_spot_prices",
            "date_column": "Date",
            "key_column": "commodity",
            "keys": ["Soybean (AFEX Nigeria)"],
            "headline_key": "Soybean (AFEX Nigeria)",
            "cadence": "daily",
            "quote_kind": "exchange_reference",
            "value_column": "price_ngn",
            "unit": "home_per_mt",
            "publish_gate": {
                "flag": "AFEX_PUBLISH_RAW",
                "absent_reason": (
                    "the AFEX Nigeria reference price is ingested but withheld from "
                    "publication (config.AFEX_PUBLISH_RAW is off)"
                ),
            },
        },
        "crush": None,
        "crush_absent_reason": (
            "AFEX publishes a bean reference only — no Nigerian meal or oil "
            "price is ingested, so there is no margin to strike"
        ),
        "basis": None,
        "basis_absent_reason": (
            "no Nigerian export or import assessment against a board is ingested; "
            "the AFEX bean is a domestic reference, not a basis"
        ),
        "weather_regions": [
            ("Nigeria Benue", "domestic crop"),
            ("Nigeria Kaduna", "domestic crop"),
        ],
        "psd_country": "Nigeria",
        "players_country": "NG",
        # No ledger (see LEDGERS / LEDGER_ABSENT_REASONS); the AFEX leg prints
        # on the headline ledger as a level and its move.
        "headline_leg": "nigeria:afex",
    },
}


# ---------------------------------------------------------------------------
# CONTINUOUS_FUTURES — the named-contract record behind each continuous
# futures table (#701, #737, #738)
#
# A continuous front-month series switches contracts on a roll, so its two
# latest prints can be two different contracts; subtracting them is a calendar
# spread, not a move (invariant 8). app/contract_roll.py names the contract
# behind each print and, across a roll, reads the newer contract's own prior
# mark. Where each table keeps that is per-table data, so it lives here and
# nowhere else (invariant 5) — every reader (contract_roll, the price block,
# markets.block_reads, analysis.loaders) reads this map, never an `if table ==`.
#
# A THIRD id space, keyed by TABLE — not by market slug (`MARKETS`) or leg id
# (`LEDGER_LEGS`) — because one table serves several descriptors: `prices` is
# CBOT's price leg, the reference series of every front-month basis and the
# leg of other markets' ledgers. Pointers, never values, as in `MARKETS`.
# Every registry source quoted off an exchange board (`board`,
# `board_last_traded`, `board_mtm`) must name a table here, or
# `app.markets.load_markets` refuses the registry.
#
# Per table, exactly one of:
#   contract_on_row  the column on the continuous row itself holding the JSE
#                    MMMYY code of the contract it is (SAFEX, the JSE MTM
#                    headline), or
#   record           a side table of named-contract bars: the continuous print
#                    is the one contract whose own close equals it that day.
#                    `layer` is the layer that writes the side table.
# own_mark           where a listed contract's own mark on another day is
#                    stored (None: only one contract per day is ever kept);
#                    `per_commodity` when the contract code alone does not name
#                    the commodity (a JSE MAR27 is soybeans and sunflower alike).
# adjusted_series    the record stitches into the named ratio-adjusted series
#                    (analysis.loaders.enrich_with_technicals, A4 #301), so
#                    block 01's chips read that series before the newest
#                    contract's own run.
# ---------------------------------------------------------------------------
CONTINUOUS_FUTURES: dict[str, dict[str, Any]] = {
    "prices": {  # CBOT via yfinance -> Layer 11b
        "contract_on_row": None,
        "record": {"table": "contract_bars", "layer": "contract_bars", "contract_column": "ticker",
                   "month_column": "contract_month", "close_column": "Close",
                   "volume_column": "Volume"},
        "own_mark": {"table": "contract_bars", "contract_column": "ticker", "value_column": "Close",
                     "per_commodity": False},
        "adjusted_series": True,
    },
    "dce_futures": {  # Dalian / Zhengzhou via akshare
        "contract_on_row": None,
        "record": {"table": "dce_contract_bars", "layer": "dce", "contract_column": "contract",
                   "month_column": "delivery_month", "close_column": "Close",
                   "volume_column": "Volume"},
        "own_mark": {"table": "dce_contract_bars", "contract_column": "contract", "value_column": "Close",
                     "per_commodity": False},
        "adjusted_series": False,
    },
    "safex_prices": {  # Grain SA last-traded: one contract per commodity per day
        "contract_on_row": "contract",
        "record": None,
        "own_mark": None,
        "adjusted_series": False,
    },
    "jse_mtm_prices": {  # JSE MTM headline; every listed month's own mark in jse_mtm_curve
        "contract_on_row": "contract",
        "record": None,
        "own_mark": {"table": "jse_mtm_curve", "contract_column": "contract", "value_column": "mtm",
                     "per_commodity": True},
        "adjusted_series": False,
    },
}


# ---------------------------------------------------------------------------
# LEDGER_LEGS — the propagation ledger's leg catalog (M12 #161, built by #223)
#
# A ledger row names a LEG, not a market. That is M12's first decision and the
# reason this catalog exists at all: `us_gulf:cif` is the AMS CIF NOLA barge
# bid, which lives on the CBOT market's `basis` descriptor and has no market
# key of its own. Forcing Brazil to compare against a Chicago board rather
# than against a competing physical answers the wrong question.
#
# So there are now TWO id spaces in this registry, and they must not be
# confused: `MARKETS` is keyed by market slug, this is keyed by leg id. Every
# leg id resolves to (market slug, descriptor sub-block, key within it) and
# `app/markets.py` hard-fails at load when it does not — the same treatment
# `quote_kind`, `arbitrage` and the weather regions already get, because a typo
# that ships an empty row instead of failing the build is exactly the defect
# nobody notices in review.
#
# Everything else about a leg — its table, date column, unit, FX pair, home
# currency — is READ FROM THE OWNING MARKET'S DESCRIPTOR, never restated here.
# A leg entry carries only what the owner cannot say: which of its keys this
# leg is, what to call it (the owner's name is not the leg's name), and how
# the print is proved.
#
# `trade_proof_column` is M4/#157's finding turned into a rule. SAFEX re-dates
# a carry-forward row with Volume 0 and High/Low 0.00, so the date beside the
# price is a ROW stamp, not evidence that anything traded — and a ledger whose
# whole job is "who has repriced" cannot read a row stamp as a reprice. Where a
# venue publishes a field that proves a trade, it is named here and a row that
# fails it is not a print. Assessments (CEPEA, AgRural, AMS, MAGyP, mandi) have
# no such field by nature: an assessment is not a trade, and demanding volume
# of one is a category error — their `quote_kind` already says which animal
# they are.
#
# `expected_gap_days` is M4 section 3.4 trap 5. FRESHNESS_WARNING_DAYS = 7 lets
# a daily leg go six days stale without a word, so the ledger cannot derive
# "overdue" from the freshness window; each leg states the largest gap between
# prints that is NORMAL for it. Four calendar days clears a Friday-to-Monday
# weekend plus one public holiday, which is the shape of every leg below.
LEDGER_DEFAULT_EXPECTED_GAP_DAYS = 4

LEDGER_LEGS = {
    "cbot:board": {
        "market": "cbot",
        "block": "price",
        "key": "Soybeans",
        "label": "CBOT board (ZS front)",
        # yfinance carries the session's volume; a settlement printed against
        # zero volume is not a session this board traded.
        "trade_proof_column": "Volume",
    },
    "us_gulf:cif": {
        # The one leg with no market of its own — it is `cbot.basis`, the AMS
        # 3147 flat CIF NOLA barge bid in $/bu. Its page link therefore lands
        # on the CBOT page, which is where that number is already explained.
        "market": "cbot",
        "block": "basis",
        "key": "Soybeans",
        "label": "US Gulf CIF (NOLA barge)",
    },
    "brazil:cepea": {
        "market": "brazil",
        "block": "price",
        "key": "Soybean (CEPEA)",
        "label": "Brazil CEPEA/ESALQ Paraná",
    },
    "brazil:paranagua": {
        "market": "brazil",
        "block": "basis",
        "key": "Soybean (AgRural Paranaguá FOB)",
        "label": "Brazil Paranaguá port bid",
    },
    "argentina:fob": {
        "market": "argentina",
        "block": "price",
        "key": "Soybeans",
        "label": "Argentina official FOB",
    },
    "dalian:board": {
        "market": "dalian",
        "block": "price",
        "key": "DCE Soybean No.2",
        "label": "Dalian No.2 (crush bean)",
        "trade_proof_column": "Volume",
    },
    "india:ncdex_indore": {
        "market": "india",
        "block": "price",
        "key": NCDEX_SPOT_SERIES,
        "label": "NCDEX Indore spot (polled)",
    },
    "india:mandi_mh": {
        "market": "india",
        "block": "price",
        "key": "Soybean (Mandi MH)",
        "label": "India mandi — Maharashtra",
    },
    "nigeria:afex": {
        "market": "nigeria",
        "block": "price",
        "key": "Soybean (AFEX Nigeria)",
        "label": "AFEX Nigeria soybean (exchange reference)",
    },
    "south_africa:safex": {
        "market": "south_africa",
        "block": "price",
        "key": "Soybean (SAFEX)",
        "label": "SAFEX soybean (JSE MTM)",
        # #157 made this field; #706 keeps it. The JSE marks every listed
        # month every session, traded or not, so an MTM on a day the headline
        # month printed Volume 0 is the exchange's mark of a month nobody
        # traded — the same "no print" a zero-volume CBOT bar is, never a
        # reprice.
        "trade_proof_column": "Volume",
    },
}


# ---------------------------------------------------------------------------
# LEDGERS — which legs sit on which page (M12 #161)
#
# Two selection rules, not one, and that is the load-bearing decision. Origin
# pages ask "where else is this good priced" — dated price references at other
# origins, each on its own term and window, never offers and never an arbitrage
# (B33 #516). Destination pages ask "what does landed supply cost
# from the origins this market actually buys from" — the SPECIFIC origins, not
# all of them. One rule fits neither, so each ledger declares its own and the
# block renders it.
#
# Four constraints this data has to keep saying out loud:
#
# 1. ONE COMMODITY PER LEDGER. Every ledger below is the soybean. M3 #145's
#    "kinds do not mix" has a twin in *goods* do not mix: in one USD/MT column
#    a per-row label is not strong enough to stop the eye reading five numbers
#    as one price in five places. The straw man's DCE-meal-against-bean row is
#    out for exactly that reason; a meal ledger would be a second block.
# 2. FOUR OR FIVE ROWS, NEVER PADDED. Dalian and Argentina have three
#    counterparts genuinely connected by trade and a fourth candidate that is
#    filler (Argentine beans to China; a second Argentine leg). A layout
#    constant is not a reason to render an economic relationship, so M3's
#    "5 rows" becomes "the legs that exist".
# 3. CBOT IS NOT PINNED EVERYWHERE. M4 found it is our LEAST reliable same-day
#    leg while Dalian is the freshest settled one, so reflexively putting it on
#    every page encodes the assumption the ledger was built to correct. It is
#    dropped from India — the GM import ban means no cargo closes that +66%,
#    so the row would invite a trade that cannot be taken — and demoted to a
#    labelled reference row, last, on South Africa.
# 4. FIXED, NEVER SEASONAL. A row set that changes under the reader has to be
#    re-learned each visit, and picking counterparts by harvest window is
#    lead-lag inference wearing a layout hat — explicitly out of scope on the
#    map that produced this.
#
# The first leg is the page's own, pinned; the rest are counterparts, and each
# counterpart carries a spread against the pinned leg. `reference_legs` names
# the rows that are a flat-price yardstick rather than a peer offer. Rows
# render in DECLARED ORDER (M20 #236 — position is role in the trade, never
# recency), so a reference leg must be declared last; app/markets.py refuses
# the set otherwise.
LEDGER_RULES = ("origin", "destination")

LEDGERS = {
    "cbot": {
        "rule": "origin",
        "legs": [
            "cbot:board",
            "us_gulf:cif",
            "brazil:paranagua",
            "argentina:fob",
            "dalian:board",
        ],
        "note": (
            "The board against its own physical — the Gulf basis, made visible as "
            "a row — then the two competing origins, and the buyer whose bid "
            "ultimately clears the cargo."
        ),
    },
    "dalian": {
        "rule": "destination",
        "legs": ["dalian:board", "brazil:paranagua", "us_gulf:cif", "cbot:board"],
        "note": (
            "China's bean comes from Brazil (dominant) and the US Gulf; CBOT is "
            "the flat price import parity is struck against. Argentina is "
            "excluded — it crushes its beans rather than exporting them, so an "
            "Argentine bean row here would imply a flow that barely exists."
        ),
    },
    "brazil": {
        "rule": "origin",
        "legs": [
            "brazil:cepea",
            "brazil:paranagua",
            "us_gulf:cif",
            "argentina:fob",
            "cbot:board",
        ],
        "note": (
            "Domestic against own port is the internal-freight and export-premium "
            "gap — the most actionable line on this page. Then the two other "
            "origins, each on its own term, and the reference."
        ),
    },
    "argentina": {
        "rule": "origin",
        "legs": ["argentina:fob", "brazil:paranagua", "us_gulf:cif", "cbot:board"],
        "note": (
            "The two other origins plus the reference; nothing else is connected. "
            "The pinned leg is an administered legal minimum, set by decree rather "
            "than traded — the kind stays on the row."
        ),
    },
    "india": {
        "rule": "destination",
        "legs": ["india:ncdex_indore", "india:mandi_mh"],
        # Required by app/markets.py because this ledger names no foreign leg:
        # a destination ledger with no origin in it has to say why, or it reads
        # as a set someone forgot to finish.
        "note": (
            "No origin qualifies. India bans GM soybean imports behind a tariff "
            "wall, so no foreign bean is connected to this one by trade and a "
            "counterpart row would invite an arbitrage that cannot be worked "
            "(#206). What remains is two independent Indian measurements — NCDEX's "
            "polled Indore spot and Maharashtra's mandi median — a real check "
            "that catches one of them going wrong. CBOT appears on "
            "this page only in the basis block, labelled the policy spread it is."
        ),
    },
    "south_africa": {
        "rule": "destination",
        "legs": [
            "south_africa:safex",
            "argentina:fob",
            "brazil:paranagua",
            "cbot:board",
        ],
        "reference_legs": ["cbot:board"],
        "note": (
            "SAFEX seed trades inside an import/export parity band anchored on "
            "South American FOBs delivered Durban, so those two are the peers. "
            "CBOT rides last as the flat price both FOBs are quoted against, not "
            "as a peer."
        ),
    },
    # Europe and Nigeria get NO ledger block — `absent` with a reason, which is
    # a LEGAL page configuration and not a degraded one (M1 #143 / M10 #151).
    # Five rows of markets a country has no trade relationship with is worse
    # than nothing: it implies one.
    "europe": None,
    # Layer 36 (2026-11-05) gave Nigeria a price leg but not a ledger: a
    # one-leg ledger is a price block, not a ledger (app/markets.py refuses
    # it), and no counterpart qualifies — see LEDGER_ABSENT_REASONS. The leg
    # reaches the headline through MARKETS["nigeria"]["headline_leg"].
    "nigeria": None,
}

LEDGER_ABSENT_REASONS = {
    "europe": (
        "the ledger is daily-only (M10 #151) and Europe's only leg is the EC's "
        "weekly Moselle rapeseed assessment — wrong cadence and wrong good. The "
        "straw man's ICE canola counterpart is not available either: that feed "
        "was verified dead on 2026-08-08"
    ),
    "nigeria": (
        "no counterpart qualifies: Nigeria's soybean trade is domestic and "
        "regional, with no imported bean connected to the AFEX reference by "
        "trade, so a counterpart row would invite an arbitrage no one can work "
        "(M12 #161), and a one-leg ledger is a price block, not a ledger. The "
        "AFEX leg is on the headline ledger as a level and its move."
    ),
}


# ---------------------------------------------------------------------------
# CRUSH_BOARD — which markets sit on the headline crush board (M16 #208)
#
# Registry data for the same reason LEDGERS is: which markets are compared
# side by side is a decision about the trade, and a builder that derived it
# ("every market with a crush descriptor") would answer a different question —
# it would drop Brazil, whose empty card is the point.
#
# Four, decided by M2 #144, ordered as MARKETS is (role in the trade):
#
# * CBOT and Dalian — the two boards, one on named contracts, one on
#   continuous main-contract series, and the cards say which is which.
# * Brazil — the largest exporter, and the one leg that does NOT compute: no
#   oil or meal cash quote is ingested, so the card carries the registry's own
#   reason (an unbuilt scrape, M7 #149). A board of the three that happen to
#   work would read as though Brazil had no crush industry.
# * Argentina — the largest crusher of the four, struck off Ley 21.453
#   administered FOB minimums. Verified, not provisional, since #162.
#
# Kinds are never collapsed: board, physical and administered are three
# different claims and every card labels its own (M2 constraint 3).
CRUSH_BOARD = ("cbot", "dalian", "brazil", "argentina")


# ---------------------------------------------------------------------------
# ORIGIN COMPARISON — landed-cost economics (Phase 2)
#
# The trader question this registry serves: "for a named shipment window, which
# origin — United States, Brazil or Argentina — is economically preferable for
# delivery to a named destination?"
#
# Same three rules as MARKETS above, and one more that only applies here:
#
# 4. AN ORIGIN LEG NAMES ITS INCOTERM AND ITS CARRIER. Two export offers are
#    comparable numbers only when they are the same delivery term at the same
#    kind of loading point. AMS report 3147 quotes CIF onto a *barge* in the
#    New Orleans area; AgRural and MAGyP quote FOB into a *vessel*. Treating
#    those as one number understates the US origin by the elevation spread —
#    always in the same direction, and invisibly. So the term rides on the leg
#    and `analysis/origins/landed_cost.py` bridges it explicitly, at a cost
#    somebody entered and signed for.
#
# Everything else about a leg — table, date column, value column, unit,
# quote_kind, FX pair — is READ FROM THE OWNING MARKET'S DESCRIPTOR, exactly as
# LEDGER_LEGS does. A leg entry carries only what MARKETS cannot say.
# ---------------------------------------------------------------------------

# Hand-entered cost inputs (ocean freight, elevation, port charges, processing).
# See analysis/origins/assumptions.py — an entered number with an owner and an
# expiry beats a fabricated one with neither.
#
# Two tiers (B12 #409): this directory is the committed tier and holds policy
# rates only; its gitignored `private/` subdirectory holds every desk-sourced
# component. The subdirectory is derived from this root by
# analysis.origins.assumptions.private_assumptions_dir, never configured on its
# own, so no override can point the private tier at a committed path.
# load_assumptions() reads the private tier only for the private audience.
#
# MIRROR_ASSUMPTIONS_DIR overrides the location. It exists for the dev loop and
# for tests — rendering the page against a populated fixture set is the only way
# to look at the success path on a clone whose real assumptions are (correctly)
# empty. It is deliberately NOT set anywhere in CI: production reads the
# committed directory, so a fixture freight number cannot reach a published page.
ASSUMPTIONS_DIR = os.getenv("MIRROR_ASSUMPTIONS_DIR") or os.path.join(
    os.path.dirname(__file__), "data", "reference", "assumptions"
)

# Default lifetime of an entered assumption, per component, in days from its
# `entered_at` (#410). `scripts/enter_assumption.py` proposes `entered_at + N`
# as `expires_on` when `--expires` is omitted, and prints what it chose; the
# owner may always override. This is policy on top of the hard stop, never a
# softening of it: past `expires_on` the row blocks exactly as before.
#
# The lifetimes follow how long each kind of number stays true. A broker's
# freight indication is a week; an elevation spread a month; port tariffs,
# haulage and the desk's own cost of funds a quarter; a published duty or VAT
# rate a year. A component absent from both tables below has no default and
# must be given `--expires` explicitly — absence never becomes an assumption.
ASSUMPTION_DEFAULT_LIFETIME_DAYS: dict[str, int] = {
    "ocean_freight": 7,
    "elevation": 30,
    "destination_port_costs": 90,
    "origin_port_costs": 90,
    "inland_transport": 90,
    "financing": 90,
    "working_capital": 90,
    "import_duty": 365,
    "import_vat": 365,
}

# Components whose default lifetime is the end of the shipment window they are
# scoped to, not a count of days: a protein differential is negotiated for a
# cargo, and the cargo's window is when it stops being that cargo's number. An
# entry of one of these with no window has no default.
ASSUMPTION_LIFETIME_ENDS_WITH_WINDOW: frozenset[str] = frozenset({"quality_adjustment"})

# `enter_assumption.py --check` notes (never fails on) an entry whose lifetime
# — `expires_on - entered_at` — exceeds this. A freight indication signed for a
# month is a number nobody will re-quote before it is used.
ASSUMPTION_LIFETIME_WARN_DAYS: dict[str, int] = {"ocean_freight": 14}

# Hand-entered or imported positions for the Phase 3 workstation. See
# analysis/futures/positions.py — this project ingests no account, broker
# statement or clearing feed, so a position can only come from the user, and a
# missing directory is a legitimately empty book rather than a fault.
#
# MIRROR_POSITIONS_DIR overrides the location, for the same dev-loop and test
# reason ASSUMPTIONS_DIR does, and is likewise never set in CI: a fixture
# position must not be able to reach a published page.
POSITIONS_DIR = os.getenv("MIRROR_POSITIONS_DIR") or os.path.join(
    os.path.dirname(__file__), "data", "reference", "positions"
)

# Hand-entered option quotes, on exactly the same terms as POSITIONS_DIR above
# and for exactly the same reason: no layer here publishes an option chain
# (verified against the incumbent provider — see data/reference/options/
# README.md), so a premium or an implied volatility can only come from the
# user's own broker screen.
OPTIONS_DIR = os.getenv("MIRROR_OPTIONS_DIR") or os.path.join(
    os.path.dirname(__file__), "data", "reference", "options"
)

# Official clearing / broker statements, on the same terms again. These are the
# client's *authoritative* numbers — the settlement prices and the realised and
# unrealised P&L their clearer margined the account at — and they exist here for
# one reason: so a management estimate marked to delayed closes can be shown
# beside the official figure and reconciled, never merged into it.
# See analysis/futures/clearing.py.
CLEARING_DIR = os.getenv("MIRROR_CLEARING_DIR") or os.path.join(
    os.path.dirname(__file__), "data", "reference", "clearing"
)

# Column-mapping profiles for broker / clearing / ERP CSV exports. A profile
# names somebody's broker and their column conventions, so it is a client record
# too and is gitignored with the rest. See analysis/futures/imports.py.
IMPORT_PROFILE_DIR = os.getenv("MIRROR_IMPORT_PROFILE_DIR") or os.path.join(
    os.path.dirname(__file__), "data", "reference", "import_profiles"
)

# How close a contract's first notice day has to be before an open position in
# it is reported as first-notice risk. Ten business days is the window a
# merchant rolls in: past FND a long is exposed to delivery, and the alert has
# to arrive with enough time to roll rather than on the day.
FIRST_NOTICE_WARNING_DAYS = 10

# How far a management mark-to-market may sit from the clearer's official
# unrealised P&L before the reconciliation calls the line a difference rather
# than a rounding artefact. In USD per position line. A delayed close against an
# official settlement is genuinely a different number, so this is not zero; it
# is small enough that a wrong contract size or a missing fill cannot hide in it.
CLEARING_RECONCILIATION_TOLERANCE_USD = 25.0

# Bumped whenever the arithmetic or the component order changes. Stored on every
# ranking, so a historical row can be read against the method that produced it
# rather than against today's.
LANDED_COST_METHOD_VERSION = "1.0.0"

# How many days apart the origin quotes in one ranking may be observed before
# the comparison is refused. Three clears a weekend: Argentina's circular lands
# same-day, AgRural is same-day, AMS is same-day, but any one of them can miss
# a session. Beyond that the spread between two origins is measuring the
# calendar, and the ranking says so instead of publishing it.
ORIGIN_MAX_OBSERVATION_SPREAD_DAYS = 3

# Destinations known to charge one origin a different import duty from the
# MFN rate everyone else pays, keyed by (origin country_iso, destination
# country_iso) -> why. For a listed pair the destination-scoped MFN
# `import_duty` entry is never used: the duty rung resolves only an entry that
# names the origin, and with none live the row is withheld as
# `origin_duty_unmodelled` (B22 #485; enforced in AssumptionSet.lookup). The
# rate itself is NOT here — it is a published policy rate with provenance and
# an expiry, and lives in data/reference/assumptions/china_import_policy.yml.
# Removing a pair is a policy finding with a citation, not a cleanup: a stale
# pair costs a gap, a missing one prints the MFN rate on a cargo that does not
# pay it.
ORIGIN_DIFFERENTIATED_IMPORT_DUTY: dict[tuple[str, str], str] = {
    ("US", "CN"): (
        "China's additional tariff on US-origin goods, soybeans included, on top "
        "of the MFN rate since March 2025"
    ),
}

# Pricing locations. `key` is the id used by every assumption's `origin` and
# `destination` field, so a typo in a freight entry fails to match rather than
# matching the wrong route.
ORIGIN_PORTS: dict[str, dict[str, Any]] = {
    "us_gulf": {
        "name": "US Gulf (NOLA / Mississippi)",
        "country": "United States",
        "country_iso": "US",
    },
    "us_pnw": {
        "name": "US Pacific Northwest (Columbia River)",
        "country": "United States",
        "country_iso": "US",
    },
    "br_paranagua": {
        "name": "Paranaguá",
        "country": "Brazil",
        "country_iso": "BR",
    },
    "ar_up_river": {
        "name": "Up-river (Rosario / San Lorenzo)",
        "country": "Argentina",
        "country_iso": "AR",
    },
}

DESTINATION_PORTS: dict[str, dict[str, Any]] = {
    "cn_north": {
        "name": "North China (Qingdao / Rizhao / Dalian range)",
        "country": "China",
        "country_iso": "CN",
        "market": "dalian",          # the destination's own market page
        "players_country": "CN",
        "note": (
            "One discharge range, not one berth: Chinese crush capacity is "
            "concentrated on the northern coast and freight is quoted to the "
            "range rather than to a named terminal."
        ),
    },
}

# Which origin legs exist, and which are declared-but-unavailable. PNW is
# listed with no source on purpose: it is a real origin a trader compares
# against, this stack ingests no PNW price, and the honest rendering of that is
# a named unavailable row rather than a silently three-origin board.
ORIGIN_LEGS: dict[str, dict[str, Any]] = {
    "us_gulf": {
        "port": "us_gulf",
        "label": "US Gulf CIF (NOLA barge)",
        # AMS 3147 is a cash bid for barge-delivered beans at the NOLA area —
        # one elevation short of being on a vessel. See rule 4 above.
        "incoterm": "CIF",
        "carrier": "barge",
        "market": "cbot",
        "block": "basis",
        "key": "Soybeans",
        # AMS quotes several barge locations and delivery slots on one report
        # date; the slot IS the shipment window and must not be averaged across.
        "window_column": "delivery",
        "window_scheme": "ams_delivery",
        "contract_column": "futures_month",
        "grade": "US No. 2 Yellow Soybeans",
        "hedge_exchange": "cbot",
        "hedge_code": "ZS",
    },
    "us_pnw": {
        "port": "us_pnw",
        "label": "US PNW FOB (Columbia River)",
        "incoterm": "FOB",
        "carrier": "vessel",
        "absent_reason": (
            "no PNW price series is ingested — AMS report 3147 covers Louisiana "
            "and Texas only, and the PNW export bid tables that exist are behind "
            "paid feeds. The row is declared rather than dropped: a three-origin "
            "board that silently omits the PNW reads as a complete comparison"
        ),
        "grade": "US No. 2 Yellow Soybeans",
    },
    "br_paranagua": {
        "port": "br_paranagua",
        "label": "Brazil Paranaguá port bid (on truck)",
        # B21 #483: AgRural publishes a R$/60 kg "sobre rodas" port bid — beans
        # delivered on a truck at the Paranaguá terminal, ready for unloading.
        # That is DAP truck in Incoterms 2020, not FOB vessel: unloading,
        # elevation and the terminal's margin still sit between it and a loaded
        # vessel, and no publisher of record prices that gap. The storage key
        # keeps its historical "FOB" so stored history continues; it is an id,
        # never a label.
        "incoterm": "DAP",
        "carrier": "truck",
        "market": "brazil",
        "block": "basis",
        "key": "Soybean (AgRural Paranaguá FOB)",
        # No shipment period is attached either. That absence is data: the row
        # is priced, but it cannot be said to be priced FOR October, so it is
        # never ranked against one.
        "window_scheme": "none",
        "grade": "Brazilian soybeans, contract standard",
        "hedge_exchange": "cbot",
        "hedge_code": "ZS",
    },
    "ar_up_river": {
        "port": "ar_up_river",
        "label": "Argentina official FOB (up-river)",
        "incoterm": "FOB",
        "carrier": "vessel",
        "market": "argentina",
        "block": "price",
        "key": "Soybeans",
        # MAGyP publishes a genuine shipment-window curve: each circular row
        # carries ship_from/ship_to as YYYY-MM bounds. This is the only origin
        # here that can answer "which window" from its own data.
        "window_columns": ("ship_from", "ship_to"),
        "window_scheme": "magyp_months",
        "grade": "Argentine soybeans, Ley 21.453 reference quality",
        "hedge_exchange": "cbot",
        "hedge_code": "ZS",
    },
}

# What has to be paid to turn a leg's own delivery term into FOB-vessel at its
# own port — the common footing every landed cost is built from. An entry of ()
# means the term already IS FOB vessel and nothing is owed.
#
# Keyed by (incoterm, carrier) rather than by origin: the bridge is a property
# of the delivery term, so a second CIF-barge origin needs no new code and no
# new entry.
INCOTERM_BRIDGE_TO_FOB_VESSEL = {
    ("FOB", "vessel"): (),
    # Barge-delivered at NOLA -> loaded into an ocean vessel. The elevation
    # spread is real, non-trivial (trade press puts it in the tens of dollars
    # per tonne) and published nowhere free, so it is an entered assumption and
    # its absence blocks the US row rather than defaulting to zero.
    ("CIF", "barge"): ("elevation",),
    # Delivered on truck at the port terminal ("sobre rodas", AgRural Paranaguá
    # — B21 #483) -> loaded into an ocean vessel. Inland freight is already in
    # the price; the unload/elevation/terminal margin is not, and no publisher
    # of record prices it (same-day broker FOB premiums differ by 15-25 c/bu),
    # so it is a desk entry and its absence withholds the Brazil row.
    ("DAP", "truck"): ("origin_port_costs",),
    ("FCA", "truck"): ("inland_transport", "origin_port_costs"),
    ("FCA", "rail"): ("inland_transport", "origin_port_costs"),
    ("EXW", "gate"): ("inland_transport", "origin_port_costs"),
}

# The landed stack applied after FOB vessel, in order. Ad-valorem rungs are
# applied against the running total at their own position — duty on the CIF
# value, VAT on the duty-paid value — which is why this is a sequence and not
# a set. Components a route does not incur are entered as an explicit zero
# assumption, never omitted: "no marine insurance on this route" is a decision
# somebody made, and it should have their name on it.
LANDED_STACK = (
    "ocean_freight",
    "marine_insurance",
    "import_duty",
    "import_vat",
    "destination_port_costs",
    "financing",
    "quality_adjustment",
)

# Shipment windows the page offers. Generated relative to the run date rather
# than hard-coded, so the selector never offers a window that has sailed; see
# analysis/origins/comparison.py:offered_windows.
ORIGIN_WINDOW_MONTHS_AHEAD = 6

# Physical crush: what has to be entered before a net plant margin exists.
# Board crush needs nothing (it is three board prices); gross physical crush
# needs three physical legs; net plant margin needs the conversion cost of
# actually running the plant, which no free source publishes for any origin.
NET_PLANT_MARGIN_COMPONENTS = (
    "processing_cost",
    "energy_cost",
    "plant_freight_in",
    "working_capital",
)


# ---------------------------------------------------------------------------
# PLACES — where a ledger leg is priced, for cyclone hazard flags (#374 / #388)
#
# Spec: docs/specs/cyclone-hazard-flags.md §4 and §5.1. A hazard flag is a
# dated warning on a rendered leg because a tropical cyclone threatens a place
# that prices it, so this registry holds ports and pricing points ONLY —
# growing areas are footprints (S1), not places. A place exists only where a
# rendered leg needs it: app/markets.py `_validate_leg_places` refuses an
# orphan, an unknown id, and a leg that declares nothing without a reason.
#
# Names and coordinates are K1 §1 (research/k1-place-list.md on branch
# research/k1-place-list), each coordinate cross-checked there between
# UN/LOCODE and Wikidata. Never edit a coordinate on one source.
#
# `basin` is a key of CYCLONE_BASINS or the literal "none". "none" is a stated
# fact — not exposed: agency wind radii are valid only over water (R2 §2.2),
# so an inland pricing point is never assessed and its `basin_reason` renders
# instead. A basin with no publishable source (the South Atlantic) also
# carries a reason, and reads `not_covered`, never `clear`.
#
# `effective_from` / `effective_to` are None (open-ended) or an ISO date. A
# place is active on day d when (from is None or from <= d) and (to is None or
# d <= to). The JSE's proposed Randfontein -> Driefontein move (2027-03-01) is
# NOT entered: a proposed date is not a fact (invariant 2). When the JSE
# confirms, the edit is data only — set P-RFT's effective_to, add a P-DRF row
# from two coordinate sources, add P-DRF to LEG_PLACES["south_africa:safex"].
# ---------------------------------------------------------------------------
PLACE_KINDS = (
    "export_port",
    "export_port_range",
    "import_port_range",
    "import_parity_port",
    "inland_pricing_point",
)

PLACES: dict[str, dict[str, Any]] = {
    "P-NOLA": {
        "name": "US Gulf — New Orleans / lower Mississippi",
        "short": "New Orleans",
        "kind": "export_port_range",
        "lat": 29.9369, "lon": -90.0619,
        "basin": "north_atlantic",
        "effective_from": None, "effective_to": None,
    },
    "P-PNG": {
        "name": "Paranaguá",
        "short": "Paranaguá",
        "kind": "export_port",
        "lat": -25.5047, "lon": -48.5108,
        "basin": "south_atlantic",
        "basin_reason": "South Atlantic — no publishable cyclone source",
        "effective_from": None, "effective_to": None,
    },
    "P-UPR": {
        "name": "Argentina up-river — Rosario / San Lorenzo / Timbúes",
        "short": "Rosario (up-river)",
        "kind": "export_port_range",
        "lat": -32.9575, "lon": -60.6394,
        "basin": "south_atlantic",
        "basin_reason": "South Atlantic — no publishable cyclone source",
        "effective_from": None, "effective_to": None,
    },
    "P-NCN": {
        "name": "North China discharge range — Qingdao / Rizhao / Dalian",
        "short": "North China (Qingdao)",
        "kind": "import_port_range",
        "lat": 36.0833, "lon": 120.3170,
        "basin": "west_pacific",
        "effective_from": None, "effective_to": None,
    },
    "P-DUR": {
        "name": "Durban",
        "short": "Durban",
        "kind": "import_parity_port",
        "lat": -29.8737, "lon": 31.0232,
        "basin": "south_west_indian",
        "effective_from": None, "effective_to": None,
    },
    "P-CBOT": {
        "name": (
            "CBOT soybean delivery territory — Chicago/Burns Harbor at par, "
            "Illinois Waterway down to St. Louis"
        ),
        "short": "Burns Harbor (CBOT delivery)",
        "kind": "inland_pricing_point",
        "lat": 41.6259, "lon": -87.1334,
        "basin": "none",
        "basin_reason": "inland delivery territory — agency wind radii are valid only over water",
        "effective_from": None, "effective_to": None,
    },
    "P-RFT": {
        "name": "Randfontein — JSE single reference point",
        "short": "Randfontein (JSE reference)",
        "kind": "inland_pricing_point",
        "lat": -26.1797, "lon": 27.7042,
        "basin": "none",
        "basin_reason": "inland pricing point — agency wind radii are valid only over water",
        "effective_from": None, "effective_to": None,
    },
    "P-IDR": {
        "name": "Indore — mandi MP hub",
        "short": "Indore (mandi hub)",
        "kind": "inland_pricing_point",
        "lat": 22.7186, "lon": 75.8550,
        "basin": "none",
        "basin_reason": "inland pricing hub — agency wind radii are valid only over water",
        "effective_from": None, "effective_to": None,
    },
}

# Only the basins a registered place declares; add one when a place needs it.
# NHC and JTWC share one wind convention (1-minute, knots — R2 §3); never add
# an agency that averages differently. `south_atlantic` has no source by
# finding, not neglect (R2 §2.10): no regional centre, the Brazilian Navy site
# sits behind a Cloudflare challenge, and GDACS / IBTrACS / SWIC all missed
# Akará (2024) and Caiobá (2026). JTWC's `sh` prefix is the standard ATCF code
# but was not observed live (spec §15); the fetcher hard-fails on a surprise.
CYCLONE_BASINS: dict[str, dict[str, Any]] = {
    "north_atlantic":    {"layer": "cyclones_nhc",  "source": "NHC",  "id_prefix": "al", "hemisphere": "N"},
    "west_pacific":      {"layer": "cyclones_jtwc", "source": "JTWC", "id_prefix": "wp", "hemisphere": "N"},
    "south_west_indian": {"layer": "cyclones_jtwc", "source": "JTWC", "id_prefix": "sh", "hemisphere": "S"},
    "south_atlantic":    {"layer": None, "source": None, "id_prefix": None, "hemisphere": "S"},
}

# Keyed by the same leg ids as LEDGER_LEGS: every ledger leg declares its
# places, or an empty tuple with a LEG_PLACES_ABSENT_REASONS entry. The mapping
# is K1 §3, ports only. `cbot:board -> P-NOLA` is K1's one inferred link ("the
# board against its own physical — the Gulf basis", the LEDGERS["cbot"] note),
# approved by P1 with the Francine result. app/markets.py hands each tuple out
# as LedgerLeg.place_ids — builders read that, never this dict.
LEG_PLACES: dict[str, tuple[str, ...]] = {
    "cbot:board":         ("P-CBOT", "P-NOLA"),
    "us_gulf:cif":        ("P-NOLA",),
    "brazil:cepea":       (),
    "brazil:paranagua":   ("P-PNG",),
    "argentina:fob":      ("P-UPR",),
    "dalian:board":       ("P-NCN", "P-PNG", "P-NOLA"),
    "india:ncdex_indore": ("P-IDR",),
    "india:mandi_mh":     (),
    "nigeria:afex":       (),
    "south_africa:safex": ("P-RFT", "P-DUR"),
}
LEG_PLACES_ABSENT_REASONS: dict[str, str] = {
    "brazil:cepea": "an in-state wholesale indicator, not a port price — it has no port to flag (K1 §3)",
    "india:mandi_mh": "a state-wide mandi median with no stated hub or port (K1 §3)",
    "nigeria:afex": "an exchange reference price with no stated delivery hub or port (K1 §3)",
}

# Geometry and severity (spec §5.1), read by the hazard assessment.
CYCLONE_LOOKAHEAD_HOURS = 120            # both agencies' horizon
CYCLONE_RADII_KT = (34, 50, 64)          # the agencies' own bands
CYCLONE_WARNING_MAX_TAU_H = 72           # 34/50 kt inside this is `warning`, beyond it `info`
CYCLONE_WATCH_KM = 500                   # centre this close, outside the radii
CYCLONE_WATCH_MIN_KT = 34                # ...and only while at least tropical-storm strength
CYCLONE_ADVISORY_MAX_AGE_HOURS = {"N": 12, "S": 18}   # R2 §3: one missed cycle
CYCLONE_CHECK_MAX_AGE_HOURS = 36         # a daily read, plus half a day of scheduler drift


# ---------------------------------------------------------------------------
# PHYSICAL_CRUSH — the cash-market legs of a crush margin, per market (Phase 2)
#
# A board crush is three futures settlements and tells a processor what the
# *paper* margin is. It is not what the plant earns. The plant buys a physical
# bean delivered to its gate and sells physical oil and meal ex-works, and the
# gap between those two margins is the whole reason a crusher has a trading
# desk.
#
# So this is a second, deliberately separate descriptor set. It is NOT derived
# from MARKETS[...]["crush"], because that entry answers a different question
# for CBOT (three board legs) than it does for Argentina (three administered
# FOB legs), and collapsing them would publish a board margin under a physical
# label on six pages out of eight.
#
# Every leg that does not exist says so, by name. "No Brazilian cash oil quote
# is ingested" is a fact a reader can act on; a crush block that quietly falls
# back to the board is not.
# ---------------------------------------------------------------------------
PHYSICAL_CRUSH: dict[str, dict[str, Any]] = {
    "argentina": {
        "label": "Argentina up-river, official FOB legs",
        # Ley 21.453 minimum export values for all three products on one
        # circular — the only market on this map where a complete physical
        # triplet is published daily and free. All three positions were
        # cross-checked numerically against the labelled datos.gob.ar mirror
        # (#162), so none of the legs is inferred.
        "kind": "administered",
        "table": "argentina_fob",
        "date_column": "date",
        "key_column": "product",
        "value_column": "price_usd_mt",
        "unit": "usd_per_mt",
        "layer": "magyp_fob",
        "quote_kind": "administered",
        "legs": {"bean": "Soybeans", "oil": "Soybean Oil", "meal": "Soybean Meal"},
        # The circular quotes every product for several shipment bands at once,
        # so the crush has to be struck on a band all three share. Averaging a
        # product across its bands first produced a margin for a cargo nobody
        # can ship — 21.2 USD/MT against the 24.1 an actual prompt August cargo
        # earned on 2026-08-11, from the same rows on the same day.
        "window_columns": ("ship_from", "ship_to"),
        "yield_set": "soy_board",
        "note": (
            "An administered FOB triplet, not a plant's own buy and sell. It is a "
            "physical margin in the sense that all three legs are physical goods at "
            "one location on one day; it is not an offer anybody made."
        ),
    },
    "cbot": {
        "label": "US physical legs",
        "kind": "physical",
        # Layer 30 (#352) brought US cash oil and meal — and still does not make
        # a physical crush. Its legs are *interior processor* asks (FOB a plant
        # in Illinois, Iowa, ...), weekly; the only US cash bean here is a CIF
        # NOLA *export* bid (Layer 20), daily. A margin across them would buy
        # beans at the Gulf and sell products at Decatur on different days.
        "absent_reason": (
            "the cash oil and meal legs exist (AMS 3511, Layer 30) but the bean leg "
            "does not: they are weekly asks FOB interior processors, and the only US "
            "cash bean ingested is a CIF NOLA export bid (AMS 3147, Layer 20) — a "
            "different location on a different cadence. No interior processor "
            "soybean bid is ingested, so no US physical crush is struck. The board "
            "crush above is a paper margin and is labelled as one."
        ),
        "missing_legs": ("bean",),
    },
    "brazil": {
        "label": "Paranaguá physical legs",
        "kind": "physical",
        "absent_reason": (
            "the Paranaguá premium trio is an unbuilt scrape (M7 #149) — a bean port "
            "bid exists, the oil and meal cash quotes do not"
        ),
        "missing_legs": ("oil", "meal"),
    },
    "dalian": {
        "label": "China cash legs",
        "kind": "physical",
        "absent_reason": (
            "DCE settlements are a board, not a cash market. Chinese port-side cash "
            "bean, oil and meal assessments are commercial products and none is "
            "ingested here"
        ),
        "missing_legs": ("bean", "oil", "meal"),
    },
}


# ---------------------------------------------------------------------------
# CRUSH_CASH_LEGS — physical oil and meal priced beside a board crush (#352)
#
# Not a crush. A cash leg answers "what does the product trade at off the
# board, and by how much" — the processor's cash premium — and it is rendered
# beside the board margin, never folded into it: PHYSICAL_CRUSH above records
# why no US physical margin exists. Keyed by market slug so the crush block
# reads a descriptor rather than knowing which market has one (invariant 5).
# ---------------------------------------------------------------------------
CRUSH_CASH_LEGS: dict[str, dict[str, Any]] = {
    "cbot": {
        "label": "US processor cash — soybean oil and 46.5–48% meal",
        "layer": "us_processor_cash",
        "table": "us_processor_cash",
        "source": "USDA AMS report 3511 (National Grain and Oilseed Processor Feedstuff Report)",
        "quote_kind": "weekly_ask",
        # The board months AMS quotes basis over are CBOT's, so the board leg
        # is each named contract's Layer 11b close (`contract_bars`, through
        # the quote provider's `close_history`) — the Gulf basis's read, not
        # the forward-curve snapshot the board crush strikes on.
        "board_commodities": {"Soybean Oil": "Soybean Oil", "Soybean Meal": "Soybean Meal"},
    },
}


# ---------------------------------------------------------------------------
# OPPORTUNITY ENGINE (Phase 4)
#
# Turning the Players knowledge base and the ingested market layers into
# candidate physical business. Every threshold that decides whether something is
# worth a trader's attention lives here rather than in a rule body, so the
# answer to "why did this fire" is a number a reader can look up and change.
#
# The rules themselves are in analysis/opportunities/rules.py. What is
# configurable is the *sensitivity*, never the *logic*: a rule that could be
# switched from "landed advantage" to "price difference" by a config edit would
# put the one distinction this phase exists to keep behind a YAML key.
# ---------------------------------------------------------------------------

# Bumped whenever a rule's arithmetic, a score component's formula, or the
# component weights change. Stored on every detection, so an archived
# opportunity can be read against the method that produced it.
# 1.1.0 (#672): a detection naming no physical place is a market signal
# whoever could be called, and a market signal's composite is withheld.
# 1.2.0 (#697): the counterparty component scores the side the detection
# wants (``role_wanted``), not a side guessed from the rule's name. Only a
# stronger-currency ``currency_shift`` row moves (seller side → buyer side);
# no archived row to 2026-12-02 is one, so no archived score changes.
OPPORTUNITY_METHOD_VERSION = "1.2.0"

# Where the local, private trader workflow lives: status, owner, notes, contact
# dates, outcomes. This directory is NEVER read by the public page builder and
# is gitignored — see data/reference/opportunities/README.md.
#
# MIRROR_OPPORTUNITY_DIR overrides it, for the dev loop and for tests, the same
# reason ASSUMPTIONS_DIR and POSITIONS_DIR carry an override. It is deliberately
# not set in CI: a fixture note must not be able to reach a rendered page.
OPPORTUNITY_WORKFLOW_DIR = os.getenv("MIRROR_OPPORTUNITY_DIR") or os.path.join(
    os.path.dirname(__file__), "data", "reference", "opportunities"
)

# Where the *private* render goes. Outside docs/ on purpose: docs/ is what the
# Pages deploy uploads, so anything carrying a trader's own notes must not be
# able to land in it by a path mistake. Gitignored.
OPPORTUNITY_PRIVATE_OUTPUT_DIR = os.getenv("MIRROR_PRIVATE_DIR") or os.path.join(
    os.path.dirname(__file__), "data", "workspace"
)

# Score component weights. They sum to 1.0 (checked in ScoreCard.__post_init__).
#
# Economic attractiveness is deliberately NOT the largest weight. A big number
# on stale evidence with no counterparty and an unbridged incoterm is the single
# most common false positive in this domain, and weighting the money above
# everything else is how a screen fills up with them.
OPPORTUNITY_SCORE_WEIGHTS: dict[str, float] = {
    "economic": 0.30,
    "evidence": 0.20,
    "freshness": 0.15,
    "counterparty": 0.15,
    "feasibility": 0.20,
}

# The edge, in USD/MT, that scores 100 on economic attractiveness. Above it the
# component saturates rather than running away: the difference between a 40 and
# an 80 dollar advantage is not twice as interesting, it is "both are enormous,
# go and check the inputs".
OPPORTUNITY_ECONOMIC_FULL_SCALE_USD_MT = 25.0

# Per-rule thresholds and validity horizons. `validity_days` is how long the
# observation stays meaningful, and it is a property of the SOURCE's cadence,
# not of the rule's importance: a weekly inspections number is not stale in
# three days just because prices are.
OPPORTUNITY_RULES: dict[str, dict[str, Any]] = {
    "landed_advantage": {
        "label": "Origin landed advantage",
        "min_advantage_usd_mt": 5.0,
        "validity_days": 3,
        "question": "which origin is cheapest delivered, and by enough to matter",
    },
    "destination_flow_shift": {
        "label": "Destination flow shift",
        # Share of a week's US inspections going to one destination, against its
        # own trailing mean. Two sigma on a 26-week baseline: below that a
        # single large vessel moves the number.
        "min_z": 2.0,
        "baseline_weeks": 26,
        "min_weeks": 12,
        "min_share": 0.05,
        "validity_days": 10,
        "question": "who has started taking cargo they were not taking",
    },
    "commitment_shift": {
        "label": "Export commitment shift",
        # Outstanding sales (sold, not yet shipped) to one destination against
        # its own trailing mean. This is forward demand, which is why it is a
        # separate rule from shipped inspections.
        "min_z": 2.0,
        "baseline_weeks": 26,
        "min_weeks": 12,
        "min_share": 0.05,
        "validity_days": 10,
        "question": "who has bought forward and not yet shipped",
    },
    "supply_deficit": {
        "label": "Buyer-region tight stocks",
        # Stocks-to-use below its own prior-window low, on PSD. Reuses
        # analysis/stocks_to_use.py rather than restating the ratio.
        "validity_days": 40,
        "question": "which importing region is running its balance sheet thin",
    },
    "crush_margin": {
        "label": "Favourable crush margin",
        "min_margin_usd_mt": 15.0,
        "validity_days": 5,
        "question": "which crusher is earning enough to bid up for beans",
    },
    "currency_shift": {
        "label": "Currency move changes origin competitiveness",
        # A move in the origin's own currency against the dollar over the
        # lookback. Five percent in twenty sessions is a real repricing of a
        # local seller's incentive to ship, not noise.
        "min_move_pct": 5.0,
        "lookback_sessions": 20,
        "validity_days": 5,
        "question": "whose farmer just got paid more, or less, for the same cargo",
    },
}

# How many days past its expiry an opportunity stays visible, marked expired,
# before it drops off entirely. A screen that silently deletes yesterday's items
# cannot be checked against yesterday's decisions.
OPPORTUNITY_EXPIRY_GRACE_DAYS = 7

# Two candidates on the same lane and product from different rules are not
# duplicates — they are corroboration — but they should be linked rather than
# read as two independent findings. This is the lane-level grouping key's scope.
OPPORTUNITY_RELATED_ON = ("product", "origin", "destination")

# Counterparty candidates carried per side. Six is what the origins page uses;
# beyond that the list stops being a shortlist.
OPPORTUNITY_COUNTERPARTY_LIMIT = 6


# ---------------------------------------------------------------------------
# Phase 5 — the validation trial
#
# A 30-trading-day shadow trial measuring one thing: does Mirror Market reduce
# a participant's (a physical buyer's) reliance on an external terminal, a broker call or
# a spreadsheet, WITHOUT increasing decision risk. Both halves matter. A tool
# that answers everything and is wrong twice is worse than one that answers half
# and says so.
#
# What is configurable here is the *protocol*: the window, the thresholds a
# go/no-go is read against, and where the records live. What is NOT configurable
# is whether a record may be published — that is structural (analysis/trial/
# sanitize.py) for the same reason the opportunity workflow's boundary is.
# ---------------------------------------------------------------------------

# Bumped whenever the session-record schema, a metric's formula, or a decision
# threshold changes. Stamped on every captured session, so a result recorded in
# week 1 can be read against the protocol that was in force when it was taken.
TRIAL_PROTOCOL_VERSION = "2.0.0"

# The trial window, in *trading* days — weekends and CBOT holidays do not count,
# because a session on a day the board is shut measures nothing.
TRIAL_WINDOW_TRADING_DAYS = 30

# The minimum number of independent participants *at the decision floor*. Two
# is the floor stated in the brief and confirmed by A6 (#303); one participant's
# preference is a taste, not a finding.
TRIAL_MIN_PARTICIPANTS = 2

# The per-participant decision floor (A6 #303). A participant's sessions are
# graded only once they have logged at least `sessions` sessions over the
# window, across at least `tasks` distinct tasks, including at least
# `real_decisions` completed sessions in the real cargo/basis tasks named in
# TRIAL_REAL_DECISION_TASKS. A participant below the floor is reported, not
# graded; fewer than TRIAL_MIN_PARTICIPANTS at the floor returns `insufficient`
# — no verdict. Supersedes the protocol v1 flat ten-sessions-total floor.
# Read only by analysis/trial/floor.py.
TRIAL_DECISION_FLOOR: dict[str, int] = {
    "sessions": 20,
    "tasks": 5,
    "real_decisions": 8,
}

# The tasks whose completed session is a real cargo/basis decision: origin
# comparison, crush/hedge, and counterparty/opportunity identification (tasks
# 2, 3 and 7 in the protocol's order). Values are TaskId values; a name that
# is not one raises at read time rather than counting nothing.
TRIAL_REAL_DECISION_TASKS: tuple[str, ...] = (
    "origin_comparison",
    "crush_hedge",
    "counterparty_id",
)

# Where the private trial records live: participant ids, session notes, decisions,
# counterparties, and every commercial judgement made during the window. This
# directory is gitignored and is NEVER read by any builder that writes into
# docs/ — see data/reference/trial/README.md.
#
# MIRROR_TRIAL_DIR overrides it, for the dev loop and for tests, the same reason
# OPPORTUNITY_WORKFLOW_DIR and POSITIONS_DIR carry an override. It is
# deliberately not set in CI: a fixture session must not be able to reach a
# rendered page or a published metric.
TRIAL_RECORD_DIR = os.getenv("MIRROR_TRIAL_DIR") or os.path.join(
    os.path.dirname(__file__), "data", "reference", "trial"
)

# Where the private trial dashboard is rendered. Outside docs/ on purpose, and
# for the same reason the private opportunity edition is: docs/ is what the
# Pages deploy uploads, so anything carrying a participant's own words must not be
# able to land in it by a path mistake. Gitignored.
TRIAL_PRIVATE_OUTPUT_DIR = os.getenv("MIRROR_TRIAL_PRIVATE_DIR") or os.path.join(
    os.path.dirname(__file__), "data", "workspace", "trial"
)

# Participant confidence is recorded on a 1-5 scale. It is an ordinal opinion, not a
# measurement, and is reported as a median and a distribution — never a mean,
# which would invent a precision the scale does not carry.
TRIAL_CONFIDENCE_SCALE = (1, 2, 3, 4, 5)

# Decision thresholds. These are read by analysis/trial/review.py to produce the
# go / no-go recommendation, and they are stated here rather than in the rule
# body so that the answer to "why did it say no-go" is a number a reader can
# look up — and so that moving a goalpost is a visible diff.
#
# `go` is the bar for recommending broader use. `no_go` is the bar below which
# broader use is recommended against. Between them is `hold` — extend the trial,
# fix what the issues log names, and re-measure. Three outcomes, because a
# binary forces a verdict the evidence may not support.
TRIAL_DECISION_THRESHOLDS: dict[str, dict[str, float]] = {
    # Share of started sessions that reached a decision or output.
    "task_completion_rate": {"go": 0.90, "no_go": 0.70},
    # External lookups per completed task. The headline number of the whole
    # trial: it is the reduction in terminal reliance, measured.
    "external_lookups_per_task": {"go": 1.0, "no_go": 2.5},
    # Share of sessions in which the participant hit a number that was wrong or past
    # its own cadence without the page saying so. This is the risk half, and its
    # bar is deliberately the strictest on the board.
    "wrong_or_stale_rate": {"go": 0.02, "no_go": 0.10},
    # Alerts that fired on nothing, or failed to fire on something.
    "false_alert_rate": {"go": 0.05, "no_go": 0.20},
    "missed_alert_rate": {"go": 0.05, "no_go": 0.20},
    # Would the participant act on the output, unaided.
    "would_act_rate": {"go": 0.75, "no_go": 0.50},
    # Median participant confidence, 1-5.
    "median_confidence": {"go": 4.0, "no_go": 3.0},
    # Share of the 30 windows in which the promoted edition was the day's, and
    # every critical source was inside its own cadence budget.
    "deployment_reliability": {"go": 0.95, "no_go": 0.85},
    "critical_source_availability": {"go": 0.95, "no_go": 0.85},
}

# Metrics where a SMALLER number is the better one. Kept as its own set rather
# than a flag inside the threshold dict, because the direction of a metric is a
# property of the metric, not of the bar it is being read against — and a bar
# can be moved without changing which way is good.
TRIAL_LOWER_IS_BETTER = frozenset({
    "external_lookups_per_task",
    "wrong_or_stale_rate",
    "false_alert_rate",
    "missed_alert_rate",
})

# A *metric* with fewer than this many observations reports `insufficient`
# rather than a rate. Three sessions do not make a completion rate. This is a
# per-metric rule and is not the trial's decision floor — that is
# TRIAL_DECISION_FLOOR, read per participant.
TRIAL_MIN_OBSERVATIONS = 10

# The nine rubric dimensions of the final scorecard, each scored 0-5 against the
# same strict professional rubric the earlier audits used. Order is the order a
# participant would ask them in.
TRIAL_SCORECARD_DIMENSIONS = (
    "precision",
    "accuracy",
    "reliability",
    "timeliness",
    "physical_usefulness",
    "futures_usefulness",
    "opportunity_usefulness",
    "ux",
    "participant_trust",
)


# The availability basket (A19 #518 §1, built by B34 #520): the layers accuracy
# basket v1 (map #472) reads its legs from. One basket, two questions — is the
# number right (#472), and was it there (here). A layer whose absence thins a
# page but leaves every cargo, basis, origin or hedge decision possible stays
# outside: its availability is reported, never decisive. Derived strata (board
# and DCE crush, one landed origin row) get no entry — a derived number is
# available exactly when every leg is (invariant 8). Pre-buyer and
# owner-defined, like basket v1: A12 (#406) may revise it, and the 30-session
# window restarts for any layer that joins. It replaced TRIAL_CRITICAL_LAYERS,
# so the Phase 5 trial and the A11 re-audit measure one thing. A layer belongs
# here when a basket-grade block (AVAILABILITY_BASKET_BLOCKS) strikes on a
# table it writes, not only when its name matches a stratum: `contract_bars`
# joined for that reason (B37 #534).
AVAILABILITY_BASKET = (
    "forward_curve",      # 1 CBOT ZS/ZL/ZM named-contract closes (curve snapshot)
    "contract_bars",      # 5, 9 CBOT named-contract closes the Gulf basis and cash legs strike on
    "dce",                # 2 DCE beans/meal/oil
    "agrural",            # 3 AgRural Paranaguá port bid
    "cepea",              # 3 CEPEA indicator
    "magyp_fob",          # 4 MAGyP official FOB
    "gulf_bids",          # 5 US Gulf basis (AMS 3147)
    "currencies",         # 6 FX BRL/CNY/INR/ZAR
    "us_processor_cash",  # 9 US processor cash oil/meal (AMS 3511), weekly
)

# The basket-grade blocks (B37 #534): each market-page block whose number is a
# basket v1 stratum, with that stratum. `app.markets.block_reads` derives the
# tables each one strikes on from its descriptor, and a test fails when one of
# them is written by a layer outside AVAILABILITY_BASKET. Since #512 the Gulf
# basis strikes over a named contract's Layer 11b close, and the cash legs
# (stratum 9, inside the CBOT crush block) do the same.
#
# Block 04 is basket-grade only there. Brazil's, Argentina's and Dalian's
# strike over the provider front month (`prices`), which basket v1 keeps out
# because it names no contract, so those spreads are not basket numbers.
# AgRural (stratum 3) renders only as Brazil's block-04 local leg, beside one
# of them: the leg reads a basket layer, the spread does not. Saying "leg
# available, spread withheld" is the calculation-availability vocabulary routed
# to A12 (#406), not a reason to put `prices` in the basket. Stratum 1 has no
# market block of its own (the board crush is its basket reader); stratum 8 is
# the origins page's landed row, not a market block.
AVAILABILITY_BASKET_BLOCKS: dict[tuple[str, str], int] = {
    ("dalian", "price"): 2,
    ("brazil", "price"): 3,
    ("argentina", "price"): 4,
    ("cbot", "basis"): 5,
    ("brazil", "currency"): 6,
    ("dalian", "currency"): 6,
    ("india", "currency"): 6,
    ("south_africa", "currency"): 6,
    ("cbot", "crush"): 7,  # also stratum 9: the AMS 3511 cash legs ride in this block
    ("dalian", "crush"): 7,
}

# The basket-grade blocks whose rendered numbers carry verifier locators
# (AL1 #640, spec #639 "Locator seam"). Every basket-grade section names its
# stratum (`data-verify-stratum`); only a block in this set also marks each
# number in it (`Block.verify_located`) — the FX rate cards
# (`data-verify-figure="fx-rate"`) and the price-leg cards
# (`data-verify-leg`). Dalian's price block is here because its CNY/MT home
# prints are the legs the CNY rate moves, and both its DCE blocks because
# stratum 2 grades them against DCE's own quotes (AL4 #643): block 01's legs
# and the crush's three named-month legs. Brazil's is stratum 3 itself, the
# two CEPEA indicators (AL5 #644); Argentina's because each MAGyP leg card is
# a stratum-4 number (AL6 #645). A locator finds an element and
# asserts nothing: the verifier reads value, unit and date from the visible
# text. Later strata tickets (#643–#650) grow this set until it covers
# AVAILABILITY_BASKET_BLOCKS; tests/test_verify_locators.py fails when a block
# here renders without its locators. A block outside the basket is located
# only when a registered census check reads it (owner, 2026-12-08): as its
# own stratum (VERIFY_OWN_STRATUM_BLOCKS below), or as the legs a located FX
# rate moves (AL8 #647).
VERIFY_LOCATED_BLOCKS: frozenset[tuple[str, str]] = frozenset({
    ("brazil", "currency"),
    ("dalian", "currency"),
    ("india", "currency"),
    ("south_africa", "currency"),
    ("dalian", "price"),
    ("dalian", "crush"),
    # AL7 #646: the Gulf basis (stratum 5 leg and basis, 1b board leg) and the
    # CBOT crush (1b bean leg, stratum 9 AMS 3511 cash rows).
    ("cbot", "basis"),
    ("cbot", "crush"),
    ("brazil", "price"),
    ("argentina", "price"),
    ("south_africa", "price"),
    # AL8 #647: not basket-grade (India strata stay out of v1), but its home
    # prints are the legs the located INR rate moves, which stratum 6 grades
    # on. south_africa/price above is also the ZAR rate's legs.
    ("india", "price"),
    # #784: the origins page's landed waterfall (section 03), not a market
    # block: every total row, computed or not, carries the stratum-8 locator.
    ("origins", "landed"),
})

# Located blocks outside the basket that a census check grades as its own
# stratum. The block renders that stratum (`data-verify-stratum`) like a
# basket-grade block, but its layer stays out of AVAILABILITY_BASKET, so it
# moves no availability or trial figure (owner, 2026-12-08). South Africa's
# soybean card is the stratum-10 JSE MTM (AL10 #650). The origins page's
# landed waterfall is stratum 8 (#784): a derived number, never in the basket.
VERIFY_OWN_STRATUM_BLOCKS: dict[tuple[str, str], int] = {
    ("south_africa", "price"): 10,
    ("origins", "landed"): 8,
}

# The public accuracy ledger page, accuracy.html (AL2 #641, spec #639). Its
# only input is the committed verification records; it never calls the
# verifier. Page thresholds are product thresholds, so they live here; the
# verifier's tolerances stay in verify/tolerances.json.
VERIFICATION_RECORDS_DIR = Path(__file__).resolve().parent / "verification" / "records"
# A ledger edition is weekly (spec #639, default V6), and the regime reads
# "lapsed" once the newest pass is older than 2 x that cadence (default V5-Q4).
ACCURACY_LEDGER_CADENCE_DAYS = 7
ACCURACY_LAPSE_CADENCES = 2
# The failure-rate bound counts sessions on a rolling 13 weeks (V5-Q7, V6-Q2).
ACCURACY_BOUND_WINDOW_DAYS = 91
ACCURACY_BOUND_CONFIDENCE = 0.95

# What a failed check triggers (AL13 #653, spec #639 "What a failure
# triggers"), decided from the committed records alone
# (app/verification_response.py). A printed number material-unexplained on
# this many consecutive passes is withheld until it re-verifies; a metadata
# fail withholds it on the next edition.
ACCURACY_WITHHOLD_AFTER_PASSES = 2
# The owner has this many business days (Mon-Fri; public holidays are not
# counted) to explain or fix an auto-filed accuracy-discrepancy issue.
ACCURACY_ISSUE_DEADLINE_BUSINESS_DAYS = 5
# The repository the auto-filed issues live in; the ledger links them from here.
GITHUB_REPO_URL = "https://github.com/philipbergman6-glitch/Mirror-Market"
# Where a withheld number lives: (market slug, stratum, series prefix, block id).
# A record's series is the verifier's visible label, so a stratum whose numbers
# ride in two blocks on one page is split by series prefix; "" matches every
# series. The first matching route wins. A withholding with no route (the
# origins page's strata 3u and 8 are not market blocks) is not applied and the
# site build says so as an ::error, never a blocked deploy.
# tests/test_verification_response.py pins every committed record's number to
# exactly one route.
VERIFY_WITHHOLD_ROUTES: tuple[tuple[str, str, str, str], ...] = (
    ("dalian", "2", "DCE crush ", "crush"),
    ("dalian", "2", "DCE Soybean ", "price"),
    ("dalian", "6", "", "currency"),
    ("dalian", "7", "", "crush"),
    ("brazil", "3", "", "price"),
    ("brazil", "6", "", "currency"),
    ("argentina", "4", "", "price"),
    # Stratum 1 (AL11 #651, the weekly human CME sitting): verify/cme_sitting.py's
    # series; the AMS 3511 cash panel sits inside the crush block.
    ("cbot", "1", "CBOT crush ", "crush"),
    ("cbot", "1", "CBOT cash panel ", "crush"),
    ("cbot", "1", "CBOT basis ", "basis"),
    ("cbot", "1b", "ZS · basis ", "basis"),
    ("cbot", "1b", "ZS · crush ", "crush"),
    ("cbot", "5", "", "basis"),
    ("cbot", "7", "", "crush"),
    ("cbot", "9", "", "crush"),
    ("india", "6", "", "currency"),
    ("south_africa", "6", "", "currency"),
    ("south_africa", "10", "", "price"),
)

# Scheduled-workflow inactivity clock (#6). GitHub disables a public repo's
# scheduled workflows after this many days with "no repository activity" — the
# July 2026 outage. Its docs never say whether the deploy's daily
# github-actions[bot] history commits count, so scripts/ci_inactivity_clock.py
# counts only non-bot commits and warns from the second number on, while every
# workflow is still alive to say so.
GITHUB_SCHEDULE_INACTIVITY_DAYS = 60
SCHEDULE_INACTIVITY_WARN_DAYS = 45
# The warning stays open this long before an all-active repo is read as
# evidence that something held the clock off. GitHub's disable is a background
# sweep, not a day-60 timer (July's landed ~day 61), so concluding at 60 would
# close the alarm the day before the schedules die.
SCHEDULE_INACTIVITY_CONCLUDE_DAYS = 75

# Source reliability record (B34 #520, requirements docs/plans/source-reliability-a19.md).
# The window the figures in manifest.json are computed over, in weekday CBOT
# sessions counted on layer_runs.session_date. A session is available for a
# layer if ANY of its runs graded available (owner decision 2026-11-25, #518;
# last-run-wins before); failed runs are counted per layer beside it.
RELIABILITY_WINDOW_SESSIONS = 30
# §4: a layer unavailable (same any-success session rule) on this many
# consecutive sessions is a dead source,
# relayed to the rolling `ci-dead-source` issue. Sessions, never runs: one
# morning's seven retries would otherwise call a blip dead.
DEAD_SOURCE_SESSIONS = 3
# The dead-check relay (AL15 #771, scripts/ci_dead_check.py) reuses that count
# for a verification number, but not consecutively: owner 2026-12-13 (#807) —
# `not checked` on DEAD_SOURCE_SESSIONS of its last DEAD_CHECK_WINDOW_SESSIONS
# sessions is dead, so a pass between outages (a cached copy, #811) no longer
# resets it. A layer's dead-source streak above stays consecutive.
DEAD_CHECK_WINDOW_SESSIONS = 5
# The A11 thresholds (§3 T1–T4). Pre-buyer and owner-revisable at A12, the
# same status as the basket. Reported in the manifest beside the figures they
# judge — never a pass/fail gate on a CI run (A9 bar: drift is reported, never
# paged).
RELIABILITY_T1_MAX_NO_RUN_GAP = 2          # longest tolerated run of sessions with no run at all
RELIABILITY_T2_MIN_AVAILABILITY_PCT = 90.0  # every basket layer
RELIABILITY_T3_MAX_STREAK_SESSIONS = 5      # every basket layer's longest unavailable streak
RELIABILITY_T4_MIN_SURFACED_PCT = 100.0     # all layers: failing runs named by that run's ci-alert
