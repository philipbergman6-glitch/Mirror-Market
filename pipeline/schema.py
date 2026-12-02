"""
SQL schema strings for Mirror Market database tables.

Contains all CREATE TABLE IF NOT EXISTS statements used by pipeline/store.py.
Each string is a named constant — no imports, no functions, just the SQL.
"""

# SQL schemas — explicit tables with PRIMARY KEY constraints
# ---------------------------------------------------------------------------
_CREATE_PRICES = """
CREATE TABLE IF NOT EXISTS prices (
    commodity   TEXT    NOT NULL,
    Date        TEXT    NOT NULL,
    Open        REAL,
    High        REAL,
    Low         REAL,
    Close       REAL,
    Volume      REAL,
    PRIMARY KEY (commodity, Date)
);
"""

_CREATE_ECONOMIC = """
CREATE TABLE IF NOT EXISTS economic (
    series_name TEXT    NOT NULL,
    Date        TEXT    NOT NULL,
    value       REAL,
    PRIMARY KEY (series_name, Date)
);
"""

# reference_period_desc is part of the key: monthly series (NASS crush)
# publish one row per month under the same short_desc/year, and the old
# 3-column key collapsed them to a single surviving month.
_CREATE_USDA = """
CREATE TABLE IF NOT EXISTS usda (
    stat_category           TEXT,
    year                    TEXT,
    short_desc              TEXT,
    Value                   TEXT,
    unit_desc               TEXT,
    state_name              TEXT,
    reference_period_desc   TEXT,
    PRIMARY KEY (stat_category, year, short_desc, reference_period_desc)
);
"""

_CREATE_COT = """
CREATE TABLE IF NOT EXISTS cot (
    commodity           TEXT    NOT NULL,
    Date                TEXT    NOT NULL,
    commercial_long     REAL,
    commercial_short    REAL,
    commercial_net      REAL,
    noncommercial_long  REAL,
    noncommercial_short REAL,
    noncommercial_net   REAL,
    total_open_interest REAL,
    PRIMARY KEY (commodity, Date)
);
"""

_CREATE_WEATHER = """
CREATE TABLE IF NOT EXISTS weather (
    region          TEXT    NOT NULL,
    Date            TEXT    NOT NULL,
    temp_max        REAL,
    temp_min        REAL,
    precipitation   REAL,
    is_forecast     INTEGER,
    basis           TEXT,
    PRIMARY KEY (region, Date)
);
"""

# River stage, Layers 27/28. Deliberately shaped like `weather`: one row per
# gauge per day, an is_forecast flag rather than a separate table, and the
# same (key, Date) upsert. `unit` is on the row because the two rivers are
# measured in different ones (feet on the Mississippi, metres on the Paraná)
# and nothing downstream may assume either — this is the one series here that
# is not a price and never passes through to_usd_mt. `attribution` is stored
# rather than resolved at display time, for the reason ocean_freight_rates
# stores it: two providers render side by side and an unattributed row credits
# both to the same author.
_CREATE_RIVER_LEVELS = """
CREATE TABLE IF NOT EXISTS river_levels (
    gauge       TEXT    NOT NULL,
    Date        TEXT    NOT NULL,
    stage       REAL,
    unit        TEXT    NOT NULL,
    is_forecast INTEGER,
    source      TEXT,
    attribution TEXT,
    PRIMARY KEY (gauge, Date)
);
"""

_CREATE_PSD = """
CREATE TABLE IF NOT EXISTS psd (
    commodity   TEXT    NOT NULL,
    country     TEXT    NOT NULL,
    year        INTEGER NOT NULL,
    attribute   TEXT    NOT NULL,
    value       REAL,
    unit        TEXT,
    PRIMARY KEY (commodity, country, year, attribute)
);
"""

_CREATE_CURRENCIES = """
CREATE TABLE IF NOT EXISTS currencies (
    pair    TEXT    NOT NULL,
    Date    TEXT    NOT NULL,
    Open    REAL,
    High    REAL,
    Low     REAL,
    Close   REAL,
    PRIMARY KEY (pair, Date)
);
"""

_CREATE_WORLDBANK = """
CREATE TABLE IF NOT EXISTS worldbank_prices (
    commodity   TEXT    NOT NULL,
    Date        TEXT    NOT NULL,
    price       REAL,
    unit        TEXT,
    PRIMARY KEY (commodity, Date)
);
"""

_CREATE_EC_OILSEED_PRICES = """
CREATE TABLE IF NOT EXISTS ec_oilseed_prices (
    series      TEXT    NOT NULL,
    Date        TEXT    NOT NULL,
    price_usd   REAL,
    price_eur   REAL,
    cadence     TEXT,
    quote_kind  TEXT,
    PRIMARY KEY (series, Date)
);
"""

# Layer 31 — MDIC Comex Stat monthly exports (#351). Raw published figures:
# net kg and FOB USD exactly as MDIC prints them; tonnes and the customs unit
# value are derived at read time (pipeline/units.py), never stored.
_CREATE_BRAZIL_EXPORTS = """
CREATE TABLE IF NOT EXISTS brazil_exports (
    month_end   TEXT    NOT NULL,
    ncm         TEXT    NOT NULL,
    product     TEXT    NOT NULL,
    country     TEXT    NOT NULL,
    state       TEXT    NOT NULL,
    kg          INTEGER NOT NULL,
    fob_usd     INTEGER NOT NULL,
    qty_stat    INTEGER,
    PRIMARY KEY (month_end, ncm, country, state)
);
"""

# Layer 38 — ANEC weekly Brazil port shipments by port (#707). One row per
# printed cell per issue: tonnes for one port, commodity and Sunday–Saturday
# window, ``basis`` 'shipped' (last week) or 'scheduled' (the line-up for the
# current week), as printed by one article. A blank cell has no row — never
# a 0. Keyed on the article too: ANEC's compilations re-print weeks a weekly
# article already carried, and both issues are kept — each article's rows,
# with its sitemap lastmod, are what let the next run skip its unchanged PDF
# (fetchers/anec.py). Readers draw the newer issue of each window
# (app.block_builders._port_flow_cells).
_CREATE_BRAZIL_PORT_FLOWS = """
CREATE TABLE IF NOT EXISTS brazil_port_flows (
    week_start      TEXT    NOT NULL,
    week_end        TEXT    NOT NULL,
    basis           TEXT    NOT NULL CHECK (basis IN ('shipped', 'scheduled')),
    port            TEXT    NOT NULL,
    commodity       TEXT    NOT NULL,
    mt              INTEGER NOT NULL,
    report_year     INTEGER NOT NULL,
    report_week     INTEGER NOT NULL,
    article_url     TEXT    NOT NULL,
    article_lastmod TEXT    NOT NULL,
    pdf_url         TEXT    NOT NULL,
    pdf_sha256      TEXT    NOT NULL,
    PRIMARY KEY (week_start, basis, port, commodity, article_url)
);
"""

# Layer 38, its forecast half: ANEC's monthly export projection (the starred
# month of "Monthly shipments YYYY" — "*Monthly total based on shipment
# schedule": shipped so far plus the line-up). A forecast, so its own table,
# never a row of brazil_port_flows. One row per printed cell per issue per
# article: each issue revises the month, and every revision is kept (keyed
# on report_year/report_week). ``lineup_start``/``lineup_end`` are the issue's
# line-up week, read off the same issue's port table. A blank cell has no
# row, never a 0. Article-replaced like brazil_port_flows; readers draw the
# newest issue of each month (app.block_builders._export_projection).
_CREATE_BRAZIL_EXPORT_PROJECTIONS = """
CREATE TABLE IF NOT EXISTS brazil_export_projections (
    month           TEXT    NOT NULL,
    commodity       TEXT    NOT NULL,
    mt              INTEGER NOT NULL CHECK (mt >= 0),
    report_year     INTEGER NOT NULL,
    report_week     INTEGER NOT NULL,
    lineup_start    TEXT    NOT NULL,
    lineup_end      TEXT    NOT NULL,
    article_url     TEXT    NOT NULL,
    article_lastmod TEXT    NOT NULL,
    pdf_url         TEXT    NOT NULL,
    pdf_sha256      TEXT    NOT NULL,
    PRIMARY KEY (month, commodity, report_year, report_week, article_url)
);
"""

# Layer 38, ANEC's shipped month totals: the months before the starred one
# on the same "Monthly shipments YYYY" page — realised, as Cargonave's line-up
# data closes them. Every issue reprints the year and revises it (July/2026
# soy 12,040,279 → 12,108,521 at week 35), so every issue's figure is kept,
# keyed like the projections. A printed "-" is ANEC's zero (stored 0); a blank
# cell has no row. Never a projection: those live in their own table above.
_CREATE_BRAZIL_MONTHLY_SHIPMENTS = """
CREATE TABLE IF NOT EXISTS brazil_monthly_shipments (
    month           TEXT    NOT NULL,
    commodity       TEXT    NOT NULL,
    mt              INTEGER NOT NULL CHECK (mt >= 0),
    report_year     INTEGER NOT NULL,
    report_week     INTEGER NOT NULL,
    article_url     TEXT    NOT NULL,
    article_lastmod TEXT    NOT NULL,
    pdf_url         TEXT    NOT NULL,
    pdf_sha256      TEXT    NOT NULL,
    PRIMARY KEY (month, commodity, report_year, report_week, article_url)
);
"""

# Layer 39 — USDA NASS Fats & Oils, the US soybean table (#708). Every US
# crusher, never NOPA. Values as printed: short tons and thousand lb (the
# `unit` key, pipeline/units.py). `value` is NULL only where NASS printed
# "(D)" — withheld to avoid disclosing individual operations — and then
# `withheld` is 1; a withheld cell is never a zero. `release_date` is the
# release the value was last read from: a later release repeating the month
# overwrites it, which is how a revision lands.
_CREATE_NASS_FATS_OILS = """
CREATE TABLE IF NOT EXISTS nass_fats_oils (
    month_end    TEXT    NOT NULL,
    item         TEXT    NOT NULL,
    value        REAL,
    withheld     INTEGER NOT NULL CHECK (withheld IN (0, 1)),
    unit         TEXT    NOT NULL,
    release_date TEXT    NOT NULL,
    PRIMARY KEY (month_end, item),
    CHECK ((value IS NULL) = (withheld = 1))
);
"""

# Layer 32 — SEA India weekly comparative rates (#72). One row per series per
# sheet date, in the unit the sheet's section heading states (USD/MT or
# INR/MT). Exported to data/history/ while config.SEA_PUBLISH is True
# (owner decision 2026-10-21).
_CREATE_SEA_INDIA_RATES = """
CREATE TABLE IF NOT EXISTS sea_india_rates (
    Date    TEXT NOT NULL,
    series  TEXT NOT NULL,
    value   REAL NOT NULL,
    unit    TEXT NOT NULL,
    PRIMARY KEY (Date, series)
);
"""

# Layer 33 — SOPA all-India state-wise soybean crop estimate. A *reading
# series*: SOPA overwrites its page in place when it revises a kharif, so
# every run's reading is kept under the day it was read, keyed
# (crop_year, state, fetched_date). The all-India total is stored as the
# state config.SOPA_ALL_INDIA. Units are lakh ha / kg/ha / lakh t, proven by
# the parser on every row. Exported to data/history/ while
# config.SOPA_PUBLISH is True (owner decision 2026-10-21), so the revision
# path accumulates on CI too.
_CREATE_SOPA_CROP_ESTIMATES = """
CREATE TABLE IF NOT EXISTS sopa_crop_estimates (
    crop_year          INTEGER NOT NULL,   -- kharif year, as SOPA labels it
    state              TEXT NOT NULL,      -- state name, or the all-India total
    fetched_date       TEXT NOT NULL,      -- ISO date the page was read (IST)
    area_lakh_ha       REAL NOT NULL,
    yield_kg_ha        REAL NOT NULL,
    production_lakh_t  REAL NOT NULL,
    PRIMARY KEY (crop_year, state, fetched_date)
);
"""

# Layers 34/35 — tropical-cyclone forecasts, NOAA NHC and JTWC (S2 #374,
# docs/specs/cyclone-hazard-flags.md §3.2). Times are UTC ISO-8601 text, winds
# knots, radii nautical miles, exactly as the agencies publish; nothing here is
# a price. One row per source per run that the source answered — `0` storms
# listed is a real answer ("asked, none active"), which a clear reading of a
# port depends on.
_CREATE_CYCLONE_SOURCE_STATUS = """
CREATE TABLE IF NOT EXISTS cyclone_source_status (
    source              TEXT    NOT NULL,
    Date                TEXT    NOT NULL,
    checked_at          TEXT    NOT NULL,
    storms_listed       INTEGER NOT NULL,
    storms_parsed       INTEGER NOT NULL,
    products_absent     INTEGER NOT NULL,
    index_last_modified TEXT,
    attribution         TEXT    NOT NULL,
    PRIMARY KEY (source, Date)
);
"""

# One row per storm per advisory read. The five position/wind/time columns are
# nullable only because a JTWC storm whose product answered 403 has no track
# to read (track_state = 'absent', NULL = never learned); save_cyclone_frame
# refuses a NULL in any of them on an 'ok' row. `synoptic_at` is the time the
# forecast hours count from — up to ~3 h before `issued_at` (NHC's tau 12 is
# valid at synoptic + 12 h) — so an absolute time is never struck off the
# issue clock.
_CREATE_CYCLONE_STORMS = """
CREATE TABLE IF NOT EXISTS cyclone_storms (
    source          TEXT    NOT NULL,
    storm_id        TEXT    NOT NULL,
    issued_at       TEXT    NOT NULL,
    synoptic_at     TEXT,
    checked_at      TEXT    NOT NULL,
    basin_prefix    TEXT    NOT NULL,
    storm_number    INTEGER NOT NULL,
    season          INTEGER NOT NULL,
    name            TEXT,
    classification  TEXT,
    advisory        TEXT,
    lat             REAL,
    lon             REAL,
    vmax_kt         INTEGER,
    max_tau_h       INTEGER,
    track_state     TEXT    NOT NULL,
    attribution     TEXT    NOT NULL,
    PRIMARY KEY (source, storm_id, issued_at)
);
"""

# The forecast track of each source's latest read only — window-replaced per
# source on every save, so an answer of "no storms" clears yesterday's tracks.
# NULL radius = the agency published no radius for that band at that hour
# (NHC 64 kt beyond 72 h; any band above the storm's wind); 0 = published as
# zero (invariant 2).
_CREATE_CYCLONE_TRACK_POINTS = """
CREATE TABLE IF NOT EXISTS cyclone_track_points (
    source      TEXT    NOT NULL,
    storm_id    TEXT    NOT NULL,
    issued_at   TEXT    NOT NULL,
    tau_h       INTEGER NOT NULL,
    lat         REAL    NOT NULL,
    lon         REAL    NOT NULL,
    vmax_kt     INTEGER NOT NULL,
    r34_ne      REAL,
    r34_se      REAL,
    r34_sw      REAL,
    r34_nw      REAL,
    r50_ne      REAL,
    r50_se      REAL,
    r50_sw      REAL,
    r50_nw      REAL,
    r64_ne      REAL,
    r64_se      REAL,
    r64_sw      REAL,
    r64_nw      REAL,
    is_forecast INTEGER NOT NULL,
    PRIMARY KEY (source, storm_id, issued_at, tau_h)
);
"""

# What the site published (spec §3.2 / §7.4): one row per place in `flag` or
# `watch` per generated edition, written by the site generator — never by a
# fetcher. The registry coordinates are frozen into the row so a later edit to
# config.PLACES cannot rewrite what was said; `legs` is every ledger leg that
# carried the chip that day. A published flag is a function of that day's
# advisory and that day's registry, so it is history (pipeline.history).
_CREATE_HAZARD_FLAGS = """
CREATE TABLE IF NOT EXISTS hazard_flags (
    run_date            TEXT    NOT NULL,
    place_id            TEXT    NOT NULL,
    source              TEXT    NOT NULL,
    storm_id            TEXT    NOT NULL,
    state               TEXT    NOT NULL,
    severity            TEXT    NOT NULL,
    band_kt             INTEGER,
    storm_name          TEXT,
    advisory            TEXT,
    issued_at           TEXT,
    first_arrival_tau_h INTEGER,
    first_arrival_at    TEXT,
    closest_km          INTEGER NOT NULL,
    closest_tau_h       INTEGER NOT NULL,
    place_lat           REAL    NOT NULL,
    place_lon           REAL    NOT NULL,
    legs                TEXT    NOT NULL,
    PRIMARY KEY (run_date, place_id, source, storm_id)
);
"""

_CREATE_DCE_FUTURES = """
CREATE TABLE IF NOT EXISTS dce_futures (
    commodity       TEXT NOT NULL,
    Date            TEXT NOT NULL,
    Open            REAL,
    High            REAL,
    Low             REAL,
    Close           REAL,
    Volume          REAL,
    Open_Interest   REAL,
    Settle          REAL,
    PRIMARY KEY (commodity, Date)
);
"""

_CREATE_DCE_CONTRACT_BARS = """
CREATE TABLE IF NOT EXISTS dce_contract_bars (
    commodity       TEXT NOT NULL,
    contract        TEXT NOT NULL,
    delivery_month  TEXT NOT NULL,
    Date            TEXT NOT NULL,
    Open            REAL,
    High            REAL,
    Low             REAL,
    Close           REAL NOT NULL,
    Volume          REAL,
    Open_Interest   REAL,
    Settle          REAL,
    PRIMARY KEY (contract, Date)
);
"""
# Layer 9, B29 #503: the Dalian crush legs as named delivery months ("B2611"),
# one row per (contract, session). `dce_futures` holds the continuous B0/Y0/M0
# series, whose legs roll on different days — a crush needs the month. Volume
# NULL is "Sina gave none", never zero, and does not prove a trade. Not in
# data/history/: Sina serves an expired contract's whole life (B2603 still
# served 2026-10-18), so the table self-heals on re-fetch.

_CREATE_CROP_PROGRESS = """
CREATE TABLE IF NOT EXISTS crop_progress (
    commodity       TEXT    NOT NULL,
    week_ending     TEXT    NOT NULL,
    year            TEXT,
    short_desc      TEXT    NOT NULL,
    Value           TEXT,
    unit_desc       TEXT,
    stat_category   TEXT,
    PRIMARY KEY (commodity, week_ending, short_desc)
);
"""

_CREATE_EXPORT_SALES = """
CREATE TABLE IF NOT EXISTS export_sales (
    commodity           TEXT    NOT NULL,
    week_ending         TEXT    NOT NULL,
    country             TEXT    NOT NULL,
    net_sales           REAL,
    weekly_exports      REAL,
    accumulated_exports REAL,
    outstanding_sales   REAL,
    unit                TEXT,
    PRIMARY KEY (commodity, week_ending, country)
);
"""

# fetched_date is part of the key: each pipeline run stores that day's full
# curve, so term-structure history accumulates instead of being overwritten.
# Readers wanting "the current curve" filter to the latest fetched_date
# (see pipeline/query.read_forward_curve).
#
# observation_date is the session every leg of that curve was observed on —
# the date a trader reads the structure at. fetched_date is only when the
# pipeline ran (they differ whenever the run lands before settlement, or on
# a holiday). Legacy rows predating the column are NULL.
_CREATE_FORWARD_CURVE = """
CREATE TABLE IF NOT EXISTS forward_curve (
    commodity        TEXT    NOT NULL,
    contract_month   TEXT    NOT NULL,
    label            TEXT,
    ticker           TEXT,
    close            REAL,
    observation_date TEXT,
    volume           REAL,
    open_interest    REAL,
    fetched_date     TEXT    NOT NULL,
    PRIMARY KEY (commodity, contract_month, fetched_date)
);
"""
# volume is per-contract and the provider publishes it; open_interest is
# published by no source this project ingests and is therefore always NULL.
# The column exists so an authoritative provider can fill it without a
# migration, and so consumers can distinguish "never learned" (NULL) from
# "none" (0) — which is the difference the whole Phase 3 workstation refuses
# to blur.

_CREATE_CONTRACT_BARS = """
CREATE TABLE IF NOT EXISTS contract_bars (
    commodity        TEXT    NOT NULL,
    ticker           TEXT    NOT NULL,
    contract_month   TEXT    NOT NULL,
    Date             TEXT    NOT NULL,
    Open             REAL,
    High             REAL,
    Low              REAL,
    Close            REAL    NOT NULL,
    Volume           REAL,
    fetched_date     TEXT    NOT NULL,
    PRIMARY KEY (ticker, Date)
);
"""
# Layer 11b: one row per (named contract, session). Close is NOT NULL — a
# bar with no close is not a session this contract priced, and the cleaner
# drops it by name. Volume NULL means "the provider gave none", never zero.
# Open/High/Low are nullable as a trio for the workstation's candlestick
# chart (#332): the cleaner keeps all three or none — a partial candle
# would be an invented one. Expired contracts' rows survive only because
# this table round-trips through data/history/ — Yahoo delists old symbols
# on no published schedule, so a row lost here is unrecoverable (A4, #301).

_CREATE_WASDE = """
CREATE TABLE IF NOT EXISTS wasde (
    commodity       TEXT NOT NULL,
    year            TEXT NOT NULL,
    attribute       TEXT NOT NULL,
    value           REAL,
    unit            TEXT,
    reference_period TEXT,
    PRIMARY KEY (commodity, year, attribute, reference_period)
);
"""

_CREATE_INSPECTIONS = """
CREATE TABLE IF NOT EXISTS inspections (
    commodity       TEXT NOT NULL,
    week_ending     TEXT NOT NULL,
    inspections_mt  REAL,
    PRIMARY KEY (commodity, week_ending)
);
"""

_CREATE_INSPECTION_PORT_FLOWS = """
CREATE TABLE IF NOT EXISTS inspection_port_flows (
    week_ending     TEXT NOT NULL,
    region          TEXT NOT NULL,
    port_area       TEXT NOT NULL,
    commodity       TEXT NOT NULL,
    inspections_mt  REAL,
    PRIMARY KEY (week_ending, region, port_area, commodity)
);
"""

_CREATE_INSPECTION_DESTINATIONS = """
CREATE TABLE IF NOT EXISTS inspection_destinations (
    week_ending     TEXT NOT NULL,
    region          TEXT NOT NULL,
    country         TEXT NOT NULL,
    commodity       TEXT NOT NULL,
    inspections_mt  REAL,
    PRIMARY KEY (week_ending, region, country, commodity)
);
"""

_CREATE_ARGENTINA_FOB = """
CREATE TABLE IF NOT EXISTS argentina_fob (
    date          TEXT NOT NULL,
    product       TEXT NOT NULL,
    position      TEXT NOT NULL,
    ship_from     TEXT NOT NULL,
    ship_to       TEXT NOT NULL,
    price_usd_mt  REAL,
    PRIMARY KEY (date, position, ship_from, ship_to)
);
"""
# The key is the whole shipment band (B40 #541): MAGyP prints one price per
# (position, ship_from, ship_to), and two bands sharing a start month on one
# day (2026-09 and 2026-09..2026-10) are two prices, not a revision. ship_to
# is NOT NULL because a NULL key part never matches itself — INSERT OR
# REPLACE would duplicate instead of replace. store._migrate_argentina_fob_pk
# rebuilds an older table onto this key.

_CREATE_GULF_BIDS = """
CREATE TABLE IF NOT EXISTS gulf_bids (
    report_date   TEXT NOT NULL,
    commodity     TEXT NOT NULL,
    location      TEXT NOT NULL,
    delivery      TEXT NOT NULL,
    sale_type     TEXT,
    basis_low     REAL,
    basis_high    REAL,
    futures_month INTEGER,
    futures_month_high INTEGER,
    basis_change  TEXT,
    price_change  TEXT,
    price_low     REAL,
    price_high    REAL,
    average       REAL,
    year_ago      REAL,
    freight       TEXT,
    PRIMARY KEY (report_date, commodity, location, delivery)
);
"""

# Layer 30 (#352). One row per (week, location, freight, transport mode) —
# unique across the whole AMS 3511 archive, and each is its own series: FOB
# and delivered, truck and rail, are never pooled. Native units, named per row
# (`price_unit`, `basis_unit`), because the oil basis is in points under a
# "cents/lb" label at source and a reader must not have to know that.
# Futures months are nullable on purpose: AMS sometimes prints a basis with
# only one leg's contract, and the other is never learned, not borrowed.
_CREATE_US_PROCESSOR_CASH = """
CREATE TABLE IF NOT EXISTS us_processor_cash (
    week_end            TEXT NOT NULL,
    commodity           TEXT NOT NULL,
    location            TEXT NOT NULL,
    freight             TEXT NOT NULL,
    trans_mode          TEXT NOT NULL,
    week_start          TEXT NOT NULL,
    published_at        TEXT,
    sale_type           TEXT,
    protein             TEXT,
    price_low           REAL,
    price_high          REAL,
    price_avg           REAL,
    price_unit          TEXT NOT NULL,
    basis_low           REAL,
    basis_high          REAL,
    basis_unit          TEXT,
    futures_month_low   INTEGER,
    futures_month_high  INTEGER,
    cadence             TEXT,
    quote_kind          TEXT,
    PRIMARY KEY (week_end, commodity, location, freight, trans_mode)
);
"""

_CREATE_EIA_ENERGY = """
CREATE TABLE IF NOT EXISTS eia_energy (
    series_name TEXT NOT NULL,
    Date        TEXT NOT NULL,
    value       REAL,
    unit        TEXT,
    PRIMARY KEY (series_name, Date)
);
"""

# Layer 29 — EPA RFS. Three tables because the three keys answer three
# questions on three grains (production month, transfer week, compliance
# year). A RIN price is USD per RIN, never USD/MT — the unit column says so on
# every row rather than leaving it to a reader's assumption.
_CREATE_RIN_GENERATION = """
CREATE TABLE IF NOT EXISTS rin_generation (
    d_code           TEXT NOT NULL,
    Date             TEXT NOT NULL,
    rins             REAL,
    batch_volume_gal REAL,
    preliminary      INTEGER NOT NULL,
    attribution      TEXT,
    PRIMARY KEY (d_code, Date)
);
"""

_CREATE_RIN_PRICES = """
CREATE TABLE IF NOT EXISTS rin_prices (
    d_code            TEXT NOT NULL,
    Date              TEXT NOT NULL,
    price_usd_per_rin REAL,
    rins_in_average   REAL,
    unit              TEXT NOT NULL,
    attribution       TEXT,
    PRIMARY KEY (d_code, Date)
);
"""

_CREATE_RFS_RVO = """
CREATE TABLE IF NOT EXISTS rfs_rvo (
    compliance_year       INTEGER NOT NULL,
    category              TEXT NOT NULL,
    base_rins             REAL,
    sre_reallocation_rins REAL,
    total_rins            REAL,
    epa_reported_rins     REAL,
    unit                  TEXT NOT NULL,
    rule_status           TEXT NOT NULL,
    rule_citation         TEXT NOT NULL,
    rule_published        TEXT,
    rule_effective        TEXT,
    attribution           TEXT,
    PRIMARY KEY (compliance_year, category)
);
"""

_CREATE_BRAZIL_ESTIMATES = """
CREATE TABLE IF NOT EXISTS brazil_estimates (
    source      TEXT NOT NULL,
    commodity   TEXT NOT NULL,
    crop_year   TEXT NOT NULL,
    attribute   TEXT NOT NULL,
    value       REAL,
    unit        TEXT,
    report_date TEXT,
    PRIMARY KEY (source, commodity, crop_year, attribute, report_date)
);
"""

_CREATE_INDIA_DOMESTIC = """
CREATE TABLE IF NOT EXISTS india_domestic_prices (
    Date        TEXT NOT NULL,
    commodity   TEXT NOT NULL,
    Open        REAL,
    High        REAL,
    Low         REAL,
    Close       REAL,
    Volume      REAL,
    unit        TEXT,
    arrivals_mt REAL,
    filling     INTEGER,
    PRIMARY KEY (Date, commodity)
);
"""

_CREATE_BRAZIL_SPOT = """
CREATE TABLE IF NOT EXISTS brazil_spot_prices (
    Date        TEXT NOT NULL,
    commodity   TEXT NOT NULL,
    price_brl   REAL,
    unit        TEXT,
    PRIMARY KEY (Date, commodity)
);
"""

# SAGIS weekly producer deliveries (Layer 23). Keyed by season + week
# number rather than by week_end: SAGIS's own comparison columns are built
# on week *number* ("The beginning and end dates of a week are therefore not
# the same for each year"), and a season's week 1 can start in either
# February or March. week_end is carried alongside as the observation date
# the recency gate and every chart read from.
_CREATE_SAGIS_DELIVERIES = """
CREATE TABLE IF NOT EXISTS sagis_deliveries (
    commodity       TEXT NOT NULL,
    season_year     INTEGER NOT NULL,   -- start year of the Mar-Feb season
    week_number     INTEGER NOT NULL,   -- 1..52 within that season
    week_end        TEXT NOT NULL,      -- ISO date of the week's last day
    season_status   TEXT,               -- 'Active' | 'Final'
    first_published REAL,               -- tonnage as first reported
    adjustments     REAL,               -- later revisions (signed)
    week_total      REAL,               -- first_published + adjustments
    unit            TEXT,
    PRIMARY KEY (commodity, season_year, week_number)
);
"""

# SAGIS monthly soybean supply & demand (Layer 24). Keyed by season +
# position-in-season for the same reason Layer 23 is keyed by week number:
# the source frames every comparison inside a March–February marketing
# season, and month_number 1 is always March. month_end carries the calendar
# date the recency gate and every chart read from.
#
# Only components are stored. The section totals the report prints —
# (b) Acquisition, (c) Utilisation, (e) Sundries — are sums of columns below
# and are re-derived at read time, which is also what makes the fetcher's
# balance check possible. `report_month` is the SMD-MMYYYY vintage that
# produced the row: SAGIS revises months for a year or more, so a row's
# numbers and the report they came from are two different facts.
_CREATE_SAGIS_SUPPLY_DEMAND = """
CREATE TABLE IF NOT EXISTS sagis_supply_demand (
    commodity                 TEXT NOT NULL,
    season_year               INTEGER NOT NULL,  -- start year of the Mar-Feb season
    month_number              INTEGER NOT NULL,  -- 1..12, 1 = March
    month_end                 TEXT NOT NULL,     -- ISO last day of the month
    report_month              TEXT,              -- ISO first-of-month of the SMD vintage
    opening_stock             REAL,
    deliveries                REAL,              -- direct from farms
    imports                   REAL,              -- destined for RSA
    processed_total           REAL,              -- commercial use, incl. export equivalent
    processed_human           REAL,
    processed_feed            REAL,
    processed_oil_oilcake     REAL,              -- SA crush volume
    withdrawn_by_producers    REAL,
    released_to_end_consumers REAL,
    seed_for_planting         REAL,
    exports_whole             REAL,              -- whole beans
    exports_border_posts      REAL,
    exports_harbours          REAL,
    sundries_net_dispatches   REAL,              -- signed
    sundries_surplus_deficit  REAL,              -- signed
    unutilised_stock          REAL,              -- closing stock
    stock_storers_traders     REAL,
    stock_processors          REAL,
    products_exported         REAL,              -- soybean equivalent of products
    products_exported_africa  REAL,
    products_exported_other   REAL,
    unit                      TEXT,
    PRIMARY KEY (commodity, season_year, month_number)
);
"""

# CEC South Africa official crop estimates (Layer 25). A *revision series*,
# not a current-value table: the committee re-forecasts the same season nine
# times and the CELC then finalises it, so every release is kept and keyed by
# (commodity, season_year, release_date). Overwriting to one current estimate
# would throw away the month-on-month path, which is the whole point of the
# layer — USDA's PSD carries the same final number (#204).
#
# season_year is the CEC's own calendar-year convention: 2026 is the crop
# harvested in 2026, i.e. the 2025/26 production season. area_ha and
# production_t are the two components; yield is derived at read time, never
# stored. production_t is NULL where a release carries no production number
# at all — January's preliminary area estimate and October's intentions to
# plant are area-only, which is different from a production of zero.
_CREATE_CEC_ESTIMATES = """
CREATE TABLE IF NOT EXISTS cec_estimates (
    commodity      TEXT NOT NULL,
    season_year    INTEGER NOT NULL,   -- calendar year of the harvest
    release_date   TEXT NOT NULL,      -- ISO date printed on the release
    estimate_kind  TEXT NOT NULL,      -- intentions | preliminary_area |
                                       -- forecast | final_estimate | final_crop
    forecast_seq   INTEGER,            -- 1..9 for forecasts, else NULL
    forecast_label TEXT,               -- the release's own wording
    area_ha        REAL,
    production_t   REAL,               -- NULL on area-only releases
    unit           TEXT,
    source_url     TEXT,
    PRIMARY KEY (commodity, season_year, release_date)
);
"""

_CREATE_NIGERIA_SPOT = """
CREATE TABLE IF NOT EXISTS nigeria_spot_prices (
    Date        TEXT NOT NULL,
    commodity   TEXT NOT NULL,
    price_ngn   REAL,                       -- NGN/MT (feed publishes NGN/kg)
    unit        TEXT,
    PRIMARY KEY (Date, commodity)
);
"""

# Layer 37 — Euronext MATIF rapeseed (ECO) delayed trades, one row per
# finished Paris session per delivery month. Exported to data/history/ while
# config.MATIF_PUBLISH is True (owner decision 2026-12-01). Every
# price is an on-book trade statistic in EUR/t — `last` is the last on-book
# print, never the daily settlement (quote_kind = board_last_traded).
_CREATE_MATIF_FUTURES = """
CREATE TABLE IF NOT EXISTS matif_futures (
    Date             TEXT NOT NULL,            -- Paris session date
    contract_month   TEXT NOT NULL,            -- delivery month, YYYY-MM (Feb/May/Aug/Nov)
    isin             TEXT NOT NULL,
    firds_name       TEXT NOT NULL,            -- ESMA FIRDS gnr_full_name, verbatim
    expiry_date      TEXT,                     -- FIRDS drv_expiry_date (last trading day)
    open             REAL,                     -- first on-book print
    high             REAL,
    low              REAL,
    last             REAL,                     -- last on-book print — NOT the DSP
    vwap             REAL,                     -- on-book, whole session
    lots             REAL,                     -- on-book lots (50 t each)
    trade_count      INTEGER,
    last_trade_at    TEXT,                     -- UTC stamp of the last on-book print
    off_book_trades  INTEGER,                  -- counted, never priced
    off_book_lots    REAL,
    cancelled_trades INTEGER,                  -- trade ids dropped for CANC/AMND
    currency         TEXT NOT NULL DEFAULT 'EUR',
    unit             TEXT NOT NULL DEFAULT 'EUR/t',
    quote_kind       TEXT NOT NULL DEFAULT 'board_last_traded',
    PRIMARY KEY (Date, contract_month)
);
"""

_CREATE_SAFEX = """
CREATE TABLE IF NOT EXISTS safex_prices (
    Date        TEXT NOT NULL,
    commodity   TEXT NOT NULL,
    Close       REAL,
    Volume      REAL,
    unit        TEXT,
    contract    TEXT,                       -- JSE MMMYY code, e.g. 'AUG26'
    PRIMARY KEY (Date, commodity)
);
"""

# Layer 18b — the JSE's own daily MTM file (#706). Every listed month of the
# domestic soybean and sunflower seed contracts, ZAR/MT. `mtm` is the JSE's
# mark-to-market — never called a settlement (quote_kind = board_mtm). High,
# low, bid and offer are NULL where the file prints 0.00 (no trade / no quote).
_CREATE_JSE_MTM_CURVE = """
CREATE TABLE IF NOT EXISTS jse_mtm_curve (
    Date            TEXT NOT NULL,              -- session named by the file's own header
    commodity       TEXT NOT NULL,              -- 'Soybean (SAFEX)' / 'Sunflower (SAFEX)'
    contract        TEXT NOT NULL,              -- JSE MMMYY code, e.g. 'MAR27'
    contract_month  TEXT NOT NULL,              -- delivery month, YYYY-MM
    mtm             REAL NOT NULL,              -- the JSE MTM, ZAR/MT
    change          REAL,                       -- MTM change on the previous session
    bid             REAL,                       -- closing bid
    offer           REAL,                       -- closing offer
    high            REAL,
    low             REAL,
    volume          REAL NOT NULL,              -- contracts traded; 0 = untraded month
    open_interest   REAL NOT NULL,
    headline        INTEGER NOT NULL DEFAULT 0, -- 1 = the largest-open-interest month
    unit            TEXT NOT NULL DEFAULT 'ZAR/MT',
    quote_kind      TEXT NOT NULL DEFAULT 'board_mtm',
    section         TEXT NOT NULL,              -- the file's own section title the row was read under
    PRIMARY KEY (Date, commodity, contract)
);
"""

# The headline month per commodity per session — the row the South Africa
# price block reads (one row per Date and key, like every price source).
_CREATE_JSE_MTM_PRICES = """
CREATE TABLE IF NOT EXISTS jse_mtm_prices (
    Date            TEXT NOT NULL,
    commodity       TEXT NOT NULL,
    Close           REAL NOT NULL,              -- the headline month's JSE MTM, ZAR/MT
    Volume          REAL NOT NULL,
    open_interest   REAL NOT NULL,
    contract        TEXT NOT NULL,              -- JSE MMMYY code of the headline month
    unit            TEXT NOT NULL DEFAULT 'ZAR/MT',
    quote_kind      TEXT NOT NULL DEFAULT 'board_mtm',
    PRIMARY KEY (Date, commodity)
);
"""

_CREATE_DATA_FRESHNESS = """
CREATE TABLE IF NOT EXISTS data_freshness (
    layer_name      TEXT    NOT NULL PRIMARY KEY,
    last_success    TEXT,                              -- null if never succeeded
    last_attempt    TEXT,                              -- timestamp of most recent run
    rows_fetched    INTEGER,
    status          TEXT    NOT NULL DEFAULT 'success', -- run-state classification
    -- Key coverage (#182). NULL = never learned (transport failure, or a
    -- layer with no key catalog); 0 = asked and got nothing back.
    keys_returned   INTEGER,
    keys_expected   INTEGER,
    -- Latency instrumentation. last_attempt above is written after the save
    -- and so answers "when did this layer finish", which is three questions
    -- collapsed into one: it cannot say how long the fetch took, nor how
    -- much of the number's age was the provider's doing rather than our
    -- schedule's. These four separate them (see latency/domain.py).
    -- observed_at is the newest observation DATE the run received, which for
    -- most sources is all there is; latency/domain.py turns it into an
    -- instant using the layer's declared venue close, and refuses to where
    -- no such hour is known.
    observed_at         TEXT,
    fetch_started_at    TEXT,
    fetch_completed_at  TEXT,
    stored_at           TEXT
);
"""

_CREATE_LAYER_PARTIAL_STREAK = """
CREATE TABLE IF NOT EXISTS layer_partial_streak (
    -- How many consecutive runs a layer has graded 'usable_partial' (A3 #300
    -- §6). Written by save_freshness on EVERY freshness write: a partial run
    -- increments, any other status deletes the row, so the count can only
    -- describe an unbroken run. scripts/ci_layer_alert.py escalates a streak
    -- at config.USABLE_PARTIAL_ESCALATION_RUNS into a catalog-drift issue
    -- naming missing_keys. Round-trips through data/history/ with
    -- data_freshness: "three consecutive runs" cannot be measured on a
    -- runner that forgets.
    layer_name        TEXT    NOT NULL PRIMARY KEY,
    consecutive_runs  INTEGER NOT NULL,
    missing_keys      TEXT    NOT NULL,   -- JSON list of catalog keys absent this run
    first_seen        TEXT    NOT NULL,
    last_seen         TEXT    NOT NULL
);
"""

_CREATE_COMMODITY_FRESHNESS = """
CREATE TABLE IF NOT EXISTS commodity_freshness (
    commodity       TEXT    NOT NULL,
    table_name      TEXT    NOT NULL,
    last_date_in_db TEXT,
    rows_total      INTEGER,
    checked_at      TEXT    NOT NULL,
    PRIMARY KEY (commodity, table_name)
);
"""

# Origin-comparison rankings (Phase 2). One row per (run, destination, window,
# origin) — the answer this stack published on a given day, not a re-derivable
# view of it.
#
# It has to be stored for the same reason `briefings` is: the ranking is
# computed from that run's DB *and* from the assumption file as it stood that
# morning, and neither is recoverable later. An expired freight number is gone
# from the working set by design, so "what did we say on 12 September, and what
# did we say it on" cannot be reconstructed from any source.
#
# `rank` is NULL for a row that was rendered but not rankable — which is a
# result, not a gap: "Argentina was quoting November, so it was not ranked" is
# exactly the history a reader needs to interpret a gap in the series.
# `input_digest` fingerprints the row's own waterfall, so an input change and a
# market move can be told apart without diffing two JSON blobs by eye.
_CREATE_ORIGIN_RANKINGS = """
CREATE TABLE IF NOT EXISTS origin_rankings (
    run_date          TEXT NOT NULL,
    destination       TEXT NOT NULL,
    window_start      TEXT NOT NULL,
    window_end        TEXT NOT NULL,
    origin            TEXT NOT NULL,
    rank              INTEGER,
    landed_usd_mt     REAL,
    fob_usd_mt        REAL,
    origin_usd_mt     REAL,
    comparability     TEXT NOT NULL,
    confidence        TEXT NOT NULL,
    freshness         TEXT NOT NULL,
    observation_date  TEXT,
    shipment_window   TEXT,
    incoterm          TEXT,
    quote_kind        TEXT,
    method_version    TEXT NOT NULL,
    assumption_set_id TEXT NOT NULL,
    input_digest      TEXT NOT NULL,
    snapshot_json     TEXT,
    generated_at      TEXT NOT NULL,
    PRIMARY KEY (run_date, destination, window_start, origin)
);
"""

# One row per opportunity identity per run (Phase 4).
#
# `identity` — not `opportunity_id` — is the join key, and the distinction is
# load-bearing. The identity is (rule, product, origin, destination, window) and
# deliberately excludes every number, so the same lane on two consecutive days
# is ONE opportunity that moved rather than two. The id is derived from the
# identity plus the *first* date it was seen, which is why this table exists at
# all: without it a fresh CI database would mint a new id every morning and
# break the link to the trader's own workflow file, the age, and the expiry
# clock in one go.
#
# Nothing a person typed is stored here. Status, owner, notes, contact dates
# and outcomes live only in the local workflow directory — see
# analysis/opportunities/workflow.py and data/reference/opportunities/README.md.
_CREATE_OPPORTUNITY_DETECTIONS = """
CREATE TABLE IF NOT EXISTS opportunity_detections (
    run_date          TEXT NOT NULL,
    identity          TEXT NOT NULL,
    opportunity_id    TEXT NOT NULL,
    rule_id           TEXT NOT NULL,
    ladder            TEXT NOT NULL,
    product           TEXT NOT NULL,
    origin            TEXT,
    destination       TEXT,
    window_start      TEXT,
    first_detected_on TEXT NOT NULL,
    expires_on        TEXT NOT NULL,
    confidence        TEXT NOT NULL,
    composite_score   REAL,
    blocker_codes     TEXT,
    score_json        TEXT,
    snapshot_json     TEXT,
    method_version    TEXT NOT NULL,
    generated_at      TEXT NOT NULL,
    PRIMARY KEY (run_date, identity)
);
"""

_CREATE_OCEAN_FREIGHT_RATES = """
CREATE TABLE IF NOT EXISTS ocean_freight_rates (
    route        TEXT    NOT NULL,
    Date         TEXT    NOT NULL,
    rate_usd_mt  REAL,
    cadence      TEXT,
    quote_kind   TEXT,
    attribution  TEXT,
    PRIMARY KEY (route, Date)
);
"""

# Counts of vessels, not tonnes and not prices. `in_port` is stored even
# though it equals loading + waiting_to_load on every row that carries all
# three: the 1990s rows publish only the total, so deriving it would erase
# them. The identity is enforced at parse time instead.
_CREATE_PORT_VESSEL_ACTIVITY = """
CREATE TABLE IF NOT EXISTS port_vessel_activity (
    port_region      TEXT    NOT NULL,
    week_ending      TEXT    NOT NULL,
    loading          REAL,
    waiting_to_load  REAL,
    in_port          REAL,
    loaded_7day      REAL,
    due_10day        REAL,
    unit             TEXT,
    cadence          TEXT,
    attribution      TEXT,
    PRIMARY KEY (port_region, week_ending)
);
"""

_CREATE_BRIEFINGS = """
CREATE TABLE IF NOT EXISTS briefings (
    briefing_date   TEXT    NOT NULL PRIMARY KEY,
    text            TEXT    NOT NULL,
    signals_json    TEXT,
    snapshot_json   TEXT,
    generated_at    TEXT    NOT NULL
);
"""

# A price that disagreed with what was already stored under its own primary
# key by more than SAME_PK_DIVERGENCE_QUARANTINE_THRESHOLD, held back instead
# of overwriting it (T19 · F9, #67). Durable and auditable: the whole rejected
# row travels as JSON, so the fetch can be reconstructed and the guard's
# verdict argued with. No read_* function serves it into any surface — a
# quarantined value is not an observation, and this table exists to be
# inspected after an alert, not rendered.
#
# incoming_value is in the key so a re-run of the same corrupted fetch rewrites
# one row rather than accumulating, while a *different* bad value is kept
# beside it — two distinct corruptions are two distinct facts.
#
# A2 (#299) added the verdict's shape: `kind` says which rule held the row
# ('same_pk_revision' or 'daily_move'), `run_id` which pipeline process did,
# and `released_at` / `released_run_id` record a confirmation release — a
# later, independent run re-serving the same value (pipeline.divergence).
# A released row is history, not a live hold; it stays so the audit can
# show that the value was once doubted and why the doubt was dropped.
_CREATE_QUARANTINED_REVISIONS = """
CREATE TABLE IF NOT EXISTS quarantined_revisions (
    table_name      TEXT    NOT NULL,
    row_key         TEXT    NOT NULL,
    value_column    TEXT    NOT NULL,
    stored_value    REAL,
    incoming_value  REAL,
    divergence      REAL,
    threshold       REAL    NOT NULL,
    row_json        TEXT    NOT NULL,
    label           TEXT,
    detected_at     TEXT    NOT NULL,
    kind            TEXT,
    run_id          TEXT,
    released_at     TEXT,
    released_run_id TEXT,
    PRIMARY KEY (table_name, row_key, value_column, incoming_value)
);
"""


# Bundle for callers that need every table's DDL in one iterable.
ALL_SCHEMAS = (
    _CREATE_PRICES,
    _CREATE_ECONOMIC,
    _CREATE_USDA,
    _CREATE_COT,
    _CREATE_WEATHER,
    _CREATE_RIVER_LEVELS,
    _CREATE_PSD,
    _CREATE_CURRENCIES,
    _CREATE_WORLDBANK,
    _CREATE_EC_OILSEED_PRICES,
    _CREATE_BRAZIL_EXPORTS,
    _CREATE_BRAZIL_PORT_FLOWS,
    _CREATE_BRAZIL_EXPORT_PROJECTIONS,
    _CREATE_BRAZIL_MONTHLY_SHIPMENTS,
    _CREATE_NASS_FATS_OILS,
    _CREATE_SEA_INDIA_RATES,
    _CREATE_SOPA_CROP_ESTIMATES,
    _CREATE_MATIF_FUTURES,
    _CREATE_CYCLONE_SOURCE_STATUS,
    _CREATE_CYCLONE_STORMS,
    _CREATE_CYCLONE_TRACK_POINTS,
    _CREATE_HAZARD_FLAGS,
    _CREATE_DCE_FUTURES,
    _CREATE_DCE_CONTRACT_BARS,
    _CREATE_CROP_PROGRESS,
    _CREATE_EXPORT_SALES,
    _CREATE_FORWARD_CURVE,
    _CREATE_CONTRACT_BARS,
    _CREATE_WASDE,
    _CREATE_INSPECTIONS,
    _CREATE_INSPECTION_PORT_FLOWS,
    _CREATE_INSPECTION_DESTINATIONS,
    _CREATE_ARGENTINA_FOB,
    _CREATE_GULF_BIDS,
    _CREATE_US_PROCESSOR_CASH,
    _CREATE_EIA_ENERGY,
    _CREATE_RIN_GENERATION,
    _CREATE_RIN_PRICES,
    _CREATE_RFS_RVO,
    _CREATE_BRAZIL_ESTIMATES,
    _CREATE_DATA_FRESHNESS,
    _CREATE_LAYER_PARTIAL_STREAK,
    _CREATE_COMMODITY_FRESHNESS,
    _CREATE_INDIA_DOMESTIC,
    _CREATE_BRAZIL_SPOT,
    _CREATE_NIGERIA_SPOT,
    _CREATE_SAFEX,
    _CREATE_JSE_MTM_CURVE,
    _CREATE_JSE_MTM_PRICES,
    _CREATE_SAGIS_DELIVERIES,
    _CREATE_SAGIS_SUPPLY_DEMAND,
    _CREATE_CEC_ESTIMATES,
    _CREATE_OCEAN_FREIGHT_RATES,
    _CREATE_PORT_VESSEL_ACTIVITY,
    _CREATE_ORIGIN_RANKINGS,
    _CREATE_OPPORTUNITY_DETECTIONS,
    _CREATE_BRIEFINGS,
    _CREATE_QUARANTINED_REVISIONS,
)


# Secondary lookup indexes only (#313). The explicit UNIQUE INDEX per PK
# column set that used to live here was a belt-and-suspenders duplicate:
# PRIMARY KEY already creates the unique index SQLite's INSERT OR REPLACE
# upserts resolve against, and every database this project runs on carries
# those PKs — CI rebuilds its DB from scratch each run, and the schema has
# shipped PK constraints on every table since before any surviving local DB
# was created (verified against the working DB, 2026-08-23). The duplicates
# were dropped because they could drift: an index whose columns diverge from
# a changed PK would silently change what INSERT OR REPLACE deduplicates on.
#
# What remains is every index that is NOT implied by a PK — the query-path
# lookups on non-key columns.
INDEXES = (
    "CREATE INDEX IF NOT EXISTS ix_sagis_week_end "
    "ON sagis_deliveries (week_end);",
    "CREATE INDEX IF NOT EXISTS ix_sagis_smd_month_end "
    "ON sagis_supply_demand (month_end);",
    "CREATE INDEX IF NOT EXISTS ix_cec_release_date "
    "ON cec_estimates (release_date);",
    "CREATE INDEX IF NOT EXISTS ix_origin_rankings_run_date "
    "ON origin_rankings (run_date);",
    # The lookup the engine makes once per run: every prior sighting of one
    # identity, to recover its first-detected date and therefore its stable id.
    "CREATE INDEX IF NOT EXISTS ix_opportunity_detections_identity "
    "ON opportunity_detections (identity);",
)
