"""
Data cleaning utilities.

Raw data from external APIs is messy — missing days (weekends/holidays),
occasional NaN values, inconsistent column names.  This module normalises
everything into a consistent format before it hits the database.

Prices are never forward-filled (B1, #307). A carried-forward close is an
invented observation: RSI/MACD/daily-change would read it as a real 0%
session, and a rendered candle would show a bar nobody printed. Partial
bars are dropped with a logged reason instead. Limited forward-fill
survives only where the series' own semantics allow carrying a published
observation across a gap — low-frequency macro series (FRED publishes
monthly; the value *is* in force between publications) and small weather
gaps — never for market prices.
"""

import logging

import pandas as pd

logger = logging.getLogger(__name__)

# Commodities exempt from the zero-volume sanity warning. CPO=F (Palm Oil)
# is a settlement-marked calendar swap: volume is ~0 every day by design,
# so the warning would fire on every run without indicating a data gap.
ZERO_VOLUME_EXEMPT = {"Palm Oil (CME)"}


def _validate_price_data(df: pd.DataFrame, label: str = ""):
    """
    Run sanity checks on price data and log warnings for suspicious values.

    Checks:
        - Daily close change >10% (possible data corruption or extreme event)
        - Zero or negative volume (missing data) — skipped for commodities
          in ZERO_VOLUME_EXEMPT

    These are warnings only — they don't block the pipeline, and that is
    correct here: a 10% *session* is a fact about the market, and a cleaner
    that dropped it would delete the days a trader most needs. The move
    that is a fact about the *fetch* — a value disagreeing with what is
    already stored for the same date — is a different question, and it is
    answered at the write instead, where the stored value can be compared
    against: see `pipeline.divergence` (T19 · F9, #67).
    """
    if df.empty or "Close" not in df.columns:
        return

    prefix = f"[{label}] " if label else ""

    # Check for extreme daily price moves
    pct_change = df["Close"].pct_change().abs()
    extreme = pct_change[pct_change > 0.10]
    for idx in extreme.index:
        logger.warning(
            "%sLarge price move on %s: %.1f%% change (verify data integrity)",
            prefix, idx.date() if hasattr(idx, "date") else idx, extreme[idx] * 100,
        )

    # Check for zero or negative volume
    if "Volume" in df.columns and label not in ZERO_VOLUME_EXEMPT:
        bad_volume = df[df["Volume"] <= 0]
        if not bad_volume.empty:
            logger.warning(
                "%s%d rows with zero/negative volume (possible data gap)",
                prefix, len(bad_volume),
            )




def _drop_partial_bars(df: pd.DataFrame, price_cols: list[str], label: str = "") -> pd.DataFrame:
    """Drop any bar with a missing value in a present price column.

    A bar missing its Close would need a fabricated close to be usable, and
    a bar missing Open/High/Low is half an observation that would render as
    a broken candle — neither is filled, both are dropped with a reason
    (invariant 2: absence never becomes an assumption).

    Rejection is final (A2 #299, ratifying B1 #307): a partial bar is
    suspicion about the *fetch*, and nothing a later review could release
    — a bar missing its Close can never become a full bar. Self-healing
    layers refetch it next run. Log-only by decision: holiday half-bars are
    routine upstream noise, and a masthead that ambered on them would train
    readers to ignore amber. Contrast the quarantine rules in
    `pipeline.divergence`, which hold what *might* be true.
    """
    present = [c for c in price_cols if c in df.columns]
    if not present:
        return df
    partial = df[present].isna().any(axis=1)
    if partial.any():
        prefix = f"[{label}] " if label else ""
        # Dates live on the index for yfinance frames, in a column for DCE.
        date_values = df["Date"][partial] if "Date" in df.columns else df.index[partial]
        dates = ", ".join(
            str(d.date()) if hasattr(d, "date") else str(d)
            for d in list(date_values)[:10]
        )
        if int(partial.sum()) > 10:
            dates += f", … and {int(partial.sum()) - 10} more"
        logger.warning(
            "%sDropped %d partial bar(s) with missing price values (%s) — "
            "rejected, never filled (A2 #299)",
            prefix, int(partial.sum()), dates,
        )
        df = df[~partial]
    return df


def clean_ohlcv(df: pd.DataFrame, label: str = "") -> pd.DataFrame:
    """
    Clean a raw OHLCV DataFrame from yfinance.

    Steps:
        1. Ensure the index is a proper DatetimeIndex named "Date".
        2. Drop bars with any missing OHLC value — all-NaN weekend/holiday
           rows and partial bars alike. Nothing is forward-filled (#307).
        3. Run sanity checks (warnings only).

    A NaN Volume never disqualifies a bar and is left NaN: Volume is not a
    price, and never-learned is not zero.

    Parameters
    ----------
    df : pd.DataFrame
        Raw output from yfinance (Open, High, Low, Close, Volume).
    label : str
        Commodity/pair name — prefixes warning logs and drives per-commodity
        sanity-check exemptions (see ZERO_VOLUME_EXEMPT).

    Returns
    -------
    pd.DataFrame   — cleaned copy (original is not mutated).
    """
    if df.empty:
        return df

    df = df.copy()

    # Guarantee a clean datetime index
    df.index = pd.to_datetime(df.index)
    df.index.name = "Date"

    price_cols = ["Open", "High", "Low", "Close"]
    present = [c for c in price_cols if c in df.columns]
    # Drop all-NaN rows silently (weekends/holidays are expected), then
    # partial bars with a logged reason — those are real data defects.
    df = df.dropna(subset=present, how="all")
    df = _drop_partial_bars(df, price_cols, label=label)
    _warn_incoherent_candles(df, label=label)

    # Run sanity checks (warnings only — doesn't block pipeline)
    _validate_price_data(df, label=label)

    return df


def ohlc_relationship_violated(df: pd.DataFrame) -> pd.Series:
    """True per row where the candle's high/low do not contain its open and close.

    The vectorised twin of ``trust.quality.ohlc_relationship_holds`` — one
    inequality, stated twice because this module must not import ``trust``;
    ``tests/test_clean.py`` pins the two against each other (#447).
    """
    return (
        (df["High"] < df[["Open", "Low", "Close"]].max(axis=1))
        | (df["Low"] > df[["Open", "High", "Close"]].min(axis=1))
    )


def _warn_incoherent_candles(df: pd.DataFrame, label: str = "") -> None:
    """Log, never drop, bars whose close lies outside their own range (#447).

    Yahoo serves such candles routinely: measured 2026-10-13 at
    ``period="max"`` across every Layer 1 and Layer 7 ticker, 12,033 of
    ~124k bars (PYG/USD 52%, NGN/USD 24%, ZS=F 847 — every one pre-2012,
    settlements up to 8% outside the traded range). The close is the
    observation this project reads; the range is auxiliary. Dropping the bar
    would delete the series, and the trusted path's ``ohlc.relationship``
    rule records the same bars at WARNING severity for the same reason, so
    the two paths agree on what they keep. A bar whose *close* is wrong is
    caught where the close is compared: the daily-move checks, and the
    stored-value divergence guard at the write.
    """
    if df.empty or not {"Open", "High", "Low", "Close"}.issubset(df.columns):
        return
    bad = ohlc_relationship_violated(df)
    if not bad.any():
        return
    prefix = f"[{label}] " if label else ""
    dates = ", ".join(
        idx.date().isoformat() if hasattr(idx, "date") else str(idx) for idx in df.index[bad][:10]
    )
    if int(bad.sum()) > 10:
        dates += f", … and {int(bad.sum()) - 10} more"
    logger.warning(
        "%s%d bar(s) whose close lies outside the bar's own high/low (%s) — "
        "kept, the close is the observation and the range is the provider's (#447)",
        prefix, int(bad.sum()), dates,
    )


def clean_fred_series(series: pd.Series) -> pd.Series:
    """
    Clean a FRED time series.

    Forward-fills gaps (FRED often publishes monthly, so daily gaps are
    expected) and drops any remaining NaNs at the start.
    """
    if series.empty:
        return series

    series = series.copy()
    series.index = pd.to_datetime(series.index)
    series = series.sort_index()
    series = series.ffill(limit=5).dropna()
    return series


def clean_cot(df: pd.DataFrame) -> pd.DataFrame:
    """
    Clean COT (Commitment of Traders) data.

    Steps:
        1. Ensure Date column is datetime.
        2. Sort by date.
        3. Drop rows where all position columns are NaN.

    Returns cleaned copy (original is not mutated).
    """
    if df.empty:
        return df

    df = df.copy()
    df["Date"] = pd.to_datetime(df["Date"])
    df = df.sort_values("Date").reset_index(drop=True)

    position_cols = [
        "commercial_long", "commercial_short",
        "noncommercial_long", "noncommercial_short",
    ]
    present = [c for c in position_cols if c in df.columns]
    if present:
        df = df.dropna(subset=present, how="all")

    return df


def clean_weather(df: pd.DataFrame) -> pd.DataFrame:
    """
    Clean weather data from Open-Meteo.

    Steps:
        1. Ensure Date column is datetime.
        2. Sort by date.

    Gaps are never filled (B14 #454). A missing precipitation reading
    carried forward from a dry day is 0 mm nobody measured — and it lands
    on the dry-spell and deficit rules in the direction that fires them.
    NULL stays NULL (invariant 2); ``analysis.weather_alerts`` withholds
    what a gap leaves unanswerable.

    Returns cleaned copy (original is not mutated).
    """
    if df.empty:
        return df

    df = df.copy()
    df["Date"] = pd.to_datetime(df["Date"])
    df = df.sort_values("Date").reset_index(drop=True)
    if "is_forecast" in df.columns:
        df["is_forecast"] = pd.to_numeric(df["is_forecast"], errors="coerce")
    return df


def clean_river_levels(df: pd.DataFrame) -> pd.DataFrame:
    """Clean river stage rows from either provider (Layers 27/28).

    A missing stage is a reading nobody took, and the days it goes missing —
    a frozen sensor in a low-water event — are exactly the days a
    carried-forward level would be wrong in the direction that matters.
    NULL stays NULL (invariant 2).

    Returns a cleaned copy; the original is not mutated.
    """
    if df.empty:
        return df

    df = df.copy()
    df["Date"] = pd.to_datetime(df["Date"], errors="coerce")
    df["stage"] = pd.to_numeric(df["stage"], errors="coerce")
    if "is_forecast" in df.columns:
        df["is_forecast"] = pd.to_numeric(df["is_forecast"], errors="coerce")
    # A row with no date cannot be keyed, and a row with no unit cannot be
    # read: feet and metres are both plausible numbers for either river.
    df = df.dropna(subset=["Date"])
    if "unit" in df.columns:
        df = df[df["unit"].notna() & (df["unit"].astype(str).str.strip() != "")]
    return df.sort_values("Date").reset_index(drop=True)


def clean_psd(df: pd.DataFrame) -> pd.DataFrame:
    """
    Clean PSD (Production, Supply & Distribution) data.

    Steps:
        1. Standardise country name casing.
        2. Drop rows with missing values in key columns.
        3. Ensure year is integer.

    Returns cleaned copy (original is not mutated).
    """
    if df.empty:
        return df

    df = df.copy()

    # Standardise country names (strip whitespace, title case)
    if "country" in df.columns:
        df["country"] = df["country"].str.strip()

    # Ensure year is integer
    if "year" in df.columns:
        df["year"] = pd.to_numeric(df["year"], errors="coerce")
        df = df.dropna(subset=["year"])
        df["year"] = df["year"].astype(int)

    # Drop rows missing a value
    if "value" in df.columns:
        df = df.dropna(subset=["value"])

    return df.reset_index(drop=True)



def clean_dce_futures(df: pd.DataFrame) -> pd.DataFrame:
    """
    Clean DCE futures data from AKShare.

    AKShare returns lowercase columns: date, open, high, low, close,
    volume, hold, settle.  We rename them to match our project conventions
    (capitalized names, Open_Interest instead of hold).

    Steps:
        1. Rename columns to project conventions.
        2. Parse Date to datetime and sort by date.
        3. Drop bars with any missing OHLC value — nothing is
           forward-filled, same rule as clean_ohlcv (#307).

    Returns cleaned copy (original is not mutated).
    """
    if df.empty:
        return df

    df = df.copy()

    # Rename AKShare lowercase columns → project conventions
    rename_map = {
        "date": "Date",
        "open": "Open",
        "high": "High",
        "low": "Low",
        "close": "Close",
        "volume": "Volume",
        "hold": "Open_Interest",
        "settle": "Settle",
    }
    df = df.rename(columns=rename_map)

    # Parse and sort by date
    df["Date"] = pd.to_datetime(df["Date"])
    df = df.sort_values("Date").reset_index(drop=True)

    # Drop all-NaN price rows silently, then partial bars with a reason —
    # never filled (#307).
    price_cols = ["Open", "High", "Low", "Close"]
    present = [c for c in price_cols if c in df.columns]
    df = df.dropna(subset=present, how="all")
    df = _drop_partial_bars(df, price_cols, label="DCE")

    return df


def clean_export_sales(df: pd.DataFrame) -> pd.DataFrame:
    """
    Clean USDA FAS export sales data.

    Steps:
        1. Ensure week_ending is datetime.
        2. Sort by week_ending.
        3. Drop rows where net_sales is NaN.
        4. Convert numeric columns to float.

    Returns cleaned copy (original is not mutated).
    """
    if df.empty:
        return df

    df = df.copy()

    if "week_ending" in df.columns:
        df["week_ending"] = pd.to_datetime(df["week_ending"])
        df = df.sort_values("week_ending").reset_index(drop=True)

    # Convert numeric columns
    numeric_cols = ["net_sales", "weekly_exports", "accumulated_exports", "outstanding_sales"]
    for col in numeric_cols:
        if col in df.columns:
            df[col] = pd.to_numeric(df[col], errors="coerce")

    # Drop rows with no sales data
    if "net_sales" in df.columns:
        df = df.dropna(subset=["net_sales"])

    return df


def clean_forward_curve(df: pd.DataFrame) -> pd.DataFrame:
    """
    Clean forward curve data.

    Steps:
        1. Ensure contract_month is a date string (YYYY-MM-DD).
        2. Sort by contract_month.
        3. Drop rows where close is NaN or zero.

    Returns cleaned copy (original is not mutated).
    """
    if df.empty:
        return df

    df = df.copy()

    if "close" in df.columns:
        df["close"] = pd.to_numeric(df["close"], errors="coerce")
        df = df.dropna(subset=["close"])
        df = df[df["close"] > 0]

    if "contract_month" in df.columns:
        df = df.sort_values("contract_month").reset_index(drop=True)

    return df


def clean_contract_bars(df: pd.DataFrame) -> pd.DataFrame:
    """
    Clean named-contract daily bars (Layer 11b).

    Steps:
        1. Coerce Close to numeric; drop rows where it is NaN or <= 0 —
           a bar with no close is not a session this contract priced.
        2. Withhold the Open/High/Low trio as a unit where it is partial
           or incoherent (#332's candle chart) — the close survives.
        3. Dedupe on (ticker, Date), keeping the last row — matches the
           PK the store upserts against.
        4. Sort by (ticker, Date).

    Volume is left as-is: NULL means "provider gave none" and must not
    become 0. Returns a cleaned copy (original is not mutated).
    """
    if df.empty:
        return df

    df = df.copy()

    if "Close" in df.columns:
        df["Close"] = pd.to_numeric(df["Close"], errors="coerce")
        df = df.dropna(subset=["Close"])
        df = df[df["Close"] > 0]

    # The candle fields live or die as a trio: a bar whose open, high or low
    # is missing, non-positive, or self-contradictory (high < low, or a close
    # outside its own range) keeps its close and surrenders the other three —
    # a partial or impossible candle drawn anyway would be an invented one
    # (invariant 2). The close survives because it was validated above and is
    # the number every other surface reads.
    if {"Open", "High", "Low", "Close"} <= set(df.columns) and len(df):
        for field in ("Open", "High", "Low"):
            df[field] = pd.to_numeric(df[field], errors="coerce")
        bad = ~(
            (df["Open"] > 0) & (df["High"] > 0) & (df["Low"] > 0)
            & (df["High"] >= df["Low"])
            & (df["Close"] >= df["Low"]) & (df["Close"] <= df["High"])
        )
        if bad.any():
            logger.warning(
                "contract_bars: withheld the Open/High/Low trio on %d "
                "row(s) with a missing or incoherent candle", int(bad.sum()),
            )
            df.loc[bad, ["Open", "High", "Low"]] = None

    if {"ticker", "Date"}.issubset(df.columns):
        df = df.drop_duplicates(subset=["ticker", "Date"], keep="last")
        df = df.sort_values(["ticker", "Date"]).reset_index(drop=True)

    return df


def clean_wasde(df: pd.DataFrame) -> pd.DataFrame:
    """
    Clean WASDE forecast data from USDA NASS.

    Steps:
        1. Ensure year is a string.
        2. Clean Value column (remove commas, convert to numeric).
        3. Drop rows with NaN values.

    Returns cleaned copy (original is not mutated).
    """
    if df.empty:
        return df

    df = df.copy()

    if "year" in df.columns:
        df["year"] = df["year"].astype(str)

    if "Value" in df.columns:
        df["Value"] = df["Value"].astype(str).str.replace(",", "", regex=False)
        df["Value"] = pd.to_numeric(df["Value"], errors="coerce")
        df = df.dropna(subset=["Value"])

    return df.reset_index(drop=True)


def clean_eia(df: pd.DataFrame) -> pd.DataFrame:
    """
    Clean EIA energy data.

    Same pattern as clean_fred_series but for DataFrames:
        1. Ensure Date is datetime.
        2. Sort by date.
        3. Drop NaN values.

    Returns cleaned copy (original is not mutated).
    """
    if df.empty:
        return df

    df = df.copy()

    if "Date" in df.columns:
        df["Date"] = pd.to_datetime(df["Date"])
        df = df.sort_values("Date").reset_index(drop=True)

    if "value" in df.columns:
        df["value"] = pd.to_numeric(df["value"], errors="coerce")
        df = df.dropna(subset=["value"])

    return df


def clean_inspections(df: pd.DataFrame) -> pd.DataFrame:
    """
    Clean export inspections data from AMS.

    Steps:
        1. Ensure week_ending is datetime.
        2. Sort by week_ending.
        3. Convert inspections_mt to numeric.
        4. Drop NaN rows.

    Returns cleaned copy (original is not mutated).
    """
    if df.empty:
        return df

    df = df.copy()

    if "week_ending" in df.columns:
        df["week_ending"] = pd.to_datetime(df["week_ending"])
        df = df.sort_values("week_ending").reset_index(drop=True)

    if "inspections_mt" in df.columns:
        df["inspections_mt"] = pd.to_numeric(df["inspections_mt"], errors="coerce")
        df = df.dropna(subset=["inspections_mt"])

    return df


def clean_conab(df: pd.DataFrame) -> pd.DataFrame:
    """
    Clean CONAB Brazil crop estimate data.

    Steps:
        1. Ensure value is numeric.
        2. Drop rows with NaN values.
        3. Strip whitespace from string columns.

    Returns cleaned copy (original is not mutated).
    """
    if df.empty:
        return df

    df = df.copy()

    if "value" in df.columns:
        df["value"] = pd.to_numeric(df["value"], errors="coerce")
        df = df.dropna(subset=["value"])

    for col in ["commodity", "crop_year", "attribute", "source"]:
        if col in df.columns:
            df[col] = df[col].astype(str).str.strip()

    return df.reset_index(drop=True)



def clean_india_domestic(df: pd.DataFrame) -> pd.DataFrame:
    """
    Clean NCDEX India domestic price data.

    Steps:
        1. Copy first (never mutate originals).
        2. Parse Date to datetime and sort.
        3. Convert price columns to numeric.
        4. Drop rows where Close is missing or zero.

    Returns cleaned copy.
    """
    if df.empty:
        return df

    df = df.copy()

    if "Date" in df.columns:
        df["Date"] = pd.to_datetime(df["Date"])
        df = df.sort_values("Date").reset_index(drop=True)

    for col in ("Open", "High", "Low", "Close", "Volume", "arrivals_mt"):
        if col in df.columns:
            df[col] = pd.to_numeric(df[col], errors="coerce")

    if "Close" in df.columns:
        df = df.dropna(subset=["Close"])
        df = df[df["Close"] > 0]

    return df.reset_index(drop=True)


def clean_brazil_spot(df: pd.DataFrame) -> pd.DataFrame:
    """
    Clean CEPEA Brazil domestic spot price data.

    Steps:
        1. Copy first.
        2. Parse Date and sort.
        3. Convert price_brl_mt to numeric.
        4. Drop rows with missing or zero prices.

    Returns cleaned copy.
    """
    if df.empty:
        return df

    df = df.copy()

    if "Date" in df.columns:
        df["Date"] = pd.to_datetime(df["Date"])
        df = df.sort_values("Date").reset_index(drop=True)

    if "price_brl_mt" in df.columns:
        df["price_brl_mt"] = pd.to_numeric(df["price_brl_mt"], errors="coerce")
        df = df.dropna(subset=["price_brl_mt"])
        df = df[df["price_brl_mt"] > 0]

    return df.reset_index(drop=True)


def clean_nigeria_spot(df: pd.DataFrame) -> pd.DataFrame:
    """
    Clean AFEX Nigeria soybean reference prices (Layer 22).

    Steps:
        1. Copy first.
        2. Parse Date and sort.
        3. Convert price_ngn_mt to numeric, drop missing/non-positive.

    The fetcher already enforces the NGN/MT sanity band and de-duplicates
    dates; this is the same defensive numeric pass the other spot layers get.

    Returns cleaned copy (original is not mutated).
    """
    if df.empty:
        return df

    df = df.copy()

    if "Date" in df.columns:
        df["Date"] = pd.to_datetime(df["Date"])
        df = df.sort_values("Date").reset_index(drop=True)

    if "price_ngn_mt" in df.columns:
        df["price_ngn_mt"] = pd.to_numeric(df["price_ngn_mt"], errors="coerce")
        df = df.dropna(subset=["price_ngn_mt"])
        df = df[df["price_ngn_mt"] > 0]

    return df.reset_index(drop=True)


def clean_matif(df: pd.DataFrame) -> pd.DataFrame:
    """
    Clean Layer 37 MATIF ECO session rows (last traded, EUR/t — never a
    settlement; see fetchers/matif.py).

    Steps:
        1. Copy first.
        2. Parse Date and sort by (Date, contract_month).
        3. Coerce the price and size columns to numeric.
        4. Drop rows whose `last` is missing or non-positive, and hard-fail
           on a row whose last print sits outside its own high/low — the
           aggregates come from one pass over the same prints, so that is
           a bug here, not an upstream revision.

    Returns cleaned copy.
    """
    if df.empty:
        return df

    df = df.copy()
    df["Date"] = pd.to_datetime(df["Date"])
    for col in ("open", "high", "low", "last", "vwap", "lots", "off_book_lots"):
        if col in df.columns:
            df[col] = pd.to_numeric(df[col], errors="coerce")
    df = df.dropna(subset=["last"])
    df = df[df["last"] > 0]
    if {"high", "low"} <= set(df.columns):
        outside = (df["last"] > df["high"]) | (df["last"] < df["low"])
        if outside.any():
            raise ValueError(
                f"matif: {int(outside.sum())} session row(s) with last outside high/low — "
                "an aggregation bug, not a market fact"
            )
    return df.sort_values(["Date", "contract_month"]).reset_index(drop=True)


def clean_safex(df: pd.DataFrame) -> pd.DataFrame:
    """
    Clean JSE SAFEX South Africa last-traded price data (not settlement/MTM —
    see fetchers/safex.py).

    Steps:
        1. Copy first.
        2. Parse Date and sort.
        3. Convert Close and Volume to numeric.
        4. Drop rows where Close is missing or zero.

    Returns cleaned copy.
    """
    if df.empty:
        return df

    df = df.copy()

    if "Date" in df.columns:
        df["Date"] = pd.to_datetime(df["Date"])
        df = df.sort_values("Date").reset_index(drop=True)

    for col in ("Close", "Volume"):
        if col in df.columns:
            df[col] = pd.to_numeric(df[col], errors="coerce")

    if "Close" in df.columns:
        df = df.dropna(subset=["Close"])
        df = df[df["Close"] > 0]

    return df.reset_index(drop=True)


def clean_sagis_deliveries(df: pd.DataFrame) -> pd.DataFrame:
    """
    Clean SAGIS weekly producer deliveries (Layer 23).

    Steps:
        1. Copy first.
        2. Parse week_end and sort by (season_year, week_number).
        3. Coerce the three tonnage components to numeric.
        4. Drop rows with no week_total.

    Zero and negative values are kept deliberately. A week of zero
    deliveries is real — the season is 52 weeks long but the harvest runs
    roughly March–July, so most of the year genuinely reports near-nothing.
    `adjustments` is signed and legitimately negative (week 1 of 2026/27:
    3,350 delivered, −666 adjustment), and a large enough downward revision
    can push `week_total` negative. Filtering either would silently rewrite
    the source's own arithmetic.

    Returns cleaned copy (original is not mutated).
    """
    if df.empty:
        return df

    df = df.copy()

    if "week_end" in df.columns:
        df["week_end"] = pd.to_datetime(df["week_end"])

    for col in ("first_published", "adjustments", "week_total"):
        if col in df.columns:
            df[col] = pd.to_numeric(df[col], errors="coerce")

    sort_cols = [c for c in ("season_year", "week_number") if c in df.columns]
    if sort_cols:
        df = df.sort_values(sort_cols)

    if "week_total" in df.columns:
        df = df.dropna(subset=["week_total"])

    return df.reset_index(drop=True)


_SAGIS_SMD_NUMERIC = (
    "opening_stock", "deliveries", "imports", "processed_total",
    "processed_human", "processed_feed", "processed_oil_oilcake",
    "withdrawn_by_producers", "released_to_end_consumers", "seed_for_planting",
    "exports_whole", "exports_border_posts", "exports_harbours",
    "sundries_net_dispatches", "sundries_surplus_deficit", "unutilised_stock",
    "stock_storers_traders", "stock_processors", "products_exported",
    "products_exported_africa", "products_exported_other",
)


def clean_sagis_smd(df: pd.DataFrame) -> pd.DataFrame:
    """
    Clean SAGIS monthly soybean supply & demand (Layer 24).

    Steps:
        1. Copy first.
        2. Parse month_end / report_month and sort by (season_year, month_number).
        3. Coerce every tonnage column to numeric.
        4. Drop rows with no month_end — a row that cannot be dated cannot be
           graded for recency, and would read as an undated observation.

    Zeros and negatives are kept. A month of zero imports is the norm for
    South African soybeans (0 t in Mar and Apr 2026), and the two sundries
    columns are signed by definition — filtering either would rewrite the
    source's own balance sheet, which the fetcher checks arithmetically.
    Unreported months never reach here: the fetcher cuts the season at the
    workbook's own SMD vintage, because the report prints future months as 0.

    Returns cleaned copy (original is not mutated).
    """
    if df.empty:
        return df

    df = df.copy()

    for col in ("month_end", "report_month"):
        if col in df.columns:
            df[col] = pd.to_datetime(df[col], errors="coerce")

    for col in _SAGIS_SMD_NUMERIC:
        if col in df.columns:
            df[col] = pd.to_numeric(df[col], errors="coerce")

    sort_cols = [c for c in ("season_year", "month_number") if c in df.columns]
    if sort_cols:
        df = df.sort_values(sort_cols)

    if "month_end" in df.columns:
        df = df.dropna(subset=["month_end"])

    return df.reset_index(drop=True)


def clean_ec_oilseeds(df: pd.DataFrame) -> pd.DataFrame:
    """
    Clean EC weekly world oilseed prices (Layer 22).

    Steps:
        1. Ensure Date is datetime and sort ascending.
        2. Drop rows with no USD price — the authoritative column.
        3. Drop duplicate weeks, keeping the last.

    `price_eur` NaNs are deliberately preserved: the Commission publishes
    `n.q.` ("not quoted") for weeks it did not convert, and the EUR block is
    derived from the USD one rather than independently assessed. Filling or
    recomputing those gaps would publish our arithmetic as the Commission's.

    Returns cleaned copy (original is not mutated).
    """
    if df.empty:
        return df

    df = df.copy()
    df["Date"] = pd.to_datetime(df["Date"])
    df = df.dropna(subset=["price_usd"])
    df = df.drop_duplicates(subset=["Date"], keep="last")
    df = df.sort_values("Date").reset_index(drop=True)
    return df


def clean_epa_rfs(key: str, df: pd.DataFrame) -> pd.DataFrame:
    """
    Clean one Layer 29 key.

    The fetcher has already validated header, units and bounds and raised on
    anything ambiguous; this only types the columns. Nothing is dropped here:
    a generation or price row with no value never leaves the fetcher, and
    the RVO rows are a fixed reference table.

    Returns cleaned copy (original is not mutated).
    """
    if df.empty:
        return df
    df = df.copy()
    if key in ("rin_generation", "rin_prices"):
        df["Date"] = pd.to_datetime(df["Date"])
        df = df.sort_values(["d_code", "Date"]).reset_index(drop=True)
    return df


def clean_nass_fats_oils(df: pd.DataFrame) -> pd.DataFrame:
    """
    Clean one NASS Fats & Oils item (Layer 39, #708).

    The fetcher has already hard-failed on every shape break and flagged each
    withheld "(D)" cell, so this only types the columns and sorts. A withheld
    row is kept with its NaN value: dropping it would turn "NASS withheld this
    month" into "we never asked", which is a different fact (invariant 2).

    Returns cleaned copy (original is not mutated).
    """
    if df.empty:
        return df
    df = df.copy()
    df["month_end"] = pd.to_datetime(df["month_end"])
    df["release_date"] = pd.to_datetime(df["release_date"])
    df["withheld"] = df["withheld"].astype(bool)
    if (df["value"].isna() != df["withheld"]).any():
        raise ValueError("clean_nass_fats_oils: a missing value not flagged withheld, or the reverse")
    return df.sort_values("month_end").reset_index(drop=True)


def clean_brazil_exports(df: pd.DataFrame) -> pd.DataFrame:
    """
    Clean MDIC Comex Stat monthly exports (Layer 31).

    The fetcher has already hard-failed on every shape break, so this only
    normalises: month_end to datetime, metrics to integers, one row per
    primary key, sorted. Published zeros are kept — a refined-oil pack whose
    net weight rounds to 0 kg is a real row, not a gap.

    Returns cleaned copy (original is not mutated).
    """
    if df.empty:
        return df

    df = df.copy()
    df["month_end"] = pd.to_datetime(df["month_end"])
    for column in ("kg", "fob_usd"):
        df[column] = df[column].astype("int64")
    df = df.drop_duplicates(subset=["month_end", "ncm", "country", "state"], keep="last")
    df = df.sort_values(["month_end", "ncm", "country", "state"]).reset_index(drop=True)
    return df


def clean_ocean_freight(df: pd.DataFrame) -> pd.DataFrame:
    """
    Clean GTR monthly ocean freight rates (Layer 26).

    Steps:
        1. Ensure Date is datetime and sort ascending.
        2. Drop rows with no rate — the only column there is.
        3. Drop duplicate months, keeping the last.

    Returns cleaned copy (original is not mutated).
    """
    if df.empty:
        return df

    df = df.copy()
    df["Date"] = pd.to_datetime(df["Date"])
    df = df.dropna(subset=["rate_usd_mt"])
    df = df.drop_duplicates(subset=["Date"], keep="last")
    df = df.sort_values("Date").reset_index(drop=True)
    return df


def clean_port_vessel_activity(df: pd.DataFrame) -> pd.DataFrame:
    """
    Clean GTR weekly vessel activity (Layer 26b).

    Steps:
        1. Ensure week_ending is datetime and sort ascending.
        2. Drop weeks where every count is missing.
        3. Drop duplicate weeks, keeping the last.

    Individual NaN counts are deliberately preserved: the columns were
    introduced at different times (the 1990s rows carry `in_port` alone, and
    the PNW block starts later), so a missing count means the series did not
    exist that week — not that no vessel was there. Filling it with zero
    would publish an empty port.

    Returns cleaned copy (original is not mutated).
    """
    if df.empty:
        return df

    counts = ["loading", "waiting_to_load", "in_port", "loaded_7day", "due_10day"]
    present = [column for column in counts if column in df.columns]

    df = df.copy()
    df["week_ending"] = pd.to_datetime(df["week_ending"])
    if present:
        df = df.dropna(subset=present, how="all")
    df = df.drop_duplicates(subset=["week_ending"], keep="last")
    df = df.sort_values("week_ending").reset_index(drop=True)
    return df


def clean_worldbank(df: pd.DataFrame) -> pd.DataFrame:
    """
    Clean World Bank monthly price data.

    Steps:
        1. Ensure Date column is datetime.
        2. Sort by date.
        3. Drop rows with NaN prices.

    Returns cleaned copy (original is not mutated).
    """
    if df.empty:
        return df

    df = df.copy()
    df["Date"] = pd.to_datetime(df["Date"])
    df = df.sort_values("Date").reset_index(drop=True)
    df = df.dropna(subset=["price"])
    return df


# ---------------------------------------------------------------------------
# Layers 34/35 — tropical-cyclone forecasts (NOAA NHC, JTWC)
# ---------------------------------------------------------------------------
# Per frame: primary key, columns that must be present on every row, and the
# integer / real columns to coerce. A coerced value that comes back NaN where
# the source printed something is a parse fault and raises — nothing is
# dropped silently, and a NULL the fetcher stored on purpose (an unpublished
# radius, an absent JTWC track) stays NULL.
_CYCLONE_RADII = tuple(
    f"r{band}_{quadrant}" for band in (34, 50, 64) for quadrant in ("ne", "se", "sw", "nw")
)
_CYCLONE_FRAMES: dict[str, dict[str, tuple[str, ...]]] = {
    "status": {
        "key": ("source", "Date"),
        "required": ("source", "Date", "checked_at", "storms_listed", "storms_parsed",
                     "products_absent", "attribution"),
        "int": ("storms_listed", "storms_parsed", "products_absent"),
        "real": (),
    },
    "storms": {
        "key": ("source", "storm_id", "issued_at"),
        "required": ("source", "storm_id", "issued_at", "checked_at", "basin_prefix",
                     "storm_number", "season", "track_state", "attribution"),
        "int": ("storm_number", "season", "vmax_kt", "max_tau_h"),
        "real": ("lat", "lon"),
    },
    "track": {
        "key": ("source", "storm_id", "issued_at", "tau_h"),
        "required": ("source", "storm_id", "issued_at", "tau_h", "lat", "lon", "vmax_kt",
                     "is_forecast"),
        "int": ("tau_h", "vmax_kt", "is_forecast"),
        "real": ("lat", "lon", *_CYCLONE_RADII),
    },
}


def _cyclone_bounds() -> dict[str, tuple[float, float]]:
    from config import CYCLONE_MAX_RADIUS_NM, CYCLONE_MAX_TAU_H, CYCLONE_MAX_WIND_KT

    unbounded = float("inf")
    bounds: dict[str, tuple[float, float]] = {
        "lat": (-90.0, 90.0),
        "lon": (-180.0, 180.0),
        "vmax_kt": (0, CYCLONE_MAX_WIND_KT),
        "tau_h": (0, CYCLONE_MAX_TAU_H),
        "max_tau_h": (0, CYCLONE_MAX_TAU_H),
        "storms_listed": (0, unbounded),
        "storms_parsed": (0, unbounded),
        "products_absent": (0, unbounded),
        "is_forecast": (0, 1),
    }
    for column in _CYCLONE_RADII:
        bounds[column] = (0, CYCLONE_MAX_RADIUS_NM)
    return bounds


def clean_cyclone_frame(name: str, df: pd.DataFrame) -> pd.DataFrame:
    """Type and bound one cyclone frame (Layers 34/35) — spec §3.4.

    Coerces types and hard-fails, naming the column, on a latitude outside
    ±90, a longitude outside ±180 *after* normalising it to that range, a wind
    outside 0–250 kt, a radius outside 0–1,000 nm, a forecast hour outside
    0–240, a missing required value, or a duplicate primary key. Drops
    nothing: every row the fetcher read is either stored or the run fails.

    Returns a cleaned copy; the original is not mutated.
    """
    spec = _CYCLONE_FRAMES.get(name)
    if spec is None:
        raise ValueError(
            f"clean_cyclone_frame: unknown cyclone frame {name!r} — "
            f"expected one of {sorted(_CYCLONE_FRAMES)}"
        )
    df = df.copy()
    if df.empty:
        return df

    missing = [column for column in spec["required"] if column not in df.columns]
    if missing:
        raise ValueError(f"clean_cyclone_frame({name}): frame is missing columns {missing}")

    for column in spec["int"] + spec["real"]:
        if column not in df.columns:
            continue
        coerced = pd.to_numeric(df[column], errors="coerce")
        unreadable = coerced.isna() & df[column].notna()
        if unreadable.any():
            raise ValueError(
                f"clean_cyclone_frame({name}): {column} holds non-numeric values "
                f"{df.loc[unreadable, column].tolist()[:3]}"
            )
        if column in spec["int"]:
            fractional = coerced.notna() & (coerced != coerced.round())
            if fractional.any():
                raise ValueError(
                    f"clean_cyclone_frame({name}): {column} holds non-integer values "
                    f"{coerced[fractional].tolist()[:3]}"
                )
            df[column] = coerced.round().astype("Int64")
        else:
            df[column] = coerced.astype("float64")

    if "lon" in df.columns:
        # Normalise first (181.0E and 179.0W are one meridian), then bound.
        df["lon"] = ((df["lon"] + 180.0) % 360.0) - 180.0

    blank = [column for column in spec["required"] if df[column].isna().any()]
    if blank:
        raise ValueError(f"clean_cyclone_frame({name}): required columns have missing values: {blank}")

    for column, (low, high) in _cyclone_bounds().items():
        if column not in df.columns:
            continue
        values = df[column]
        outside = values.notna() & ((values < low) | (values > high))
        if outside.any():
            raise ValueError(
                f"clean_cyclone_frame({name}): {column} outside {low}..{high}: "
                f"{values[outside].tolist()[:3]}"
            )

    if name == "status":
        df["Date"] = pd.to_datetime(df["Date"])

    key = list(spec["key"])
    duplicated = df.duplicated(subset=key, keep=False)
    if duplicated.any():
        raise ValueError(
            f"clean_cyclone_frame({name}): duplicate primary key {key}: "
            f"{df.loc[duplicated, key].drop_duplicates().values.tolist()[:3]}"
        )
    return df.sort_values(key).reset_index(drop=True)
