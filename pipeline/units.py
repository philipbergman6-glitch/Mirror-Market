"""
The product's one site for unit factors (invariant 7).

Every mass and unit factor the product converts with is defined here, and
only here: ``fetchers/``, ``pipeline/``, ``analysis/`` and ``trust/`` import
them (``tests/test_unit_sites.py`` scans all four). The other site invariant 7
allows is ``app.markets.Source.to_usd_mt``, which applies these factors and the
FX leg to one market's quote. ``verify/`` restates its own units from NIST on
purpose, so it can catch a factor here drifting (#663).

Where a conversion happens depends on what the stored number is:

* **Exchange futures** are stored in their native exchange units (cents/bu,
  cents/lb, $/short ton) and converted to USD/MT when a page, the briefing or
  a spread needs it (:data:`CONVERSION_FACTORS`, :func:`convert_df_to_mt`), so
  the internal math (crush spread, technicals) runs in the exchange's units.
* **Physical quotes** printed per sack, quintal or kg are converted to
  per-metric-ton by their fetcher, at ingest, and stored that way.
* **Quantities** (contract sizes, hedge tonnage, WASDE million bushels, PSD
  1000 MT, customs kg) are converted where they are used.

Conversion factors:
    Soybeans:     1 MT = 36.7437 bushels (60 lb bushel)
    Soybean Oil:  1 MT = 2204.62 lbs
    Soybean Meal: 1 short ton = 0.907185 MT
    Corn:         1 MT = 39.3683 bushels (56 lb bushel)
    Wheat:        1 MT = 36.7437 bushels (60 lb bushel)
    Sugar/Cotton/Cattle/Hogs: 1 MT = 2204.62 lbs
    Palm Oil:     already USD/MT (CME calendar swap — identity)

Physical-market units (currency-free, per-mass):
    Brazil sack (saca):  60 kg      India quintal:  100 kg
    kg → MT:             × 1000     PSD "1000 MT":  × 1000
"""

from typing import TypeVar

import pandas as pd

#: A scalar or a column: the mass conversions below are plain arithmetic, so a
#: fetcher can pass one quote or a whole Series through the same function.
_Num = TypeVar("_Num", float, pd.Series)

# ---------------------------------------------------------------------------
# Mass factors behind every exchange conversion below. The bushel is a volume
# unit with a legal weight per crop: 60 lb for soybeans and wheat, 56 lb for
# corn, so the commodity always decides which factor applies (#670 moved the
# copies analysis/futures/domain.py kept here; the values are unchanged).
# ---------------------------------------------------------------------------
BUSHELS_PER_MT_60LB = 36.7437     # soybeans & wheat (60 lb bushel)
BUSHELS_PER_MT_56LB = 39.3683     # corn (56 lb bushel)
POUNDS_PER_MT = 2204.62
MT_PER_SHORT_TON = 0.907185
POUNDS_PER_SOYBEAN_BUSHEL = 60.0  # the crush mass balance's bushel (analysis/spreads.py)

# ---------------------------------------------------------------------------
# Conversion factors: native exchange unit → USD/MT
#
# To convert: price_native * multiplier = USD/MT
# ---------------------------------------------------------------------------
CONVERSION_FACTORS = {
    # Soybeans: cents/bu → USD/MT
    # cents/bu × (36.7437 bu/MT) / 100 = USD/MT
    "Soybeans": BUSHELS_PER_MT_60LB / 100,

    # Soybean Oil: cents/lb → USD/MT
    # cents/lb × (2204.62 lb/MT) / 100 = USD/MT
    "Soybean Oil": POUNDS_PER_MT / 100,

    # Soybean Meal: USD/short ton → USD/MT
    # USD/short ton × (1 / 0.907185) = USD/MT
    "Soybean Meal": 1 / MT_PER_SHORT_TON,

    # Corn: cents/bu → USD/MT
    # cents/bu × (39.3683 bu/MT) / 100 = USD/MT
    "Corn": BUSHELS_PER_MT_56LB / 100,

    # Wheat: cents/bu → USD/MT
    # cents/bu × (36.7437 bu/MT) / 100 = USD/MT
    "Wheat": BUSHELS_PER_MT_60LB / 100,

    # Sugar: cents/lb → USD/MT
    "Sugar": POUNDS_PER_MT / 100,

    # Cotton: cents/lb → USD/MT
    "Cotton": POUNDS_PER_MT / 100,

    # Live Cattle: cents/lb → USD/MT
    "Live Cattle": POUNDS_PER_MT / 100,

    # Lean Hogs: cents/lb → USD/MT
    "Lean Hogs": POUNDS_PER_MT / 100,

    # Palm Oil (CME): USD/MT already — identity conversion
    "Palm Oil (CME)": 1.0,
}


# ---------------------------------------------------------------------------
# Unit-named conversions (Layer 30, #352)
#
# The factors above are keyed by *commodity*, which is right for an exchange
# whose unit is fixed by the contract. A physical report is not a contract: AMS
# 3511 prints soybean oil in cents/lb and meal in dollars per short ton, and
# says so per row. These are keyed by the unit the row names, so a reader can
# check each one against the report rather than against a commodity table.
# They are the same factors (POUNDS_PER_MT, MT_PER_SHORT_TON above).
# ---------------------------------------------------------------------------


def cents_per_lb_to_usd_mt(value: float) -> float:
    """cents/lb → USD/MT."""
    return value * POUNDS_PER_MT / 100


def usd_per_short_ton_to_usd_mt(value: float) -> float:
    """USD per US short ton (2,000 lb) → USD/MT."""
    return value / MT_PER_SHORT_TON


def points_to_cents_per_lb(value: float) -> float:
    """Soybean oil basis points → cents/lb. One point is 1/100 of a cent.

    AMS 3511 heads its oil basis column "¢/Lb" and fills it with points:
    ``-50.00V`` beside a 66.47 ¢/lb price over a 66.97 October close. Read as
    cents, 94% of the archive's same-contract rows fail to reconcile their own
    price and basis; read as points, 97% reconcile exactly (measured 2026-10-05).
    """
    return value / 100


# Customs statistics publish net weight in kilograms (MDIC Comex Stat,
# Layer 31). A mass conversion, not a price one — kept here so the repo still
# has exactly one place that turns a stored quantity into metric tons.
KG_PER_METRIC_TON = 1000.0


def home_per_mt_to_usd_mt(value: float, usd_per_home: float) -> float:
    """A price in home currency per metric ton, in USD/MT at one FX rate.

    ``usd_per_home`` is the stored ``<CCY>/USD`` close (USD per unit of home currency), so the
    conversion multiplies. Which day's rate is the caller's rule (``pricing.fx_alignment`` for a
    market leg, the session's own date for MATIF); this is only the arithmetic, in one place.
    """
    if not usd_per_home or usd_per_home <= 0:
        raise ValueError(f"FX rate {usd_per_home!r} is not a positive USD-per-unit rate")
    return float(value) * float(usd_per_home)


def kg_to_metric_tons(kg: float) -> float:
    """Net kilograms → metric tons."""
    return kg / KG_PER_METRIC_TON


def kg_to_million_metric_tons(kg: float) -> float:
    """Net kilograms → million metric tons, the scale monthly trade flows read in."""
    return kg_to_metric_tons(kg) / 1_000_000.0


def metric_tons_to_kg(value: _Num) -> _Num:
    """Metric tons → kilograms; also t/ha → kg/ha (CONAB yield, Layer 15)."""
    return value * KG_PER_METRIC_TON


# Agency balance sheets publish quantities at scale, per crop (#670).
# WASDE prints US soybean exports in million (60 lb) bushels; the factor is
# computed once, so a forecast is multiplied by exactly the number the
# briefing always used.
MT_PER_MILLION_BUSHELS_60LB = 1_000_000 / BUSHELS_PER_MT_60LB


def million_bushels_60lb_to_metric_tons(value: _Num) -> _Num:
    """Million 60 lb bushels (WASDE soybeans) → metric tons."""
    return value * MT_PER_MILLION_BUSHELS_60LB


# USDA PSD heads its quantity columns "(1000 MT)".
MT_PER_THOUSAND_MT = 1000.0


def thousand_metric_tons_to_metric_tons(value: _Num) -> _Num:
    """PSD "1000 MT" → metric tons."""
    return value * MT_PER_THOUSAND_MT


# Physical-market price units (#665). Each is a price *per* a mass unit, so the
# conversion to per-metric-ton is currency-free: the row keeps its own currency.

# Brazil quotes soy per 60 kg saca: CEPEA "Reais por saca de 60 kg" (Layer 17,
# and its Notícias Agrícolas republication), AgRural R$/sc (Layer 19).
KG_PER_SACK = 60.0


def per_sack_to_per_metric_ton(value: _Num) -> _Num:
    """Price per 60 kg sack → price per metric ton (R$/sc → R$/t).

    Written ``value × 1000 / 60`` — the CEPEA rows' historical form. AgRural's
    old ``(value / 60) × 1000`` differs in the last bit on about a third of
    inputs, but never after the 2-dp storage round on a centavo-priced quote
    (``tests/test_unit_sites.py`` checks every one to R$9,999.99).
    """
    return value * KG_PER_METRIC_TON / KG_PER_SACK


# India quotes per quintal of 100 kg: Agmarknet modal prices, MSAMB lots (price
# and arrivals), NCDEX spot (Layer 16).
KG_PER_QUINTAL = 100.0
QUINTALS_PER_METRIC_TON = KG_PER_METRIC_TON / KG_PER_QUINTAL  # exactly 10.0


def per_quintal_to_per_metric_ton(value: _Num) -> _Num:
    """Price per quintal → price per metric ton (₹/qtl → ₹/MT)."""
    return value * QUINTALS_PER_METRIC_TON


def quintals_to_metric_tons(value: _Num) -> _Num:
    """A quantity in quintals → metric tons (MSAMB arrivals)."""
    return value / QUINTALS_PER_METRIC_TON


def per_kg_to_per_metric_ton(value: _Num) -> _Num:
    """Price per kilogram → price per metric ton (AFEX NGN/kg, CONAB R$/kg)."""
    return value * KG_PER_METRIC_TON


# SOPA prints its crop in lakh tonnes (Layer 33): one lakh is 100,000, so a
# 110.267 lakh t crop is 11.03 million MT.
MT_PER_LAKH_TONNE = 100_000.0


def lakh_tonnes_to_metric_tons(lakh_t: float) -> float:
    """Lakh tonnes → metric tons."""
    return lakh_t * MT_PER_LAKH_TONNE


# US crush statistics (Layer 38, NASS Fats & Oils; NOPA, hand-entered; #708).
# NASS prints soybeans crushed in "tons" — US short tons of 2,000 lb — and oil
# in "1,000 pounds". NOPA prints bushels and pounds. The bushel figure for a
# NASS row is derived here, at the 60 lb legal soybean bushel, and labelled
# derived wherever it is shown: NASS does not publish it.
POUNDS_PER_SHORT_TON = 2000.0
POUNDS_PER_THOUSAND_POUNDS = 1000.0
SOYBEAN_BUSHELS_PER_SHORT_TON = POUNDS_PER_SHORT_TON / POUNDS_PER_SOYBEAN_BUSHEL


def short_tons_to_soybean_bushels(value: _Num) -> _Num:
    """Short tons of soybeans → 60 lb bushels (7,134,098 t → 237.8 million bu)."""
    return value * SOYBEAN_BUSHELS_PER_SHORT_TON


def thousand_pounds_to_pounds(value: _Num) -> _Num:
    """NASS "1,000 pounds" → pounds."""
    return value * POUNDS_PER_THOUSAND_POUNDS


def to_metric_tons(value: float, commodity: str) -> float | None:
    """
    Convert a single price value from native exchange units to USD/MT.

    Parameters
    ----------
    value : float
        Price in native exchange units (e.g., cents/bu for soybeans).
    commodity : str
        Commodity name matching COMMODITY_TICKERS keys in config.py.

    Returns
    -------
    float or None
        Price in USD/MT, or None if conversion not available
        (unknown commodity).
    """
    factor = CONVERSION_FACTORS.get(commodity)
    if factor is None:
        return None
    return value * factor


def convert_df_to_mt(df: pd.DataFrame, commodity: str) -> pd.DataFrame:
    """
    Convert OHLC price columns in a DataFrame from native units to USD/MT.

    Creates a copy — the original DataFrame is never mutated.

    Parameters
    ----------
    df : pd.DataFrame
        Price DataFrame with Open, High, Low, Close columns.
    commodity : str
        Commodity name matching COMMODITY_TICKERS keys.

    Returns
    -------
    pd.DataFrame
        Copy with OHLC columns converted to USD/MT.
        Returns original copy unchanged if conversion not available.
    """
    factor = CONVERSION_FACTORS.get(commodity)
    if factor is None:
        return df.copy()

    result = df.copy()
    for col in ["Open", "High", "Low", "Close"]:
        if col in result.columns:
            result[col] = result[col] * factor

    # Also convert technical indicator columns that are in price units
    price_columns = [
        "MA_20", "MA_50", "MA_200",
        "BB_Upper", "BB_Lower", "BB_Middle",
    ]
    for col in price_columns:
        if col in result.columns:
            result[col] = result[col] * factor

    return result


def mt_label(commodity: str) -> str:
    """
    Return the display label for a commodity's MT-converted price.

    Parameters
    ----------
    commodity : str
        Commodity name.

    Returns
    -------
    str
        "USD/MT" for all commodities (Palm Oil trades natively in USD/MT
        on CME), including unknown commodities as default.
    """
    return "USD/MT"


def native_label(commodity: str) -> str:
    """
    Return the native exchange unit label for a commodity.

    Useful for tooltips or when showing both native and MT prices.
    """
    labels = {
        "Soybeans": "cents/bu",
        "Soybean Oil": "cents/lb",
        "Soybean Meal": "$/short ton",
        "Corn": "cents/bu",
        "Wheat": "cents/bu",
        "Sugar": "cents/lb",
        "Cotton": "cents/lb",
        "Live Cattle": "cents/lb",
        "Lean Hogs": "cents/lb",
        "Palm Oil (CME)": "USD/MT",
    }
    return labels.get(commodity, "")


#: Stored unit keys → the label a page prints. The price-unit labels are the
#: same strings :func:`native_label` and :func:`mt_label` already print, so a
#: key and its commodity's native label can never disagree; the non-price keys
#: are the magnitude units the opportunity engine carries (``pct``, ``sigma``,
#: ``mt``). One table, so no template prints a raw ``usd_per_mt``.
UNIT_KEY_LABELS: dict[str, str] = {
    "usd_per_mt": "USD/MT",
    "usd_per_bushel": "USD/bu",
    "usd_per_short_ton": "$/short ton",
    "cents_per_bushel": "cents/bu",
    "cents_per_pound": "cents/lb",
    "mt": "MT",
    "short_tons": "short tons",
    "thousand_lb": "1,000 lb",
    "bushels": "bu",
    "lb": "lb",
    "lb_per_bushel": "lb/bu",
    "pct": "%",
    "sigma": "σ",
}


def unit_key_label(key: str) -> str:
    """Display label for a stored unit key. Unknown keys raise — never echo a key.

    A raw key on a page ("71.36 usd_per_mt") is a formatting defect a reader
    sees; an unknown key is a new unit nobody has labelled yet, and printing it
    verbatim would ship that defect silently.
    """
    try:
        return UNIT_KEY_LABELS[key]
    except KeyError:
        raise ValueError(
            f"no display label for unit key {key!r} — add it to pipeline.units.UNIT_KEY_LABELS"
        ) from None
