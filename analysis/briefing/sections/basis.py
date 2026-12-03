"""BRAZIL BASIS section — Paranaguá port bid (primary) + CEPEA Paraná (secondary) vs CBOT in USD/MT."""

import logging

import pandas as pd

from analysis.loaders import named_session_move
from analysis.spreads import compute_brazil_basis
from pipeline.query import read_brazil_spot
from pipeline.units import to_metric_tons

logger = logging.getLogger(__name__)


def _basis_for_source(
    soybeans: pd.DataFrame,
    brl_usd: pd.DataFrame,
    commodity: str,
) -> pd.DataFrame | None:
    try:
        spot = read_brazil_spot(commodity)
    except Exception as exc:
        logger.debug("Brazil spot read failed for %s: %s", commodity, exc)
        return None
    if spot.empty:
        return None
    try:
        df = compute_brazil_basis(soybeans, spot, brl_usd)
    except Exception as exc:
        logger.debug("Brazil basis computation failed for %s: %s", commodity, exc)
        return None
    return df if not df.empty else None


def _trend(basis_df: pd.DataFrame, soybeans: pd.DataFrame) -> str | None:
    """Widening/narrowing against 5 sessions back, the CBOT leg on ONE contract (#738).

    The CBOT leg is the provider's front month, which rolls. Across a roll the
    prior basis is restruck on the new contract's own close that day; where
    the contract cannot be named, or that close is not stored, the trend is
    withheld with the reason — never a calendar spread read as basis.
    """
    if len(basis_df) < 6:
        return None
    now, was = basis_df.iloc[-1], basis_df.iloc[-6]
    day, prior_day = pd.Timestamp(now["Date"]), pd.Timestamp(was["Date"])
    closes = pd.Series(soybeans["Close"].to_numpy(dtype=float),
                       index=pd.DatetimeIndex(soybeans.index).normalize())
    if day not in closes.index or prior_day not in closes.index:
        return "trend withheld: the CBOT leg's close is not in the price series"
    mv = named_session_move(
        "prices", "Soybeans",
        (day.date().isoformat(), float(closes.loc[day])),
        (prior_day.date().isoformat(), float(closes.loc[prior_day])),
    )
    if mv["prior_close"] is None:
        return f"trend withheld: {mv['reason']}"
    prior_cbot = to_metric_tons(mv["prior_close"], "Soybeans")
    if prior_cbot is None:
        raise ValueError("Soybeans has no USD/MT conversion")
    latest = float(now["basis_usd_mt"])
    prev = float(was["cepea_usd_mt"]) - prior_cbot
    trend = "widening" if abs(latest) > abs(prev) else "narrowing"
    return f"{trend}, CBOT {mv['rolled']}" if mv["rolled"] else trend


def _format_basis_line(label: str, basis_df: pd.DataFrame, soybeans: pd.DataFrame) -> str:
    latest = float(basis_df.iloc[-1]["basis_usd_mt"])
    direction = "discount" if latest < 0 else "premium"
    trend = _trend(basis_df, soybeans)
    if trend:
        return f"BRAZIL BASIS ({label} vs CBOT): ${latest:+,.1f}/MT (Brazilian {direction}, {trend})"
    return f"BRAZIL BASIS ({label} vs CBOT): ${latest:+,.1f}/MT (Brazilian {direction})"


def format(  # noqa: A001
    price_data: dict[str, pd.DataFrame],
    currency_data: dict[str, pd.DataFrame],
) -> str:
    soybeans = price_data.get("Soybeans", pd.DataFrame())
    brl_usd = currency_data.get("BRL/USD", pd.DataFrame())

    if soybeans.empty or brl_usd.empty:
        return "BRAZIL BASIS: Insufficient data"

    agrural_basis = _basis_for_source(soybeans, brl_usd, "Soybean (AgRural Paranaguá FOB)")
    cepea_basis = _basis_for_source(soybeans, brl_usd, "Soybean (CEPEA)")

    if agrural_basis is None:
        if cepea_basis is None:
            return "BRAZIL BASIS: Insufficient data"
        return _format_basis_line("CEPEA Paraná", cepea_basis, soybeans)

    headline = _format_basis_line("Paranaguá port bid", agrural_basis, soybeans)
    if cepea_basis is None:
        return headline

    agrural_current = float(agrural_basis.iloc[-1]["basis_usd_mt"])
    cepea_current = float(cepea_basis.iloc[-1]["basis_usd_mt"])
    wedge = agrural_current - cepea_current
    secondary = (
        f"  └ Farm-gate (CEPEA Paraná): ${cepea_current:+,.1f}/MT "
        f"— port-vs-farm wedge ${wedge:+,.1f}/MT"
    )
    return f"{headline}\n{secondary}"
