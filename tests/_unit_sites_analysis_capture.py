"""Canonical serialization of every analysis/ and trust/ site whose unit factor #670 moved.

The second half of #665's move (``tests/_unit_sites_capture.py`` is the first,
for fetchers). Shared by ``tests/test_unit_sites.py`` and the one-off capture
that wrote ``tests/fixtures/unit_sites/golden_analysis.json`` from the code
*before* the move. Each entry drives a site through its own public path, or the
private helper a test already uses, and serializes every float with ``repr``
and every ``Decimal`` with ``str``, so equality is byte-identity.

Only names that exist both before and after the move are imported here.
"""

from __future__ import annotations

import json
import math
from collections.abc import Callable
from decimal import Decimal
from unittest import mock

import pandas as pd

from tests._unit_sites_capture import FIXTURES

#: Native prices and quantities to push through each site: round numbers, the
#: awkward decimals a real quote carries, and a zero.
_PRICES = (0.0, 1.0, 100.0, 1063.25, 312.4, 48.17, 4.5625, 1234.567)
_QUANTITIES = (0.0, 1.0, 5000.0, 125_000.0, 2187.5, 0.125, 98_765.4321)


def _canon(value: object) -> object:
    if isinstance(value, bool) or value is None or isinstance(value, (int, str)):
        return value
    if isinstance(value, float):
        return "nan" if math.isnan(value) else repr(value)
    if isinstance(value, Decimal):
        return f"Decimal:{value}"
    if isinstance(value, dict):
        return {str(k): _canon(v) for k, v in value.items()}
    if isinstance(value, (list, tuple)):
        return [_canon(v) for v in value]
    if hasattr(value, "item"):  # numpy scalar
        return _canon(value.item())
    return repr(value)


def _display_factors() -> object:
    """pipeline/units.py's commodity table, and the display conversion over it."""
    from pipeline import units

    return {
        "factors": {name: _canon(f) for name, f in sorted(units.CONVERSION_FACTORS.items())},
        "to_metric_tons": {
            name: [_canon(units.to_metric_tons(p, name)) for p in _PRICES]
            for name in sorted(units.CONVERSION_FACTORS)
        },
        "cents_per_lb_to_usd_mt": [_canon(units.cents_per_lb_to_usd_mt(p)) for p in _PRICES],
        "usd_per_short_ton_to_usd_mt": [_canon(units.usd_per_short_ton_to_usd_mt(p)) for p in _PRICES],
    }


def _futures_contract_mass() -> object:
    """analysis/futures/domain.py: tonnes per contract and native → USD/MT, per spec."""
    from analysis.futures.domain import CONTRACT_SPECS

    return {
        name: {
            "mt_per_contract": _canon(spec.mt_per_contract),
            "native_to_usd_per_mt": [_canon(spec.native_to_usd_per_mt(p)) for p in _PRICES],
            "value_usd": [_canon(spec.value_usd(p)) for p in _PRICES],
        }
        for name, spec in sorted(CONTRACT_SPECS.items())
    }


def _hedge_physical_quantity() -> object:
    """analysis/futures/hedge.py: a physical quantity in each unit → metric tons."""
    from analysis.futures.hedge import PhysicalUnit, to_metric_tons

    return {
        f"{commodity}|{unit.value}": [_canon(to_metric_tons(q, unit, commodity)) for q in _QUANTITIES]
        for commodity in ("Corn", "Soybean Meal", "Soybean Oil", "Soybeans", "Wheat")
        for unit in PhysicalUnit
    }


def _crush_yields() -> object:
    """analysis/spreads.py: metric-native crush yields from the 60 lb bushel."""
    from analysis import spreads

    return {
        "CRUSH_OIL_YIELD_MT": _canon(spreads.CRUSH_OIL_YIELD_MT),
        "CRUSH_MEAL_YIELD_MT": _canon(spreads.CRUSH_MEAL_YIELD_MT),
    }


# WASDE US soybean exports, stored in million bushels: real-looking forecasts
# and awkward decimals, each its own marketing year.
_WASDE_MBU = (1825.0, 1700.5, 1875.25, 0.1, 2.0, 1234.567)


def _wasde_frame() -> pd.DataFrame:
    return pd.DataFrame([
        {"attribute": "Exports", "year": f"{2020 + i}/{21 + i}", "reference_period": "2026-11",
         "value": v, "unit": "Million Bushels"}
        for i, v in enumerate(_WASDE_MBU)
    ])


def _wasde_export_forecast() -> object:
    """analysis/briefing: WASDE million bushels → MT, by both briefing sections."""
    from analysis.briefing.sections import export_sales, market_drivers

    frame = _wasde_frame()
    years = list(frame["year"])
    with mock.patch.object(export_sales, "read_wasde", return_value=frame):
        export = {y: _canon(export_sales.wasde_soy_export_forecast(y)) for y in years}
    drivers = {y: _canon(market_drivers._wasde_export_forecast_mt(frame, y)) for y in years}
    return {"export_sales.wasde_soy_export_forecast": export,
            "market_drivers._wasde_export_forecast_mt": drivers}


def _cec_vs_psd() -> object:
    """analysis/soy_analytics.py: PSD 1000 MT → t in the CEC lag check."""
    from analysis.soy_analytics import _cec_estimate_view

    frame = pd.DataFrame([
        {"commodity": "Soybeans (CEC)", "season_year": 2025, "release_date": "2026-02-12",
         "estimate_kind": "final_crop", "forecast_seq": None, "forecast_label": "Final crop",
         "area_ha": 1_151_000, "production_t": 2_800_000},
        {"commodity": "Soybeans (CEC)", "season_year": 2026, "release_date": "2026-07-28",
         "estimate_kind": "forecast", "forecast_seq": 6, "forecast_label": "Sixth forecast",
         "area_ha": 1_212_700, "production_t": 3_043_825},
    ])
    out = {}
    for psd_value in (3050.0, 2911.2, 1234.567, 0.001, 3043.825):
        psd = pd.DataFrame([{"country": "South Africa", "attribute": "Production", "year": 2025,
                             "value": psd_value, "unit": "(1000 MT)"}])
        out[repr(psd_value)] = _canon(_cec_estimate_view(frame, psd))
    return out


def _trust_usd_mt() -> object:
    """trust/derived.py: the Decimal USD/MT factors and the product with a native price."""
    from trust import derived

    prices = [Decimal(s) for s in ("0", "1", "1000", "1063.25", "312.4", "48.17", "4.5625")]
    return {
        "|".join(key): {"factor": _canon(factor), "price_times_factor": [_canon(p * factor) for p in prices]}
        for key, factor in sorted(derived._USD_MT_FACTORS.items())
    }


CAPTURES: dict[str, Callable[[], object]] = {
    "display_factors": _display_factors,
    "futures_contract_mass": _futures_contract_mass,
    "hedge_physical_quantity": _hedge_physical_quantity,
    "crush_yields": _crush_yields,
    "wasde_export_forecast": _wasde_export_forecast,
    "cec_vs_psd": _cec_vs_psd,
    "trust_usd_mt": _trust_usd_mt,
}

GOLDEN = FIXTURES / "unit_sites" / "golden_analysis.json"


if __name__ == "__main__":
    GOLDEN.write_text(json.dumps({k: f() for k, f in CAPTURES.items()}, indent=1, sort_keys=True, ensure_ascii=False) + "\n")
