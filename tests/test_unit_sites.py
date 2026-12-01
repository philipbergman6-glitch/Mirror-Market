"""Invariant 7: unit conversion has two sites only (#665).

Three contracts:

1. **Byte-identical storage.** Every fetcher whose unit factor moved into
   ``pipeline/units.py`` still stores exactly what it stored before the move.
   ``tests/fixtures/unit_sites/golden.json`` was written by
   ``python -m tests._unit_sites_capture`` on the code *before* the move
   (commit history of #665), running each parser on its recorded fixture;
   floats are compared by ``repr``, so any last-bit drift fails. #670 did the
   same for ``analysis/`` and ``trust/``: ``golden_analysis.json``, written by
   ``python -m tests._unit_sites_analysis_capture`` before that move.
2. **The units are the published ones**, from worked examples, not recomputed.
3. **No product module grows its own factor again** — a static scan of
   ``fetchers/``, ``pipeline/``, ``analysis/`` and ``trust/``.
"""

from __future__ import annotations

import ast
import json
from pathlib import Path

import pytest

from pipeline import units
from tests import _unit_sites_analysis_capture as analysis_capture
from tests._unit_sites_capture import CAPTURES, GOLDEN

ROOT = Path(__file__).resolve().parent.parent


# ── 1. stored values are identical before and after ─────────────────────────

@pytest.mark.parametrize("name", sorted(CAPTURES))
def test_stored_values_identical_to_the_pre_move_capture(name: str) -> None:
    golden = json.loads(GOLDEN.read_text(encoding="utf-8"))
    assert set(golden) == set(CAPTURES), "golden capture and CAPTURES roster drifted"
    # Round-trip through JSON so tuples/lists compare the way the golden stored them.
    now = json.loads(json.dumps(CAPTURES[name](), ensure_ascii=False))
    assert now == golden[name]


@pytest.mark.parametrize("name", sorted(analysis_capture.CAPTURES))
def test_analysis_and_trust_values_identical_to_the_pre_move_capture(name: str) -> None:
    golden = json.loads(analysis_capture.GOLDEN.read_text(encoding="utf-8"))
    assert set(golden) == set(analysis_capture.CAPTURES), "golden capture and CAPTURES roster drifted"
    now = json.loads(json.dumps(analysis_capture.CAPTURES[name](), ensure_ascii=False))
    assert now == golden[name]


def _old_cepea(sack: float) -> float:
    return round(sack * 1000.0 / 60.0, 2)  # fetchers/cepea.py + noticias_agricolas.py before #665


def _old_agrural(bag: float) -> float:
    return round((bag / 60.0) * 1000.0, 2)  # fetchers/agrural.py before #665


def test_one_sack_conversion_reproduces_both_old_formulas_on_every_printed_price() -> None:
    """CEPEA and AgRural print R$/sc to the centavo. The two old formulas differ
    in the last bit on a third of inputs; after the 2-dp storage round they
    never do, so one function cannot move a stored AgRural row. Checked on
    every centavo price from R$0.01 to R$9,999.99 (the plausibility band is 60–300)."""
    for cents in range(1, 1_000_000):
        sack = cents / 100
        new = round(units.per_sack_to_per_metric_ton(sack), 2)
        assert new == _old_cepea(sack) == _old_agrural(sack), sack


# ── 2. the factors are the published units ──────────────────────────────────

def test_sack_is_sixty_kilograms() -> None:
    # CEPEA: "Reais por saca de 60 kg"; AgRural fixture row 129,50 R$/sc → 2158.33 R$/t.
    assert units.KG_PER_SACK == 60.0
    assert round(units.per_sack_to_per_metric_ton(129.50), 2) == 2158.33


def test_quintal_is_one_hundred_kilograms() -> None:
    # Agmarknet/MSAMB/NCDEX quote ₹/quintal; ₹7,250/qtl is ₹72,500/MT.
    assert units.KG_PER_QUINTAL == 100.0
    assert units.per_quintal_to_per_metric_ton(7250.0) == 72_500.0
    # 93,358 quintals of arrivals is 9,335.8 MT.
    assert units.quintals_to_metric_tons(93_358.0) == 9_335.8


def test_per_kg_price_to_per_metric_ton() -> None:
    # AFEX 681.25 NGN/kg is 681,250 NGN/MT; CONAB 2.07 R$/kg is 2,070 R$/MT.
    assert units.per_kg_to_per_metric_ton(681.25) == 681_250.0
    assert units.per_kg_to_per_metric_ton(2.07) == 2070.0


def test_tonnes_per_hectare_to_kg_per_hectare() -> None:
    # CONAB yield: production (mil t) / area (mil ha) is t/ha; 3.5 t/ha is 3,500 kg/ha.
    assert units.metric_tons_to_kg(3.5) == 3500.0


def test_conversions_accept_a_pandas_series() -> None:
    import pandas as pd

    out = units.per_quintal_to_per_metric_ton(pd.Series([7000.0, 7250.0]))
    assert list(out) == [70_000.0, 72_500.0]


def test_a_cbot_grain_contract_in_metric_tons() -> None:
    # CME: one 5,000 bu contract is ~136 MT of soybeans or wheat, ~127 MT of corn
    # (a 60 lb and a 56 lb bushel).
    assert round(5000 / units.BUSHELS_PER_MT_60LB, 2) == 136.08
    assert round(5000 / units.BUSHELS_PER_MT_56LB, 2) == 127.01


def test_the_soybean_bushel_is_sixty_pounds() -> None:
    # Two published facts that must agree: a 60 lb bushel, and 36.74 bu per tonne.
    assert units.POUNDS_PER_SOYBEAN_BUSHEL == 60.0
    assert round(units.POUNDS_PER_MT / units.POUNDS_PER_SOYBEAN_BUSHEL, 2) == round(
        units.BUSHELS_PER_MT_60LB, 2
    ) == 36.74


def test_wasde_million_bushels_of_soybeans_in_metric_tons() -> None:
    # WASDE's metric table: 1,825 million bu of US soybean exports is 49.67 MMT.
    assert round(units.million_bushels_60lb_to_metric_tons(1825.0) / 1e6, 2) == 49.67


def test_psd_thousand_metric_tons() -> None:
    # USDA PSD prints "(1000 MT)": South Africa's 3,050 is a 3,050,000 t crop.
    assert units.thousand_metric_tons_to_metric_tons(3050.0) == 3_050_000.0


def test_trust_reads_the_units_factors_as_their_written_decimals() -> None:
    # trust/derived.py prices in Decimal; the factor must be the literal
    # 36.7437, not the float's binary expansion, or every USD/MT revision moves.
    from decimal import Decimal

    from trust.derived import _exact_decimal

    assert _exact_decimal(units.BUSHELS_PER_MT_60LB) == Decimal("36.7437")
    assert _exact_decimal(units.MT_PER_SHORT_TON) == Decimal("0.907185")
    for bad in (0.0, -1.0, float("nan"), 36):
        with pytest.raises(ValueError, match="positive float"):
            _exact_decimal(bad)  # type: ignore[arg-type]


# ── 3. no factor outside the two sites ──────────────────────────────────────

# A module-level constant whose name says "unit factor". Bands (``_SACK_MIN_BRL``)
# and labels are not factors and do not match.
_FACTOR_NAME_PARTS = (
    "_KG", "KG_", "_TO_MT", "_PER_MT", "MT_PER", "PER_SACK", "PER_QUINTAL", "QUINTALS_PER",
    "_PER_LB", "LBS_PER", "POUNDS_PER", "BU_PER", "BUSHEL", "_PER_BU",
    "SHORT_TON", "PER_TON", "LAKH",
)

#: Every product folder that converts (#670 added ``analysis/`` and ``trust/``).
#: ``verify/`` is deliberately absent: the accuracy verifier restates its units
#: from NIST on purpose (#663), and ``tests/test_verify_units_tripwire.py`` is
#: what catches a product factor drifting from it. The second legal site,
#: ``app/markets.py`` (``Source.to_usd_mt``), is outside every scanned folder.
_SCANNED_FOLDERS = ("fetchers", "pipeline", "analysis", "trust")
_UNIT_SITE = ROOT / "pipeline" / "units.py"

#: Inline literals that can only be a mass factor: bushels per tonne (60 and
#: 56 lb), pounds per tonne, tonnes per short ton, kg per lb, tonnes per bushel,
#: at the precisions they are commonly written. Generic factors (10, 60, 100,
#: 1000) are not listed: they are also percents, minutes and years, so an
#: inline ``* 1000`` is not caught. Only a *named* one is, by the scan above.
_UNIT_LITERALS = frozenset({
    36.7437, 36.74, 39.3683, 39.37, 2204.62, 2204.6, 2204.623,
    0.907185, 0.90718474, 0.9072, 0.453592, 0.45359237, 0.4536,
    0.0272155, 0.02721554, 0.0254012, 0.02540117,
})


def _is_constant_number(node: ast.expr | None) -> bool:
    """A literal number, or arithmetic over literals only (``1_000_000 / 36.7437``)."""
    if isinstance(node, ast.Constant):
        return isinstance(node.value, (int, float)) and not isinstance(node.value, bool)
    if isinstance(node, ast.UnaryOp) and isinstance(node.op, (ast.USub, ast.UAdd)):
        return _is_constant_number(node.operand)
    if isinstance(node, ast.BinOp) and isinstance(node.op, (ast.Mult, ast.Div, ast.Add, ast.Sub)):
        return _is_constant_number(node.left) and _is_constant_number(node.right)
    return False


def _numeric_unit_constants(path: Path, root: Path = ROOT) -> list[str]:
    tree = ast.parse(path.read_text(encoding="utf-8"))
    found = []
    for node in tree.body:
        if not isinstance(node, (ast.Assign, ast.AnnAssign)) or not _is_constant_number(node.value):
            continue
        assert node.value is not None
        targets = node.targets if isinstance(node, ast.Assign) else [node.target]
        for target in targets:
            if isinstance(target, ast.Name) and any(p in target.id.upper() for p in _FACTOR_NAME_PARTS):
                found.append(f"{path.relative_to(root)}:{node.lineno} {target.id} = {ast.unparse(node.value)}")
    return found


def _inline_unit_literals(path: Path, root: Path = ROOT) -> list[str]:
    """A distinctive mass factor anywhere in code: as a number, or as the string
    a ``Decimal("2204.62")`` is built from. A docstring that *mentions* a factor
    does not match; a string must *be* the number."""
    tree = ast.parse(path.read_text(encoding="utf-8"))
    found = []
    for node in ast.walk(tree):
        if not isinstance(node, ast.Constant) or isinstance(node.value, bool):
            continue
        value = node.value
        if isinstance(value, str):
            try:
                value = float(value.strip())
            except ValueError:
                continue
        if isinstance(value, (int, float)) and float(value) in _UNIT_LITERALS:
            found.append(f"{path.relative_to(root)}:{node.lineno} {node.value!r}")
    return found


def _product_modules() -> list[Path]:
    return [
        path
        for folder in _SCANNED_FOLDERS
        for path in sorted((ROOT / folder).rglob("*.py"))
        if path != _UNIT_SITE
    ]


def test_no_product_module_defines_its_own_unit_factor() -> None:
    offenders = [hit for path in _product_modules() for hit in _numeric_unit_constants(path)]
    assert offenders == [], (
        "invariant 7: unit factors live in pipeline/units.py only — " + "; ".join(offenders)
    )


def test_no_product_module_writes_a_mass_factor_inline() -> None:
    offenders = [hit for path in _product_modules() for hit in _inline_unit_literals(path)]
    assert offenders == [], (
        "invariant 7: import the factor from pipeline/units.py — " + "; ".join(offenders)
    )


def test_the_scan_catches_the_constants_it_replaced(tmp_path: Path) -> None:
    sample = tmp_path / "sample.py"
    sample.write_text(
        "_SACK_KG = 60.0\n_QUINTAL_TO_MT = 10.0\n_KG_PER_MT = 1000.0\n_SACK_MIN_BRL = 60.0\n"
        # #670's sites: analysis/futures/domain.py, analysis/spreads.py, the briefing.
        "BUSHELS_PER_MT_60LB = 36.7437\n_BUSHEL_LBS = 60.0\n"
        "MT_PER_MILLION_BUSHELS_SOY = 1_000_000 / 36.7437\n"
        "SIGNAL_WINDOW = 1_000 / 10\nKG_ALIAS = OTHER_CONSTANT\n"  # not a factor / not a literal
    )
    hits = [h.split(" ", 1)[1] for h in _numeric_unit_constants(sample, root=tmp_path)]
    assert hits == [
        "_SACK_KG = 60.0", "_QUINTAL_TO_MT = 10.0", "_KG_PER_MT = 1000.0",
        "BUSHELS_PER_MT_60LB = 36.7437", "_BUSHEL_LBS = 60.0",
        "MT_PER_MILLION_BUSHELS_SOY = 1000000 / 36.7437",
    ]


def test_the_inline_scan_catches_decimal_strings_and_bare_factors(tmp_path: Path) -> None:
    sample = tmp_path / "sample.py"
    sample.write_text(
        '"""1 MT = 36.7437 bushels."""\n'  # mentions a factor: not a hit
        "from decimal import Decimal\n"
        'F = {"beans": Decimal("36.7437") / Decimal("100")}\n'  # trust/derived.py's old shape
        "def f(x):\n    return x * 2204.62 / 100 + x * 1000\n"
    )
    hits = [h.split(" ", 1)[1] for h in _inline_unit_literals(sample, root=tmp_path)]
    assert hits == ["'36.7437'", "2204.62"]


def test_a_home_currency_price_converts_at_one_rate_in_one_place() -> None:
    """The FX leg of invariant 7: MATIF's EUR/t and every home_per_mt Source multiply here.

    473.00 EUR/t at 1.1102 USD per EUR is 525.1246 USD/MT (worked by hand)."""
    assert units.home_per_mt_to_usd_mt(473.0, 1.1102) == pytest.approx(525.1246)
    with pytest.raises(ValueError, match="rate"):
        units.home_per_mt_to_usd_mt(473.0, 0.0)
