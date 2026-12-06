"""A JSE MTM move across a roll is struck on the new month's own prior mark (#737, invariant 8).

The South Africa headline (`jse_mtm_prices`) is the largest-open-interest month, so it rolls
(Dec-26 → Mar-27). The JSE publishes every month's own MTM each session (`jse_mtm_curve`), so the
move across the roll is measurable on ONE contract: Mar-27 on both days. The price block measures it
there (`app.contract_roll.session_move`, the one site) and withholds, with the reason, only when the
new month's prior mark is not stored. Values: the JSE's own AGR files for 30 Nov / 1 Dec 2026.
"""

from __future__ import annotations

import sqlite3
from datetime import date

import pytest

from app.block_builders import SiteContext, ledger_block, price_block
from app.markets import load_markets
from pipeline import schema

SOY, SUN = "Soybean (SAFEX)", "Sunflower (SAFEX)"
TODAY = date(2026, 12, 2)
ZAR_USD = 0.0575  # one rate both days, so the USD move equals the ZAR move
HEADLINE = [("2026-11-30", SOY, 9180.0, "DEC26"), ("2026-12-01", SOY, 9269.0, "MAR27")]
CURVE = [  # (Date, commodity, contract, mtm)
    ("2026-11-30", SOY, "DEC26", 9180.0),
    ("2026-11-30", SOY, "MAR27", 9299.0),
    ("2026-11-30", SUN, "MAR27", 9400.0),  # same code, other commodity: never read for soy
    ("2026-12-01", SOY, "MAR27", 9269.0),
]


def jse_db(curve=CURVE) -> sqlite3.Connection:
    conn = sqlite3.connect(":memory:")
    for ddl in (schema._CREATE_CURRENCIES, schema._CREATE_JSE_MTM_PRICES, schema._CREATE_JSE_MTM_CURVE):
        conn.execute(ddl)
    for day in ("2026-11-30", "2026-12-01"):
        conn.execute("INSERT INTO currencies (pair, Date, Close) VALUES ('ZAR/USD', ?, ?)", (day, ZAR_USD))
    conn.executemany(
        "INSERT INTO jse_mtm_prices (Date, commodity, Close, Volume, open_interest, contract) "
        "VALUES (?,?,?,1,1,?)", HEADLINE)
    conn.executemany(
        "INSERT INTO jse_mtm_curve (Date, commodity, contract, contract_month, mtm, volume, open_interest, "
        "section) VALUES (?,?,?,'',?,1,1,'test')", curve)
    conn.commit()
    return conn


@pytest.fixture(scope="module")
def registry():
    return load_markets()


def _soy(registry, conn) -> dict:
    state, reason, data = price_block(registry["south_africa"], SiteContext(conn=conn, today=TODAY))
    assert state == "ok", reason
    return next(leg for leg in data["legs"] if leg["key"] == SOY)


def test_a_session_move_across_the_roll_is_measured_on_the_new_months_own_prior_mark(registry):
    soy = _soy(registry, jse_db())
    # Mar-27 on both days: 9,269 vs its own 9,299 mark — not the Dec-26 headline (9,180),
    # which would read +0.97%, nor sunflower's Mar-27 (9,400).
    assert soy["home_chg_1_pct"] == pytest.approx((9269 - 9299) / 9299 * 100)
    assert soy["chg_1_pct"] == pytest.approx((9269 - 9299) / 9299 * 100)
    assert "session move: rolled from Dec 2026 to Mar 2027, measured on Mar 2027 both days" in soy["move_notes"]
    sm = soy["session_move"]
    assert (sm["contract"], sm["contract_code"]) == ("Mar 2027", "MAR27")
    assert sm["rolled"] == "rolled from Dec 2026 to Mar 2027"
    assert (sm["prior_as_of"], sm["prior_home_value"]) == ("2026-11-30", 9299.0)
    assert sm["usd_chg"] == pytest.approx((9269 - 9299) * ZAR_USD)


def test_without_the_new_months_prior_mark_the_move_is_withheld_with_the_reason(registry):
    soy = _soy(registry, jse_db(curve=[r for r in CURVE if (r[0], r[1], r[2]) != ("2026-11-30", SOY, "MAR27")]))
    assert soy["chg_1_pct"] is None and soy["home_chg_1_pct"] is None
    reason = ("no like-for-like session move: rolled from Dec 2026 to Mar 2027 and no Mar 2027 close "
              "is stored for 2026-11-30")
    assert f"session move withheld: {reason}" in soy["move_notes"]
    assert soy["session_move"]["reason"] == reason


def test_the_ledger_leg_measures_the_roll_on_the_same_rule(registry):
    state, reason, data = ledger_block(registry["south_africa"], SiteContext(conn=jse_db(), today=TODAY),
                                       markets=registry)
    assert state == "ok", reason
    row = next(r for r in data["rows"] if r["leg_id"] == "south_africa:safex")
    assert row["home_chg_pct"] == pytest.approx((9269 - 9299) / 9299 * 100)
    assert row["move_note"] == "move: rolled from Dec 2026 to Mar 2027, measured on Mar 2027 both days"
