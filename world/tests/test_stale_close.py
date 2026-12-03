"""The stale-close guard: which DCE closes are withheld from data/world.json.

Run: ~/Documents/Coding_Projects/Mirror-Market/.venv/bin/python -m pytest tests/
"""
import sqlite3
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from stale_close import withheld_reason  # noqa: E402

# Dalian soybean oil Y2705 as the exchange printed it (checked against Sina daily + 1-minute bars):
# the close is 8347 on all three sessions, but the bar itself moves every day.
Y2705 = [
    ("2026-11-27", 8240, 8363, 8240, 8347, 138302, 8312),
    ("2026-11-30", 8311, 8388, 8304, 8347, 110052, 8346),
    ("2026-12-01", 8339, 8369, 8301, 8347, 111935, 8334),
]


def bars(rows, key="Y2705"):
    conn = sqlite3.connect(":memory:")
    conn.execute("CREATE TABLE dce_contract_bars (contract TEXT, Date TEXT, Open REAL, High REAL, "
                 "Low REAL, Close REAL, Volume REAL, Settle REAL)")
    conn.executemany("INSERT INTO dce_contract_bars VALUES (?,?,?,?,?,?,?,?)", [(key, *r) for r in rows])
    return conn


def reason(rows, as_of="2026-12-01"):
    return withheld_reason(bars(rows), "dce_contract_bars", "contract", "Y2705", as_of)


def test_a_close_repeated_while_the_bar_moves_is_published():
    assert reason(Y2705) is None


def test_a_whole_bar_frozen_for_three_sessions_is_withheld():
    frozen = [(d, 8339, 8369, 8301, 8347, 111935, s) for d, *_, s in Y2705]
    why = reason(frozen)
    assert why is not None
    assert "frozen" in why and "2026-12-01" in why
    assert "stale close" in why  # the marker export_overnight and export_crush follow


def test_a_close_outside_the_days_range_is_withheld():
    bad = Y2705[:2] + [("2026-12-01", 8339, 8369, 8301, 8400, 111935, 8334)]
    why = reason(bad)
    assert why is not None
    assert "outside" in why and "8,400" in why
    assert "stale close" in why


def test_a_withheld_leg_publishes_no_move_of_any_kind():
    from stale_close import stale_close_guard

    conn = sqlite3.connect(":memory:")
    conn.execute("CREATE TABLE dce_futures (commodity TEXT, Date TEXT, Open REAL, High REAL, Low REAL, "
                 "Close REAL, Volume REAL)")
    conn.executemany("INSERT INTO dce_futures VALUES (?,?,?,?,?,?,?)",
                     [("DCE Soybean Oil", d, 8339, 8369, 8301, 8347, 111935) for d, *_ in Y2705])
    leg = {"key": "DCE Soybean Oil", "as_of": "2026-12-01", "home_value": 8347.0, "usd_mt": 1180.0,
           "chg_1_pct": 0.0, "home_chg_1_pct": 0.0,
           "session_move": {"contract_code": "Y2705", "prior_home_value": 8347.0, "usd_chg": 0.4}}
    payload = {"markets": {"dalian": {"blocks": {"price": {"data": {"legs": [leg]}}}}}}
    assert stale_close_guard(payload, conn) == ["dalian:DCE Soybean Oil"]
    assert leg["usd_mt"] is None and leg["chg_1_pct"] is None
    assert leg["session_move"] is None
