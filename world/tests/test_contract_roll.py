"""A continuous futures leg's one-session move is measured on ONE named contract (#701, invariant 8).

The provider's front-month series (CBOT `prices`, Dalian `dce_futures`) switches contracts on a roll,
so its two latest prints can be two different contracts. The move is then re-measured on the newer
contract's own prior close, or withheld with the reason.
"""
import sqlite3
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from contract_roll import session_move  # noqa: E402

OIL = "DCE Soybean Oil"
# Dalian soybean oil as stored (dce_contract_bars, checked against the 1 Dec validation): the provider's
# continuous series printed Y2701 on 26 Nov (8477) and Y2705 on 27 Nov (8347).
DCE_BARS = [
    ("Y2701", "2027-01", "2026-11-26", 8477.0), ("Y2705", "2027-05", "2026-11-26", 8219.0),
    ("Y2701", "2027-01", "2026-11-27", 8580.0), ("Y2705", "2027-05", "2026-11-27", 8347.0),
]
# CBOT soybean oil named contracts as stored (contract_bars, Layer 11).
CBOT_BARS = [
    ("ZLZ26.CBT", "2026-12", "2026-11-30", 58.4500007629395),
    ("ZLF27.CBT", "2027-01", "2026-11-30", 58.7900009155273),
    ("ZLZ26.CBT", "2026-12", "2026-12-01", 59.4099998474121),
    ("ZLF27.CBT", "2027-01", "2026-12-01", 59.6399993896484),
]


def db(dce=DCE_BARS, cbot=CBOT_BARS):
    c = sqlite3.connect(":memory:")
    c.execute("CREATE TABLE dce_contract_bars "
              "(contract TEXT, delivery_month TEXT, Date TEXT, Close REAL, commodity TEXT)")
    c.executemany("INSERT INTO dce_contract_bars VALUES (?,?,?,?,?)", [(*r, OIL) for r in dce])
    c.execute("CREATE TABLE contract_bars (ticker TEXT, contract_month TEXT, Date TEXT, Close REAL, commodity TEXT)")
    c.executemany("INSERT INTO contract_bars VALUES (?,?,?,?,?)", [(*r, "Soybean Oil") for r in cbot])
    return c


def test_dalian_roll_is_measured_on_the_new_contracts_own_prior_close():
    mv = session_move(db(), "dce_futures", OIL, "2026-11-27", 8347.0, "2026-11-26", 8477.0)
    assert mv["contract"] == "May 2027" and mv["contract_code"] == "Y2705"
    # Y2705's own 26 Nov close, not Y2701's 8477: +1.56%, where the cross-roll diff read -1.53%.
    assert mv["prior_close"] == 8219.0
    assert mv["rolled"] == "rolled from Jan 2027 to May 2027"
    assert mv["reason"] is None


def test_same_contract_both_sessions_keeps_the_continuous_prior_close():
    mv = session_move(db(), "prices", "Soybean Oil", "2026-12-01", 59.4099998474121,
                      "2026-11-30", 58.4500007629395)
    assert mv["contract_code"] == "ZLZ26.CBT" and mv["contract"] == "Dec 2026"
    assert mv["prior_close"] == 58.4500007629395
    assert mv["rolled"] is None and mv["reason"] is None


def test_cbot_roll_without_the_new_contracts_prior_close_is_withheld():
    # The continuous series moves from ZLZ26 (30 Nov) to ZLF27 (1 Dec), and ZLF27's 30 Nov bar is not stored.
    bars = [r for r in CBOT_BARS if not (r[0] == "ZLF27.CBT" and r[2] == "2026-11-30")]
    mv = session_move(db(cbot=bars), "prices", "Soybean Oil", "2026-12-01", 59.6399993896484,
                      "2026-11-30", 58.4500007629395)
    assert mv["prior_close"] is None
    assert mv["reason"] == ("no like-for-like session move: rolled from Dec 2026 to Jan 2027 and no "
                            "Jan 2027 close is stored for 2026-11-30")


def test_a_leg_whose_contract_cannot_be_named_is_withheld():
    mv = session_move(db(), "dce_futures", "DCE Soybean No.1", "2026-12-02", 5113.0, "2026-12-01", 5056.0)
    assert mv["contract"] is None and mv["prior_close"] is None
    assert mv["reason"] == "contract not identified (no named-contract bar stored), so a roll cannot be ruled out"


# ── measure_leg: a world.json price leg's 1-day move, rewritten on one contract ───────────────────
from contract_roll import measure_leg  # noqa: E402

CNY_USD = 0.14  # one rate for both days, so the USD move equals the CNY move


def dalian_leg(close=8347.0, cross_pct=(8347 - 8477) / 8477 * 100):
    return {"key": OIL, "as_of": "2026-11-27", "home_value": close, "usd_mt": close * CNY_USD,
            "chg_1_pct": cross_pct, "home_chg_1_pct": cross_pct, "move_notes": []}


def test_a_rolled_leg_publishes_the_move_on_the_new_contract():
    leg = dalian_leg()
    measure_leg(db(), "dce_futures", leg, "2026-11-26", 8477.0, lambda close, day: close * CNY_USD)
    want = (8347 - 8219) / 8219 * 100  # +1.557%: Y2705 both days
    assert abs(leg["chg_1_pct"] - want) < 1e-9 and abs(leg["home_chg_1_pct"] - want) < 1e-9
    sm = leg["session_move"]
    assert sm["contract_code"] == "Y2705" and sm["prior_home_value"] == 8219.0
    assert abs(sm["usd_chg"] - (8347 - 8219) * CNY_USD) < 1e-9
    assert leg["move_notes"] == ["session move: rolled from Jan 2027 to May 2027, measured on May 2027 both days"]


def test_a_leg_with_no_like_for_like_move_withholds_it_with_the_reason():
    leg = {"key": "DCE Soybean No.1", "as_of": "2026-12-02", "home_value": 5113.0, "usd_mt": 5113.0 * CNY_USD,
           "chg_1_pct": 1.19, "home_chg_1_pct": 1.13, "move_notes": []}
    measure_leg(db(), "dce_futures", leg, "2026-12-01", 5056.0, lambda close, day: close * CNY_USD)
    assert leg["chg_1_pct"] is None and leg["home_chg_1_pct"] is None
    assert leg["session_move"]["usd_chg"] is None
    assert leg["move_notes"] == ["session move withheld: contract not identified (no named-contract bar stored), "
                                 "so a roll cannot be ruled out"]


def test_an_unrolled_leg_keeps_its_move_and_names_its_contract():
    leg = {"key": "Soybean Oil", "as_of": "2026-12-01", "home_value": 59.4099998474121, "usd_mt": 1309.7,
           "chg_1_pct": 1.6424, "home_chg_1_pct": 1.6424, "move_notes": []}
    measure_leg(db(), "prices", leg, "2026-11-30", 58.4500007629395, lambda close, day: 1288.53)
    assert leg["chg_1_pct"] == 1.6424 and leg["move_notes"] == []
    assert leg["session_move"]["contract"] == "Dec 2026"
    assert abs(leg["session_move"]["usd_chg"] - (1309.7 - 1288.53)) < 1e-9


def test_a_five_obs_move_across_the_roll_is_measured_on_the_new_contract():
    # 24 Nov: the continuous series printed Y2701 (8489); Y2705's own close that day was 8194.
    bars = DCE_BARS + [("Y2701", "2027-01", "2026-11-24", 8489.0), ("Y2705", "2027-05", "2026-11-24", 8194.0)]
    leg = {**dalian_leg(), "chg_5_pct": (8347 - 8489) / 8489 * 100, "home_chg_5_pct": (8347 - 8489) / 8489 * 100}
    measure_leg(db(dce=bars), "dce_futures", leg, "2026-11-24", 8489.0, lambda close, day: close * CNY_USD, back=5)
    want = (8347 - 8194) / 8194 * 100
    assert abs(leg["chg_5_pct"] - want) < 1e-9 and abs(leg["home_chg_5_pct"] - want) < 1e-9
    assert leg["chg_1_pct"] == dalian_leg()["chg_1_pct"]  # only the 5-obs move is touched
    assert "session_move" not in leg
    assert leg["move_notes"] == ["5-obs move: rolled from Jan 2027 to May 2027, measured on May 2027 both days"]


def test_a_twenty_one_obs_move_with_no_like_for_like_close_is_withheld():
    leg = {**dalian_leg(), "chg_21_pct": -3.2, "home_chg_21_pct": -3.0}
    measure_leg(db(), "dce_futures", leg, "2026-10-28", 8100.0, lambda close, day: close * CNY_USD, back=21)
    assert leg["chg_21_pct"] is None and leg["home_chg_21_pct"] is None
    assert leg["move_notes"] == ["21-obs move withheld: contract not identified (no named-contract bar stored), "
                                 "so a roll cannot be ruled out"]
