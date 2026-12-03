"""A continuous futures leg's move is measured on ONE named contract (#701, #737, invariant 8).

The provider's front-month series (CBOT `prices`, Dalian `dce_futures`) switches contracts on a roll,
so its two latest prints can be two different contracts. The move is then re-measured on the newer
contract's own prior close, or withheld with the reason. app.contract_roll is the one site of the rule;
price_block's use of it is tested in test_price_block_named_moves.py.
"""
import sqlite3

from app.contract_roll import FUTURES_TABLES, leg_contract, own_close, session_move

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


# ── the JSE MTM headline (#706): the row names its month; a roll reads that month's own prior mark ──
SOY, SUN = "Soybean (SAFEX)", "Sunflower (SAFEX)"


def jse_db():
    con = sqlite3.connect(":memory:")
    con.execute("CREATE TABLE jse_mtm_prices (Date TEXT, commodity TEXT, Close REAL, Volume REAL, "
                "open_interest REAL, contract TEXT)")
    con.execute("CREATE TABLE jse_mtm_curve (Date TEXT, commodity TEXT, contract TEXT, mtm REAL)")
    con.executemany("INSERT INTO jse_mtm_prices VALUES (?,?,?,?,?,?)", [
        ("2026-11-30", SOY, 9180.0, 900.0, 5000.0, "DEC26"),
        ("2026-12-01", SOY, 9269.0, 1986.0, 5490.0, "MAR27"),
    ])
    con.executemany("INSERT INTO jse_mtm_curve VALUES (?,?,?,?)", [
        ("2026-11-30", SOY, "DEC26", 9180.0),
        ("2026-11-30", SOY, "MAR27", 9299.0),
        ("2026-11-30", SUN, "MAR27", 9400.0),  # same code, other commodity: never read for soy
        ("2026-12-01", SOY, "MAR27", 9269.0),
    ])
    return con


def test_the_jse_leg_names_the_headline_month_and_a_roll_reads_that_months_own_prior_mark():
    c = jse_db()
    assert "jse_mtm_prices" in FUTURES_TABLES
    assert leg_contract(c, "jse_mtm_prices", SOY, "2026-12-01", 9269.0) == {
        "ticker": "MAR27", "month": "2027-03", "contract": "Mar 2027"}
    assert leg_contract(c, "jse_mtm_prices", SOY, "2026-11-30", 9180.0)["ticker"] == "DEC26"
    # MAR27 soy's own mark on 30 Nov (9,299), not the Dec-26 headline (9,180) nor sunflower's 9,400.
    assert own_close(c, "jse_mtm_prices", "MAR27", "2026-11-30", SOY) == 9299.0
