"""B47 (#622): a stored forward-curve leg captured before Yahoo finished the bar
is corrected once the final bar is in ``contract_bars``.

``forward_curve`` is keyed by ``fetched_date``, so a row was written once and
never re-read: 671 of 1,037 soy rows in ``data/history/`` hold a value that is
not their own observation date's final close (an overnight print or a last
trade). ``contract_bars`` (Layer 11b) re-fetches every listed contract in full
on every daily run, so it holds the final bar. The repair copies that bar onto
the curve leg — the same ticker, the same session — and nothing else.
"""

from __future__ import annotations

import logging
import sqlite3
from datetime import date

import pandas as pd
import pytest

from pipeline import store

TODAY = date(2026, 11, 27)


def _curve_row(fetched: str, ticker: str, close: float, observed: str | None = "2026-11-24",
               volume: float | None = 4244.0, commodity: str = "Soybean Oil") -> tuple:
    return (commodity, "2027-01-01" if "F27" in ticker else "2027-03-01", ticker[:6], ticker,
            close, observed, volume, None, fetched)


def _bar_row(ticker: str, day: str, close: float, fetched: str, volume: float | None = 80123.0,
             commodity: str = "Soybean Oil") -> tuple:
    return (commodity, ticker, "2027-01-01", day, close, close, close, close, volume, fetched)


def _seed(db: str, curve: list[tuple], bars: list[tuple]) -> None:
    with sqlite3.connect(db) as conn:
        conn.executemany(
            "INSERT INTO forward_curve (commodity, contract_month, label, ticker, close, "
            "observation_date, volume, open_interest, fetched_date) VALUES (?,?,?,?,?,?,?,?,?)",
            curve,
        )
        conn.executemany(
            "INSERT INTO contract_bars (commodity, ticker, contract_month, Date, Open, High, Low, "
            "Close, Volume, fetched_date) VALUES (?,?,?,?,?,?,?,?,?,?)",
            bars,
        )


def _curve(db: str) -> pd.DataFrame:
    with sqlite3.connect(db) as conn:
        return pd.read_sql(
            "SELECT fetched_date, ticker, close, volume FROM forward_curve ORDER BY fetched_date, ticker",
            conn,
        )


def test_an_overnight_capture_is_replaced_by_the_final_bar(patched_db) -> None:
    """The ticket fixture: the 2026-11-25 ZLF27 leg holds 57.84 at observation
    11-24 with volume 4,244 — an overnight print. The final 11-24 bar is 58.32
    on ~80k contracts, fetched on 11-26 (after New York midnight)."""
    _seed(str(patched_db),
          [_curve_row("2026-11-25", "ZLF27.CBT", 57.84), _curve_row("2026-11-25", "ZLH27.CBT", 57.90)],
          [_bar_row("ZLF27.CBT", "2026-11-24", 58.32, "2026-11-26"),
           _bar_row("ZLH27.CBT", "2026-11-24", 58.41, "2026-11-26", volume=20000.0)])

    repaired = store.repair_forward_curve(today=TODAY)

    assert repaired == {"Soybean Oil": 2}
    out = _curve(str(patched_db))
    assert out.close.tolist() == [58.32, 58.41]
    assert out.volume.tolist() == [80123.0, 20000.0]


def test_a_leg_already_equal_to_the_final_bar_is_not_counted(patched_db) -> None:
    _seed(str(patched_db), [_curve_row("2026-11-25", "ZLF27.CBT", 58.32, volume=80123.0)],
          [_bar_row("ZLF27.CBT", "2026-11-24", 58.32, "2026-11-26")])
    assert store.repair_forward_curve(today=TODAY) == {}


def test_a_bar_not_provably_final_is_never_copied(patched_db) -> None:
    """A bar fetched the day after its label may have been read before New
    York midnight (04:00/05:00 UTC), so it proves nothing. Copying it would
    swap one pre-final value for another."""
    _seed(str(patched_db), [_curve_row("2026-11-25", "ZLF27.CBT", 57.84)],
          [_bar_row("ZLF27.CBT", "2026-11-24", 57.82, "2026-11-25")])
    assert store.repair_forward_curve(today=TODAY) == {}
    assert _curve(str(patched_db)).close.tolist() == [57.84]


def test_a_snapshot_is_repaired_whole_or_not_at_all(patched_db, caplog) -> None:
    """Invariant 8: a curve is one session's number. Repairing some legs of a
    snapshot and leaving the rest overnight prints would turn the overnight
    move into fake curve structure, so a snapshot with any leg lacking a
    final bar keeps every leg as captured, and says so."""
    _seed(str(patched_db),
          [_curve_row("2026-11-25", "ZLF27.CBT", 57.84), _curve_row("2026-11-25", "ZLH27.CBT", 57.90)],
          [_bar_row("ZLF27.CBT", "2026-11-24", 58.32, "2026-11-26")])  # no ZLH27 bar
    with caplog.at_level(logging.WARNING, logger="pipeline.store"):
        assert store.repair_forward_curve(today=TODAY) == {}
    assert _curve(str(patched_db)).close.tolist() == [57.84, 57.90]
    assert "ZLH27.CBT" in caplog.text and "not repaired" in caplog.text


def test_a_leg_with_no_observation_date_is_left_alone(patched_db) -> None:
    """Rows from before observation_date existed never said which session
    they were. Matching them to one would invent it."""
    _seed(str(patched_db), [_curve_row("2026-11-25", "ZLF27.CBT", 57.84, observed=None)],
          [_bar_row("ZLF27.CBT", "2026-11-24", 58.32, "2026-11-26")])
    assert store.repair_forward_curve(today=TODAY) == {}


def test_the_repair_is_bounded_by_its_lookback(patched_db) -> None:
    _seed(str(patched_db),
          [_curve_row("2026-07-01", "ZLF27.CBT", 57.84, observed="2026-06-30")],
          [_bar_row("ZLF27.CBT", "2026-06-30", 58.32, "2026-11-26")])
    assert store.repair_forward_curve(today=TODAY, lookback_days=30) == {}
    assert store.repair_forward_curve(today=TODAY, lookback_days=200) == {"Soybean Oil": 1}


def test_the_repair_is_idempotent_and_logged(patched_db, caplog) -> None:
    _seed(str(patched_db), [_curve_row("2026-11-25", "ZLF27.CBT", 57.84)],
          [_bar_row("ZLF27.CBT", "2026-11-24", 58.32, "2026-11-26")])
    with caplog.at_level(logging.WARNING, logger="pipeline.store"):
        assert store.repair_forward_curve(today=TODAY) == {"Soybean Oil": 1}
    assert "Soybean Oil" in caplog.text and "2026-11-25" in caplog.text and "2026-11-24" in caplog.text
    assert store.repair_forward_curve(today=TODAY) == {}


def test_a_lookback_below_one_day_is_refused(patched_db) -> None:
    with pytest.raises(ValueError, match="lookback"):
        store.repair_forward_curve(today=TODAY, lookback_days=0)


# Review of #627 (2026-11-25): the whole-snapshot rule held only for snapshots
# whose every leg carried one observation date, because legs without one were
# filtered out before the snapshot was judged.


def test_a_snapshot_with_an_undated_leg_is_not_part_repaired(patched_db, caplog) -> None:
    """One dated leg and one undated leg: repairing the dated one alone would
    leave the curve half final, half as captured — the half-repair invariant 8
    forbids. ``build_curve`` stops new snapshots of this shape; the repair must
    refuse it anyway rather than rely on that."""
    _seed(str(patched_db),
          [_curve_row("2026-11-25", "ZLF27.CBT", 57.84),
           _curve_row("2026-11-25", "ZLH27.CBT", 57.90, observed=None)],
          [_bar_row("ZLF27.CBT", "2026-11-24", 58.32, "2026-11-26"),
           _bar_row("ZLH27.CBT", "2026-11-24", 58.41, "2026-11-26")])
    with caplog.at_level(logging.WARNING, logger="pipeline.store"):
        assert store.repair_forward_curve(today=TODAY) == {}
    assert _curve(str(patched_db)).close.tolist() == [57.84, 57.90]
    assert "not repaired" in caplog.text


def test_a_snapshot_spanning_two_observation_dates_is_not_repaired(patched_db, caplog) -> None:
    """A snapshot is one session. Legs on two observation dates are not one
    curve to correct, so none is touched and the reason is logged."""
    _seed(str(patched_db),
          [_curve_row("2026-11-25", "ZLF27.CBT", 57.84),
           _curve_row("2026-11-25", "ZLH27.CBT", 57.90, observed="2026-11-23")],
          [_bar_row("ZLF27.CBT", "2026-11-24", 58.32, "2026-11-26"),
           _bar_row("ZLH27.CBT", "2026-11-23", 58.41, "2026-11-26")])
    with caplog.at_level(logging.WARNING, logger="pipeline.store"):
        assert store.repair_forward_curve(today=TODAY) == {}
    assert _curve(str(patched_db)).close.tolist() == [57.84, 57.90]
    assert "not repaired" in caplog.text


def test_a_final_bar_without_volume_never_blanks_a_learned_volume(patched_db) -> None:
    """Invariant 2: NULL is "never learned". A final bar whose volume Yahoo
    did not serve corrects the close and keeps the leg's own volume."""
    _seed(str(patched_db), [_curve_row("2026-11-25", "ZLF27.CBT", 57.84, volume=1000.0)],
          [_bar_row("ZLF27.CBT", "2026-11-24", 58.32, "2026-11-26", volume=None)])
    assert store.repair_forward_curve(today=TODAY) == {"Soybean Oil": 1}
    out = _curve(str(patched_db))
    assert out.close.tolist() == [58.32]
    assert out.volume.tolist() == [1000.0]


def test_a_final_bar_cannot_carry_a_null_close(patched_db) -> None:
    """Owner advisory item 2 (review of #627): the repair copies ``cb.Close``
    whenever it differs from the leg, and ``None != 57.84`` is true, so a NULL
    close would blank a leg. It cannot reach the repair: ``contract_bars.Close``
    is ``NOT NULL`` (``pipeline/schema.py``), so such a bar is never stored."""
    with pytest.raises(sqlite3.IntegrityError, match="NOT NULL"):
        _seed(str(patched_db), [], [_bar_row("ZLF27.CBT", "2026-11-24", None, "2026-11-26")])  # type: ignore[arg-type]


@pytest.mark.parametrize(
    "fetched,repaired",
    [
        ("2026-08-23", {}),  # Sun, D+2: case E1 of #626 — Yahoo still served the pre-final 88.28
        ("2026-08-24", {}),  # Mon: still before 00:00 New York ending the next weekday
        ("2026-08-25", {}),  # Tue UTC date starts 20:00 EDT Mon — the cutoff is Tue 04:00 UTC
        ("2026-08-26", {"Cotton": 1}),  # Wed: every fetch that day is past the ICE cutoff
    ],
)
def test_an_ice_bar_is_provably_final_only_under_the_ice_rule(patched_db, fetched, repaired) -> None:
    """B48 (#626): the repair's proof is the guard's own venue rule. A Fri ICE
    bar fetched on the Sunday passes "fetched >= D+2" but was revised Monday."""
    _seed(str(patched_db),
          [_curve_row("2026-08-21", "CTZ26.NYB", 88.10, observed="2026-08-21", commodity="Cotton")],
          [_bar_row("CTZ26.NYB", "2026-08-21", 88.35, fetched, commodity="Cotton")])
    assert store.repair_forward_curve(today=date(2026, 8, 30)) == repaired


# --- #681: volume ------------------------------------------------------------
# A leg captured since #681 holds no volume for its own session (Yahoo was
# serving the prior session's); the repair gives it the final one. And the
# repair never judges a volume by equality with the session before, so equal
# final volumes stand.

def test_a_withheld_leg_volume_is_filled_from_the_final_bar(patched_db) -> None:
    """The ticket shape: the 11-25 ZSF27 leg captured on 11-26 had its carry
    (11-24's 145,735) withheld; the final 11-25 bar, 140,456, is read 11-28."""
    _seed(str(patched_db),
          [_curve_row("2026-11-26", "ZSF27.CBT", 1244.0, observed="2026-11-25", volume=None,
                      commodity="Soybeans")],
          [_bar_row("ZSF27.CBT", "2026-11-24", 1234.0, "2026-11-28", volume=145735.0,
                    commodity="Soybeans"),
           _bar_row("ZSF27.CBT", "2026-11-25", 1244.0, "2026-11-28", volume=140456.0,
                    commodity="Soybeans")])

    assert store.repair_forward_curve(today=date(2026, 11, 28)) == {"Soybeans": 1}
    assert _curve(str(patched_db)).volume.tolist() == [140456.0]


def test_a_carried_leg_volume_from_before_681_is_replaced_by_the_final(patched_db) -> None:
    _seed(str(patched_db),
          [_curve_row("2026-11-26", "ZSF27.CBT", 1244.0, observed="2026-11-25", volume=145735.0,
                      commodity="Soybeans")],
          [_bar_row("ZSF27.CBT", "2026-11-25", 1244.0, "2026-11-28", volume=140456.0,
                    commodity="Soybeans")])
    store.repair_forward_curve(today=date(2026, 11, 28))
    assert _curve(str(patched_db)).volume.tolist() == [140456.0]


def test_final_volumes_that_legitimately_match_the_prior_session_are_kept(patched_db) -> None:
    """Equal consecutive final volumes are real (1 in 2,781 in the committed
    history). A leg already holding its final is untouched — not blanked."""
    _seed(str(patched_db),
          [_curve_row("2026-11-20", "ZSF27.CBT", 1220.75, observed="2026-11-19", volume=90000.0,
                      commodity="Soybeans")],
          [_bar_row("ZSF27.CBT", "2026-11-18", 1207.5, "2026-11-28", volume=90000.0,
                    commodity="Soybeans"),
           _bar_row("ZSF27.CBT", "2026-11-19", 1220.75, "2026-11-28", volume=90000.0,
                    commodity="Soybeans")])
    assert store.repair_forward_curve(today=date(2026, 11, 28)) == {}
    assert _curve(str(patched_db)).volume.tolist() == [90000.0]


def test_a_withheld_bar_volume_never_blanks_a_legs_final_volume(patched_db) -> None:
    """contract_bars re-fetched while the bar was still young stores NULL
    volume; that is "not learned", and must not erase what the leg holds."""
    _seed(str(patched_db),
          [_curve_row("2026-11-26", "ZSF27.CBT", 1243.0, observed="2026-11-25", volume=140456.0,
                      commodity="Soybeans")],
          [_bar_row("ZSF27.CBT", "2026-11-25", 1244.0, "2026-11-27", volume=None,
                    commodity="Soybeans")])
    assert store.repair_forward_curve(today=date(2026, 11, 28)) == {"Soybeans": 1}
    out = _curve(str(patched_db))
    assert out.close.tolist() == [1244.0]
    assert out.volume.tolist() == [140456.0]
