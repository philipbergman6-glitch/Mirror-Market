"""ICE US cotton and sugar (CT/SB) have their own latency entry (#669).

Owner decision 2026-12-08: the masthead stays CBOT-led; ICE CT/SB age is
measured from their own rows and judged against an ICE objective. Under the
ICE finality rule (B48 #626) the bar labelled D is final at 00:00 New York
ending the next weekday, the same midnight that finishes CBOT's bar for that
next weekday. So the board slot that fetches CBOT D at 01:00 New York
fetches ICE D-1: one weekday behind CBOT, and that is what the objective says.

Every clock is injected.
"""

from __future__ import annotations

from datetime import date, datetime, timedelta, timezone
from zoneinfo import ZoneInfo

import pytest

from latency.domain import (
    ICE_SOFTS,
    LAYER_LATENCY_BY_KEY,
    OBJECTIVES,
    LatencyClass,
    Verdict,
)
from latency.measure import measure_from_rows

UTC = timezone.utc
NY = ZoneInfo("America/New_York")
ICE = LAYER_LATENCY_BY_KEY[ICE_SOFTS]


def _ny(year, month, day, hour, minute=0) -> datetime:
    return datetime(year, month, day, hour, minute, tzinfo=NY)


def _measure(observed: str, fetched: datetime):
    """The ICE entry measured from one row, as the board slot would leave it."""
    row = {
        "status": "success",
        "observed_at": observed,
        "fetch_started_at": (fetched - timedelta(minutes=1)).isoformat(),
        "fetch_completed_at": fetched.isoformat(),
        "stored_at": (fetched + timedelta(minutes=1)).isoformat(),
    }
    return measure_from_rows({ICE_SOFTS: row}, specs=(ICE,))[0]


# ---------------------------------------------------------------------------
# The objective
# ---------------------------------------------------------------------------


def test_the_ice_entry_has_its_own_class_and_objective():
    assert ICE.latency_class is LatencyClass.ICE_SOFTS
    objective = OBJECTIVES[LatencyClass.ICE_SOFTS]
    # The board's 12 h, one weekday later.
    assert objective.acquisition_target == OBJECTIVES[LatencyClass.BOARD_PRICE].acquisition_target + timedelta(days=1)
    assert objective.acquisition_target == timedelta(hours=36)
    for cites in ("#626", "14:20", "Regular Trading Hours", "01:00"):
        assert cites in objective.basis, cites


@pytest.mark.parametrize(
    ("label", "board_run"),
    [
        # Board slot, 01:05 New York: CBOT holds the session before the run's
        # day; ICE holds the one before that.
        ("2026-12-07", _ny(2026, 12, 9, 1, 5)),   # Mon bar, Wed run (CBOT Tue)
        ("2026-12-10", _ny(2026, 12, 12, 1, 5)),  # Thu bar, Sat run (CBOT Fri)
        ("2026-12-04", _ny(2026, 12, 8, 1, 5)),   # Fri bar, Tue run (CBOT Mon)
        ("2026-07-10", _ny(2026, 7, 14, 1, 5)),   # Fri bar in EDT
        ("2026-10-30", _ny(2026, 11, 3, 1, 5)),   # Fri bar over the DST-end Sunday
    ],
)
def test_the_board_slot_meets_the_ice_objective_one_weekday_behind_cbot(label, board_run):
    m = _measure(label, board_run)
    assert m.acquisition_verdict is Verdict.MEETS, (label, m.acquisition, m.acquisition_target)


@pytest.mark.parametrize(
    ("label", "late_run", "target"),
    [
        # Mon-Thu labels: 36 h from the 14:20 New York close, i.e. 02:20 New
        # York the second day on — 2h20m past the midnight that finalises it.
        ("2026-12-07", _ny(2026, 12, 9, 2, 21), timedelta(hours=36)),
        # A Friday label's floor runs over the weekend: 48 h more, the
        # provider's, not ours.
        ("2026-12-04", _ny(2026, 12, 8, 2, 21), timedelta(hours=84)),
    ],
)
def test_a_fetch_past_the_deadline_breaches(label, late_run, target):
    m = _measure(label, late_run)
    assert m.acquisition_target == target
    assert m.acquisition_verdict is Verdict.BREACHES
    assert m.verdict is Verdict.BREACHES


def test_a_fetch_one_more_weekday_stale_breaches():
    """Holding ICE two weekdays behind CBOT is a breach, not 'one weekday'."""
    m = _measure("2026-12-07", _ny(2026, 12, 10, 1, 5))  # Mon bar on Thu's run
    assert m.acquisition_verdict is Verdict.BREACHES


# ---------------------------------------------------------------------------
# One rule, not two: the entry reads the guard's own ICE finality
# ---------------------------------------------------------------------------


def test_the_ice_finality_is_the_guards_own_rule_for_every_label():
    from fetchers._settlement import ICE_US_SESSION

    assert ICE.finality is not None
    day = date(2026, 1, 1)
    while day.year < 2028:
        if day.weekday() < 5:
            assert ICE.finality.final_at(day) == ICE_US_SESSION.final_at(day), day
        day += timedelta(days=1)


def test_the_declared_floor_is_a_mon_to_thu_bar_and_fridays_add_the_weekend():
    """33h40m: 14:20 New York close to 00:00 New York two days on. Clocks
    change on a Sunday, so only a Friday bar's floor can move by an hour."""
    from fetchers._settlement import ICE_US_SESSION

    assert ICE.provider_delay == timedelta(hours=33, minutes=40)
    day = date(2026, 1, 1)
    while day.year < 2028:
        if day.weekday() < 5:
            closed = ICE.clock.instant(day)
            floor = ICE_US_SESSION.final_at(day) - closed
            if day.weekday() < 4:
                assert floor == ICE.provider_delay, day
            else:
                assert floor - ICE.provider_delay in (
                    timedelta(hours=47), timedelta(hours=48), timedelta(hours=49)
                ), day
        day += timedelta(days=1)


def test_the_ice_commodities_are_exactly_the_ones_the_guard_routes_to_ice():
    from config import COMMODITY_TICKERS
    from fetchers._settlement import ICE_US_SESSION, exchange_rule_for
    from latency.domain import ICE_SOFTS_COMMODITIES

    routed = {c for c, t in COMMODITY_TICKERS.items() if exchange_rule_for(t) is ICE_US_SESSION}
    assert set(ICE_SOFTS_COMMODITIES) == routed == {"Sugar", "Cotton"}


def test_a_friday_bars_cadence_wait_is_ours_alone_not_the_weekend():
    """Cadence wait subtracts the bar's own floor: a Tuesday 01:05 fetch of a
    Friday bar waited 65 minutes on us, not 49 hours."""
    m = _measure("2026-12-04", _ny(2026, 12, 8, 1, 5))
    assert m.provider_floor == timedelta(hours=81, minutes=40)
    assert m.cadence_wait == timedelta(hours=1, minutes=5)


# ---------------------------------------------------------------------------
# Measured from the ICE rows themselves, not prices.observed_at's max
# ---------------------------------------------------------------------------


@pytest.fixture
def db(tmp_path, monkeypatch):
    """A real database in tmp_path, every module-level path repointed."""
    import config
    import pipeline.connection as connection
    import pipeline.query as query
    import pipeline.store as store

    storage = tmp_path / "storage"
    storage.mkdir()
    db_path = str(storage / "test.db")
    for module in (config, connection, store, query):
        monkeypatch.setattr(module, "DB_PATH", db_path)
    monkeypatch.setattr(config, "STORAGE_DIR", str(storage))
    monkeypatch.setattr(store, "STORAGE_DIR", str(storage))
    store.init_database()
    return db_path


def _stamp_board(db_path: str, *, observed: date, fetched: datetime) -> None:
    """Both board layers fetched on one run, observed_at = the CBOT session."""
    from latency import clock as run_clock
    from pipeline.store import save_freshness

    run_clock.reset()
    for offset, layer in enumerate(("prices", "forward_curve")):
        clock = run_clock.start(layer)
        clock.fetch_started_at = fetched - timedelta(minutes=2) + timedelta(minutes=offset)
        clock.fetch_completed_at = fetched + timedelta(minutes=offset)
        clock.stored_at = fetched + timedelta(minutes=offset, seconds=30)
        clock.observed(observed)
        save_freshness(layer, rows_fetched=10, clock=clock)


def _insert(db_path: str, sql: str) -> None:
    import sqlite3

    with sqlite3.connect(db_path) as conn:
        conn.executescript(sql)


# The real 2026-12-08 run, from the committed history (read only):
# data_freshness prices observed_at 2026-12-07; forward_curve fetched
# 2026-12-08 holds Soybeans 2026-12-07, Cotton and Sugar 2026-12-04.
_TUESDAY_BOARD = """
    INSERT INTO prices (commodity, Date, Close) VALUES
        ('Soybeans','2026-12-07',1), ('Sugar','2026-12-03',1), ('Sugar','2026-12-04',1),
        ('Cotton','2026-12-04',1);
    INSERT INTO forward_curve (commodity, contract_month, observation_date, fetched_date) VALUES
        ('Soybeans','2027-01-01','2026-12-07','2026-12-08'),
        ('Sugar','2027-03-01','2026-12-04','2026-12-08'),
        ('Cotton','2027-03-01','2026-12-04','2026-12-08'),
        ('Cotton','2027-03-01','2026-12-03','2026-12-07');
"""


def test_the_ice_age_is_measured_from_the_ice_rows(db):
    from latency.measure import measure

    fetched = _ny(2026, 12, 8, 1, 5).astimezone(UTC)
    _stamp_board(db, observed=date(2026, 12, 7), fetched=fetched)
    _insert(db, _TUESDAY_BOARD)

    by_layer = {m.layer: m for m in measure()}
    ice, prices = by_layer[ICE_SOFTS], by_layer["prices"]
    # prices.observed_at is the CBOT session; the ICE entry is Friday's close.
    assert prices.spec.clock.session_of(prices.stamps.observed_at) == date(2026, 12, 7)
    assert ice.stamps.observed_at == _ny(2026, 12, 4, 14, 20)
    # Its fetch is the board run's: the stamps of the layer that holds the
    # oldest ICE leg (prices here, by order on a tie).
    assert ice.stamps.fetch_completed_at == fetched
    assert ice.acquisition_verdict is Verdict.MEETS


def test_the_oldest_ice_leg_wins_and_carries_its_layers_stamps(db):
    """A curve one session behind the front month must not hide behind it."""
    from latency.measure import measure

    fetched = _ny(2026, 12, 8, 1, 5).astimezone(UTC)
    _stamp_board(db, observed=date(2026, 12, 7), fetched=fetched)
    _insert(db, _TUESDAY_BOARD.replace(
        "('Cotton','2027-03-01','2026-12-04','2026-12-08')",
        "('Cotton','2027-03-01','2026-12-03','2026-12-08')",
    ))

    ice = {m.layer: m for m in measure()}[ICE_SOFTS]
    assert ice.stamps.observed_at == _ny(2026, 12, 3, 14, 20)
    assert ice.stamps.fetch_completed_at == fetched + timedelta(minutes=1)  # forward_curve's
    # Thursday's bar on Tuesday's run: two weekdays behind CBOT.
    assert ice.acquisition_verdict is Verdict.BREACHES


def test_a_missing_ice_leg_withholds_the_observation_rather_than_guessing(db):
    from latency.measure import measure

    fetched = _ny(2026, 12, 8, 1, 5).astimezone(UTC)
    _stamp_board(db, observed=date(2026, 12, 7), fetched=fetched)
    _insert(db, _TUESDAY_BOARD.replace("('Cotton','2026-12-04',1);", "('Soybeans','2026-12-04',1);"))

    ice = {m.layer: m for m in measure()}[ICE_SOFTS]
    assert ice.status == "success"  # the board ran; only the ICE date is withheld
    assert ice.stamps.observed_at is None
    assert ice.acquisition_verdict is Verdict.UNKNOWN


def test_no_board_run_means_the_ice_entry_was_not_run(db):
    from latency.measure import measure

    ice = {m.layer: m for m in measure()}[ICE_SOFTS]
    assert ice.status == "not-run"
    assert ice.verdict is Verdict.UNKNOWN


# ---------------------------------------------------------------------------
# Surfaces: the masthead stays CBOT-led; the manifest states the ICE verdict
# ---------------------------------------------------------------------------


def _board_and_ice(fetched: datetime):
    row = lambda day: {  # noqa: E731
        "status": "success", "observed_at": day,
        "fetch_started_at": (fetched - timedelta(minutes=1)).isoformat(),
        "fetch_completed_at": fetched.isoformat(), "stored_at": fetched.isoformat(),
    }
    return measure_from_rows(
        {"prices": row("2026-12-07"), ICE_SOFTS: row("2026-12-04")},
        specs=(LAYER_LATENCY_BY_KEY["prices"], ICE),
    )


def test_the_masthead_age_is_not_aged_from_the_ice_entry():
    """Owner decision on #669: the masthead stays CBOT-led."""
    from latency.domain import age_at
    from latency.measure import worst_observation_age

    now = _ny(2026, 12, 8, 6, 0).astimezone(UTC)
    prices, ice = _board_and_ice(_ny(2026, 12, 8, 1, 5).astimezone(UTC))
    assert age_at(ice, now) > age_at(prices, now)
    assert worst_observation_age([prices, ice], now) == age_at(prices, now)


def test_the_manifest_row_states_the_bars_own_target_and_floor():
    """A Friday bar's 84 h target is not the class's 36 h; the row says which
    number it was judged against, beside the class objective."""
    from latency.report import to_dict

    now = _ny(2026, 12, 8, 6, 0).astimezone(UTC)
    block = to_dict(list(_board_and_ice(_ny(2026, 12, 8, 1, 5).astimezone(UTC))), now)
    ice = next(row for row in block["layers"] if row["layer"] == ICE_SOFTS)
    assert ice["class"] == "ice_softs"
    assert ice["acquisition_target_s"] == 84 * 3600
    assert ice["provider_floor_s"] == (81 * 60 + 40) * 60
    assert ice["acquisition_verdict"] == "meets"
    assert block["objectives"]["ice_softs"]["acquisition_target_s"] == 36 * 3600
    prices = next(row for row in block["layers"] if row["layer"] == "prices")
    assert prices["acquisition_target_s"] == 12 * 3600


# ---------------------------------------------------------------------------
# Gates: the excuse for a late start, and which slot fails on the ICE entry
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("label", "started", "late"),
    [
        ("2026-12-07", _ny(2026, 12, 9, 2, 30), True),    # Mon bar, past Wed 02:20
        ("2026-12-07", _ny(2026, 12, 9, 1, 0), False),    # inside the objective
        ("2026-12-04", _ny(2026, 12, 8, 3, 0), True),     # Fri bar, past Tue 02:20
        ("2026-12-04", _ny(2026, 12, 8, 1, 0), False),
        # Thursday's bar on Tuesday: Friday's was final, so it is stale data.
        ("2026-12-03", _ny(2026, 12, 8, 3, 0), False),
    ],
)
def test_a_late_start_is_judged_on_the_ice_rule(label, started, late):
    """The newest ICE bar at a fetch is the newest one the ICE rule had made
    final — never the newest that had closed, which ICE never holds."""
    from latency.domain import started_after_objective

    observed = ICE.clock.instant(date.fromisoformat(label))
    assert started_after_objective(ICE, observed, started.astimezone(UTC)) is late


def _manifest_file(tmp_path, ice_verdict: str) -> str:
    import json

    rows = [
        {"layer": layer, "class": "board_price", "verdict": "unknown",
         "acquisition_verdict": "meets", "pipeline_verdict": "unknown",
         "observed_at": "2026-12-07T19:15:00+00:00", "fetch_started_at": None}
        for layer in ("prices", "forward_curve")
    ] + [{"layer": ICE_SOFTS, "class": "ice_softs", "verdict": ice_verdict,
          "acquisition_verdict": ice_verdict, "pipeline_verdict": "meets",
          "observed_at": "2026-12-03T19:20:00+00:00", "fetch_started_at": None}]
    path = tmp_path / "manifest.json"
    path.write_text(json.dumps({"edition": {"mode": "fast"}, "latency": {"layers": rows}}))
    return str(path)


def test_the_board_slots_gate_is_unchanged_by_an_ice_breach(tmp_path, capsys):
    """The board slot gates prices,forward_curve. ICE's verdict is reported
    beside them, not failed on, until a slot names it (#669)."""
    from scripts.latency_report import main
    from scripts.refresh_slot import BOARD_LAYERS

    assert main(["--manifest", _manifest_file(tmp_path, "breaches"),
                 "--fail-on-breach-layers", ",".join(BOARD_LAYERS)]) == 0
    assert "ice_softs" in capsys.readouterr().out


def test_the_ice_entry_is_a_gate_layer_of_its_own(tmp_path):
    from scripts.latency_report import main

    path = _manifest_file(tmp_path, "breaches")
    assert main(["--manifest", path, "--fail-on-breach-layers", ICE_SOFTS]) == 1
    assert main(["--manifest", _manifest_file(tmp_path, "meets"),
                 "--fail-on-breach-layers", ICE_SOFTS]) == 0


def test_the_operator_report_says_a_friday_bar_is_judged_on_its_own_target():
    from latency.report import to_text

    now = _ny(2026, 12, 8, 6, 0).astimezone(UTC)
    text = to_text(list(_board_and_ice(_ny(2026, 12, 8, 1, 5).astimezone(UTC))), now)
    header = next(line for line in text.splitlines() if line.startswith("[ice_softs]"))
    assert "acquisition <= 1d 12h" in header
    assert "weekend" in header
