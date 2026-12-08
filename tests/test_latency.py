"""Tests for the latency vocabulary and its measurement.

Every clock is injected. A latency test that reads the wall clock measures
the test runner, not the product.

The scenarios below are the ones the phase was specified against:
early-session, post-settlement, weekend, holiday and stale-provider. Each is
expressed as a set of stamps, because that is exactly what the pipeline
records and what the surfaces read.
"""

from __future__ import annotations

from datetime import date, datetime, timedelta, timezone

import pytest

from latency.domain import (
    LATENCY_CLASS_BY_LAYER,
    LAYER_LATENCIES,
    LAYER_LATENCY_BY_KEY,
    OBJECTIVES,
    Granularity,
    LatencyClass,
    LayerMeasurement,
    ObservationClock,
    StageStamps,
    Verdict,
    age_at,
    format_delta,
)
from latency.measure import measure_from_rows, worst_observation_age

UTC = timezone.utc


def _row(**kwargs):
    """A freshness row, exactly as ``read_freshness`` hands one over.

    Unknown keys raise rather than being carried along: a typo'd stamp name
    would otherwise leave the field at None and the assertion under test
    would pass or fail for a reason that has nothing to do with the code.
    """
    base = {
        "status": "success",
        "observed_at": None,
        "fetch_started_at": None,
        "fetch_completed_at": None,
        "stored_at": None,
        "last_attempt": None,
    }
    unknown = set(kwargs) - set(base)
    if unknown:
        raise TypeError(f"not a freshness column: {', '.join(sorted(unknown))}")
    base.update(kwargs)
    return base


# ---------------------------------------------------------------------------
# Vocabulary
# ---------------------------------------------------------------------------


def test_every_class_has_an_objective_with_a_stated_basis():
    for latency_class in LatencyClass:
        objective = OBJECTIVES[latency_class]
        assert objective.latency_class is latency_class
        assert objective.acquisition_target > timedelta(0)
        assert objective.pipeline_target > timedelta(0)
        # A target with no basis is a number somebody made up.
        assert len(objective.basis) > 40


def test_every_layer_spec_declares_its_provider_delay_basis():
    for spec in LAYER_LATENCIES:
        assert spec.provider_delay >= timedelta(0)
        assert len(spec.provider_delay_basis) > 30, spec.layer


def test_layer_specs_cover_only_real_production_layers():
    """One exception, named: the ICE CT/SB entry (#669) is carved out of the
    CBOT board layers, which must themselves be real layers."""
    from config import PRODUCTION_LAYER_KEYS
    from latency.domain import CBOT_BOARD_LAYERS, ICE_SOFTS

    for layer in LATENCY_CLASS_BY_LAYER:
        if layer == ICE_SOFTS:
            assert set(CBOT_BOARD_LAYERS) <= set(PRODUCTION_LAYER_KEYS)
            continue
        assert layer in PRODUCTION_LAYER_KEYS, layer


def test_the_five_required_classes_are_all_populated():
    """The brief named five things to set objectives for. All five must exist."""
    populated = {spec.latency_class for spec in LAYER_LATENCIES}
    assert populated == set(LatencyClass)


def test_end_to_end_target_is_the_sum_of_its_parts():
    objective = OBJECTIVES[LatencyClass.BOARD_PRICE]
    assert objective.end_to_end_target == (
        objective.acquisition_target + objective.pipeline_target
    )


def test_observation_clock_without_an_hour_is_day_granular():
    assert ObservationClock().granularity is Granularity.DAY
    assert ObservationClock().instant(datetime(2026, 8, 18).date()) is None


def test_observation_clock_resolves_a_session_close():
    clock = ObservationClock("America/Chicago", (13, 15))
    instant = clock.instant(datetime(2026, 8, 18).date())
    assert instant.astimezone(UTC) == datetime(2026, 8, 18, 18, 15, tzinfo=UTC)


def test_fx_observation_is_the_end_of_the_london_day_it_is_labelled_with():
    """B20 #482: the FX bar labelled D closes at London midnight ending D —
    23:00 UTC in BST, 00:00 UTC the next day in GMT — not 17:00 New York."""
    fx = LAYER_LATENCY_BY_KEY["currencies"].clock
    summer = fx.instant(datetime(2026, 10, 13).date())
    winter = fx.instant(datetime(2026, 12, 3).date())
    assert summer.astimezone(UTC) == datetime(2026, 10, 13, 23, 0, tzinfo=UTC)
    assert winter.astimezone(UTC) == datetime(2026, 12, 4, 0, 0, tzinfo=UTC)
    # The inverse maps the instant back to its own session, not the next day.
    assert fx.session_of(summer) == datetime(2026, 10, 13).date()
    assert fx.session_of(winter) == datetime(2026, 12, 3).date()


def test_fx_age_and_settlement_guard_share_one_close():
    """The age clock and the guard read the same constants: at the instant the
    observation clock says D closed, the guard first lets D through."""
    from fetchers._settlement import FX_SESSION

    fx = LAYER_LATENCY_BY_KEY["currencies"].clock
    for day in (datetime(2026, 10, 13).date(), datetime(2026, 12, 3).date()):
        close = fx.instant(day)
        assert FX_SESSION.last_settled_session(close) == day
        assert FX_SESSION.last_settled_session(close - timedelta(minutes=1)) < day


@pytest.mark.parametrize(
    "delta,expected",
    [
        (timedelta(minutes=30), "30m"),
        (timedelta(hours=4, minutes=5), "4h 5m"),
        (timedelta(days=2, hours=3), "2d 3h"),
        (timedelta(hours=-6), "-6h 0m"),
        (None, "unknown"),
    ],
)
def test_format_delta(delta, expected):
    assert format_delta(delta) == expected


def test_negative_age_is_preserved_not_clamped():
    """Weather carries forecast rows; a negative age is the truth about them."""
    spec = LAYER_LATENCY_BY_KEY["weather"]
    m = LayerMeasurement(
        spec=spec,
        stamps=StageStamps(observed_at=datetime(2026, 8, 25, tzinfo=UTC)),
        granularity=Granularity.DAY,
    )
    age = age_at(m, datetime(2026, 8, 19, tzinfo=UTC))
    assert age < timedelta(0)
    assert format_delta(age).startswith("-")


# ---------------------------------------------------------------------------
# The decomposition: what is ours vs what is the provider's
# ---------------------------------------------------------------------------


def _prices_measurement(observed_at, fetch_started, fetch_completed, stored, published):
    return measure_from_rows(
        {
            "prices": _row(
                observed_at=observed_at,
                fetch_started_at=fetch_started,
                fetch_completed_at=fetch_completed,
                stored_at=stored,
            )
        },
        published_at=published,
        specs=(LAYER_LATENCY_BY_KEY["prices"],),
    )[0]


def test_post_settlement_run_meets_every_objective():
    """Monday 18 Aug settles 18:15 UTC; a 22:30 UTC refresh publishes by 22:45.

    The arithmetic of a meeting chain, every leg asserted separately so a
    regression in one cannot be masked by slack in another. Since B47 (#622)
    no real CBOT fetch at 22:30 UTC holds 08-18 — the guard keeps the bar
    until 04:00 UTC — so this pins the measurement, not a schedule.
    """
    m = _prices_measurement(
        observed_at=datetime(2026, 8, 18, tzinfo=UTC),
        fetch_started=datetime(2026, 8, 18, 22, 30, tzinfo=UTC),
        fetch_completed=datetime(2026, 8, 18, 22, 32, tzinfo=UTC),
        stored=datetime(2026, 8, 18, 22, 33, tzinfo=UTC),
        published=datetime(2026, 8, 18, 22, 45, tzinfo=UTC),
    )
    assert m.stamps.observed_at == datetime(2026, 8, 18, 18, 15, tzinfo=UTC)
    assert m.acquisition == timedelta(hours=4, minutes=17)
    assert m.fetch_duration == timedelta(minutes=2)
    assert m.processing == timedelta(minutes=1)
    assert m.pipeline == timedelta(minutes=13)
    assert m.end_to_end == timedelta(hours=4, minutes=30)
    assert m.acquisition_verdict is Verdict.MEETS   # 4h17m against a 6h target
    assert m.pipeline_verdict is Verdict.MEETS      # 13m against a 25m target
    assert m.verdict is Verdict.MEETS


def test_a_late_landing_breaches_the_board_objective():
    """The envelope's far end. The board objective is twelve hours (#622).

    Twelve hours covers the 01:00 New York board dispatch with slack, not
    every landing: the 10:30 UTC backstop, ~16h after the settlement, must
    still register as a miss, or the objective is decoration.
    """
    m = _prices_measurement(
        observed_at=datetime(2026, 8, 18, tzinfo=UTC),
        fetch_started=datetime(2026, 8, 19, 10, 40, tzinfo=UTC),
        fetch_completed=datetime(2026, 8, 19, 10, 42, tzinfo=UTC),
        stored=datetime(2026, 8, 19, 10, 43, tzinfo=UTC),
        published=datetime(2026, 8, 19, 10, 55, tzinfo=UTC),
    )
    assert m.acquisition == timedelta(hours=16, minutes=27)
    assert m.acquisition_verdict is Verdict.BREACHES
    assert m.pipeline_verdict is Verdict.MEETS  # our own leg was fine
    assert m.verdict is Verdict.BREACHES


def test_the_board_dispatch_landing_meets_the_board_objective():
    """The board slot (01:00 New York, EDT here) fetches ~05:05 UTC: 10h50m."""
    m = _prices_measurement(
        observed_at=datetime(2026, 8, 18, tzinfo=UTC),
        fetch_started=datetime(2026, 8, 19, 5, 4, tzinfo=UTC),
        fetch_completed=datetime(2026, 8, 19, 5, 5, tzinfo=UTC),
        stored=datetime(2026, 8, 19, 5, 6, tzinfo=UTC),
        published=datetime(2026, 8, 19, 5, 20, tzinfo=UTC),
    )
    assert m.acquisition == timedelta(hours=10, minutes=50)
    assert m.verdict is Verdict.MEETS


def test_cadence_wait_separates_our_delay_from_the_providers():
    """Acquisition minus the declared provider floor is what our schedule cost.

    08-18 settles 18:15 UTC and Yahoo finishes the bar at 00:00 EDT on 08-19
    (04:00 UTC, B47 #622); a fetch at 04:15 UTC spent 15 minutes of ours.
    """
    m = _prices_measurement(
        observed_at=datetime(2026, 8, 18, tzinfo=UTC),
        fetch_started=datetime(2026, 8, 19, 4, 15, tzinfo=UTC),
        fetch_completed=datetime(2026, 8, 19, 4, 15, tzinfo=UTC),
        stored=datetime(2026, 8, 19, 4, 16, tzinfo=UTC),
        published=datetime(2026, 8, 19, 4, 25, tzinfo=UTC),
    )
    assert m.acquisition == timedelta(hours=10)
    assert m.spec.provider_delay == timedelta(hours=9, minutes=45)
    assert m.cadence_wait == timedelta(minutes=15)


def test_the_board_provider_floor_is_the_guards_own_close():
    """The declared Yahoo delay for CBOT is not a second statement of the
    guard's rule but the same instant, for every day of a year in both
    seasons: settlement (13:15 CT) to the bar's finish (00:00 NY, D+1)."""
    from fetchers._settlement import EXCHANGE_SESSION

    for layer in ("prices", "forward_curve"):
        spec = LAYER_LATENCY_BY_KEY[layer]
        day = date(2026, 1, 1)
        while day.year == 2026:
            settled = spec.clock.instant(day)
            assert settled is not None
            finished = settled + spec.provider_delay
            assert EXCHANGE_SESSION.last_settled_session(finished) == day, (layer, day)
            assert EXCHANGE_SESSION.last_settled_session(finished - timedelta(minutes=1)) < day
            day += timedelta(days=1)


def test_the_board_objective_sits_above_the_cbot_provider_floor():
    """Before #622's decision the 6h target sat under the 9h45m floor, so no
    landing could meet it. The owner re-set it to twelve hours; it must stay
    above the floor or it is a guaranteed daily breach again."""
    spec = LAYER_LATENCY_BY_KEY["prices"]
    assert spec.objective.acquisition_target == timedelta(hours=12)
    assert spec.provider_delay < spec.objective.acquisition_target


def test_cadence_wait_floors_at_zero_rather_than_going_negative():
    """A fetch faster than the declared floor attributes nothing to us."""
    m = _prices_measurement(
        observed_at=datetime(2026, 8, 18, tzinfo=UTC),
        fetch_started=datetime(2026, 8, 18, 18, 20, tzinfo=UTC),
        fetch_completed=datetime(2026, 8, 18, 18, 20, tzinfo=UTC),
        stored=datetime(2026, 8, 18, 18, 21, tzinfo=UTC),
        published=datetime(2026, 8, 18, 18, 30, tzinfo=UTC),
    )
    assert m.acquisition == timedelta(minutes=5)
    assert m.cadence_wait == timedelta(0)


def test_early_session_run_carries_the_previous_session():
    """The settlement guard's own consequence, measured.

    A build landing 13:53 UTC — the 2026-08-18 production run — cannot have
    today's close, because the guard drops the unfinished bar. So the newest
    observation is the *previous* session and the acquisition interval is a
    day long. That is correct behaviour with a real latency cost, and the
    measurement must show the cost rather than hide it behind a fresh
    last_success.
    """
    m = _prices_measurement(
        observed_at=datetime(2026, 8, 17, tzinfo=UTC),  # Monday's session
        fetch_started=datetime(2026, 8, 18, 13, 52, tzinfo=UTC),
        fetch_completed=datetime(2026, 8, 18, 13, 53, tzinfo=UTC),
        stored=datetime(2026, 8, 18, 13, 53, 30, tzinfo=UTC),
        published=datetime(2026, 8, 18, 14, 5, tzinfo=UTC),
    )
    assert m.acquisition > timedelta(hours=19)
    assert m.acquisition_verdict is Verdict.BREACHES
    assert m.pipeline_verdict is Verdict.MEETS  # our own leg was fine


def test_weekend_age_is_measured_from_fridays_settlement():
    m = measure_from_rows(
        {"prices": _row(observed_at=datetime(2026, 8, 21, tzinfo=UTC))},
        specs=(LAYER_LATENCY_BY_KEY["prices"],),
    )[0]
    sunday_noon = datetime(2026, 8, 23, 17, 0, tzinfo=UTC)
    # Friday 21 Aug settled 18:15 UTC; Sunday 17:00 UTC is 46h45m later.
    assert age_at(m, sunday_noon) == timedelta(hours=46, minutes=45)


def test_holiday_gap_reads_as_age_not_as_a_missing_measurement():
    """A closed venue publishes nothing; the chain stays measurable and just ages."""
    m = measure_from_rows(
        {
            "prices": _row(
                observed_at=datetime(2026, 12, 24, tzinfo=UTC),
                fetch_completed_at=datetime(2026, 12, 25, 22, 0, tzinfo=UTC),
                stored_at=datetime(2026, 12, 25, 22, 1, tzinfo=UTC),
            )
        },
        published_at=datetime(2026, 12, 25, 22, 15, tzinfo=UTC),
        specs=(LAYER_LATENCY_BY_KEY["prices"],),
    )[0]
    assert m.acquisition is not None
    assert m.pipeline == timedelta(minutes=15)      # fetch -> publicly readable
    assert m.publication == timedelta(minutes=14)   # stored -> publicly readable
    assert m.pipeline_verdict is Verdict.MEETS
    assert m.status == "success"


def test_stale_provider_keeps_its_status_and_its_measured_age():
    """A frozen upstream must show BOTH the stale verdict and the size of the hole."""
    m = measure_from_rows(
        {
            "safex": _row(
                status="stale",
                observed_at=datetime(2026, 8, 4, tzinfo=UTC),
                fetch_completed_at=datetime(2026, 8, 19, 13, 0, tzinfo=UTC),
                stored_at=datetime(2026, 8, 19, 13, 1, tzinfo=UTC),
            )
        },
        specs=(LAYER_LATENCY_BY_KEY["safex"],),
    )[0]
    assert m.status == "stale"
    assert m.acquisition > timedelta(days=14)
    assert m.acquisition_verdict is Verdict.BREACHES


def test_missing_stamps_are_unknown_never_meets():
    """The whole point: an unmeasured chain must not read as a fast one."""
    m = measure_from_rows(
        {"prices": _row(observed_at=datetime(2026, 8, 18, tzinfo=UTC))},
        specs=(LAYER_LATENCY_BY_KEY["prices"],),
    )[0]
    assert m.acquisition is None
    assert m.pipeline is None
    assert m.acquisition_verdict is Verdict.UNKNOWN
    assert m.verdict is Verdict.UNKNOWN


def test_unknown_outranks_meets_in_the_overall_verdict():
    spec = LAYER_LATENCY_BY_KEY["prices"]
    m = LayerMeasurement(
        spec=spec,
        stamps=StageStamps(
            observed_at=datetime(2026, 8, 18, 18, 15, tzinfo=UTC),
            fetch_completed_at=datetime(2026, 8, 18, 19, 0, tzinfo=UTC),
            # no published_at -> pipeline unknown
        ),
        granularity=Granularity.SESSION_CLOSE,
    )
    assert m.acquisition_verdict is Verdict.MEETS
    assert m.pipeline_verdict is Verdict.UNKNOWN
    assert m.verdict is Verdict.UNKNOWN


def test_a_layer_with_no_freshness_row_is_not_run_not_fresh():
    m = measure_from_rows({}, specs=(LAYER_LATENCY_BY_KEY["prices"],))[0]
    assert m.status == "not-run"
    assert m.verdict is Verdict.UNKNOWN


# ---------------------------------------------------------------------------
# Granularity honesty
# ---------------------------------------------------------------------------


def test_day_granular_layers_are_marked_and_use_end_of_day():
    """No declared hour means no invented hour."""
    m = measure_from_rows(
        {"cot": _row(observed_at=datetime(2026, 8, 11, tzinfo=UTC))},
        specs=(LAYER_LATENCY_BY_KEY["cot"],),
    )[0]
    assert m.granularity is Granularity.DAY
    assert m.stamps.observed_at.hour == 23


def test_session_close_layers_report_the_venue_hour():
    m = measure_from_rows(
        {"dce": _row(observed_at=datetime(2026, 8, 18, tzinfo=UTC))},
        specs=(LAYER_LATENCY_BY_KEY["dce"],),
    )[0]
    assert m.granularity is Granularity.SESSION_CLOSE
    # 15:00 Shanghai = 07:00 UTC
    assert m.stamps.observed_at == datetime(2026, 8, 18, 7, 0, tzinfo=UTC)


def test_stored_at_falls_back_to_last_attempt_for_legacy_rows():
    """Pre-instrumentation rows still yield a publication leg."""
    m = measure_from_rows(
        {
            "prices": _row(
                observed_at=datetime(2026, 8, 18, tzinfo=UTC),
                last_attempt=datetime(2026, 8, 18, 22, 0, tzinfo=UTC),
            )
        },
        published_at=datetime(2026, 8, 18, 22, 20, tzinfo=UTC),
        specs=(LAYER_LATENCY_BY_KEY["prices"],),
    )[0]
    assert m.publication == timedelta(minutes=20)
    # ...but acquisition stays unknown: last_attempt is not a fetch time.
    assert m.acquisition is None


# ---------------------------------------------------------------------------
# The masthead number
# ---------------------------------------------------------------------------


def test_worst_observation_age_takes_the_oldest_board_or_fx_leg():
    now = datetime(2026, 8, 19, 12, 0, tzinfo=UTC)
    measurements = measure_from_rows(
        {
            "prices": _row(observed_at=datetime(2026, 8, 18, tzinfo=UTC)),
            "currencies": _row(observed_at=datetime(2026, 8, 14, tzinfo=UTC)),
            "weather": _row(observed_at=datetime(2026, 8, 25, tzinfo=UTC)),
        },
        specs=(
            LAYER_LATENCY_BY_KEY["prices"],
            LAYER_LATENCY_BY_KEY["currencies"],
            LAYER_LATENCY_BY_KEY["weather"],
        ),
    )
    worst = worst_observation_age(measurements, now)
    # The stale FX leg, not the fresh board and not the forecast weather.
    assert worst > timedelta(days=4)


def test_worst_observation_age_ignores_non_price_classes():
    now = datetime(2026, 8, 19, 12, 0, tzinfo=UTC)
    measurements = measure_from_rows(
        {"cot": _row(observed_at=datetime(2026, 1, 1, tzinfo=UTC))},
        specs=(LAYER_LATENCY_BY_KEY["cot"],),
    )
    assert worst_observation_age(measurements, now) is None


# ---------------------------------------------------------------------------
# The CI latency gate (scripts/latency_report.py --fail-on-breach-layers)
# ---------------------------------------------------------------------------


def _gate_manifest(tmp_path, rows):
    import json

    manifest = {
        "schema_version": 1,
        "edition": {"mode": "fast", "generated_at": "2026-08-19T22:40:00+00:00"},
        "latency": {"layers": rows},
    }
    path = tmp_path / "manifest.json"
    path.write_text(json.dumps(manifest), encoding="utf-8")
    return str(path)


def test_gate_fails_only_on_the_layers_it_was_scoped_to(tmp_path, capsys):
    """A structural breach elsewhere (COT's 3-day provider delay, dce
    re-stamped late by the evening daily build) must not redden a run that
    fetched only prices and FX — an always-red gate is a gate nobody reads."""
    from scripts.latency_report import main as report_main

    rows = [
        {"layer": "prices", "class": "board_price", "verdict": "meets",
         "acquisition_verdict": "meets"},
        {"layer": "currencies", "class": "fx", "verdict": "meets",
         "acquisition_verdict": "meets"},
        {"layer": "cot", "class": "fundamentals", "verdict": "breaches",
         "acquisition_verdict": "breaches"},
        {"layer": "dce", "class": "board_price", "verdict": "breaches",
         "acquisition_verdict": "breaches"},
    ]
    source = _gate_manifest(tmp_path, rows)
    assert report_main(["--manifest", source,
                        "--fail-on-breach-layers", "prices,currencies"]) == 0
    assert report_main(["--manifest", source,
                        "--fail-on-breach-layers", "dce"]) == 1
    # The unscoped flag still fails on any breach, as before.
    assert report_main(["--manifest", source, "--fail-on-breach"]) == 1


def test_gate_refuses_an_unknown_layer_name(tmp_path):
    """A typo'd gate layer would be a gate that never fires — hard-fail it."""
    import pytest

    from scripts.latency_report import main as report_main

    source = _gate_manifest(
        tmp_path, [{"layer": "prices", "class": "board_price", "verdict": "meets"}]
    )
    with pytest.raises(SystemExit, match="unknown gate layer"):
        report_main(["--manifest", source, "--fail-on-breach-layers", "pricez"])
