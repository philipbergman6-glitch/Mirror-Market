"""T8 / audit F3 + F3a (issue #56): "success" must require recency.

F3  — `_finalize_layer` stamped `last_success` whenever the frames came back
      non-empty. Rows arriving is not the same as *new* rows arriving: an
      upstream that answers 200 OK with last month's file every day cleared
      every gate and stayed green forever.
F3a — `fetchers/worldbank.py` *detected* a >100-day-stale Pink Sheet (the
      documented GUID-rotation trap) and returned it anyway.

The mechanism under test: a stale layer is recorded with status='failed',
which `save_freshness` treats as "preserve the previous last_success". The
timestamp stops advancing, so the layer ages out of its
FRESHNESS_WARNING_DAYS_BY_LAYER window on its own and every surface that
already reads freshness reports it stale. Nothing downstream needs to know
this check exists.

No network, no DB — `save_freshness` is captured and the Pink Sheet download
is stubbed.
"""

from __future__ import annotations

import sqlite3

import pandas as pd
import pytest

import main
from config import (
    FRESHNESS_WARNING_DAYS,
    FRESHNESS_WARNING_DAYS_BY_LAYER,
    LAYER_MAX_DATA_AGE_DAYS,
    LAYER_MIN_KEYS,
    layer_expected_keys,
)


def _dated_frame(days_ago: float, rows: int = 5, col: str = "Date") -> pd.DataFrame:
    end = pd.Timestamp.now().normalize() - pd.Timedelta(days=days_ago)
    dates = pd.date_range(end=end, periods=rows, freq="D")
    return pd.DataFrame({col: dates, "value": range(rows)})


def _indexed_frame(days_ago: float, rows: int = 5) -> pd.DataFrame:
    end = pd.Timestamp.now().normalize() - pd.Timedelta(days=days_ago)
    dates = pd.date_range(end=end, periods=rows, freq="D")
    return pd.DataFrame({"Close": range(rows)}, index=pd.DatetimeIndex(dates, name="Date"))


def _price_layer(days_ago: float) -> dict:
    """A `prices`-shaped payload with every catalog key answering.

    Full coverage, because since A3 #300 only the full catalog grades
    `success`; these tests are about recency, not coverage.
    """
    return {f"C{i}": _indexed_frame(days_ago) for i in range(layer_expected_keys("prices") or 1)}


# ── The core F3 behaviour ──────────────────────────────────────────────────


def test_fresh_layer_stamps_success(freshness_calls):
    assert main._finalize_layer("prices", _price_layer(days_ago=1)) is True

    assert freshness_calls == [
        {"layer": "prices", "rows": 5 * (layer_expected_keys("prices") or 1), "status": "success"}
    ]
    assert not main._HARD_FAILURES


def test_frozen_upstream_does_not_stamp_success(freshness_calls):
    """The F3 case: full-shaped payload, every key populated, all of it old.

    Before the fix this returned True and stamped a fresh last_success —
    which is precisely how a frozen source stayed green indefinitely.
    """
    stale_by = LAYER_MAX_DATA_AGE_DAYS["prices"] + 1

    assert main._finalize_layer("prices", _price_layer(days_ago=stale_by)) is False

    assert len(freshness_calls) == 1
    assert freshness_calls[0]["status"] == "stale"
    assert freshness_calls[0]["layer"] == "prices"


def test_stale_layer_counts_as_a_hard_failure(freshness_calls):
    """A frozen upstream is an outage, so the CI alerter must see it.

    `_HARD_FAILURES` is what lands in pipeline_status.json's `hard_failures`,
    which scripts/ci_layer_alert.py turns into a GitHub issue.
    """
    main._finalize_layer("prices", _price_layer(days_ago=90))

    assert "prices" in main._HARD_FAILURES


def test_boundary_exactly_at_budget_still_passes(freshness_calls):
    """The budget is inclusive — `age > budget` fails, `age == budget` does not.

    Pinned because an off-by-one here fires on the last good day of every
    exchange holiday.
    """
    at_budget = LAYER_MAX_DATA_AGE_DAYS["prices"]

    assert main._finalize_layer("prices", _price_layer(days_ago=at_budget)) is True
    assert freshness_calls[0]["status"] == "success"


def test_exempt_layer_is_not_recency_checked(freshness_calls):
    """A written exemption passes recency without reading a date (A3 #300 §7).

    psd/wasde/usda are keyed by marketing year and carry no date column at
    all. They must pass through untouched rather than tripping the "no date
    found" branch — and they are listed, with a reason, in
    LAYER_AGE_BUDGET_EXEMPT; "not listed = not checked" no longer exists.
    """
    from config import LAYER_AGE_BUDGET_EXEMPT

    assert "psd" not in LAYER_MAX_DATA_AGE_DAYS
    assert "psd" in LAYER_AGE_BUDGET_EXEMPT

    payload = {
        f"c{i}": pd.DataFrame({"year": [2019], "value": [1.0]})
        for i in range(layer_expected_keys("psd") or 1)
    }

    assert main._finalize_layer("psd", payload) is True
    assert freshness_calls[0]["status"] == "success"


def test_configured_layer_with_no_date_column_is_not_certified_fresh(freshness_calls):
    """A shape change is not a clean bill of health.

    If `prices` ever stops carrying a datetime index we cannot verify
    recency — and "cannot verify" must never resolve to "fresh".
    """
    payload = {
        f"C{i}": pd.DataFrame({"Close": [1.0, 2.0]})
        for i in range(LAYER_MIN_KEYS["prices"])
    }

    assert main._finalize_layer("prices", payload) is False
    assert freshness_calls[0]["status"] == "failed"


# ── Shape coverage: every layer's real post-clean frame ────────────────────


@pytest.mark.parametrize(
    "layer, make_frame",
    [
        # clean_ohlcv -> DataFrame with a DatetimeIndex named "Date"
        ("prices", _indexed_frame),
        ("currencies", _indexed_frame),
        # clean_cot / clean_weather / clean_dce_futures / clean_eia -> "Date" column
        ("cot", _dated_frame),
        ("weather", _dated_frame),
        ("dce", _dated_frame),
        ("eia", _dated_frame),
        # clean_export_sales -> "week_ending" column
        ("export_sales", lambda d: _dated_frame(d, col="week_ending")),
    ],
)
def test_recency_check_reads_each_layers_real_frame_shape(
    layer, make_frame, freshness_calls
):
    """Guards the highest-risk failure mode of this change.

    If the extractor misses a layer's date, that layer fails *every* run —
    and for `prices`/`fred` that is a CRITICAL_LAYERS exit-1 that blocks the
    deploy daily. Each shape here is the one pipeline/clean.py actually
    produces for that layer.
    """
    keys = LAYER_MIN_KEYS.get(layer, 1)
    fresh = {f"k{i}": make_frame(0) for i in range(keys)}
    stale = {
        f"k{i}": make_frame(LAYER_MAX_DATA_AGE_DAYS[layer] + 5) for i in range(keys)
    }

    assert main._finalize_layer(layer, fresh) is True, f"{layer}: fresh read as stale"

    freshness_calls.clear()
    main._HARD_FAILURES.clear()

    assert main._finalize_layer(layer, stale) is False, f"{layer}: stale read as fresh"


def test_fred_series_shape_is_datable(freshness_calls):
    """`clean_fred_series` returns a **Series**, not a DataFrame.

    It has a DatetimeIndex but no `.columns`, so a DataFrame-only extractor
    would find no date and fail FRED — a critical layer — on every run.
    """
    end = pd.Timestamp.now().normalize()
    fresh = {
        f"s{i}": pd.Series(
            range(5), index=pd.date_range(end=end, periods=5, freq="D")
        )
        for i in range(layer_expected_keys("fred") or 1)
    }

    assert main._finalize_layer("fred", fresh) is True
    assert freshness_calls[0]["status"] == "success"


def test_newest_frame_in_the_layer_decides(freshness_calls):
    """A layer is stale only when *everything* in it is stale.

    FRED bundles daily Treasury yields with monthly CPI; the monthly series
    is always weeks behind and must not drag the layer under.
    """
    payload = {f"C{i}": _indexed_frame(0) for i in range(LAYER_MIN_KEYS["prices"])}
    payload["C0"] = _indexed_frame(365)

    assert main._finalize_layer("prices", payload) is True


def test_forecast_rows_never_date_an_observation(freshness_calls):
    """Weather frames carry Open-Meteo forward days flagged is_forecast=1.

    A forecast is a model output, not an observation: counting those rows
    stamped observed_at six days into the future (seen live 2026-08-19,
    observed_at 2026-08-25) and would let a dead upstream pass recency on
    forecast rows alone. NULL/NaN in the flag means observed — the store's
    own legacy convention.
    """
    today = pd.Timestamp.now().normalize()
    frame = pd.DataFrame(
        {
            "Date": pd.date_range(end=today + pd.Timedelta(days=6), periods=10),
            "temp_max": range(10),
            "is_forecast": [0, 0, None, 0, 1, 1, 1, 1, 1, 1],
        }
    )
    latest = main._latest_observation_date({"US Illinois": frame})
    assert latest == today

    all_forecast = frame.assign(is_forecast=1)
    assert main._latest_observation_date({"r": all_forecast}) is None


def test_tz_aware_and_naive_frames_compare_without_raising(freshness_calls):
    """Mixed tz-awareness across frames must not blow up the comparison."""
    end = pd.Timestamp.now(tz="UTC").normalize()
    payload = {
        f"C{i}": pd.DataFrame(
            {"Close": range(3)},
            index=pd.date_range(end=end, periods=3, freq="D"),
        )
        for i in range(LAYER_MIN_KEYS["prices"])
    }
    payload["C0"] = _indexed_frame(0)  # naive

    assert main._finalize_layer("prices", payload) is True


# ── Acceptance: stale flips the layer within its per-layer window ──────────


def test_frozen_upstream_flips_the_layer_to_stale_end_to_end(patched_db):
    """The acceptance criterion, run against a real DB.

    Simulates a source that freezes on day 0 and then answers 200 OK with
    the same file every day. Asserts the whole chain through the real
    `_finalize_layer`: the recency gate stops stamping,
    `save_freshness('failed')` preserves the old last_success (pinned
    separately in test_store.py:530), the displayed age therefore climbs,
    and the layer crosses its own freshness window.

    "N days after the freeze" is modelled by ageing the *data* rather than
    moving the clock — the two are the same thing to the gate, and this way
    no time is faked.
    """
    from pipeline.query import read_freshness

    budget = LAYER_MAX_DATA_AGE_DAYS["prices"]
    window = FRESHNESS_WARNING_DAYS_BY_LAYER.get("prices", FRESHNESS_WARNING_DAYS)

    def _run_on(day: int) -> None:
        """One pipeline run `day` days after the freeze, same stale file."""
        main._HARD_FAILURES.clear()
        payload = _price_layer(days_ago=day)
        # The layer stores its rows before it is graded, and the stamps read
        # back are capped to the rows held (#756).
        newest = main._latest_observation_date(payload).strftime("%Y-%m-%d")
        conn = sqlite3.connect(str(patched_db))
        with conn:
            conn.execute(
                "INSERT OR IGNORE INTO prices (commodity, Date) VALUES ('C0', ?)", (newest,)
            )
        conn.close()
        main._finalize_layer("prices", payload)

    # Day 0: everything normal.
    _run_on(0)
    first = read_freshness().set_index("layer_name").loc["prices", "last_success"]
    assert pd.notna(first)

    # Last day the data is still inside budget — still stamping.
    _run_on(budget)
    still_stamping = (
        read_freshness().set_index("layer_name").loc["prices", "last_success"]
    )
    assert pd.notna(still_stamping)

    # One day past budget: the gate closes and last_success freezes.
    _run_on(budget + 1)
    row = read_freshness().set_index("layer_name").loc["prices"]
    assert row["status"] == "stale"
    assert row["last_success"] == still_stamping, (
        "last_success advanced on a run that delivered no new data — "
        "this is the F3 bug"
    )

    # Every later run repeats it, so the displayed age keeps climbing and
    # crosses the layer's freshness window.
    for day in range(budget + 2, budget + window + 3):
        _run_on(day)
    final = read_freshness().set_index("layer_name").loc["prices"]
    assert final["status"] == "stale"
    assert final["last_success"] == still_stamping


def test_worldbank_budget_exceeds_its_display_window():
    """worldbank is the one layer whose recency budget (100d, matching the
    fetcher's own GUID guard) is larger than its 42d display window.

    That ordering is deliberate: the dashboard shows it stale well before
    the fetcher starts discarding files, so a human sees the amber before
    the data disappears.
    """
    assert (
        LAYER_MAX_DATA_AGE_DAYS["worldbank"]
        > FRESHNESS_WARNING_DAYS_BY_LAYER["worldbank"]
    )


def test_every_budget_exceeds_the_layers_publication_cadence():
    """A threshold that cries wolf gets ignored — that is the failure mode
    this whole block exists to avoid. Weekly layers must tolerate a full
    week plus publication lag."""
    for layer in ("cot", "export_sales", "eia"):
        assert LAYER_MAX_DATA_AGE_DAYS[layer] >= 14, layer
    for layer in ("prices", "currencies"):
        assert LAYER_MAX_DATA_AGE_DAYS[layer] >= 4, layer  # Easter/Christmas breaks


# ── F3a: World Bank must not ship data it knows is stale ───────────────────


def _pink_sheet(monkeypatch, latest_month: pd.Timestamp):
    """Stub the download+parse so no network is touched."""
    from fetchers import worldbank

    dates = pd.date_range(end=latest_month, periods=24, freq="MS")
    parsed = {
        "Palm Oil": pd.DataFrame(
            {"Date": dates, "price": range(len(dates)), "unit": "$/mt"}
        )
    }
    monkeypatch.setattr(worldbank, "_download_pink_sheet", lambda: b"xlsx-bytes")
    monkeypatch.setattr(worldbank, "_parse_pink_sheet", lambda _b: parsed)
    return worldbank


def test_worldbank_returns_fresh_data_normally(monkeypatch):
    worldbank = _pink_sheet(
        monkeypatch, pd.Timestamp.today().normalize() - pd.Timedelta(days=35)
    )

    result = worldbank.fetch_worldbank_prices()

    assert "Palm Oil" in result
    assert not result["Palm Oil"].empty


def test_worldbank_discards_a_stale_file_instead_of_shipping_it(monkeypatch):
    """F3a proper: the guard existed and logged; it just did not act.

    A rotated-away CMO GUID keeps serving an old file with HTTP 200.
    Detecting that and storing it anyway is worse than not detecting it —
    the only evidence was a log line, and nothing reads the logs.
    """
    stale_days = LAYER_MAX_DATA_AGE_DAYS["worldbank"] + 30
    worldbank = _pink_sheet(
        monkeypatch, pd.Timestamp.today().normalize() - pd.Timedelta(days=stale_days)
    )

    assert worldbank.fetch_worldbank_prices() == {}


def test_worldbank_stale_threshold_comes_from_config(monkeypatch):
    """The fetcher guard and the layer budget must be the same number.

    Two independently-drifting staleness thresholds for one source is how
    you end up storing data the pipeline then flags as stale.
    """
    import config
    from fetchers import worldbank

    monkeypatch.setattr(
        config, "LAYER_MAX_DATA_AGE_DAYS", {**LAYER_MAX_DATA_AGE_DAYS, "worldbank": 5}
    )
    monkeypatch.setattr(
        worldbank, "LAYER_MAX_DATA_AGE_DAYS", {"worldbank": 5}
    )
    _pink_sheet(monkeypatch, pd.Timestamp.today().normalize() - pd.Timedelta(days=20))

    assert worldbank.fetch_worldbank_prices() == {}


def test_empty_worldbank_never_records_an_empty_success(freshness_calls):
    """The other half of F3a.

    `_mark_empty` stamps status='success', i.e. a fresh last_success. For a
    layer whose empty result means "download failed" or "we threw the file
    away", that fabricates exactly the freshness the discard was protecting
    against.
    """
    assert main._finalize_layer("worldbank", {}, empty_fails=True) is False

    assert freshness_calls[0]["status"] == "failed"
    assert "worldbank" in main._HARD_FAILURES


def test_worldbank_layer_is_wired_with_empty_fails():
    """Pin the wiring, not just the helper.

    World Bank has no LAYER_MIN_KEYS floor, so nothing derives its
    behaviour — a dropped keyword argument silently restores the old
    empty-success with no test failing anywhere else.
    """
    by_key = {layer.key: layer for layer in main._build_dict_layers()}

    assert by_key["worldbank"].empty_fails is True
    assert by_key["prices"].empty_fails is None  # derived, not overridden


# ── F3b (#175): all-empty grading is derived from the floor ────────────


@pytest.mark.parametrize(
    "layer", sorted(k for k, floor in LAYER_MIN_KEYS.items() if floor >= 2)
)
def test_all_empty_fails_for_every_floored_layer(layer, freshness_calls):
    """F3b: severity must not invert.

    A layer returning 1 of 10 keys is below its floor and records failed.
    Returning 0 of 10 is strictly worse, yet used to record an empty-
    *success* that stamped a fresh last_success. A floor of 2+ says the
    layer has that many independent keys, so zero of them is an outage.
    """
    assert main._finalize_layer(layer, {"a": pd.DataFrame(), "b": pd.DataFrame()}) is False

    assert freshness_calls[0]["status"] == "failed"
    assert layer in main._HARD_FAILURES


def test_floorless_layer_still_records_empty_success(freshness_calls):
    """The permissive default survives for layers that go quiet legitimately.

    crop_progress has no floor because USDA publishes no condition ratings
    out of season — an empty January run is not an outage.
    """
    assert main._finalize_layer("crop_progress", {"a": pd.DataFrame()}) is False

    assert freshness_calls[0]["status"] == "no_publication"
    assert "crop_progress" not in main._HARD_FAILURES


def test_explicit_empty_fails_overrides_the_derived_default(freshness_calls):
    """The override works in both directions.

    False on a floored layer forces empty-success; True on a floorless one
    forces failure. Neither is used in the current wiring beyond worldbank
    and wasde, but the knob is what makes the derivation safe to apply
    uniformly.
    """
    assert main._finalize_layer("dce", {"a": pd.DataFrame()}, empty_fails=False) is False
    assert freshness_calls[0]["status"] == "no_publication"

    assert main._finalize_layer("conab", {"a": pd.DataFrame()}, empty_fails=True) is False
    assert freshness_calls[1]["status"] == "failed"


def test_critical_layer_ignores_an_empty_fails_override(freshness_calls):
    """A critical layer with nothing to show is never a success.

    CRITICAL_LAYERS gates the deploy; an override that could switch that
    off would be a foot-gun, so the check stays unconditional.
    """
    assert main._finalize_layer("prices", {"a": pd.DataFrame()}, empty_fails=False) is False

    assert freshness_calls[0]["status"] == "failed"


def test_empty_fails_opt_ins_are_exactly_the_floorless_always_publishing_layers():
    """Overriding the derived rule is a per-layer judgement call — keep the
    exception list explicit rather than incidental. Every entry is a layer
    with no floor whose upstream always carries history:

      worldbank    — the Pink Sheet workbook, 60+ years of monthly rows
      wasde        — every monthly workbook carries 12+ months
      ec_oilseeds  — a single series, so nothing to derive a floor from; the
                     EC workbook ships ~400 weekly rows back to 2018 and has
                     not missed a Wednesday since, so empty means the fetch,
                     the parse or the stale-file guard broke (#163)
      river_ar     — one gauge, so no floor either; INA serves the Rosario
                     series back to 1884 and a river has a level every day,
                     so empty means the request or the parse broke, never
                     "nothing to report today" (M26 #273)
      us_processor_cash — one frame; the AMS 3511 archive carries 230+
                     weeks on every pull, so empty means the pull, the
                     mapping or the reconciliation broke (#352)
      cyclones_nhc / cyclones_jtwc — a source whose index answered always
                     yields a one-row `status` frame, even with no storm
                     active ("asked, none active" is the success a clear port
                     depends on), so `{}` can only mean the fetch broke (#387)
    """
    opted_in = {
        layer.key
        for layer in main._build_dict_layers()
        if layer.empty_fails is not None
    }

    assert opted_in == {
        "worldbank", "wasde", "ec_oilseeds", "river_ar", "us_processor_cash",
        "cyclones_nhc", "cyclones_jtwc",
    }
    assert not opted_in & set(LAYER_MIN_KEYS)  # nothing floored needs an override


# ── Non-regression: the existing gates still work ──────────────────────────


def test_partial_layer_still_fails_the_min_keys_floor(freshness_calls):
    payload = {"C0": _indexed_frame(0)}  # 1 key vs a floor of 8

    assert main._finalize_layer("prices", payload) is False
    assert freshness_calls[0]["status"] == "incomplete"


# ── T21 / audit F11 (#69): below the floor, the rows are still stored ──────
#
# F11 read the dict path's save-then-grade order as the defect — "a 2/10-key
# run stores those 2" — and proposed evaluating the floor *before* the save,
# so a below-floor run committed nothing. That remedy was reversed by #157
# and #212, which made save-first-grade-second the rule on both paths: the
# rows a partial run did get are true observations, and several sources
# (mandi, Gulf bids) serve the current day only, so discarding them punches
# a permanent hole in history that no later run can refill.
#
# The harm F11 named — "cross-commodity analytics silently mix dates" — is
# closed downstream instead: every spread and crush inner-joins its legs on
# Date (analysis/spreads.py) and drops any session where a leg is missing,
# so a half-populated layer cannot produce a cross-day number.
#
# What has to stay pinned is the other half: below the floor never grades as
# a success. The two assertions below travel together — either one alone
# would let the pair drift back apart.


def _run_two_of_ten_prices(saved: list) -> bool:
    """The ticket's scenario, on the dict path: 2 keys against a floor of 8."""
    return main._run_dict_layer(
        main.DictLayer(
            key="prices",
            label="Layer 1",
            desc="market prices",
            fetch=lambda: {f"C{i}": _indexed_frame(0) for i in range(2)},
            save=lambda name, df: saved.append(name),
        )
    )


def test_below_floor_dict_layer_still_saves_the_rows_it_got(freshness_calls):
    """#212's rule, on the dict path: the two keys that answered are stored."""
    saved: list = []

    assert _run_two_of_ten_prices(saved) is False
    assert saved == ["C0", "C1"]


def test_below_floor_dict_layer_never_stamps_success(freshness_calls):
    """F11's real requirement, and the half that survives: no false green."""
    assert _run_two_of_ten_prices(saved=[]) is False

    assert [c["status"] for c in freshness_calls] == ["incomplete"]
    assert "prices" in main._HARD_FAILURES


def test_empty_non_critical_layer_still_records_empty_success(freshness_calls):
    """Unchanged default: a layer that ran fine with nothing to publish."""
    assert main._finalize_layer("safex", {}) is False

    assert freshness_calls[0]["status"] == "no_publication"
    assert freshness_calls[0]["rows"] == 0


# ── Scraper layers run the same gate (#157) ────────────────────────────────
#
# _run_scraper_layer called save_freshness directly on its success path, so
# Layers 17-21 were exempt from the recency budget no matter what config
# said. That mattered most for SAFEX: the Grain SA page re-serves the
# previous session's rows on a non-trading day rather than emptying, so a
# frozen upstream returns rows forever and would have stayed green forever.


def _scraper_result(days_ago: float):
    """A FetchResult carrying one dated frame, as the scrapers produce."""
    from pipeline.results import FetchResult

    return FetchResult.ok({"Soybean (SAFEX)": _dated_frame(days_ago, rows=1)})


def _run_safex(days_ago: float, saved: list | None = None) -> bool:
    return main._run_scraper_layer(
        "safex", "Layer 18", "JSE SAFEX South Africa soy prices",
        fetch=lambda: _scraper_result(days_ago),
        save=lambda n, d: (saved if saved is not None else []).append(n),
        empty_fails=False,
    )


def test_scraper_layer_within_budget_stamps_success(freshness_calls):
    assert _run_safex(days_ago=1) is True
    assert freshness_calls == [{"layer": "safex", "rows": 1, "status": "success"}]


def test_scraper_layer_beyond_budget_records_failed(freshness_calls):
    """A stale-serving page must not stamp a fresh last_success."""
    budget = LAYER_MAX_DATA_AGE_DAYS["safex"]

    assert _run_safex(days_ago=budget + 5) is False
    assert [c["status"] for c in freshness_calls] == ["stale"]
    assert "safex" in main._HARD_FAILURES


def test_stale_scraper_rows_are_still_saved(freshness_calls):
    """Grading changes; the rows are still stored, as _run_dict_layer does."""
    saved: list = []
    _run_safex(days_ago=LAYER_MAX_DATA_AGE_DAYS["safex"] + 5, saved=saved)

    assert saved == ["Soybean (SAFEX)"]


def test_daily_scraper_layer_is_recency_checked(freshness_calls):
    """A3 #300 §7: the daily physical legs carry a budget, so a frozen page
    that re-serves a 400-day-old quote grades stale instead of success."""
    assert LAYER_MAX_DATA_AGE_DAYS["agrural"] == 7

    ok = main._run_scraper_layer(
        "agrural", "Layer 19", "AgRural Paranagua port bid",
        fetch=lambda: _scraper_result(days_ago=400),
        save=lambda n, d: None,
    )

    assert ok is False
    assert [c["status"] for c in freshness_calls] == ["stale"]


# ── Layer 23 (SAGIS): the observation date lives in `week_end` ─────────────
# The gate reads _DATE_COLUMNS off the *cleaned* frame. SAGIS is the first
# layer whose date column is `week_end`, so if that name were missing from
# _DATE_COLUMNS the gate would find nothing datable — and a frozen weekly
# file is exactly what a week-stamped URL is prone to serving.


def _sagis_result(days_ago: float):
    from pipeline.results import FetchResult

    end = pd.Timestamp.now().normalize() - pd.Timedelta(days=days_ago)
    frame = pd.DataFrame({
        "commodity": ["Soybeans (SAGIS)"],
        "season_year": [2026],
        "week_number": [22],
        "week_end": [end],
        "season_status": ["Active"],
        "first_published": [5680.0],
        "adjustments": [0.0],
        "week_total": [5680.0],
        "unit": ["MT"],
    })
    return FetchResult.ok({"Soybeans (SAGIS)": frame})


def _run_sagis(days_ago: float) -> bool:
    return main._run_scraper_layer(
        "sagis", "Layer 23", "SAGIS South Africa weekly producer deliveries",
        fetch=lambda: _sagis_result(days_ago),
        save=lambda n, d: None,
    )


def test_sagis_week_end_is_a_recognised_observation_date():
    assert "week_end" in main._DATE_COLUMNS


def test_sagis_within_budget_stamps_success(freshness_calls):
    """Normal worst case: published on the 3rd working day, stamping the
    previous week's end — the newest week_end is ~12 days old the day
    before the next release."""
    assert _run_sagis(days_ago=12) is True
    assert [c["status"] for c in freshness_calls] == ["success"]


def test_sagis_frozen_file_records_failed(freshness_calls):
    assert _run_sagis(days_ago=LAYER_MAX_DATA_AGE_DAYS["sagis"] + 1) is False
    assert [c["status"] for c in freshness_calls] == ["stale"]
    assert "sagis" in main._HARD_FAILURES


def test_sagis_budget_tolerates_a_missed_publication():
    """Weekly cadence + ~5-day observation lag + one skipped release."""
    assert LAYER_MAX_DATA_AGE_DAYS["sagis"] >= 19


# ── Layer 24 (SAGIS SMD): the observation date lives in `month_end` ────────
# Second layer, second date column. The season workbook's URL rotates every
# month, so a frozen link would keep serving the same twelve columns — the
# gate only sees that if `month_end` is a recognised observation date.


def _sagis_smd_result(days_ago: float):
    from pipeline.results import FetchResult

    end = pd.Timestamp.now().normalize() - pd.Timedelta(days=days_ago)
    frame = pd.DataFrame({
        "commodity": ["Soybeans (SAGIS)"],
        "season_year": [2026],
        "month_number": [4],
        "month_end": [end],
        "report_month": [end],
        "processed_oil_oilcake": [204103.0],
        "imports": [575.0],
        "exports_whole": [22959.0],
        "unutilised_stock": [2058796.0],
        "unit": ["MT"],
    })
    return FetchResult.ok({"Soybeans (SAGIS)": frame})


def _run_sagis_smd(days_ago: float) -> bool:
    return main._run_scraper_layer(
        "sagis_smd", "Layer 24", "SAGIS South Africa monthly soybean S&D",
        fetch=lambda: _sagis_smd_result(days_ago),
        save=lambda n, d: None,
    )


# ── Layer 25 (CEC): the observation date lives in `release_date` ───────────
# The CEC layer is the whole reason the SAGIS mirror can be trusted as the
# fetch target rather than the issuing department: a mirror that quietly
# stops republishing serves the same 23 PDFs at HTTP 200 forever, and only
# the recency gate can see it. That makes `release_date` load-bearing in
# _DATE_COLUMNS — without it the layer would be undatable, which the gate
# treats as "cannot certify recency" rather than as fresh.


def _cec_result(days_ago: float):
    from pipeline.results import FetchResult

    released = pd.Timestamp.now().normalize() - pd.Timedelta(days=days_ago)
    frame = pd.DataFrame({
        "commodity": ["Soybeans (CEC)"],
        "season_year": [2026],
        "release_date": [released.date().isoformat()],
        "estimate_kind": ["forecast"],
        "forecast_seq": [6],
        "forecast_label": ["Area planted and sixth production forecast"],
        "area_ha": [1_212_700.0],
        "production_t": [3_043_825.0],
        "unit": ["MT"],
        "source_url": ["https://www.sagis.org.za/x/CEC_2026-07-28.pdf"],
    })
    return FetchResult.ok({"Soybeans (CEC)": frame})


def _run_cec(days_ago: float) -> bool:
    return main._run_scraper_layer(
        "cec", "Layer 25", "CEC South Africa official crop estimates",
        fetch=lambda: _cec_result(days_ago),
        save=lambda n, d: None,
    )


def test_sagis_smd_month_end_is_a_recognised_observation_date():
    assert "month_end" in main._DATE_COLUMNS


def test_sagis_smd_within_budget_stamps_success(freshness_calls):
    """Normal worst case: the report lands ~24th for the previous month, so
    the newest month_end is ~55 days old the day before the next release."""
    assert _run_sagis_smd(days_ago=55) is True
    assert [c["status"] for c in freshness_calls] == ["success"]


def test_sagis_smd_frozen_workbook_records_failed(freshness_calls):
    assert _run_sagis_smd(days_ago=LAYER_MAX_DATA_AGE_DAYS["sagis_smd"] + 1) is False
    assert [c["status"] for c in freshness_calls] == ["stale"]
    assert "sagis_smd" in main._HARD_FAILURES


def test_cec_release_date_is_a_recognised_observation_date():
    assert "release_date" in main._DATE_COLUMNS


def test_cec_within_budget_stamps_success(freshness_calls):
    """A monthly release, read the day before the next one is due."""
    assert _run_cec(days_ago=33) is True
    assert [c["status"] for c in freshness_calls] == ["success"]


def test_cec_frozen_mirror_records_failed(freshness_calls):
    assert _run_cec(days_ago=LAYER_MAX_DATA_AGE_DAYS["cec"] + 1) is False
    assert [c["status"] for c in freshness_calls] == ["stale"]
    assert "cec" in main._HARD_FAILURES


def test_cec_budget_survives_the_december_gap(freshness_calls):
    """Only Jan-Nov carry a summer-crop table.

    The December release covers winter cereals alone, so the soybean series
    has one legitimate ~61-day hole a year (27 Nov 2025 → 27 Jan 2026). A
    budget under that would fail the layer every January for a source doing
    exactly what it always does.
    """
    assert LAYER_MAX_DATA_AGE_DAYS["cec"] > 61
    assert _run_cec(days_ago=61) is True
    assert [c["status"] for c in freshness_calls] == ["success"]


# ── #212: a partial fetch saves its rows and still grades failed ────────────
#
# FetchResult.partial is the "save first, grade second" shape (#157) applied
# to *key coverage* rather than recency: some keys came back, others never
# answered. _run_scraper_layer keyed only on `has_rows`, so a partial took
# the success path and stamped a fresh last_success over a half-dark layer.


def _run_partial_mandi(saved: list) -> bool:
    from pipeline.results import FetchResult

    return main._run_scraper_layer(
        "india_domestic", "Layer 16", "India mandi soy prices (Agmarknet)",
        fetch=lambda: FetchResult.partial(
            {"Soybean (Mandi MP)": _dated_frame(0, rows=1)},
            "Maharashtra: offset 60 failed after 3 attempts (HTTP 429)",
        ),
        save=lambda n, d: saved.append(n),
        empty_fails=False,
    )


def test_partial_scraper_result_records_failed(freshness_calls):
    """Rows arriving is not the same as *every key's* rows arriving."""
    assert _run_partial_mandi(saved=[]) is False

    assert [c["status"] for c in freshness_calls] == ["incomplete"]
    assert "india_domestic" in main._HARD_FAILURES


def test_partial_scraper_result_still_saves_the_rows_it_got(freshness_calls):
    """States are never pooled, so the state that answered is still a real number."""
    saved: list = []
    _run_partial_mandi(saved=saved)

    assert saved == ["Soybean (Mandi MP)"]


def test_partial_freshness_row_carries_the_rows_it_did_fetch(freshness_calls):
    """A partial outage records what it got, not a fabricated zero (#182)."""
    _run_partial_mandi(saved=[])

    assert freshness_calls[0]["rows"] == 1


def test_india_domestic_carries_a_recency_budget():
    """app/markets.py was grading India against DEFAULT_MAX_AGE_DAYS (#212).

    Set to 7 by M19 #222; #212 recorded the Diwali risk against it rather
    than loosening it. Pinned so a change is a decision, not a drift.
    """
    assert LAYER_MAX_DATA_AGE_DAYS["india_domestic"] == 7
