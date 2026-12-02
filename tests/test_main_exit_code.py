"""Smoke tests for the pipeline's critical-layer exit code logic.

We don't run the full pipeline (it hits the network). Instead we patch the
fetcher imports so layers behave deterministically and verify:

    - run() returns 0 when all critical layers succeed
    - run() returns 1 when a critical layer (prices) fails

The pipeline orchestration is the only thing under test here; layer-internal
behavior is covered elsewhere.
"""

from __future__ import annotations

from unittest import mock

import pandas as pd
import pytest

from config import PRODUCTION_LAYERS
from pipeline.results import FetchResult


@pytest.fixture
def stub_fetchers(monkeypatch, tmp_path):
    """Replace every fetcher with a no-op that returns the right shape.

    By default everything returns empty/usable data so no layer raises.
    Tests override individual fetchers to force failure.
    """
    import config
    monkeypatch.setattr(config, "STORAGE_DIR", str(tmp_path))
    monkeypatch.setattr(config, "DB_PATH", str(tmp_path / "mirror_market.db"))
    # run() ends with export_history(); without this it writes the stub rows
    # into the repo's real data/history/ CSVs.
    monkeypatch.setattr(config, "HISTORY_DIR", str(tmp_path / "history"))
    monkeypatch.setattr("pipeline.history.HISTORY_DIR", str(tmp_path / "history"))

    # Reload pipeline modules so they pick up the patched STORAGE_DIR/DB_PATH
    import importlib

    import pipeline.connection as connection
    import pipeline.query as query
    import pipeline.store as store
    importlib.reload(connection)
    importlib.reload(store)
    importlib.reload(query)

    # Reload main last so it pulls in the reloaded modules
    import main
    importlib.reload(main)

    # #424: Layers 2, 2b and 3 are run_if-gated on their keys. These tests
    # exercise the *configured* path — stubbed fetchers answering with
    # nothing — so the predicates must see a key, or the layers skip and
    # write no freshness row at all (which is its own, separately pinned,
    # behaviour in tests/test_layer_run_if.py).
    import fetchers.fred
    import fetchers.usda
    monkeypatch.setattr(fetchers.usda, "USDA_API_KEY", "test-key")
    monkeypatch.setattr(fetchers.fred, "FRED_API_KEY", "test-key")

    empty_df = pd.DataFrame()
    empty_dict: dict[str, pd.DataFrame] = {}

    patches = {
        "fetch_prices": empty_dict,
        "fetch_currencies": empty_dict,
        "fetch_soybean_overview": empty_dict,
        "fetch_all_crop_progress": empty_dict,
        "fetch_all_series": empty_dict,
        "fetch_cot_recent": empty_dict,
        "fetch_all_regions": empty_dict,
        "fetch_psd_all": empty_dict,
        "fetch_worldbank_prices": empty_dict,
        "fetch_ec_oilseed_prices": empty_dict,
        "fetch_brazil_exports": empty_dict,
        "fetch_nass_fats_oils": empty_dict,
        "fetch_gtr_ocean_freight": empty_dict,
        "fetch_gtr_vessel_activity": empty_dict,
        "fetch_nwps_gauges": empty_dict,
        "fetch_ina_gauges": empty_dict,
        "fetch_nhc_storms": empty_dict,
        "fetch_jtwc_storms": empty_dict,
        "fetch_dce_futures": empty_dict,
        "fetch_dce_crush_months": empty_dict,
        "fetch_all_export_sales": empty_dict,
        "fetch_all_forward_curves": empty_dict,
        "fetch_wasde_estimates": empty_dict,
        "fetch_all_eia": empty_dict,
        "fetch_epa_rfs": empty_dict,
        "fetch_crush_data": empty_df,
        "fetch_export_inspections": FetchResult.empty(),
        "fetch_conab_estimates": FetchResult.empty(),
        "fetch_safex": FetchResult.empty(),
        "fetch_jse_mtm": FetchResult.empty(),
        "fetch_agrural": FetchResult.empty(),
        "fetch_cepea": FetchResult.empty(),
        "fetch_gulf_bids": FetchResult.empty(),
        # #127: these three were added to main.py after the fixture was written
        # and were NOT stubbed — the "no network" docstring lied, and the live
        # data.gov.in call (mandi) can hang the whole suite for 25+ minutes.
        "fetch_conab_farmgate": FetchResult.empty(),
        "fetch_india_domestic": FetchResult.empty(),
        "fetch_magyp_fob": FetchResult.empty(),
        "fetch_sagis_deliveries": FetchResult.empty(),
        "fetch_sagis_supply_demand": FetchResult.empty(),
        "fetch_cec_estimates": FetchResult.empty(),
        "fetch_sea_rates": FetchResult.empty(),
        "fetch_sopa_estimates": FetchResult.empty(),
        "fetch_afex": FetchResult.empty(),
        # Layer 37 (public since 2026-12-01) runs ungated, so it must be stubbed.
        "fetch_matif_trades": FetchResult.empty(),
        "fetch_anec_port_flows": FetchResult.empty(),
        "fetch_all_contract_bars": empty_dict,
        "fetch_processor_cash": empty_dict,
    }
    # #127 was a one-time fix; this makes it permanent. Any fetcher added to
    # main.py without a stub here makes a real network call (with retries) on
    # every test in this module, which is exactly what these stubs prevent.
    unpatched = {
        name for name in dir(main) if name.startswith("fetch_") and name not in patches
    }
    assert not unpatched, f"unstubbed fetchers would hit the network: {sorted(unpatched)}"
    for name, retval in patches.items():
        monkeypatch.setattr(main, name, mock.Mock(return_value=retval))

    return main


# Dates must be relative to today, not pinned. A layer's "success" now also
# requires recency (config.LAYER_MAX_DATA_AGE_DAYS, audit F3), so hardcoded
# 2026-01 dates would make every critical layer here read as a frozen
# upstream and fail the run — increasingly so as the calendar moves on.
def _recent_index(periods: int = 2) -> pd.DatetimeIndex:
    return pd.date_range(end=pd.Timestamp.now().normalize(), periods=periods, freq="D")


def _make_ohlcv() -> pd.DataFrame:
    return pd.DataFrame(
        {"Open": [10.0, 11.0], "High": [11.0, 12.0],
         "Low": [9.0, 10.0], "Close": [10.5, 11.5], "Volume": [100, 110]},
        index=_recent_index(),
    )


def _make_prices_at_floor() -> dict[str, pd.DataFrame]:
    """Enough non-empty tickers to clear the LAYER_MIN_KEYS floor for prices."""
    from config import LAYER_MIN_KEYS
    return {f"Commodity{i}": _make_ohlcv() for i in range(LAYER_MIN_KEYS["prices"])}


def _make_fred_at_floor() -> dict[str, pd.Series]:
    from config import LAYER_MIN_KEYS
    series = pd.Series([1.0, 2.0], index=_recent_index())
    return {f"Series{i}": series for i in range(LAYER_MIN_KEYS["fred"])}


def _make_worldbank() -> dict[str, pd.DataFrame]:
    """A recent Pink Sheet vintage — monthly, so dated to the current month."""
    dates = pd.date_range(end=pd.Timestamp.now().normalize(), periods=3, freq="MS")
    return {
        "Palm Oil": pd.DataFrame(
            {"Date": dates, "price": [900.0, 910.0, 920.0], "unit": "$/mt"}
        )
    }


def test_exit_zero_when_critical_layers_succeed(stub_fetchers, monkeypatch):
    main = stub_fetchers

    # Make prices and FRED return non-empty so both critical layers succeed
    monkeypatch.setattr(main, "fetch_prices", mock.Mock(return_value=_make_prices_at_floor()))
    monkeypatch.setattr(main, "fetch_all_series", mock.Mock(return_value=_make_fred_at_floor()))
    # World Bank now counts an empty return as a hard failure (#56): {} means
    # either the download died or the stale-file guard discarded the vintage,
    # neither of which is "nothing to publish this month". With the five
    # scraper layers already hard-failing on empty, leaving it empty here
    # would put this run at 6 and trip the MAX_FAILED_LAYERS backstop — which
    # is not what this test is about.
    monkeypatch.setattr(
        main, "fetch_worldbank_prices", mock.Mock(return_value=_make_worldbank())
    )
    # #175 widened that judgement from World Bank alone to every layer with a
    # LAYER_MIN_KEYS floor: zero of N independent keys is an outage, not an
    # empty-success. The fixture's all-empty world is therefore a legitimate
    # 14-layer outage now, and tripping the backstop is the *correct* verdict
    # on it — just not the one this test is about. Lifting the threshold
    # isolates the critical-layer exit path; test_all_empty_world_trips_the
    # _backstop below asserts the un-lifted behaviour.
    monkeypatch.setattr(main, "MAX_FAILED_LAYERS", 50)

    assert main.run() == 0


def test_exit_one_when_prices_below_floor(stub_fetchers, monkeypatch):
    """1 of 11 tickers is an outage, not a success — floor marks prices failed."""
    main = stub_fetchers

    monkeypatch.setattr(main, "fetch_prices", mock.Mock(return_value={"Soybeans": _make_ohlcv()}))
    monkeypatch.setattr(main, "fetch_all_series", mock.Mock(return_value=_make_fred_at_floor()))

    assert main.run() == 1

    from pipeline.query import read_freshness
    df = read_freshness()
    prices_row = df[df["layer_name"] == "prices"]
    assert prices_row.iloc[0]["status"] == "incomplete"


def test_exit_one_when_many_layers_hard_fail(stub_fetchers, monkeypatch):
    """Critical layers pass but a sweep of hard failures trips the backstop."""
    main = stub_fetchers

    monkeypatch.setattr(main, "fetch_prices", mock.Mock(return_value=_make_prices_at_floor()))
    monkeypatch.setattr(main, "fetch_all_series", mock.Mock(return_value=_make_fred_at_floor()))
    for fetcher in (
        "fetch_cot_recent", "fetch_all_regions", "fetch_psd_all",
        "fetch_worldbank_prices", "fetch_dce_futures", "fetch_all_forward_curves",
        "fetch_conab_estimates",
    ):
        monkeypatch.setattr(main, fetcher, mock.Mock(side_effect=RuntimeError("network down")))

    assert main.run() == 1


def test_all_empty_world_trips_the_backstop(stub_fetchers, monkeypatch):
    """F3b (#175) end to end: quiet empties are outages, and they add up.

    Every non-critical fetcher returns nothing while both critical layers
    pass. Before #175 that run exited 0 with a green dashboard built on
    empty tables — every floored layer recorded an empty-*success* that
    stamped a fresh last_success. Now the same run is graded as what it is.
    """
    main = stub_fetchers

    monkeypatch.setattr(main, "fetch_prices", mock.Mock(return_value=_make_prices_at_floor()))
    monkeypatch.setattr(main, "fetch_all_series", mock.Mock(return_value=_make_fred_at_floor()))

    assert main.run() == 1

    from pipeline.query import read_freshness
    status = read_freshness().set_index("layer_name")["status"].to_dict()

    # Floored layers: zero of N independent keys can only mean broken.
    for layer in ("currencies", "cot", "weather", "psd", "dce", "forward_curve"):
        assert status[layer] == "failed", f"{layer} recorded {status[layer]} on empty"

    # Floorless opt-ins — upstream always carries history.
    assert status["wasde"] == "failed"
    assert status["worldbank"] == "failed"

    # The Layer 15 custom block: CONAB ships the whole survey every fetch.
    assert status["conab"] == "failed"

    # Still permissive where an empty result is a real publishing calendar:
    # no USDA condition ratings out of season, no AMS report some weeks.
    assert status["crop_progress"] == "no_publication"
    assert status["crush_inspections"] == "no_publication"


def test_exit_one_when_prices_fail(stub_fetchers, monkeypatch):
    main = stub_fetchers

    # Force prices to raise
    monkeypatch.setattr(main, "fetch_prices", mock.Mock(side_effect=RuntimeError("yfinance down")))
    monkeypatch.setattr(main, "fetch_all_series", mock.Mock(return_value=_make_fred_at_floor()))

    assert main.run() == 1


def test_exit_one_when_fred_fails(stub_fetchers, monkeypatch):
    main = stub_fetchers

    monkeypatch.setattr(main, "fetch_prices", mock.Mock(return_value=_make_prices_at_floor()))
    monkeypatch.setattr(main, "fetch_all_series", mock.Mock(side_effect=RuntimeError("FRED down")))

    assert main.run() == 1


def test_run_writes_pipeline_status_file(stub_fetchers, monkeypatch, tmp_path):
    """The CI alerter reads this file — hard failures must be listed in it."""
    import json

    main = stub_fetchers

    monkeypatch.setattr(main, "fetch_prices", mock.Mock(return_value=_make_prices_at_floor()))
    monkeypatch.setattr(main, "fetch_all_series", mock.Mock(return_value=_make_fred_at_floor()))
    monkeypatch.setattr(main, "fetch_psd_all", mock.Mock(side_effect=RuntimeError("timeout")))
    monkeypatch.setattr(
        main, "fetch_agrural",
        mock.Mock(return_value=FetchResult.failed("page download failed")),
    )

    main.run()

    status = json.loads((tmp_path / "pipeline_status.json").read_text())
    assert "psd" in status["hard_failures"]
    assert "agrural" in status["hard_failures"]
    assert status["critical_failures"] == []
    # At the floor but short of the catalog: usable_partial (A3 #300), which
    # is its own tally — neither green nor a hard failure.
    assert "prices" not in status["succeeded"]
    assert "prices" in status["classifications"]["usable_partial"]
    assert "prices" not in status["hard_failures"]
    assert status["usable_partial_detail"]["prices"]["consecutive_runs"] == 1
    assert status["classifications"]["catalog_drift"] == []
    assert status["operational_layer_count"] == len(PRODUCTION_LAYERS)
    assert "psd" in status["classifications"]["upstream_failure"]


def test_run_records_its_roster_and_key_configuration_as_evidence(stub_fetchers, monkeypatch, tmp_path):
    """B38 #535: the record step reads this, never its own env or checkout.

    Written at the start of the run (so a crash still leaves it) and again in
    the summary; per-key booleans only, never a key's value.
    """
    import json

    import config

    main = stub_fetchers
    for name in config.API_KEY_CATALOG:
        monkeypatch.delenv(name, raising=False)
    sentinel = "not-a-real-value-9876543210"
    monkeypatch.setenv("USDA_API_KEY", sentinel)

    main.run()

    start = (tmp_path / "run_evidence.json").read_text()
    summary = json.loads((tmp_path / "pipeline_status.json").read_text())
    assert json.loads(start) == summary["run_evidence"]
    block = summary["run_evidence"]
    assert block["roster"] == list(config.PRODUCTION_LAYER_KEYS)
    assert block["api_keys"]["USDA_API_KEY"]["configured"] is True
    assert block["api_keys"]["FRED_API_KEY"]["configured"] is False
    assert sentinel not in start
    assert sentinel not in (tmp_path / "pipeline_status.json").read_text()


def test_failed_layer_writes_freshness_row(stub_fetchers, monkeypatch):
    """A failed layer leaves a status='failed' row so the dashboard can render it."""
    main = stub_fetchers

    monkeypatch.setattr(main, "fetch_prices", mock.Mock(side_effect=RuntimeError("boom")))
    monkeypatch.setattr(main, "fetch_all_series", mock.Mock(return_value=_make_fred_at_floor()))

    main.run()

    from pipeline.query import read_freshness
    df = read_freshness()
    prices_row = df[df["layer_name"] == "prices"]
    assert not prices_row.empty
    assert prices_row.iloc[0]["status"] == "failed"


# Review of #627 (owner advisory item 1): the forward_curve repair (B47 #622)
# runs on every deploy and logs ~16 "not repaired" WARNINGs each time, so a
# failure that only reached the log would be lost among them (invariant 1).
# Its outcome is a {state, reason} envelope in the run summary, which the CI
# alerter relays.


def test_run_records_the_curve_repair_outcome(stub_fetchers, monkeypatch, tmp_path):
    import json

    main = stub_fetchers
    monkeypatch.setattr(main, "repair_forward_curve", mock.Mock(return_value={"Soybean Oil": 3}))

    main.run()

    status = json.loads((tmp_path / "pipeline_status.json").read_text())
    assert status["forward_curve_repair"] == {
        "state": "ok", "reason": None, "repaired": {"Soybean Oil": 3},
    }


def test_a_curve_repair_failure_reaches_the_run_summary(stub_fetchers, monkeypatch, tmp_path):
    """The run goes on — the stored legs are left as captured, the state
    before the repair existed — but the summary says it failed and why."""
    import json

    main = stub_fetchers
    monkeypatch.setattr(
        main, "repair_forward_curve", mock.Mock(side_effect=RuntimeError("database is locked")),
    )

    main.run()

    status = json.loads((tmp_path / "pipeline_status.json").read_text())
    repair = status["forward_curve_repair"]
    assert repair["state"] == "failed"
    assert "RuntimeError" in repair["reason"] and "database is locked" in repair["reason"]
    assert repair["repaired"] == {}


def test_layer15_failure_line_carries_the_fetcher_reason(stub_fetchers, monkeypatch, caplog):
    """#613: Layer 15's own failure line names why, not just "no data"."""
    main = stub_fetchers
    reason = "TLS hostname mismatch: stub reason"
    monkeypatch.setattr(main, "fetch_conab_estimates", mock.Mock(return_value=FetchResult.failed(reason)))
    with caplog.at_level("ERROR", logger="__main__"), caplog.at_level("ERROR", logger="main"):
        main.run()
    lines = [r.getMessage() for r in caplog.records if "[Layer 15]" in r.getMessage()]
    assert any(reason in line and "recording as failed" in line for line in lines), lines
