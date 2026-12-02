"""Layer 13 EIA fetcher: each series logs its newest period (LAYERS.md, Layer 13).

On 2026-12-02 EIA served a two-day-old snapshot for one request window. The run
log showed only row counts one lower, so the regression took a cross-run count
diff to see. These tests pin the newest-period log line and the rows behind it.
"""

from __future__ import annotations

import logging

import pandas as pd
import pytest

from fetchers import eia


class _Resp:
    status_code = 200
    text = ""

    def __init__(self, data: list[dict]):
        self._data = data

    def json(self) -> dict:
        return {"response": {"data": self._data}}


@pytest.fixture
def served(monkeypatch):
    def install(data: list[dict]):
        monkeypatch.setattr(eia, "EIA_API_KEY", "test-key")
        monkeypatch.setattr(eia.requests, "get", lambda *a, **k: _Resp(data))
    return install


def test_logs_newest_period_beside_the_count(served, caplog):
    # Served newest-first, as the request asks (sort desc).
    served([
        {"period": "2026-11-30", "value": "3.75", "units": "$/GAL"},
        {"period": "2026-11-23", "value": "3.70", "units": "$/GAL"},
    ])
    with caplog.at_level(logging.INFO, logger="fetchers.eia"):
        df = eia.fetch_eia_series("Diesel Retail Price", "petroleum/pri/gnd/data", "S")
    assert list(df["Date"]) == [pd.Timestamp("2026-11-23"), pd.Timestamp("2026-11-30")]
    assert "Got 2 observations for EIA Diesel Retail Price, newest 2026-11-30." in caplog.text


def test_a_null_newest_point_is_dropped_and_the_log_names_the_older_period(served, caplog):
    served([
        {"period": "2026-11-30", "value": None, "units": "$/GAL"},
        {"period": "2026-11-23", "value": "3.70", "units": "$/GAL"},
    ])
    with caplog.at_level(logging.INFO, logger="fetchers.eia"):
        df = eia.fetch_eia_series("Diesel Retail Price", "petroleum/pri/gnd/data", "S")
    assert len(df) == 1
    assert "newest 2026-11-23." in caplog.text
