"""#681: Yahoo serves a futures bar's volume as the previous session's.

Measured over every committed snapshot of ``data/history/contract_bars.csv``
(the #681 comment has the tables): from about New York midnight after the
session until the next weekday's session has closed, the newest bar's volume
equals the prior bar's on 607 / 612 CBOT, 247 / 251 CME and 161 / 166 ICE US
observations. On Sundays it is a partial (~94 % of final) instead. Every
weekday ``forward_curve`` capture since #627 stored that carry as the
session's volume.

The guard: a bar's volume is withheld (NaN, "never learned") until 00:00 New
York ending the next weekday after its label, and while the bar is still the
newest one, also when it equals the prior bar's volume. That last part covers
a holiday, when the next weekday is not a session (Thanksgiving 2026: the
11-25 bar was still a carry at 11-27 02:20 UTC).

The fixture is the ticket's: ZSF27.CBT 11-23 101,248 / 11-24 145,735 / 11-25
145,735 as served on 2026-11-26 at 12:30 UTC; the final 11-25 volume is
140,456.
"""

from __future__ import annotations

import logging
from datetime import datetime, timezone

import pandas as pd
import pandas.testing as pdt

from fetchers._settlement import withhold_unfinal_volume

TICKET_READ = datetime(2026, 11, 26, 12, 30, tzinfo=timezone.utc)


def _bars(volumes: dict[str, float]) -> pd.DataFrame:
    idx = pd.DatetimeIndex(pd.to_datetime(list(volumes)), name="Date")
    n = len(volumes)
    return pd.DataFrame(
        {"Open": [1.0] * n, "High": [1.0] * n, "Low": [1.0] * n, "Close": [1.0] * n,
         "Volume": list(volumes.values())},
        index=idx,
    )


def _ticket(final_1125: float = 145735.0) -> pd.DataFrame:
    return _bars({"2026-11-23": 101248.0, "2026-11-24": 145735.0, "2026-11-25": final_1125})


def _volumes(df: pd.DataFrame) -> dict[str, float | None]:
    return {
        day.strftime("%Y-%m-%d"): (None if pd.isna(v) else float(v))
        for day, v in df["Volume"].items()
    }


def test_the_ticket_carry_is_withheld_and_the_earlier_sessions_kept():
    out = withhold_unfinal_volume(_ticket(), label="ZSF27.CBT", now=TICKET_READ)
    assert _volumes(out) == {"2026-11-23": 101248.0, "2026-11-24": 145735.0, "2026-11-25": None}


def test_only_the_volume_is_withheld_never_the_bar():
    out = withhold_unfinal_volume(_ticket(), now=TICKET_READ)
    pdt.assert_frame_equal(out.drop(columns="Volume"), _ticket().drop(columns="Volume"))


def test_a_holiday_carry_past_the_weekday_clock_is_still_withheld():
    """Thanksgiving was the next weekday after 11-25, so the clock alone says
    11-25 is final at 05:00 UTC on 11-27. Yahoo was still serving 11-24's
    volume on 11-25's bar after that, so the equality backstop must hold it."""
    friday_morning = datetime(2026, 11, 27, 12, 0, tzinfo=timezone.utc)
    out = withhold_unfinal_volume(_ticket(), now=friday_morning)
    assert _volumes(out)["2026-11-25"] is None


def test_the_final_volume_is_published_once_yahoo_serves_it():
    """11-28 02:14 UTC: the 11-25 bar carried its own final 140,456."""
    read = datetime(2026, 11, 28, 2, 14, tzinfo=timezone.utc)
    out = withhold_unfinal_volume(_ticket(final_1125=140456.0), now=read)
    assert _volumes(out)["2026-11-25"] == 140456.0


def test_a_sunday_partial_that_is_not_a_carry_is_still_withheld():
    """11-29 09:49 UTC: Friday 11-27's bar read ~94 % of its final. It differs
    from the prior bar, so only the clock can catch it (final from Tuesday
    05:00 UTC, the New York midnight ending Monday)."""
    bars = _bars({"2026-11-25": 140456.0, "2026-11-27": 125700.0})
    out = withhold_unfinal_volume(bars, now=datetime(2026, 11, 29, 9, 49, tzinfo=timezone.utc))
    assert _volumes(out) == {"2026-11-25": 140456.0, "2026-11-27": None}


def test_historical_bars_whose_final_volumes_legitimately_match_are_kept():
    """Equal consecutive finals happen (1 in 2,781 in the committed history).
    Only the newest bar, while it is young, is judged by equality."""
    bars = _bars({"2026-11-18": 90000.0, "2026-11-19": 90000.0, "2026-11-20": 95000.0})
    read = datetime(2026, 11, 24, 6, 0, tzinfo=timezone.utc)
    pdt.assert_frame_equal(withhold_unfinal_volume(bars, now=read), bars)


def test_an_old_newest_bar_equal_to_its_predecessor_is_kept():
    """An expired contract's last bar stays the newest forever. Once well past
    any measured carry, equality with the bar before is the contract's own
    history, not a carry."""
    bars = _bars({"2026-09-10": 12.0, "2026-09-11": 12.0})
    read = datetime(2026, 12, 3, 8, 0, tzinfo=timezone.utc)
    pdt.assert_frame_equal(withhold_unfinal_volume(bars, now=read), bars)


def test_withholding_is_logged_with_its_reason(caplog):
    with caplog.at_level(logging.WARNING, logger="fetchers._settlement"):
        withhold_unfinal_volume(_ticket(), label="ZSF27.CBT", now=TICKET_READ)
    text = caplog.text
    assert "ZSF27.CBT" in text and "2026-11-25" in text and "#681" in text


def test_the_input_is_not_mutated():
    bars = _ticket()
    withhold_unfinal_volume(bars, now=TICKET_READ)
    assert bars["Volume"].iloc[-1] == 145735.0


def test_a_frame_without_volume_or_rows_passes_through():
    empty = _ticket().iloc[0:0]
    no_volume = _ticket().drop(columns="Volume")
    pdt.assert_frame_equal(withhold_unfinal_volume(empty, now=TICKET_READ), empty)
    pdt.assert_frame_equal(withhold_unfinal_volume(no_volume, now=TICKET_READ), no_volume)


def test_fetch_one_withholds_futures_volume_and_leaves_fx_alone(monkeypatch):
    """Layer 1, 11 and 11b all read futures through fetch_one; FX passes its
    own rule and has no exchange volume to carry."""
    import fetchers.yfinance as yf_module

    seen: list[str] = []
    monkeypatch.setattr(yf_module, "download_bars", lambda *a, **k: _ticket())
    monkeypatch.setattr(
        yf_module, "withhold_unfinal_volume",
        lambda df, label="", now=None: seen.append(label) or df,
    )
    yf_module.fetch_one("ZSF27.CBT", period="5d")
    yf_module.fetch_one("CTZ26.NYB", period="5d")
    yf_module.fetch_one("BRLUSD=X", period="5d", rule=yf_module.FX_SESSION)
    assert seen == ["ZSF27.CBT", "CTZ26.NYB"]


def test_a_forward_curve_leg_never_stores_the_carried_volume(monkeypatch):
    """End to end through Layer 11's parse: the leg keeps its close and has no
    volume, rather than 11-24's 145,735 labelled 11-25."""
    import fetchers.forward_curve as fc_module
    from fetchers._settlement import withhold_unfinal_volume as real

    frame = real(_ticket(), label="ZSF27.CBT", now=TICKET_READ)
    contracts = [{"ticker": "ZSF27.CBT", "contract_month": pd.Timestamp("2027-01-01").date(),
                  "label": "Jan 2027"}]
    curve = fc_module.build_curve("Soybeans", contracts, {"ZSF27.CBT": frame})
    assert curve.loc[0, "observation_date"] == "2026-11-25"
    assert curve.loc[0, "close"] == 1.0
    assert curve.loc[0, "volume"] is None or pd.isna(curve.loc[0, "volume"])
