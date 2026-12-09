"""AL12 #652: event classes, one fixture per class (spec #639 "Event classes").

Seams: ``verify.census.run`` (the regime's entry: it settles every record's
``event_class``), ``verify.events.tag`` for the classes read against earlier
records, and the checks that read a class off the page (``fx_cny``,
``fx_band``, ``magyp``). The ``pre_final_capture`` / ``provider_revision``
fixtures are in tests/test_ci_verify_events.py (the detector drives them).
"""

from __future__ import annotations

import dataclasses
from datetime import date, datetime, timezone
from pathlib import Path

import pytest

from tests.test_verify_fx_band import ECB_XML, SAFEX, _check, _leg
from tests.test_verify_fx_band import _edition as _band_edition
from tests.test_verify_magyp import (
    _by_series,
    served,  # noqa: F401 — the saved DINEM documents
)
from tests.test_verify_magyp import _edition as _magyp_edition
from tests.test_verify_magyp import _run as _magyp_run
from tests.test_verify_record import BASE
from verify import census, ecb, events, fx_band, record

FIXTURES = Path(__file__).parent / "fixtures" / "verify"
NOW = datetime(2026, 11, 25, 20, 0, 0, tzinfo=timezone.utc)
TODAY = date(2026, 12, 9)

PASS = dataclasses.replace(BASE, result="pass", material=False, disposition=None, explanation=None,
                           delta_native=0.0, delta_usd_mt=0.0)


def _rec(**fields) -> record.Record:
    return dataclasses.replace(PASS, **fields)


def _prior(tmp_path: Path, *rows: record.Record, day: str = "2026-12-08") -> events.Prior:
    root = tmp_path / "records"
    if rows:
        record.write(list(rows), root / day, "earlier")
    return events.Prior((root,), TODAY)


CRUSH_BEAN = {"page": "markets/cbot.html", "stratum": "1b", "series": "ZS · crush bean leg"}


# ---------------------------------------------------------------------------
# contract_roll
# ---------------------------------------------------------------------------
def test_a_cbot_named_contract_that_differs_from_the_earlier_session_is_a_contract_roll(tmp_path):
    prior = _prior(tmp_path, _rec(**CRUSH_BEAN, observation_date="2026-12-07", contract_or_window="ZSF27"))
    (row,) = events.tag([_rec(**CRUSH_BEAN, observation_date="2026-12-08", contract_or_window="ZSH27")], prior)
    assert row.event_class == "contract_roll"
    assert "displays ZSH27 on 2026-12-08" in row.explanation and "(2026-12-07) displayed ZSF27" in row.explanation
    assert row.result == "pass"  # a roll is a tag, never a grade


def test_the_same_contract_on_a_later_session_is_ordinary(tmp_path):
    prior = _prior(tmp_path, _rec(**CRUSH_BEAN, observation_date="2026-12-07", contract_or_window="ZSF27"))
    (row,) = events.tag([_rec(**CRUSH_BEAN, observation_date="2026-12-08", contract_or_window="ZSF27")], prior)
    assert (row.event_class, row.explanation) == ("ordinary", None)


def test_another_edition_of_the_roll_session_is_tagged_too(tmp_path):
    # The session's first edition is already on record with the new contract: the roll is still read
    # against the newest *earlier session*, never against the same session's earlier edition.
    prior = _prior(tmp_path,
                   _rec(**CRUSH_BEAN, observation_date="2026-12-07", contract_or_window="ZSF27"),
                   _rec(**CRUSH_BEAN, observation_date="2026-12-08", contract_or_window="ZSH27",
                        verified_at="2026-12-09T02:00:00Z"))
    (row,) = events.tag([_rec(**CRUSH_BEAN, observation_date="2026-12-08", contract_or_window="ZSH27")], prior)
    assert row.event_class == "contract_roll"


def test_the_dce_crush_main_month_changing_is_a_contract_roll_on_the_legs_and_the_margin(tmp_path):
    leg = {"page": "markets/dalian.html", "stratum": "2", "series": "DCE crush bean leg"}
    margin = {"page": "markets/dalian.html", "stratum": "7", "series": "DCE crush margin"}
    prior = _prior(tmp_path,
                   _rec(**leg, observation_date="2026-12-07", contract_or_window="B2705"),
                   _rec(**margin, observation_date="2026-12-07", contract_or_window="B2705 / Y2705 / M2705"))
    rows = events.tag([
        _rec(**leg, observation_date="2026-12-08", contract_or_window="B2709"),
        _rec(**margin, observation_date="2026-12-08", contract_or_window="B2709 / Y2709 / M2709"),
    ], prior)
    assert [r.event_class for r in rows] == ["contract_roll", "contract_roll"]
    assert "displayed B2705 / Y2705 / M2705" in rows[1].explanation


def test_an_inferred_month_is_never_a_displayed_roll(tmp_path):
    block01 = {"page": "markets/dalian.html", "stratum": "2", "series": "DCE Soybean Meal"}
    prior = _prior(tmp_path, _rec(**block01, observation_date="2026-12-07", contract_or_window="m2701 (inferred)"))
    (row,) = events.tag([_rec(**block01, observation_date="2026-12-08", contract_or_window="m2705 (inferred)")], prior)
    assert row.event_class == "ordinary"


def test_a_series_with_no_earlier_session_on_record_is_ordinary(tmp_path):
    (row,) = events.tag([_rec(**CRUSH_BEAN, observation_date="2026-12-08", contract_or_window="ZSH27")],
                        _prior(tmp_path))
    assert row.event_class == "ordinary"


def test_records_older_than_the_lookback_are_not_the_earlier_session(tmp_path):
    prior = _prior(tmp_path, _rec(**CRUSH_BEAN, observation_date="2026-11-10", contract_or_window="ZSX26"),
                   day="2026-11-11")
    (row,) = events.tag([_rec(**CRUSH_BEAN, observation_date="2026-12-08", contract_or_window="ZSF27")], prior)
    assert row.event_class == "ordinary"


# ---------------------------------------------------------------------------
# window_change
# ---------------------------------------------------------------------------
FOB = {"page": "markets/argentina.html", "stratum": "4", "series": "Argentina FOB · Soybeans"}
DEC_WIDE = "band 2026-12..2027-04 (Dec loading), as displayed"


def test_a_band_change_inside_the_loading_month_is_a_window_change(tmp_path):
    prior = _prior(tmp_path, _rec(**FOB, observation_date="2026-12-04",
                                  contract_or_window="band 2026-12 (Dec loading), as displayed"))
    (row,) = events.tag([_rec(**FOB, observation_date="2026-12-07", contract_or_window=DEC_WIDE)], prior)
    assert row.event_class == "window_change" and row.result == "pass"
    assert "band 2026-12 → 2026-12..2027-04 inside the Dec loading month" in row.explanation


def test_a_loading_month_roll_the_card_captions_is_a_window_change(tmp_path):
    prior = _prior(tmp_path, _rec(**FOB, observation_date="2026-11-30",
                                  contract_or_window="band 2026-11..2027-04 (Nov loading), as displayed"))
    captioned = _rec(**FOB, observation_date="2026-12-01", contract_or_window=DEC_WIDE, event_class="window_change",
                     explanation="window_change: the card says 'session move withheld: loading month rolled "
                                 "Nov → Dec — no like-for-like change'")
    (row,) = events.tag([captioned], prior)
    assert (row.event_class, row.result) == ("window_change", "pass")
    assert "loading month rolled Nov → Dec since the newest earlier session on record (2026-11-30)" in row.explanation


def test_a_loading_month_roll_the_card_does_not_caption_is_a_metadata_fail(tmp_path):
    prior = _prior(tmp_path, _rec(**FOB, observation_date="2026-11-30",
                                  contract_or_window="band 2026-11..2027-04 (Nov loading), as displayed"))
    (row,) = events.tag([_rec(**FOB, observation_date="2026-12-01", contract_or_window=DEC_WIDE)], prior)
    assert (row.event_class, row.result, row.material, row.disposition) == (
        "window_change", "metadata fail", True, "unexplained")
    assert row.explanation.startswith("roll not captioned (B39): loading month rolled Nov → Dec")
    record.committed(row)


def test_the_card_caption_of_a_roll_is_read_off_the_page_and_its_move_must_be_withheld(tmp_path, served):  # noqa: F811
    roll = ('<div class="caption">session move withheld: loading month rolled Nov → Dec — no '
            'like-for-like change</div>')
    old = ('<div class="caption">21-obs move withheld: loading month rolled Nov → Dec — no '
           'like-for-like change</div>')
    # The card still prints "-0.6% USD session" beside a caption that says the move is withheld.
    _, rows = _magyp_run(tmp_path, _magyp_edition(tmp_path, (old, roll)))
    bean = _by_series(rows)["Argentina FOB · Soybeans"]
    assert (bean["event_class"], bean["result"]) == ("window_change", "metadata fail")
    assert bean["explanation"].startswith("roll move not withheld (B39): the card says its session move is withheld "
                                          "across the roll, yet shows a session move (-0.6% USD session)")


def test_a_roll_whose_move_is_withheld_with_its_reason_keeps_its_grade(tmp_path, served):  # noqa: F811
    old = ('<div class="caption">21-obs move withheld: loading month rolled Nov → Dec — no '
           'like-for-like change</div>')
    roll = old.replace("21-obs move", "session move")
    move = '<div class="mc-delta"><span class="down">-0.6%</span> <span class="muted">USD session</span></div>'
    _, rows = _magyp_run(tmp_path / "ok", _magyp_edition(
        tmp_path / "ok", (old, roll), (move, move.replace('<span class="down">-0.6%</span>', '<span class="muted">—</span>'))))
    bean = _by_series(rows)["Argentina FOB · Soybeans"]
    assert (bean["event_class"], bean["result"]) == ("window_change", "pass")
    assert "the card says 'session move withheld: loading month rolled Nov → Dec — no like-for-like change'" \
        in bean["explanation"]


# ---------------------------------------------------------------------------
# fx_boundary
# ---------------------------------------------------------------------------
def test_a_record_struck_at_a_prior_close_is_an_fx_boundary(tmp_path):
    leg = {"page": "markets/dalian.html", "stratum": "2", "series": "DCE crush bean leg"}
    (row,) = events.tag([_rec(**leg, observation_date="2026-12-25", fx_date="2026-12-24",
                              contract_or_window="B2705")], _prior(tmp_path))
    assert row.event_class == "fx_boundary"
    assert "dated 2026-12-25, struck at the FX of 2026-12-24, a prior close 1d old (A1)" in row.explanation


def test_a_record_struck_at_its_own_dates_rate_is_ordinary(tmp_path):
    (row,) = events.tag([_rec(observation_date="2026-12-08", fx_date="2026-12-08")], _prior(tmp_path))
    assert row.event_class == "ordinary"


def _dalian(tmp_path: Path, *, struck: str | None) -> Path:
    edition = tmp_path / "edition"
    (edition / "markets").mkdir(parents=True)
    html = (FIXTURES / "dalian_edition.html").read_text(encoding="utf-8")
    html = (html.replace("@USD_PER_CNY@", "0.1500").replace("@CNY_PER_USD@", "6.66")
            .replace("@FX_AS_OF@", "2026-11-24"))
    if struck:
        assert html.count('<div class="caption">as of 2026-11-24</div>') >= 1
        html = html.replace('<div class="caption">as of 2026-11-24</div>',
                            f'<div class="caption">struck at {struck}</div><div class="caption">as of 2026-11-25</div>', 1)
    (edition / "markets" / "dalian.html").write_text(html, encoding="utf-8")
    return edition


def test_the_cny_rate_is_an_fx_boundary_when_a_leg_is_struck_at_it_as_a_prior_close(tmp_path, monkeypatch):
    monkeypatch.setattr(ecb, "fetch", lambda url=ecb.HIST_90D_URL: ECB_XML.read_bytes())
    (outcome,) = census.run(_dalian(tmp_path, struck="FX 2026-11-24 (1d prior)"), out=tmp_path / "records",
                            now=NOW, label="t", checks=census.by_name(["fx-cny"]))
    rows = record.read(outcome.path)
    assert {r["event_class"] for r in rows} == {"fx_boundary"}
    assert {r["result"] for r in rows} == {"pass"}
    assert "struck at FX 2026-11-24 (1d prior)" in rows[0]["explanation"]


def test_the_cny_rate_on_an_ordinary_session_is_ordinary(tmp_path, monkeypatch):
    monkeypatch.setattr(ecb, "fetch", lambda url=ecb.HIST_90D_URL: ECB_XML.read_bytes())
    (outcome,) = census.run(_dalian(tmp_path, struck=None), out=tmp_path / "records", now=NOW, label="t",
                            checks=census.by_name(["fx-cny"]))
    assert {r["event_class"] for r in record.read(outcome.path)} == {"ordinary"}


def test_a_band_pair_whose_leg_labels_a_prior_close_is_an_fx_boundary(tmp_path):
    legs = [_leg(*SAFEX, "2026-11-25", struck="FX 2026-11-23 (2d prior)")]
    rows = _check(_band_edition(tmp_path, fx_band.ZAR, usd_per="0.05712", home_per="17.51", fx_as_of="2026-11-23",
                                rng="0.05700 – 0.05725", legs=legs), fx_band.ZAR)
    assert {(r["result"], r["event_class"]) for r in rows} == {("pass", "fx_boundary")}


def test_a_bar_whose_neighbour_days_fix_fits_it_is_the_london_day_edge(tmp_path):
    # The 11-24 fix (0.0570001) lies below this bar; the 11-23 fix (0.05711884) lies inside it.
    rows = _check(_band_edition(tmp_path, fx_band.ZAR, usd_per="0.05712", home_per="17.51",
                                rng="0.05705 – 0.05725"), fx_band.ZAR)
    usd = next(r for r in rows if r["displayed_unit"] == "USD per ZAR")
    assert "one-day label shift (B20)" in usd["explanation"]
    assert usd["event_class"] == "fx_boundary"


def test_a_band_pair_on_an_ordinary_session_is_ordinary(tmp_path):
    rows = _check(_band_edition(tmp_path, fx_band.ZAR, usd_per="0.05712", home_per="17.51",
                                rng="0.05690 – 0.05725"), fx_band.ZAR)
    assert {r["event_class"] for r in rows} == {"ordinary"}


# ---------------------------------------------------------------------------
# One record, one class
# ---------------------------------------------------------------------------
def test_a_roll_on_an_fx_boundary_session_is_a_contract_roll_and_keeps_both_notes(tmp_path):
    leg = {"page": "markets/dalian.html", "stratum": "2", "series": "DCE crush bean leg"}
    prior = _prior(tmp_path, _rec(**leg, observation_date="2026-12-24", contract_or_window="B2705"),
                   day="2026-12-08")
    (row,) = events.tag([_rec(**leg, observation_date="2026-12-25", fx_date="2026-12-24",
                              contract_or_window="B2709")], prior)
    assert row.event_class == "contract_roll"
    assert "contract_roll:" in row.explanation and "fx_boundary:" in row.explanation


@pytest.mark.parametrize("weaker, strong", [("ordinary", "fx_boundary"), ("fx_boundary", "window_change"),
                                            ("window_change", "contract_roll"), ("contract_roll", "provider_revision"),
                                            ("provider_revision", "pre_final_capture")])
def test_the_stronger_class_stands(weaker, strong):
    assert events.stronger(weaker, strong) == events.stronger(strong, weaker) == strong


def test_an_uncaptioned_month_change_against_a_non_adjacent_session_is_tagged_never_failed(tmp_path):
    """The roll session itself may have carried the caption: with no record of it, nothing is convicted."""
    prior = _prior(tmp_path, _rec(**FOB, observation_date="2026-11-27",
                                  contract_or_window="band 2026-11..2027-04 (Nov loading), as displayed"))
    (row,) = events.tag([_rec(**FOB, observation_date="2026-12-02", contract_or_window=DEC_WIDE)], prior)
    assert (row.event_class, row.result) == ("window_change", "pass")
