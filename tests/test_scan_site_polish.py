"""Fix cluster C (E2 QA audit, 2026-12-01): the scan and the site chrome.

Each test names the audit finding it pins.
"""
from __future__ import annotations


def _km_tile(label_start: str, key_metrics: dict) -> dict:
    from scripts import generate_html

    view = generate_html._build_command_center({"legs": [], "crush": {}, "key_metrics": key_metrics})
    assert view is not None
    return next(m for m in view["key_metrics"] if m["label"].startswith(label_start))


def test_s1_brl_tile_names_its_window_and_direction():
    # The cards beside it say "today"; a bare +7.0% reads as a one-day move.
    tile = _km_tile("BRL", {"brl_usd": 0.179934, "brl_weekly_chg": 7.02, "brl_usd_date": "2026-11-30"})
    assert tile["delta"] == "+7.0% over 5 sessions · BRL stronger"
    assert tile["delta_class"] == "up"
    assert "USD per BRL" in tile["unit"]


def test_s1_brl_tile_weaker_reads_weaker():
    tile = _km_tile("BRL", {"brl_usd": 0.17, "brl_weekly_chg": -2.04, "brl_usd_date": "2026-11-30"})
    assert tile["delta"] == "-2.0% over 5 sessions · BRL weaker"
    assert tile["delta_class"] == "down"
