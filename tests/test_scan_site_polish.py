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


# ---------------------------------------------------------------------------
# M13: "NO PRINT SINCE" on six of eight rows on a normal morning read as an
# outage. A leg inside its own expected gap is awaiting its next print; only
# past that gap does it say "no print since" (amber).
# ---------------------------------------------------------------------------
from pathlib import Path  # noqa: E402

from jinja2 import Environment, FileSystemLoader  # noqa: E402

_TEMPLATES = Path(__file__).resolve().parents[1] / "app" / "templates"


def _ledger_row(**over) -> dict:
    row = {
        "label": "CBOT soybeans", "market_name": "CBOT", "market_label": "CBOT", "href": "markets/cbot.html",
        "kind": "board", "kind_label": "board · delayed", "usd_mt": 463.3, "has_home_quote": False,
        "usd_chg_pct": -0.4, "state": "no_print_since", "state_detail": "last printed 2026-11-30",
        "overdue": False, "as_of": "2026-11-30", "age_days": 1, "expected_gap_days": 3,
    }
    row.update(over)
    return row


def _ledger_pill(row: dict) -> str:
    from bs4 import BeautifulSoup

    env = Environment(loader=FileSystemLoader(str(_TEMPLATES)), autoescape=True)
    html = env.get_template("blocks/_ledger_table.html.j2").render(
        d={"rows": [row], "has_spread": False, "has_drilldown": False, "has_hazard": False}, root=""
    )
    pill = BeautifulSoup(html, "html.parser").select_one(".pill")
    assert pill is not None
    return " ".join(pill.get("class", [])) + " | " + pill.get_text(" ", strip=True)


def test_m13_leg_inside_its_gap_is_awaiting_not_silent():
    assert _ledger_pill(_ledger_row()) == "pill pill-no_print_since | awaiting print"


def test_m13_leg_past_its_gap_still_says_no_print_since_in_amber():
    pill = _ledger_pill(_ledger_row(overdue=True, age_days=6))
    assert pill == "pill pill-no_print_since overdue | no print since"


def test_m13_the_key_explains_both_pill_labels():
    from app import wayfinding

    ledger = wayfinding.how_to_read_vocabulary()["ledger"]["entries"]
    by_label = {e["label"]: e for e in ledger}
    assert "awaiting print" in by_label and "no print since" in by_label
    assert "overdue" in by_label["no print since"]["css"]
    assert "overdue" not in by_label["awaiting print"]["css"]
