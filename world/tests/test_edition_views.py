"""Views the world exporter ships in data/world.json: pure shaping, no DB, no network.

Run: .venv/bin/python -m pytest world/tests
"""
import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from edition_views import currency_quote, layer_health, room_ports  # noqa: E402

# ── S5: the globe's layer-health line is the scan masthead's, field for field ────────────────
# The scan's own items and masthead for a morning where CONAB failed upstream (the 1 Dec QA case):
# `_build_freshness_items` + `_build_masthead` (scripts/generate_html.py) produce this shape.
CONAB_FAILED = {"name": "conab", "number": "12", "source": "CONAB", "cadence": "Monthly", "scope": "Brazil crop",
                "status": "old", "age": "upstream failure · last good 3d ago", "coverage": None, "latency_slo": "x"}
PRICES_OK = {"name": "prices", "number": "1", "source": "Yahoo", "cadence": "Daily", "scope": "futures",
             "status": "fresh", "age": "2h ago", "coverage": "9/9"}
PRIVATE = {"name": "desk_layer", "number": "40", "source": "desk", "cadence": "Daily", "scope": "",
           "status": "success", "age": "private · desk only", "coverage": None, "private": True}
MASTHEAD = {"on_schedule_count": 1, "total_layers": 2, "partial_count": 0, "critical_count": 0,
            "late_layers": [CONAB_FAILED], "partial_layers": [], "day_line": "Tuesday · 1 December 2026"}


def test_layer_health_carries_the_scan_count_and_names_the_late_layer_with_its_reason():
    view = layer_health([CONAB_FAILED, PRICES_OK, PRIVATE], MASTHEAD, read_at="2026-12-01T09:55:00+00:00")
    assert view["summary"] == "1/2 layers on schedule"
    assert (view["on_schedule_count"], view["total_layers"]) == (1, 2)
    assert view["late"] == [{"name": "conab", "number": "12", "source": "CONAB", "status": "old",
                             "age": "upstream failure · last good 3d ago"}]
    assert view["read_at"] == "2026-12-01T09:55:00+00:00"


def test_layer_health_items_never_carry_more_than_the_scan_shows_for_a_private_layer():
    view = layer_health([CONAB_FAILED, PRICES_OK, PRIVATE], MASTHEAD, read_at="2026-12-01T09:55:00+00:00")
    private = next(i for i in view["items"] if i["name"] == "desk_layer")
    assert private == {"name": "desk_layer", "number": "40", "source": "desk", "cadence": "Daily",
                       "status": "success", "age": "private · desk only", "private": True}
    assert "latency_slo" not in next(i for i in view["items"] if i["name"] == "conab")


def test_layer_health_refuses_a_masthead_whose_late_list_disagrees_with_its_items():
    with pytest.raises(ValueError, match="conab"):
        layer_health([PRICES_OK], MASTHEAD, read_at="2026-12-01T09:55:00+00:00")


# ── S2: one stated convention, home currency per USD, signed ─────────────────────────────────
# Stored BRL/USD rows (USD per BRL, Yahoo) as the scan read them on 30 Nov 2026:
# 0.168124 on 23 Nov and 0.179934 on 30 Nov. In BRL per USD that is 5.9480 -> 5.5576, a FALL of
# 6.56 % (the real got stronger). The block's own chg_5_pct is the USD-per-BRL move, +7.03 %.
PTAX = "BCB PTAX closing rate (venda)"  # config.FX_REFERENCE_PAIRS["BRL/USD"], written out
BRL_BLOCK = {"pair": "BRL/USD", "usd_per_home": 0.179934, "home_per_usd": 1 / 0.179934, "home_currency": "BRL",
             "as_of": "2026-11-30", "age_days": 1, "chg_1_pct": (0.179934 / 0.176982 - 1) * 100,
             "chg_5_pct": (0.179934 / 0.168124 - 1) * 100, "chg_20_pct": None}


def test_brl_move_ships_in_brl_per_usd_signed_with_the_currency_direction_in_words():
    q = currency_quote(BRL_BLOCK, reference=PTAX)
    assert q["quote"] == "BRL per USD"
    assert q["home_per_usd_chg_5_pct"] == pytest.approx(-6.564, abs=1e-3)
    assert q["home_per_usd_chg_1_pct"] == pytest.approx(-1.641, abs=1e-3)
    assert q["home_per_usd_chg_20_pct"] is None
    assert q["home_move_5"] == "BRL stronger against USD"
    assert q["home_move_1"] == "BRL stronger against USD"
    assert q["home_move_20"] is None


def test_a_weaker_home_currency_reads_weaker_and_an_unchanged_rate_reads_unchanged():
    weaker = currency_quote({**BRL_BLOCK, "chg_1_pct": -2.0, "chg_5_pct": 0.0}, reference=PTAX)
    assert weaker["home_per_usd_chg_1_pct"] == pytest.approx(100 / 98 * 100 - 100)
    assert weaker["home_move_1"] == "BRL weaker against USD"
    assert weaker["home_per_usd_chg_5_pct"] == 0.0
    assert weaker["home_move_5"] == "unchanged against USD"


def test_the_block_moves_keep_their_name_and_now_say_which_way_up_they_are():
    # overnight.js reads chg_1_pct as USD per home (up = home stronger), which is right; the fix is a
    # stated convention beside it, never a silent flip of a field another mod already reads.
    q = currency_quote(BRL_BLOCK, reference=PTAX)
    assert q["chg_5_pct"] == BRL_BLOCK["chg_5_pct"]
    assert q["chg_convention"] == "USD per BRL"


def test_a_snapshot_feeds_one_session_move_is_withheld_and_its_multi_session_moves_ship():
    # BCB PTAX, the official fix: 5.5430 on 27 Nov, 5.5501 on 30 Nov, so BRL was 0.13 % WEAKER
    # close to close. The Yahoo snapshots (5.6503 -> 5.5576) say 1.64 % stronger: the sign is
    # wrong. Over 5 sessions the two agree (PTAX -7.05 %, Yahoo -6.56 %).
    q = currency_quote(BRL_BLOCK, reference=None)
    assert q["chg_1_pct"] is None and q["home_per_usd_chg_1_pct"] is None and q["home_move_1"] is None
    assert "snapshot" in q["chg_1_withheld"]
    assert q["home_move_5"] == "BRL stronger against USD"
    assert q["rate_kind"] == "FX snapshot"


def test_a_reference_fix_keeps_its_one_session_move_and_names_whose_fix_it_is():
    # #701: BRL/USD is the BCB PTAX closing rate (config.FX_REFERENCE_PAIRS), not an ECB rate.
    q = currency_quote(BRL_BLOCK, reference=PTAX)
    assert q["home_move_1"] == "BRL stronger against USD"
    assert q["rate_kind"] == "BCB PTAX closing rate (venda)" and "chg_1_withheld" not in q
    cny = currency_quote({**BRL_BLOCK, "pair": "CNY/USD", "home_currency": "CNY"},
                         reference="ECB reference cross (EUR legs)")
    assert cny["rate_kind"] == "ECB reference cross (EUR legs)"


def test_a_blank_reference_label_is_refused_not_read_as_a_snapshot():
    with pytest.raises(ValueError, match="reference"):
        currency_quote(BRL_BLOCK, reference="  ")


def test_currency_quote_hard_fails_on_a_block_without_a_home_currency():
    with pytest.raises(ValueError, match="home_currency"):
        currency_quote({**BRL_BLOCK, "home_currency": None}, reference=PTAX)


# ── M12: a room speaks for its own ports; a linked port is named as linked ──────────────────────
# Brazil's ledger (app.markets, 1 Dec 2026): its own Paranaguá leg, plus US Gulf CIF, Argentina FOB
# and the CBOT board as counterparts. Paranaguá and Rosario sit in the South Atlantic (no source).
BR_LEGS = [
    {"leg_id": "brazil:cepea", "label": "Brazil CEPEA/ESALQ Paraná", "owner": "brazil", "place_ids": ()},
    {"leg_id": "brazil:paranagua", "label": "Brazil Paranaguá port bid", "owner": "brazil", "place_ids": ("P-PNG",)},
    {"leg_id": "us_gulf:cif", "label": "US Gulf CIF (NOLA barge)", "owner": "cbot", "place_ids": ("P-NOLA",)},
    {"leg_id": "argentina:fob", "label": "Argentina official FOB", "owner": "argentina", "place_ids": ("P-UPR",)},
    {"leg_id": "cbot:board", "label": "CBOT board (ZS front)", "owner": "cbot", "place_ids": ("P-CBOT", "P-NOLA")},
]
SOUTH_ATLANTIC = "South Atlantic — no publishable cyclone source"
BR_PORTS = [
    {"place_id": "P-PNG", "short": "Paranaguá", "state": "not_covered", "reason": SOUTH_ATLANTIC},
    {"place_id": "P-NOLA", "short": "New Orleans", "state": "clear", "reason": "no active storm listed"},
    {"place_id": "P-UPR", "short": "Rosario (up-river)", "state": "not_covered", "reason": SOUTH_ATLANTIC},
]


def test_brazil_room_says_paranagua_is_not_covered_and_never_calls_new_orleans_its_own_clear_port():
    r = room_ports("brazil", BR_LEGS, BR_PORTS)
    assert r["home_clear_line"] is None
    assert r["home_not_covered"] == [{"short": "Paranaguá", "reason": SOUTH_ATLANTIC}]
    assert [p["short"] for p in r["linked"]] == ["New Orleans", "Rosario (up-river)"]
    assert r["linked"][0]["legs"] == ["US Gulf CIF (NOLA barge)", "CBOT board (ZS front)"]


def test_a_markets_own_clear_port_gets_the_clear_line_and_a_linked_threat_cancels_it():
    cn_legs = [{"leg_id": "dalian:board", "label": "Dalian No.2", "owner": "dalian", "place_ids": ("P-NCN", "P-NOLA")}]
    ports = [{"place_id": "P-NCN", "short": "North China (Qingdao)", "state": "clear", "reason": None},
             {"place_id": "P-NOLA", "short": "New Orleans", "state": "clear", "reason": None}]
    assert room_ports("dalian", cn_legs, ports)["home_clear_line"] == \
        "No active storm threatens North China (Qingdao), New Orleans"
    flagged = [ports[0], {**ports[1], "state": "flag"}]
    assert room_ports("dalian", cn_legs, flagged)["home_clear_line"] is None


def test_room_ports_hard_fails_on_a_graded_port_no_leg_prices():
    with pytest.raises(ValueError, match="P-DUR"):
        room_ports("brazil", BR_LEGS, [{"place_id": "P-DUR", "short": "Durban", "state": "clear"}])


# ── Regions: the EU room's member list comes from config.MARKETS through world.json ──────────
def test_country_regions_lists_each_registry_region_with_its_members_and_market():
    from edition_views import country_regions

    from app.markets import load_markets

    regions = country_regions(load_markets())
    assert list(regions) == ["EU"]
    eu = regions["EU"]
    assert (eu["name"], eu["home"], eu["market"]) == ("European Union", "FR", "europe")
    assert len(eu["members"]) == 27 and "DE" in eu["members"] and "GB" not in eu["members"]


def test_a_move_the_block_could_not_compute_ships_n_a_with_its_reason_never_a_silent_gap():
    # Fewer than N+1 stored sessions: app/block_builders.currency_block leaves chg_N_pct None.
    q = currency_quote({**BRL_BLOCK, "chg_20_pct": None}, reference=PTAX)
    assert q["home_per_usd_chg_20_pct"] is None and q["home_move_20"] is None
    assert q["chg_20_withheld"] == "the stored BRL/USD series holds no rate 20 sessions back"
    assert "chg_5_withheld" not in q
