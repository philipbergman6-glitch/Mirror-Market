"""A market's place on the map is registry data (invariant 5), the EU member list included.

The globe once carried its own EU member list in world/app.js and its own
market → country table in world/export_world.py. Both now read
config.MARKETS through app.markets.load_markets().
"""

from __future__ import annotations

import copy

import pytest

import config
from app.markets import load_markets

EU_27 = set(["AT", "BE", "BG", "HR", "CY", "CZ", "DK", "EE", "FI", "FR", "DE", "GR", "HU", "IE", "IT", "LV", "LT", "LU", "MT", "NL", "PL", "PT", "RO", "SK", "SI", "ES", "SE"])


def test_each_market_names_the_country_the_globe_pins_it_to():
    markets = load_markets()
    assert {slug: m.map_country for slug, m in markets.items()} == {
        "cbot": "US", "dalian": "CN", "brazil": "BR", "argentina": "AR", "india": "IN",
        "europe": "FR", "south_africa": "ZA", "nigeria": "NG",
    }


def test_europe_is_one_room_for_the_27_eu_members():
    region = load_markets()["europe"].region
    assert region is not None
    assert (region.code, region.name) == ("EU", "European Union")
    assert set(region.members) == EU_27
    assert all(m.region is None for slug, m in load_markets().items() if slug != "europe")


def test_a_region_whose_home_is_not_a_member_is_refused(monkeypatch):
    markets = copy.deepcopy(config.MARKETS)
    markets["europe"]["region"]["home"] = "GB"
    monkeypatch.setattr(config, "MARKETS", markets)
    with pytest.raises(ValueError, match="home 'GB' is not one of its members"):
        load_markets()


def test_a_market_with_no_country_is_refused(monkeypatch):
    markets = copy.deepcopy(config.MARKETS)
    del markets["europe"]["region"]
    monkeypatch.setattr(config, "MARKETS", markets)
    with pytest.raises(ValueError, match="names no country"):
        load_markets()


def test_each_reference_pair_is_labelled_with_whose_fix_it_is():
    """EUR/USD is the ECB's own USD-per-euro series, not a cross (LAYERS.md Layer 7)."""
    assert config.FX_REFERENCE_PAIRS["EUR/USD"] == "ECB euro reference rate"
    assert config.FX_REFERENCE_PAIRS["CNY/USD"] == "ECB reference cross (EUR legs)"
    assert config.FX_REFERENCE_PAIRS["BRL/USD"] == "BCB PTAX closing rate (venda)"
