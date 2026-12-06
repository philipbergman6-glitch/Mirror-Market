"""Every continuous futures table declares its named-contract record in ONE map (invariant 5).

`config.CONTINUOUS_FUTURES` says, per continuous futures table, where the contract behind each print
is named and where a listed contract's own mark is stored (app.contract_roll reads it). A registry
source quoted off an exchange board (`board`, `board_last_traded`, `board_mtm`) on a table the map
does not hold would render its moves across rolls as market moves (invariant 8), so the registry
refuses to load it.
"""
import copy

import pytest

import config
from app import markets


def test_every_board_quoted_source_in_the_registry_has_a_named_record():
    registry = markets.load_markets()
    boards = {
        (slug, block, source.table)
        for slug, market in registry.items()
        for block in ("price", "basis")
        if (source := getattr(market, block)) is not None
        and source.quote_kind in markets.CONTINUOUS_BOARD_KINDS
    }
    assert {("cbot", "price", "prices"), ("dalian", "price", "dce_futures"),
            ("south_africa", "price", "jse_mtm_prices")} <= boards
    assert {table for _, _, table in boards} <= set(config.CONTINUOUS_FUTURES)


def test_a_new_futures_table_without_a_map_entry_fails_the_registry_load(monkeypatch):
    registry = copy.deepcopy(config.MARKETS)
    registry["cbot"]["price"]["table"] = "matif_futures"
    monkeypatch.setattr(config, "MARKETS", registry)
    with pytest.raises(ValueError, match=r"matif_futures.*config\.CONTINUOUS_FUTURES"):
        markets.load_markets()


@pytest.mark.parametrize("entry", [
    {"contract_on_row": None, "record": None, "own_mark": None, "adjusted_series": False},
    {"contract_on_row": "contract", "own_mark": None, "adjusted_series": False,
     "record": {"table": "t", "layer": "l", "contract_column": "c", "month_column": "m", "close_column": "Close", "volume_column": "V"}},
])
def test_a_map_entry_names_its_contract_in_exactly_one_place(entry):
    from app.contract_roll import parse_named_records

    with pytest.raises(ValueError, match="exactly one"):
        parse_named_records({"new_futures": entry})
