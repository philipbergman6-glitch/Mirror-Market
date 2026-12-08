"""AL1 #640: the locator seam — the one product-side seam of the verifier.

The product marks each rendered basket number with stable ``data-verify-*``
attributes. They *locate* an element and say nothing about its value: the
verifier (`verify/`) reads value, unit and date from the element's visible
text, because a product-asserted attribute checked against itself would prove
nothing (spec #639, "Locator seam").

Two things are pinned here:

* every block in ``config.VERIFY_LOCATED_BLOCKS`` renders its locators — the
  declared set later strata tickets grow, always inside
  ``config.AVAILABILITY_BASKET_BLOCKS``;
* end to end, the verifier's own page reader finds, in the product's real
  rendered markup, the numbers the builder put there.
"""

from __future__ import annotations

import pytest
from bs4 import BeautifulSoup

import config
from app.block_builders import build_blocks
from app.templating import site_environment
from pipeline import schema
from tests.test_market_blocks import _OPEN_BAND, _day, registry, seeded  # noqa: F401 — fixtures
from verify import census as verify_census
from verify import cepea as verify_cepea
from verify import jse_mtm as verify_jse_mtm
from verify import magyp as verify_magyp
from verify import page as verify_page

# What a located block must carry inside its section, per block id.
_FIGURE_SELECTOR = {
    "currency": "[data-verify-figure='fx-rate'][data-verify-series]",
    "price": "[data-verify-leg]",
    "crush": "[data-verify-leg]",
}


def _seed_every_basket_source(ctx) -> None:
    """The rows `seeded` leaves out that a located block needs to render ok."""
    for product in ("Soybeans", "Soybean Oil", "Soybean Meal"):
        ctx.conn.execute(
            "INSERT INTO argentina_fob (date, product, position, ship_from, ship_to, price_usd_mt) "
            "VALUES (?,?,?,?,?,?)",
            (_day(0), product, f"pos-{product}", _OPEN_BAND, _OPEN_BAND, 450.0),
        )
    for pair, rate in (("INR/USD", 0.012), ("ZAR/USD", 0.055)):
        ctx.conn.execute("INSERT INTO currencies (pair, Date, Close) VALUES (?,?,?)", (pair, _day(0), rate))
    # The stratum-10 block's source, the JSE MTM headline (AL10 #650).
    ctx.conn.execute(schema._CREATE_JSE_MTM_CURVE)
    ctx.conn.execute(schema._CREATE_JSE_MTM_PRICES)
    for offset, mtm in ((1, 9460.0), (0, 9387.0)):
        ctx.conn.execute("INSERT INTO jse_mtm_prices (Date, commodity, Close, Volume, open_interest, contract) "
                         "VALUES (?,?,?,?,?,?)", (_day(offset), "Soybean (SAFEX)", mtm, 606.0, 5505.0, "MAR27"))
        ctx.conn.execute("INSERT INTO jse_mtm_curve (Date, commodity, contract, contract_month, mtm, volume, "
                         "open_interest, headline, section) VALUES (?,?,?,?,?,?,?,?,?)",
                         (_day(offset), "Soybean (SAFEX)", "MAR27", "2027-03", mtm, 606.0, 5505.0, 1,
                          "SOYA BEANS FUTURE"))
    ctx.conn.commit()


def _render(block) -> BeautifulSoup:
    html = site_environment().get_template("blocks/_block.html.j2").render(block=block)
    return BeautifulSoup(html, "html.parser")


def test_the_located_set_is_basket_grade_and_names_a_figure_rule():
    assert config.VERIFY_LOCATED_BLOCKS, "the FX blocks are located from AL1 on"
    outside = (set(config.VERIFY_LOCATED_BLOCKS) - set(config.AVAILABILITY_BASKET_BLOCKS)
               - set(config.VERIFY_OWN_STRATUM_BLOCKS))
    assert not outside, f"{outside} are located but neither basket-grade nor a check's own stratum"
    for _slug, block_id in config.VERIFY_LOCATED_BLOCKS:
        assert block_id in _FIGURE_SELECTOR, f"no locator rule for block {block_id!r}"


def test_an_own_stratum_block_is_outside_the_basket_and_read_by_a_check_of_that_stratum():
    """Owner 2026-12-08 (AL10 #650): a block outside the basket is located only
    because a registered census check reads it as its own stratum; its layer
    stays out of AVAILABILITY_BASKET."""
    assert config.VERIFY_OWN_STRATUM_BLOCKS
    for (slug, block_id), stratum in config.VERIFY_OWN_STRATUM_BLOCKS.items():
        assert (slug, block_id) in config.VERIFY_LOCATED_BLOCKS
        assert (slug, block_id) not in config.AVAILABILITY_BASKET_BLOCKS
        readers = [c for c in verify_census.CHECKS if f"{slug}/{block_id}" in c.reads and c.stratum == str(stratum)]
        assert readers, f"{slug}/{block_id} claims stratum {stratum} but no census check of that stratum reads it"
    assert "jse_mtm" not in config.AVAILABILITY_BASKET


def test_the_cny_block_is_located():
    # The tracer's own number: removing it from the set must be a decision.
    assert ("dalian", "currency") in config.VERIFY_LOCATED_BLOCKS


@pytest.mark.parametrize("slug, block_id", sorted(config.VERIFY_LOCATED_BLOCKS))
def test_a_located_block_renders_its_locators(seeded, registry, slug, block_id):  # noqa: F811
    _seed_every_basket_source(seeded)
    (block,) = build_blocks(registry[slug], None, seeded, markets=registry, block_ids=(block_id,))
    assert block.state == "ok", block.reason
    soup = _render(block)
    section = soup.select_one(f"section#block-{block_id}")
    assert section is not None
    stratum = config.AVAILABILITY_BASKET_BLOCKS.get((slug, block_id), config.VERIFY_OWN_STRATUM_BLOCKS.get((slug, block_id)))
    assert section.get("data-verify-stratum") == str(stratum), (
        f"{slug} block {block_id!r} renders without its stratum locator"
    )
    figures = section.select(_FIGURE_SELECTOR[block_id])
    assert figures, f"{slug} block {block_id!r} renders a basket number without its locator"
    for figure in figures:
        # A locator on an element with no visible number would locate nothing.
        assert any(ch.isdigit() for ch in figure.get_text()), figure


def test_the_located_set_is_the_switch(seeded, registry, monkeypatch):  # noqa: F811
    # Out of the set, a basket-grade block keeps its section stratum but marks
    # no number: the set, not the template, decides what the verifier reads.
    monkeypatch.setattr(config, "VERIFY_LOCATED_BLOCKS", config.VERIFY_LOCATED_BLOCKS - {("dalian", "currency")})
    (block,) = build_blocks(registry["dalian"], None, seeded, markets=registry, block_ids=("currency",))
    soup = _render(block)
    assert soup.select_one("section#block-currency").get("data-verify-stratum") == "6"
    assert not soup.select("[data-verify-figure]")


def test_a_block_outside_the_basket_carries_no_locator(seeded, registry):  # noqa: F811
    # Europe's EUR/USD is not a basket number: marking it would put an
    # unverified figure in the verifier's census.
    (block,) = build_blocks(registry["europe"], None, seeded, markets=registry, block_ids=("currency",))
    soup = _render(block)
    assert not soup.select("[data-verify-stratum], [data-verify-figure], [data-verify-leg]")


def test_the_verifier_reads_the_product_rendered_cny_block(seeded, registry):  # noqa: F811
    """The seam end to end: product markup in, the verifier's reading out."""
    blocks = build_blocks(registry["dalian"], None, seeded, markets=registry, block_ids=("price", "currency"))
    for block in blocks:
        assert block.state == "ok", (block.id, block.reason)
    body = "".join(
        site_environment().get_template("blocks/_block.html.j2").render(block=block) for block in blocks
    )
    html = (
        '<html><head><meta name="mirror-market-generated-at" content="2026-11-25T19:24:28+00:00">'
        f"</head><body>{body}</body></html>"
    )
    reading = verify_page.read_fx_block(html, series="CNY/USD")

    currency = next(b for b in blocks if b.id == "currency").data
    assert reading.site_edition == "2026-11-25T19:24:28+00:00"
    assert reading.stratum == "6"
    assert reading.observation_date == currency["as_of"]
    figures = {figure.unit: figure for figure in reading.figures}
    assert set(figures) == {"USD per CNY", "CNY per USD"}
    # The seeded 0.14 USD per CNY, as the page prints it (4 dp and 2 dp).
    assert figures["USD per CNY"].text == "0.1400"
    assert figures["CNY per USD"].text == "7.14"
    # Every leg the rate converts, read from its visible home print.
    legs = {leg.label.split(" · ")[0]: leg.home_value for leg in reading.legs}
    assert legs["DCE Soybean No.2"] == 3600.0
    assert legs["DCE Soybean Oil"] == 8000.0
    assert all(leg.home_unit == "CNY/MT" for leg in reading.legs)


def test_the_verifier_reads_the_product_rendered_dce_legs(seeded, registry):  # noqa: F811
    """AL4 #643 seam end to end: block 01's legs and the crush's named legs, read from product markup."""
    blocks = build_blocks(registry["dalian"], None, seeded, markets=registry, block_ids=("price", "crush"))
    for block in blocks:
        assert block.state == "ok", (block.id, block.reason)
    body = "".join(
        site_environment().get_template("blocks/_block.html.j2").render(block=block) for block in blocks
    )
    html = (
        '<html><head><meta name="mirror-market-generated-at" content="2026-11-25T19:24:28+00:00">'
        f"</head><body>{body}</body></html>"
    )
    reading = verify_page.read_dce_legs(html)

    assert [(b.block, b.withheld, b.unreadable) for b in reading.blocks] == [("price", None, None),
                                                                             ("crush", None, None)]
    price = [leg for leg in reading.legs if leg.block == "price"]
    assert {leg.series for leg in price} >= {"DCE Soybean No.2", "DCE Soybean Oil"}
    assert all(leg.figure.unit == "CNY/MT" and leg.contract is None for leg in price)

    crush = next(b for b in blocks if b.id == "crush").data
    legs = {leg.series: leg for leg in reading.legs if leg.block == "crush"}
    assert set(legs) == {"DCE crush bean leg", "DCE crush oil leg", "DCE crush meal leg"}
    for name in ("bean", "oil", "meal"):
        leg = legs[f"DCE crush {name} leg"]
        assert leg.contract == crush["legs"][name]["key"]  # the named contract, as rendered
        assert leg.figure.unit == "USD/MT"
        assert leg.figure.value == pytest.approx(crush["legs"][name]["usd_mt"], abs=0.05)
        assert leg.observation_date == crush["as_of"]


def test_the_verifier_reads_the_product_rendered_magyp_block(seeded, registry):  # noqa: F811
    """AL6 #645, end to end: Argentina's rendered leg cards in, the stratum-4 reading out."""
    _seed_every_basket_source(seeded)
    (block,) = build_blocks(registry["argentina"], None, seeded, markets=registry, block_ids=("price",))
    assert block.state == "ok", block.reason
    body = site_environment().get_template("blocks/_block.html.j2").render(block=block)
    html = ('<html><head><meta name="mirror-market-generated-at" content="2026-11-25T19:24:28+00:00">'
            f"</head><body>{body}</body></html>")
    edition, legs = verify_magyp.read_block(html)
    assert edition == "2026-11-25T19:24:28+00:00"
    assert all(isinstance(leg, verify_magyp.Leg) for leg in legs), legs
    by_product = {leg.product: leg for leg in legs if isinstance(leg, verify_magyp.Leg)}
    assert {"Soybeans", "Soybean Oil", "Soybean Meal"} <= set(by_product)
    bean = by_product["Soybeans"]
    # The seeded 450 USD/MT in the one-month band _OPEN_BAND, dated _day(0).
    assert bean.value == 450.0 and bean.text == "450.0"
    assert bean.window == (_OPEN_BAND, _OPEN_BAND)
    assert bean.as_of == _day(0)
    # Every product the page shows is one the verifier holds a MAGyP position for.
    assert set(by_product) <= set(verify_magyp.POSITIONS)


def test_the_verifier_reads_the_product_rendered_cepea_block(seeded, registry):  # noqa: F811
    """AL5 #644, stratum 3 end to end: each Brazil card names its CEPEA
    indicator in visible text, so the verifier can tell Paraná from Paranaguá
    without trusting the locator or the card's position."""
    seeded.conn.execute("INSERT INTO brazil_spot_prices (Date, commodity, price_brl) VALUES (?,?,?)",
                        (_day(0), "Soybean (ESALQ/B3 Paranaguá)", 2749.5))
    seeded.conn.commit()
    (block,) = build_blocks(registry["brazil"], None, seeded, markets=registry, block_ids=("price",))
    assert block.state == "ok", block.reason
    html = (
        '<html><head><meta name="mirror-market-generated-at" content="2026-12-08T08:45:10+00:00">'
        f"</head><body>{_render(block)}</body></html>"
    )
    reading = verify_cepea.read_cards(html)
    assert reading.stratum == "3"
    named = {
        next(i.name for i in verify_cepea.INDICATORS if i.named_in(card.text)): card
        for card in reading.cards
        if sum(i.named_in(card.text) for i in verify_cepea.INDICATORS) == 1
    }
    assert set(named) == {"Paraná", "Paranaguá"}, [card.text for card in reading.cards]
    # The seeded prints, as the page shows them, under the right names.
    assert named["Paraná"].home_text == "2,000.00" and named["Paranaguá"].home_text == "2,749.50"
    assert named["Paraná"].as_of == named["Paranaguá"].as_of == _day(0)
    assert all(card.usd_mt is not None for card in reading.cards)


def test_the_verifier_reads_the_product_rendered_south_africa_block(seeded, registry):  # noqa: F811
    """AL10 #650, stratum 10 end to end: the soybean card's JSE MTM, its contract
    and its date, and the block's "JSE MTM" label, read from visible text."""
    _seed_every_basket_source(seeded)
    (block,) = build_blocks(registry["south_africa"], None, seeded, markets=registry, block_ids=("price",))
    assert block.state == "ok", block.reason
    html = ('<html><head><meta name="mirror-market-generated-at" content="2026-12-08T03:12:40+00:00">'
            f"</head><body>{_render(block)}</body></html>")
    reading = verify_jse_mtm.read_block(html)
    assert reading.site_edition == "2026-12-08T03:12:40+00:00"
    assert "JSE MTM" in reading.kind and "settlement" not in reading.kind.lower()
    (card,) = reading.cards
    assert isinstance(card, verify_jse_mtm.Card), card
    # The seeded 9,387 MAR27 headline mark, dated _day(0), as the page prints it.
    assert (card.text, card.value, card.decimals) == ("9,387.00", 9387.0, 2)
    assert card.contract == "MAR27" and card.as_of == _day(0)


def test_every_page_lists_the_located_blocks_its_edition_was_built_with():
    """#778: a check's start. The base template every page extends lists
    ``config.VERIFY_LOCATED_BLOCKS``; the verifier's own reader finds exactly
    that set, so a check that reads a block skips editions built before it
    was located, and grades every one after."""
    html = site_environment().from_string('{% extends "_base.html.j2" %}').render(generated_at_iso="2026-12-08T09:00:00+00:00")
    listed = verify_page.located_blocks(BeautifulSoup(html, "html.parser"))
    assert listed == {f"{slug}/{block}" for slug, block in config.VERIFY_LOCATED_BLOCKS}
