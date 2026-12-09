"""Read displayed numbers from a built edition's rendered HTML.

The product marks each basket number with ``data-verify-*`` attributes. They
are used here to *find* an element and for nothing else: value, unit and date
come from the element's visible text, because a number the product asserted in
an attribute, checked against itself, would prove nothing (spec #639).

Anything this module cannot read unambiguously raises ``PageReadError``; the
caller turns that into a ``not checked`` record with the reason.
"""

from __future__ import annotations

import re
from dataclasses import dataclass

from bs4 import BeautifulSoup, Tag

EDITION_META = "mirror-market-generated-at"
# The located blocks the edition was built with, "<market>/<block>" separated
# by spaces (#778). An edition built before a check's block was located lists
# no such entry, or carries no manifest at all: that is the check's start.
LOCATED_META = "mirror-market-verify-blocks"
_LOCATED_ENTRY = re.compile(r"^[a-z0-9_]+/[a-z0-9_]+$")

_NUMBER = re.compile(r"^-?\d{1,3}(?:,\d{3})*(?:\.(\d+))?$|^-?\d+(?:\.(\d+))?$")
_PER = re.compile(r"\b([A-Z]{3}) per ([A-Z]{3})\b")
_AS_OF = re.compile(r"\bas of (\d{4}-\d{2}-\d{2})\b")
# A home print is the venue's own currency per MT. "N USD/MT" is the struck
# USD price a leg card also states (E2 m5), never the print an FX rate moves.
_HOME_PRINT = re.compile(r"(-?\d[\d,]*(?:\.\d+)?) (?!USD/)([A-Z]{3})/MT\b")


class PageReadError(ValueError):
    """The page does not show what the check needs, unambiguously."""


@dataclass(frozen=True)
class Figure:
    """One displayed number, as printed."""

    text: str        # the digits exactly as shown, e.g. "0.1500"
    value: float
    decimals: int    # places shown: the display rounding is half a unit there
    unit: str        # the visible "X per Y" phrase, e.g. "USD per CNY"
    numerator: str   # X
    denominator: str  # Y


@dataclass(frozen=True)
class Leg:
    """A price leg on the same page, read from its visible home-currency print."""

    label: str
    home_value: float
    home_unit: str   # e.g. "CNY/MT"
    text: str


@dataclass(frozen=True)
class FxBlockReading:
    site_edition: str
    stratum: str
    series: str
    observation_date: str
    figures: tuple[Figure, ...]
    legs: tuple[Leg, ...]


def visible_text(element: Tag) -> str:
    """The element's text as a reader sees it: no script, style or hidden content."""
    clone = BeautifulSoup(str(element), "html.parser")
    for node in clone.find_all(["script", "style", "template"]):
        node.decompose()
    for node in clone.select("[hidden]"):
        node.decompose()
    return " ".join(clone.get_text(" ").split())


def parse_number(text: str) -> tuple[float, int]:
    """A displayed number and the places it shows. Raises on anything else."""
    cleaned = text.strip()
    match = _NUMBER.match(cleaned)
    if match is None:
        raise PageReadError(f"{cleaned!r} is not a displayed number")
    places = match.group(1) or match.group(2) or ""
    return float(cleaned.replace(",", "")), len(places)


def site_edition(soup: BeautifulSoup) -> str:
    meta = soup.find("meta", attrs={"name": EDITION_META})
    content = meta.get("content") if isinstance(meta, Tag) else None
    if not isinstance(content, str) or not content.strip():
        raise PageReadError(f"the page carries no {EDITION_META} stamp, so the edition it shows is unknown")
    return content.strip()


def located_blocks(soup: BeautifulSoup) -> frozenset[str] | None:
    """The page's located-block manifest; ``None`` when the page carries none (built before #778)."""
    metas = soup.find_all("meta", attrs={"name": LOCATED_META})
    if not metas:
        return None
    if len(metas) > 1:
        raise PageReadError(f"the page carries {len(metas)} {LOCATED_META} manifests, not one")
    content = metas[0].get("content")
    if not isinstance(content, str):
        raise PageReadError(f"the page's {LOCATED_META} manifest has no content")
    entries = content.split()
    bad = [entry for entry in entries if not _LOCATED_ENTRY.match(entry)]
    if bad:
        raise PageReadError(f"the page's {LOCATED_META} manifest lists {bad}, not <market>/<block>")
    return frozenset(entries)


# -- a block's own empty state (#792) --------------------------------------------

# What shows a number: a located figure or leg, or a value card the locators missed.
_SHOWS_A_NUMBER = "[data-verify-figure], [data-verify-leg], .mc-val"


@dataclass(frozen=True)
class EmptyState:
    """A block (or page section) that shows its own empty state, so no number: nothing to verify.

    The label tells the two kinds apart, as the page shows it: ``withheld`` is
    a number withheld on its accuracy record (#653); any other (``no data``,
    ``no source``) is the product's own empty state. Read from the visible
    label alone: the verifier imports no product code (invariant 7).
    """

    where: str   # the section's id, e.g. "block-currency"
    label: str   # its label, as shown
    reason: str  # the rest of its visible text, as shown

    @property
    def explanation(self) -> str:
        return f"{self.where} shows its own empty state, labelled '{self.label}': {self.reason}"

    def legs_unshown(self, currency: str) -> str:
        """Why a rate's miss counts material when this block holds the legs it converts (owner 2026-12-09, #792)."""
        state = "withheld" if self.label == "withheld" else "empty"
        return (f"materiality could not be derived because {self.where} is {state} ({self.explanation}), "
                f"so no {currency}/MT leg is shown: counted material")


def own_empty_state(section: Tag) -> EmptyState | None:
    """The section's own empty state, or ``None`` when it renders its body.

    Only a direct child is the section's own (``blocks/_block.html.j2``); one
    nested in a cash sub-panel or a leg's row withholds nothing (#785). A
    section that shows its own empty state and a number says two things at
    once: refused, never one picked (#793).
    """
    empties = section.find_all(class_="empty-state", recursive=False)
    if not empties:
        return None
    where = str(section.get("id") or "the section")
    numbers = section.select(_SHOWS_A_NUMBER)
    if len(empties) != 1 or numbers:
        raise PageReadError(f"{where} shows {len(empties)} empty states of its own and {len(numbers)} numbers, "
                            "expected one empty state and no number")
    labels = empties[0].select(".es-label")
    if len(labels) != 1:
        raise PageReadError(f"{where}'s empty state shows {len(labels)} labels, expected one")
    label = visible_text(labels[0])
    clone = BeautifulSoup(str(empties[0]), "html.parser")
    for node in clone.select(".es-label"):
        node.decompose()
    reason = visible_text(clone)
    if not label or not reason:
        raise PageReadError(f"{where}'s empty state reads {visible_text(empties[0])!r}, not a label and a reason")
    return EmptyState(where=where, label=label, reason=reason)


def block_empty_state(soup: BeautifulSoup, block_id: str) -> EmptyState | None:
    """Block ``block_id``'s own empty state (``own_empty_state``); the page must render the block once."""
    sections = soup.select(f"section#block-{block_id}")
    if len(sections) != 1:
        raise PageReadError(f"the page carries {len(sections)} block-{block_id} sections, expected one")
    return own_empty_state(sections[0])


def empty_block(html: str, block_id: str) -> tuple[str, EmptyState] | None:
    """The page's edition stamp and block ``block_id``'s own empty state, or ``None`` when it renders its body.

    A check calls it before its own reader: a block that shows only its empty
    state is ``nothing to verify``, with its ``EmptyState.explanation``.
    """
    soup = BeautifulSoup(html, "html.parser")
    empty = block_empty_state(soup, block_id)
    return None if empty is None else (site_edition(soup), empty)


def read_fx_block(html: str, *, series: str) -> FxBlockReading:
    """The FX rate cards for ``series`` (e.g. "CNY/USD"), their date, and the legs on the page."""
    soup = BeautifulSoup(html, "html.parser")
    edition = site_edition(soup)

    cards = soup.select(f'[data-verify-figure="fx-rate"][data-verify-series="{series}"]')
    if not cards:
        raise PageReadError(f"no located {series} rate on the page (data-verify-figure=\"fx-rate\")")
    parents = [card.find_parent(attrs={"data-verify-stratum": True}) for card in cards]
    section = parents[0]
    if section is None or any(parent is None for parent in parents):
        raise PageReadError(f"a {series} rate card sits in no block carrying data-verify-stratum")
    if any(parent is not section for parent in parents):
        raise PageReadError(f"the {series} rate cards sit in more than one located block, expected one")
    stratum = str(section["data-verify-stratum"])

    dates = sorted(set(_AS_OF.findall(visible_text(section))))
    if len(dates) != 1:
        raise PageReadError(f"the {series} block shows {len(dates)} 'as of' dates {dates}, expected exactly one")

    figures = tuple(_read_rate_card(card, series) for card in cards)
    units = [figure.unit for figure in figures]
    if len(set(units)) != len(units):
        raise PageReadError(f"the {series} block shows the same unit twice: {units}")

    legs = tuple(leg for card in soup.select("[data-verify-leg]") if (leg := _read_leg(card)) is not None)
    return FxBlockReading(
        site_edition=edition,
        stratum=stratum,
        series=series,
        observation_date=dates[0],
        figures=figures,
        legs=legs,
    )


def _read_rate_card(card: Tag, series: str) -> Figure:
    values = card.select(".mc-val")
    if len(values) != 1:
        raise PageReadError(f"a {series} rate card shows {len(values)} values, expected one")
    text = visible_text(values[0])
    value, decimals = parse_number(text)
    pers = _PER.findall(visible_text(card))
    if len(pers) != 1:
        raise PageReadError(f"a {series} rate card states {len(pers)} 'X per Y' units, expected one: {pers}")
    numerator, denominator = pers[0]
    return Figure(
        text=text,
        value=value,
        decimals=decimals,
        unit=f"{numerator} per {denominator}",
        numerator=numerator,
        denominator=denominator,
    )


def _read_leg(card: Tag) -> Leg | None:
    """A leg with a visible home print, or None for one quoted only in USD/MT."""
    labels = card.select(".mc-label")
    if len(labels) != 1:
        raise PageReadError(f"a located leg card shows {len(labels)} labels, expected one")
    prints = _HOME_PRINT.findall(visible_text(card))
    if not prints:
        return None
    if len(prints) != 1:
        raise PageReadError(f"leg {visible_text(labels[0])!r} shows {len(prints)} home prints, expected one")
    number, currency = prints[0]
    value, _ = parse_number(number)
    return Leg(
        label=visible_text(labels[0]),
        home_value=value,
        home_unit=f"{currency}/MT",
        text=f"{number} {currency}/MT",
    )


# -- stratum 2: Dalian's DCE prints (AL4 #643) ----------------------------------

# The blocks whose legs are DCE prints, in page order, and the series a
# withheld or unreadable block is recorded under.
DCE_BLOCKS = (("price", "DCE local price"), ("crush", "DCE crush"))
_STRUCK_AT_FX = re.compile(r"\bstruck at FX (\d{4}-\d{2}-\d{2})\b")
_USD_VALUE = re.compile(r"^\$?(-?\d[\d,]*(?:\.\d+)?)")
_CRUSH_LABEL = re.compile(r"^(bean|oil|meal) — ([A-Za-z]{1,2}\d{4})$")


@dataclass(frozen=True)
class PriceFigure:
    """One displayed price, as printed."""

    text: str      # the digits exactly as shown, e.g. "3,879.00"
    value: float
    decimals: int
    unit: str      # "CNY/MT" or "USD/MT"


@dataclass(frozen=True)
class PriceLeg:
    """A located DCE leg, read from its visible text."""

    block: str                # "price" (block 01) or "crush" (block 03)
    series: str               # the visible label, e.g. "DCE Soybean No.2" or "DCE crush bean leg"
    figure: PriceFigure       # the print graded: block 01's CNY/MT home print, a crush leg's USD/MT
    observation_date: str
    fx_date: str              # the rate the USD print was struck at: a labelled prior close, else the price date
    contract: str | None      # as displayed (crush: "B2705"); None where the page names none (block 01)
    usd_mt: float | None      # block 01: the leg's own USD/MT print, for the USD effect of a delta


@dataclass(frozen=True)
class DceBlockReading:
    block: str
    series: str
    legs: tuple[PriceLeg, ...]
    withheld: str | None      # the block's own empty-state reason: nothing displayed, nothing to verify
    unreadable: str | None    # why the block could not be read although it may display numbers


@dataclass(frozen=True)
class DceReading:
    site_edition: str
    blocks: tuple[DceBlockReading, ...]

    @property
    def legs(self) -> tuple[PriceLeg, ...]:
        return tuple(leg for block in self.blocks for leg in block.legs)


def _one(pattern: re.Pattern[str], text: str, what: str) -> str:
    found = sorted(set(pattern.findall(text)))
    if len(found) != 1:
        raise PageReadError(f"{what} shows {len(found)} values {found}, expected exactly one")
    return str(found[0])


def _only(card: Tag, selector: str, what: str) -> Tag:
    found = card.select(selector)
    if len(found) != 1:
        raise PageReadError(f"{what} shows {len(found)} {selector!r} elements, expected one")
    return found[0]


def _price_figure(number: str, unit: str) -> PriceFigure:
    value, decimals = parse_number(number)
    return PriceFigure(text=number, value=value, decimals=decimals, unit=unit)


def _read_block01_leg(card: Tag) -> PriceLeg:
    label = visible_text(_only(card, ".mc-label", "a located block-01 leg"))
    series = label.split(" · ")[0].strip()
    text = visible_text(card)
    prints = _HOME_PRINT.findall(text)
    if len(prints) != 1:
        raise PageReadError(f"leg {series!r} shows {len(prints)} home prints, expected one")
    number, currency = prints[0]
    if currency != "CNY":
        raise PageReadError(f"leg {series!r} prints its home price in {currency}/MT, not CNY/MT")
    usd = _USD_VALUE.match(visible_text(_only(card, ".mc-val", f"leg {series!r}")))
    if usd is None or "USD/MT" not in text:
        raise PageReadError(f"leg {series!r} shows no USD/MT print")
    as_of = _one(_AS_OF, text, f"leg {series!r}'s 'as of' date")
    struck = _STRUCK_AT_FX.findall(text)
    if len(struck) > 1:
        raise PageReadError(f"leg {series!r} states {len(struck)} FX dates {struck}, expected at most one")
    return PriceLeg(
        block="price", series=series, figure=_price_figure(number, "CNY/MT"), observation_date=as_of,
        fx_date=struck[0] if struck else as_of, contract=None, usd_mt=parse_number(usd.group(1))[0],
    )


def _read_crush_leg(card: Tag, as_of: str, fx_date: str) -> PriceLeg:
    label = visible_text(_only(card, ".mc-label", "a located crush leg"))
    match = _CRUSH_LABEL.match(label)
    if match is None:
        raise PageReadError(f"crush leg label {label!r} is not '<bean|oil|meal> — <contract>'")
    name, contract = match.groups()
    if "USD/MT" not in visible_text(card):
        raise PageReadError(f"crush leg {label!r} states no USD/MT unit")
    value = _USD_VALUE.match(visible_text(_only(card, ".mc-val", f"crush leg {label!r}")))
    if value is None:
        raise PageReadError(f"crush leg {label!r} shows no number")
    return PriceLeg(
        block="crush", series=f"DCE crush {name} leg", figure=_price_figure(value.group(1), "USD/MT"),
        observation_date=as_of, fx_date=fx_date, contract=contract, usd_mt=None,
    )


def _read_dce_block(soup: BeautifulSoup, block_id: str, series: str) -> DceBlockReading:
    def unreadable(why: str) -> DceBlockReading:
        return DceBlockReading(block=block_id, series=series, legs=(), withheld=None, unreadable=why)

    section = soup.select_one(f"section#block-{block_id}")
    if section is None:
        return unreadable(f"the page has no block-{block_id} section")
    try:
        empty = own_empty_state(section)
    except PageReadError as exc:
        return unreadable(str(exc))
    if empty is not None:
        return DceBlockReading(block=block_id, series=series, legs=(), withheld=empty.explanation, unreadable=None)
    cards = section.select("[data-verify-leg]")
    # A leg card the locators miss would drop out of the census unseen: every
    # card that looks like a leg (a CNY/MT home print in block 01, a
    # "<product> — <contract>" label in the crush) must be located.
    unlocated = [
        visible_text(label) for card in section.select(".mc:not([data-verify-leg])")
        if (label := card.select_one(".mc-label")) is not None
        and (_HOME_PRINT.search(visible_text(card)) if block_id == "price"
             else _CRUSH_LABEL.match(visible_text(label)))
    ]
    if unlocated or not cards:
        return unreadable(f"block-{block_id} renders leg(s) {unlocated or 'with numbers'} without a "
                          "data-verify-leg locator")
    try:
        if block_id == "price":
            legs = tuple(_read_block01_leg(card) for card in cards)
        else:
            text = visible_text(section)
            as_of = _one(_AS_OF, text, "the crush block's 'as of' date")
            struck = _STRUCK_AT_FX.findall(text)
            if len(set(struck)) > 1:
                raise PageReadError(f"the crush block states FX dates {sorted(set(struck))}, expected one")
            legs = tuple(_read_crush_leg(card, as_of, struck[0] if struck else as_of) for card in cards)
    except PageReadError as exc:
        return unreadable(str(exc))
    return DceBlockReading(block=block_id, series=series, legs=legs, withheld=None, unreadable=None)


def read_dce_legs(html: str) -> DceReading:
    """Block 01's located legs (CNY/MT home prints) and block 03's named crush legs (USD/MT)."""
    soup = BeautifulSoup(html, "html.parser")
    edition = site_edition(soup)
    return DceReading(
        site_edition=edition,
        blocks=tuple(_read_dce_block(soup, block_id, series) for block_id, series in DCE_BLOCKS),
    )
