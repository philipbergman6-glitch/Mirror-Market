"""Read the CBOT page's AMS-sourced numbers from a built edition's rendered HTML.

Blocks 04 (US Gulf basis, over AMS report 3147) and 03 (the CBOT crush: its
named legs, and the AMS report 3511 cash rows) carry ``data-verify-*``
locators. They find an element and nothing more: every value, unit, contract,
slot, location, terms and date is read from the visible text (spec #639,
"Locator seam"). Anything this module cannot read unambiguously raises
``PageReadError``; the check turns that into a ``not checked`` record.
"""

from __future__ import annotations

import re
from dataclasses import dataclass
from datetime import date, datetime, timezone

from bs4 import BeautifulSoup, Tag

from verify.page import PageReadError, site_edition, visible_text

DEFAULT_PAGE = "markets/cbot.html"

_NUMBER = re.compile(r"^([+-]?)\$?(-?)(\d{1,3}(?:,\d{3})*|\d+)(?:\.(\d+))?$")
_AS_OF = re.compile(r"\bas of (\d{4}-\d{2}-\d{2})\b")
_CONTRACT = r"Z[SLM][FGHJKMNQUVXZ]\d{2}"


@dataclass(frozen=True)
class Shown:
    """One displayed number, as printed."""

    text: str
    value: float
    decimals: int
    unit: str


def number(text: str, unit: str) -> Shown:
    cleaned = text.strip()
    match = _NUMBER.match(cleaned)
    if match is None:
        raise PageReadError(f"{cleaned!r} is not a displayed number")
    sign, inner_sign, whole, places = match.groups()
    if sign and inner_sign:
        raise PageReadError(f"{cleaned!r} carries two signs")
    value = float(whole.replace(",", "") + (f".{places}" if places else ""))
    if "-" in (sign, inner_sign):
        value = -value
    return Shown(text=cleaned, value=value, decimals=len(places or ""), unit=unit)


def _section(soup: BeautifulSoup, block_id: str) -> Tag:
    sections = soup.select(f"section#block-{block_id}")
    if len(sections) != 1:
        raise PageReadError(f"the page carries {len(sections)} block-{block_id} sections, expected one")
    section = sections[0]
    if not section.get("data-verify-stratum"):
        raise PageReadError(f"block {block_id!r} carries no data-verify-stratum locator")
    return section


def _one(parent: Tag, selector: str, what: str) -> Tag:
    found = parent.select(selector)
    if len(found) != 1:
        raise PageReadError(f"{what}: {len(found)} located elements, expected one ({selector})")
    return found[0]


def _value_of(card: Tag, what: str, unit: str) -> Shown:
    values = card.select(".mc-val")
    if len(values) != 1:
        raise PageReadError(f"{what} shows {len(values)} values, expected one")
    if unit not in visible_text(card):
        raise PageReadError(f"{what} does not state its unit {unit}")
    return number(visible_text(values[0]), unit)


# ---------------------------------------------------------------------------
# Block 04 — the US Gulf basis over AMS report 3147
# ---------------------------------------------------------------------------
@dataclass(frozen=True)
class BasisReading:
    site_edition: str
    stratum: str
    observation_date: str
    window: str          # the chosen slot's label
    board_contract: str | None
    basis: Shown         # USD/MT
    local_native: Shown  # USD/bu as printed
    local_quotes: int
    board: Shown         # USD/MT


@dataclass(frozen=True)
class BasisWithheld:
    """Block 04 shows its own empty state: the product struck no basis (#791)."""

    site_edition: str
    stratum: str
    reason: str          # the empty state's visible text, as shown


_LOCAL_LEG = re.compile(r"local leg: [A-Z][a-z]{2} loading \((?:band )?(.+?)\)(?: · over (" + _CONTRACT + r"))?$")
_AS_PRINTED = re.compile(r"^(-?[\d,]+(?:\.\d+)?) (\S+) as printed(?: · mean of (\d+) quotes)?$")
_BOARD_CONTRACT = re.compile(r"\b(" + _CONTRACT + r") close\b")


def _captions(card: Tag) -> list[str]:
    return [visible_text(node) for node in card.select(".caption")]


def read_basis(html: str) -> BasisReading | BasisWithheld:
    soup = BeautifulSoup(html, "html.parser")
    edition = site_edition(soup)
    section = _section(soup, "basis")
    # The block's own empty state is a direct child (blocks/_block.html.j2),
    # as the crush check reads it (verify/crush.py). A block that withholds and
    # still locates a figure says two things: refuse it, never pick one.
    empty = section.find_all(class_="empty-state", recursive=False)
    if empty:
        figures = section.select("[data-verify-figure]")
        if len(empty) != 1 or figures:
            raise PageReadError(f"the basis block shows {len(empty)} empty states and {len(figures)} located "
                                "figures, expected one empty state and no figure")
        return BasisWithheld(site_edition=edition, stratum=str(section["data-verify-stratum"]),
                             reason=visible_text(empty[0]))
    dates = sorted(set(_AS_OF.findall(visible_text(section))))
    if len(dates) != 1:
        raise PageReadError(f"the basis block shows {len(dates)} 'as of' dates {dates}, expected exactly one")

    basis_card = _one(section, '[data-verify-figure="basis"]', "the basis figure")
    legs = [m for text in _captions(basis_card) if (m := _LOCAL_LEG.search(text))]
    if len(legs) != 1:
        raise PageReadError("the basis figure names its local leg's slot and contract on "
                            f"{len(legs)} captions, expected one ('local leg: … loading (…) · over …')")
    window, contract = legs[0].group(1), legs[0].group(2)

    local_card = _one(section, '[data-verify-figure="local-leg"]', "the local leg")
    printed = [m for text in _captions(local_card) if (m := _AS_PRINTED.match(text))]
    if len(printed) != 1:
        raise PageReadError(f"the local leg shows {len(printed)} 'as printed' prints, expected one")
    local_native = number(printed[0].group(1), printed[0].group(2))

    board_card = _one(section, '[data-verify-figure="board-leg"]', "the board leg")
    named = sorted({m.group(1) for text in _captions(board_card) for m in _BOARD_CONTRACT.finditer(text)})
    if len(named) > 1:
        raise PageReadError(f"the board leg names contracts {named}, expected one")
    board_contract = named[0] if named else None
    if contract != board_contract:
        raise PageReadError(f"the basis figure says it is over {contract}, the board leg says {board_contract}")

    return BasisReading(
        site_edition=edition,
        stratum=str(section["data-verify-stratum"]),
        observation_date=dates[0],
        window=window,
        board_contract=board_contract,
        basis=_value_of(basis_card, "the basis figure", "USD/MT"),
        local_native=local_native,
        local_quotes=int(printed[0].group(3) or 1),
        board=_value_of(board_card, "the board leg", "USD/MT"),
    )


# ---------------------------------------------------------------------------
# Block 03 — the CBOT crush's named legs and the AMS 3511 cash rows
# ---------------------------------------------------------------------------
@dataclass(frozen=True)
class CrushLeg:
    name: str           # the locator's leg key: bean / oil / meal
    contract: str       # read from the visible label "bean — ZSF27"
    shown: Shown        # USD/MT


@dataclass(frozen=True)
class CashRow:
    product: str
    location: str
    terms: str           # as shown, "FOB · truck/rail"
    ask_avg: Shown
    ask_low: Shown
    ask_high: Shown
    board_contracts: tuple[str, ...]
    premium_low: Shown | None   # None where the page shows none ("n/a", "—")
    premium_high: Shown | None


@dataclass(frozen=True)
class CashPanel:
    week_start: str
    week_end: str
    published_at: datetime | None    # the page's "published YYYY-MM-DD HH:MM UTC"
    rows: tuple[CashRow, ...]


@dataclass(frozen=True)
class CrushReading:
    site_edition: str
    stratum: str
    observation_date: str | None     # "all observed YYYY-MM-DD"; None when the legs are not named
    legs: tuple[CrushLeg, ...]
    cash: CashPanel | None           # None when the page renders no cash table


_LEG_LABEL = re.compile(r"^(bean|oil|meal) — (" + _CONTRACT + r")$")
_OBSERVED = re.compile(r"\ball observed (\d{4}-\d{2}-\d{2})\b")
_CASH_HEADER = ["Product", "Location", "Terms", "Ask avg", "Ask range", "Board", "Premium over board"]
_WEEK = re.compile(r"\bWeek (\d{4}-\d{2}-\d{2}) – (\d{4}-\d{2}-\d{2}), published (\d{4}-\d{2}-\d{2} \d{2}:\d{2}) UTC\b")
_WEEK_ONLY = re.compile(r"\bWeek (\d{4}-\d{2}-\d{2}) – (\d{4}-\d{2}-\d{2})\b")
_NOT_SHOWN = ("n/a", "—")


def _maybe(text: str, unit: str) -> Shown | None:
    return None if text in _NOT_SHOWN else number(text, unit)


def _cash_row(row: Tag) -> CashRow:
    cells = row.find_all("td", recursive=False)
    if len(cells) != len(_CASH_HEADER):
        raise PageReadError(f"a cash row shows {len(cells)} cells, expected {len(_CASH_HEADER)}")
    texts = [visible_text(cell) for cell in cells]
    ask_range = texts[4].split(" – ")
    if len(ask_range) != 2:
        raise PageReadError(f"cash ask range {texts[4]!r} is not 'low – high'")
    premium_cell = BeautifulSoup(str(cells[6]), "html.parser")
    for note in premium_cell.select(".caption"):
        note.decompose()
    premium = " ".join(premium_cell.get_text(" ").split()).split(" to ")
    if premium == ["—"]:
        premium = ["—", "—"]
    if len(premium) != 2:
        raise PageReadError(f"cash premium {texts[6]!r} is not 'low to high'")
    return CashRow(
        product=texts[0], location=texts[1], terms=texts[2],
        ask_avg=number(texts[3], "USD/MT"),
        ask_low=number(ask_range[0], "USD/MT"), ask_high=number(ask_range[1], "USD/MT"),
        board_contracts=tuple(re.findall(_CONTRACT, texts[5])),
        premium_low=_maybe(premium[0], "USD/MT"), premium_high=_maybe(premium[1], "USD/MT"),
    )


def _cash_panel(section: Tag) -> CashPanel | None:
    rows = section.select('[data-verify-figure="cash-ask"]')
    if not rows:
        return None
    tables = {row.find_parent("table") for row in rows}
    if len(tables) != 1:
        raise PageReadError("the cash rows sit in more than one table")
    (table,) = tables
    if table is None:
        raise PageReadError("the cash rows sit in no table")
    header = [visible_text(th) for th in table.select("thead th")]
    if header != _CASH_HEADER:
        raise PageReadError(f"the cash table's columns read {header}, not {_CASH_HEADER}")
    panel = table.find_parent(class_="cash-leg")
    text = visible_text(panel if isinstance(panel, Tag) else section)
    weeks = {m.groups() for m in _WEEK_ONLY.finditer(text)}
    if len(weeks) != 1:
        raise PageReadError(f"the cash panel names {len(weeks)} weeks, expected one")
    published = [m.group(3) for m in _WEEK.finditer(text)]
    published_at = (datetime.strptime(published[0], "%Y-%m-%d %H:%M").replace(tzinfo=timezone.utc)
                    if len(published) == 1 else None)
    start, end = weeks.pop()
    return CashPanel(week_start=start, week_end=end, published_at=published_at,
                     rows=tuple(_cash_row(row) for row in rows))


def read_crush(html: str) -> CrushReading:
    soup = BeautifulSoup(html, "html.parser")
    edition = site_edition(soup)
    section = _section(soup, "crush")
    legs = []
    for card in section.select("[data-verify-leg]"):
        labels = card.select(".mc-label")
        if len(labels) != 1:
            raise PageReadError(f"a located crush leg shows {len(labels)} labels, expected one")
        label = _LEG_LABEL.match(visible_text(labels[0]))
        if label is None:
            # A leg that names no CBOT contract (a continuous series) is no
            # named-contract close: nothing on it is AMS's to check.
            continue
        legs.append(CrushLeg(name=label.group(1), contract=label.group(2),
                             shown=_value_of(card, f"crush leg {label.group(2)}", "USD/MT")))
    observed = sorted(set(_OBSERVED.findall(visible_text(section))))
    if len(observed) > 1:
        raise PageReadError(f"the crush names its legs' session {len(observed)} times: {observed}")
    if legs and not observed:
        raise PageReadError("the crush shows named legs but no 'all observed' session")
    return CrushReading(
        site_edition=edition,
        stratum=str(section["data-verify-stratum"]),
        observation_date=observed[0] if observed else None,
        legs=tuple(legs),
        cash=_cash_panel(section),
    )


def leg_session(reading: CrushReading) -> date | None:
    return date.fromisoformat(reading.observation_date) if reading.observation_date else None
