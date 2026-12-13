"""Stratum 8: one landed origin→destination row, against the public assumption stack (AL9 #648, #784, spec #639).

Tier 3, recompute. The origins page shows a landed total only when every rung
of the route's stack is entered and live; otherwise it is fail-closed, and
every landed cell reads "n/a" and every waterfall total "Landed — not
computed". While that holds there is no landed number to recompute, and the
record is ``nothing to verify``: neither a pass nor unverifiable. The public
edition reads the committed policy rates only, so it is fail-closed by design;
a costed chain renders in the private edition (or a test fixture).

**What is read** (visible text, every window the page carries, hidden or not):
section 03's waterfall, each route's rungs and total; section 08's table of
entered assumptions (id, component, value and unit, expiry); and section 01's
landed cells and verdict line. No product code (invariant 7): the rung order,
labels, units and day count below are the verifier's own, compared with the
product's by a tripwire test.

**The recompute.** From the route's displayed origin price, each rung after it
is re-derived from the section-08 assumption its basis cites, in the verifier's
own order: a USD/MT rung adds its value, a fraction rung (insurance, duty, VAT)
takes its value of the running total at its position, and financing takes
rate × days / 365 of it. The sum is graded against the displayed total, and
each rung against its displayed amount, so a discrepancy names the rung.

**Tolerance** (stated in each record): the propagated display rounding. The
origin price is printed at 2 dp, so ±half a cent, carried through every
proportional rung (× (1 + rate)); plus half a unit at the total's places.
Section 08 prints each value as entered (not rounded), so it adds none. A rung
is graded the same way: its share of the carried origin rounding, plus half a
unit at its own places.

**Identity** (a metadata fail, material at any delta): the first rung is the
origin price; the rungs run in the verifier's order with none repeated; a
"duty paid" total carries every rung of the landed stack (a missing rung is a
different number); the bridge rungs are exactly the ones the route's printed
delivery term owes to reach FOB vessel (:data:`BRIDGES`); each rung's assumption
is of that rung's component and unit, was entered on or before the edition and
live on its date, and carries the expiry section 08 prints (assumption vintage);
the rungs of one route cite no two different origin (or destination) keys, and
no assumption whose shipment window ended before the requested one; section
01's landed cell for the route, and the verdict line for the rank-1 route, show
the same total. Which key is *this* route's origin is not checked: the page
prints it as a product key the verifier cannot map to the displayed name
without product code. A rate per annum with no day count, or a section 01 cell
that does not read as dollars, leaves the route ``not checked``; a withheld
section 01 is said in each record.

**Never a pass today.** No leg of a landed total has a record of its own: the
origin price is graded on its market page (strata 3, 4, 5), not this one, and
every other rung is an entered assumption with no publisher to verify it. A
recompute inside the rounding therefore reads :data:`record.RECOMPUTED`,
"recomputed; legs not yet verified", and says which legs.

A rung whose assumption section 08 does not list cannot be recomputed from the
public stack: that route is ``not checked``, loudly, with the id. So is a
landed cell section 01 shows with no waterfall total beneath it.

The located block is ``origins/landed`` (#784): an edition built with it lists
it in its manifest, renders ``data-verify-stratum="8"`` on section 03 and
``data-verify-figure="landed-total"`` on every total row; a listed edition
whose total row lost its locator is ``not checked``.
"""

from __future__ import annotations

import hashlib
import re
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from bs4 import BeautifulSoup, Tag

from verify import identity, page, record, tolerances
from verify.grade import Impact, grade_exact, within

SCRIPT = "verify/landed.py"
STRATUM = "8"
SERIES = "Landed origin to destination"
DEFAULT_PAGE = "origins.html"
BLOCK = "origins/landed"
KIND = "recompute"
TRANSPORT = "same document, independent parser"
SOURCE_IDENTITY = ("recomputed from the displayed origin price and the assumption stack section 08 prints, "
                   "rung by rung in the landed method's order")
SOURCE_VINTAGE = "not applicable: recomputed from the page's own waterfall and assumptions"
NOT_SHOWN = frozenset({"n/a", "—"})  # what the page prints for no landed total; a blank is neither
NOT_COMPUTED = "Landed — not computed"

# --- the verifier's own method ----------------------------------------------------
# The landed method's rungs, in the order it applies them, with the label the
# page prints for each. Duty is a percentage of the CIF value and VAT of the
# duty-paid value, so the order is part of the arithmetic. Compared with the
# product's by a tripwire test (tests/test_verify_landed.py).
RUNGS: tuple[tuple[str, str], ...] = (
    ("origin_price", "Origin price, as quoted"),
    ("inland_transport", "Inland transport to port"),
    ("origin_port_costs", "Origin port costs"),
    ("elevation", "Elevation (barge → vessel)"),
    ("ocean_freight", "Ocean freight"),
    ("marine_insurance", "Marine insurance"),
    ("import_duty", "Import duty"),
    ("import_vat", "Import VAT"),
    ("destination_port_costs", "Destination port costs"),
    ("financing", "Financing / carry"),
    ("quality_adjustment", "Quality adjustment"),
)
# Every rung a "duty paid" landed total carries after FOB vessel.
LANDED_STACK = ("ocean_freight", "marine_insurance", "import_duty", "import_vat", "destination_port_costs",
                "financing", "quality_adjustment")
# The rungs a route owes to reach FOB vessel, by the delivery term the waterfall
# prints beside it ("CIF barge"): a barge bid read as FOB would be the elevation
# cheaper, every day, in one direction. A term not here has no costed bridge.
BRIDGES: dict[str, tuple[str, ...]] = {
    "FOB vessel": (),
    "CIF barge": ("elevation",),
    "DAP truck": ("origin_port_costs",),
    "FCA truck": ("inland_transport", "origin_port_costs"),
    "FCA rail": ("inland_transport", "origin_port_costs"),
    "EXW gate": ("inland_transport", "origin_port_costs"),
}
_BRIDGE_RUNGS = frozenset({"inland_transport", "origin_port_costs", "elevation"})
FRACTION_RUNGS = frozenset({"marine_insurance", "import_duty", "import_vat"})
RATE_TIME_RUNGS = frozenset({"financing"})
# Financing is rate × days / 365, as the page's own basis line states it.
DAYS_PER_YEAR = 365.0
UNIT_FLAT, UNIT_FRACTION, UNIT_RATE = "usd_per_mt", "fraction", "rate_per_annum"
_UNIT_OF = {component: UNIT_FRACTION if component in FRACTION_RUNGS else UNIT_RATE if component in RATE_TIME_RUNGS
            else UNIT_FLAT for component, _ in RUNGS}

_ORDER = {component: index for index, (component, _) in enumerate(RUNGS)}
_COMPONENT_OF = {label: component for component, label in RUNGS}
_LABEL_OF = dict(RUNGS)
_USD = re.compile(r"^\$(-?\d[\d,]*(?:\.(\d+))?)$")
_TOTAL_LABEL = re.compile(r"^Landed (.+), duty paid$")
_CITES = re.compile(r"· entered by .+ on (\d{4}-\d{2}-\d{2}), expires (\d{4}-\d{2}-\d{2}) \(([^()\s]+)\)$")
_DATE = re.compile(r"^\d{4}-\d{2}-\d{2}$")
_SCOPE = re.compile(r"^(\S+) → (\S+)$")
_SPAN = re.compile(r"^(\d{4}-\d{2}-\d{2})\.\.(\d{4}-\d{2}-\d{2})$")
_OBSERVED = re.compile(r"\bobserved (\d{4}-\d{2}-\d{2})\b")
_CONVERTED = re.compile(r"\bconverted at \S+ \S+ \((\d{4}-\d{2}-\d{2})\)")
_STACK_VALUE = re.compile(r"^(-?\d+(?:\.\d+)?(?:[eE][-+]?\d+)?) (usd_per_mt|fraction|rate_per_annum)(?: × (\d+)d)?$")
_VERDICT = re.compile(r"\bLanded \$(-?\d[\d,]*(?:\.\d+)?)/MT\b")
_STACK_HEADERS = ["Id", "Component", "Value", "Route", "Window", "Entered by", "Expires", "Confidence"]


class SetupError(RuntimeError):
    """Nothing can be graded: the run itself is misconfigured."""


def _usd(text: str, what: str) -> tuple[float, int]:
    match = _USD.match(text)
    if match is None:
        raise page.PageReadError(f"{what} reads {text!r}, not a '$' USD/MT print")
    return float(match.group(1).replace(",", "")), len(match.group(2) or "")


def _half(decimals: int) -> float:
    return 0.5 * 10 ** -decimals


# --- reading the page -------------------------------------------------------------

def _section(soup: BeautifulSoup, section_id: str) -> Tag:
    found = soup.select(f"section#{section_id}")
    if len(found) != 1:
        raise page.PageReadError(f"the page shows {len(found)} {section_id} sections, expected one")
    return found[0]


def _withheld(section: Tag) -> str:
    """The section's own empty state, as an explanation (``page.own_empty_state``), or '' when it renders its
    windows. One beside a number is refused there (#792)."""
    empty = page.own_empty_state(section)
    return empty.explanation if empty is not None else ""


def _windows(section: Tag) -> list[tuple[str, Tag]]:
    scopes = section.find_all(class_="win-scope", recursive=False)
    keys = [scope.get("data-window") for scope in scopes]
    if not scopes or any(not isinstance(k, str) or not k for k in keys) or len(set(keys)) != len(keys):
        raise page.PageReadError(f"{section.get('id')} renders windows {keys}, expected distinct dated windows")
    return [(str(scope["data-window"]), scope) for scope in scopes]


def _without(element: Tag, selector: str) -> str:
    clone = BeautifulSoup(str(element), "html.parser")
    for node in clone.select(selector):
        node.decompose()
    return page.visible_text(clone)


@dataclass(frozen=True)
class Cell:
    label: str
    rank: str
    text: str


@dataclass(frozen=True)
class Decision:
    cells: dict[str, list[Cell]]       # window -> each row's landed cell
    verdicts: dict[str, str]           # window -> the decisive verdict's landed line
    reasons: list[str]                 # each window's not-comparable reason

    def count(self) -> int:
        return sum(len(cells) for cells in self.cells.values())


def _read_decision(section: Tag) -> Decision:
    """Section 01: each window's landed cells (by route label), its verdict line, its not-comparable reason."""
    cells: dict[str, list[Cell]] = {}
    verdicts: dict[str, str] = {}
    for window, scope in _windows(section):
        cells[window] = []
        for table in scope.select("table.dtable"):
            headers = [page.visible_text(th) for th in table.select("thead th")]
            if headers.count("Landed") != 1:
                raise page.PageReadError(f"a decision table has {headers.count('Landed')} 'Landed' columns, "
                                         "expected one")
            at = headers.index("Landed")
            for row in table.select("tbody tr"):
                tds = row.find_all("td", recursive=False)
                if len(tds) == 2 and tds[1].get("colspan") and "caption" in (tds[1].get("class") or []):
                    continue  # a row's explanation line, beneath it
                if len(tds) != len(headers):
                    raise page.PageReadError(f"a decision row shows {len(tds)} cells under {len(headers)} headers")
                cells[window].append(Cell(label=_without(tds[1], ".caption"), rank=page.visible_text(tds[0]),
                                          text=page.visible_text(tds[at])))
        if not cells[window] and not scope.select(".verdict-blocked-text"):
            raise page.PageReadError(f"window {window} of section 01 renders no decision row and no "
                                     "not-comparable reason")
        lines = [text for sub in scope.select(".verdict-sub") if "Landed" in (text := page.visible_text(sub))]
        if len(lines) > 1:
            raise page.PageReadError(f"window {window} shows {len(lines)} verdict lines, expected at most one")
        if lines:
            verdicts[window] = lines[0]
    reasons = [page.visible_text(r) for r in section.select(".verdict-blocked-text")]
    return Decision(cells=cells, verdicts=verdicts, reasons=reasons)


@dataclass(frozen=True)
class Row:
    """One waterfall rung as printed, before it is read as a rung."""

    label: str
    amount: str
    basis: str


@dataclass(frozen=True)
class Route:
    window: str
    label: str
    incoterm: str        # the delivery term printed beside the route: "CIF barge"
    total_label: str
    total_text: str
    rows: tuple[Row, ...]

    @property
    def displayed(self) -> bool:
        return not (self.total_label == NOT_COMPUTED and self.total_text in NOT_SHOWN)


def _read_waterfall(section: Tag, *, located: bool) -> list[Route]:
    """Section 03: every route in every window, its rungs as printed and its total row."""
    if located and section.get("data-verify-stratum") != STRATUM:
        raise page.PageReadError(f"the edition lists {BLOCK} but section 03 names stratum "
                                 f"{section.get('data-verify-stratum')!r}, not {STRATUM}: a lost locator")
    routes = []
    for window, scope in _windows(section):
        for wf in scope.find_all(class_="wf", recursive=False):
            head, kinds = wf.select_one(".wf-head h3"), wf.select(".wf-head .kind")
            if head is None or len(kinds) != 1:
                raise page.PageReadError(f"a waterfall in window {window} names no route or not one delivery term")
            totals = wf.select(".wf-row.total")
            if len(totals) != 1:
                raise page.PageReadError(f"route {page.visible_text(head)!r} in window {window} shows "
                                         f"{len(totals)} total rows, expected one")
            total = totals[0]
            if located and total.get("data-verify-figure") != "landed-total":
                raise page.PageReadError(f"the edition lists {BLOCK} but the total row of "
                                         f"{page.visible_text(head)!r} in window {window} lost its locator")
            label, amount = total.select_one(".lbl"), total.select_one(".amt")
            if label is None or amount is None:
                raise page.PageReadError("a waterfall total row shows no label or no amount")
            rows = []
            for row in wf.find_all(class_="wf-row", recursive=False):
                if "total" in (row.get("class") or []):
                    continue
                parts = [row.select_one(selector) for selector in (".lbl", ".amt", ".wf-basis")]
                if any(part is None for part in parts):
                    raise page.PageReadError(f"a rung of {page.visible_text(head)!r} shows no label, amount or basis")
                rows.append(Row(*(page.visible_text(part) for part in parts if part is not None)))
            routes.append(Route(window=window, label=page.visible_text(head), incoterm=page.visible_text(kinds[0]),
                                total_label=page.visible_text(label),
                                total_text=page.visible_text(amount), rows=tuple(rows)))
    return routes


@dataclass(frozen=True)
class Assumption:
    id: str
    component: str
    value: float
    value_text: str      # as printed: "0.065 rate_per_annum × 45d"
    unit: str
    days: int | None
    expires: str
    origin: str          # a scope key as printed, "*" for any
    destination: str
    window_end: str | None  # None: any window


def _read_stack(section: Tag) -> dict[str, Assumption]:
    """Section 08's entered assumptions, by id. No table: nothing is entered."""
    if why := _withheld(section):
        raise page.PageReadError(why)
    tables = [t for t in section.select("table.dtable")
              if [page.visible_text(th) for th in t.select("thead th")][:1] == _STACK_HEADERS[:1]]
    drifted = [h for t in tables if (h := [page.visible_text(th) for th in t.select("thead th")]) != _STACK_HEADERS]
    if drifted:
        raise page.PageReadError(f"section 08's entered-assumption table reads headers {drifted[0]}, "
                                 f"expected {_STACK_HEADERS}")
    if len(tables) > 1:
        raise page.PageReadError(f"section 08 shows {len(tables)} tables of entered assumptions, expected one")
    stack: dict[str, Assumption] = {}
    for tr in tables[0].select("tbody tr") if tables else []:
        tds = tr.find_all("td", recursive=False)
        if len(tds) == 2:
            continue  # the entry's basis and source, beneath it
        if len(tds) != len(_STACK_HEADERS):
            raise page.PageReadError(f"an entered assumption shows {len(tds)} cells under "
                                     f"{len(_STACK_HEADERS)} headers")
        ident = _without(tds[0], ".tag")
        value_text = page.visible_text(tds[2])
        value = _STACK_VALUE.match(value_text)
        if not ident or " " in ident or value is None:
            raise page.PageReadError(f"entered assumption {ident!r} reads {value_text!r}, not '<value> <unit>[ × Nd]'")
        if ident in stack:
            raise page.PageReadError(f"section 08 lists assumption {ident} twice")
        scope, span, expires = (page.visible_text(tds[i]) for i in (3, 4, 6))
        route, window = _SCOPE.match(scope), _SPAN.match(span)
        if route is None or (span != "any" and window is None) or not _DATE.match(expires):
            raise page.PageReadError(f"entered assumption {ident} reads route {scope!r}, window {span!r}, "
                                     f"expires {expires!r}: not '<origin> → <destination>', 'any' or "
                                     "'<date>..<date>', and a date")
        stack[ident] = Assumption(id=ident, component=page.visible_text(tds[1]), value=float(value.group(1)),
                                  value_text=value_text, unit=value.group(2),
                                  days=int(value.group(3)) if value.group(3) else None, expires=expires,
                                  origin=route.group(1), destination=route.group(2),
                                  window_end=window.group(2) if window else None)
    return stack


# --- one route ------------------------------------------------------------------------

@dataclass(frozen=True)
class Rung:
    component: str
    label: str
    text: str
    value: float
    decimals: int
    entered: str | None
    expires: str | None
    assumption_id: str | None


def _rung(row: Row) -> Rung:
    component = _COMPONENT_OF.get(row.label)
    if component is None:
        raise page.PageReadError(f"rung {row.label!r} is not one of the landed method's rungs")
    value, decimals = _usd(row.amount, f"rung {row.label!r}")
    cites = _CITES.search(row.basis)
    return Rung(component=component, label=row.label, text=row.amount, value=value, decimals=decimals,
                entered=cites.group(1) if cites else None, expires=cites.group(2) if cites else None,
                assumption_id=cites.group(3) if cites else None)


@dataclass(frozen=True)
class Recompute:
    total: float
    carried: float               # the origin print's rounding, carried to the total
    multiplier: float
    off: list[str]               # rungs whose displayed amount misses their recompute
    worst_rung_delta: float      # the largest of those misses, signed (0 when none)
    walk: str


def _recompute(origin: Rung, rungs: list[Rung], stack: dict[str, Assumption]) -> Recompute:
    running, carried, multiplier = origin.value, _half(origin.decimals), 1.0
    off: list[str] = []
    worst = 0.0
    steps = [f"origin {origin.text}"]
    for rung in rungs:
        held = stack[rung.assumption_id or ""]
        if held.unit == UNIT_FLAT:
            factor, amount = 0.0, held.value
        elif held.unit == UNIT_FRACTION:
            factor = held.value
            amount = running * factor
        elif held.days is not None:
            factor = held.value * held.days / DAYS_PER_YEAR
            amount = running * factor
        else:  # _grade refuses a rate with no day count before any recompute
            raise AssertionError(f"{held.id} states no day count")
        share = carried * abs(factor)
        delta = rung.value - amount
        if not within(delta, share + _half(rung.decimals)):
            off.append(f"{rung.label} shows {rung.text}, its assumption {held.id} ({held.value_text}) gives "
                       f"{amount:.4f} ({delta:+.4f})")
            worst = max(worst, delta, key=abs)
        steps.append(f"{rung.label} {held.value_text} ({held.id}) {amount:+.4f}")
        running += amount
        carried += share
        multiplier *= 1 + abs(factor)
    return Recompute(total=running, carried=carried, multiplier=multiplier, off=off,
                     worst_rung_delta=worst, walk=" → ".join(steps) + f" = {running:.4f} USD/MT")


def _identity_problems(route: Route, origin_row: Row | None, rungs: list[Rung], stack: dict[str, Assumption],
                       edition_date: str) -> list[str]:
    problems = []
    if origin_row is None or origin_row.label != _LABEL_OF["origin_price"]:
        problems.append(f"the waterfall's first rung is {origin_row.label if origin_row else None!r}, not the "
                        "origin price")
    seen = [r.component for r in rungs]
    if any(_ORDER[a] >= _ORDER[b] for a, b in zip(seen, seen[1:], strict=False)):
        problems.append(f"rungs out of the landed method's order or repeated: {[r.label for r in rungs]}")
    missing = [_LABEL_OF[c] for c in LANDED_STACK if c not in seen]
    if missing:
        problems.append(f"missing rung: a duty-paid total shows no {', '.join(missing)} rung")
    bridge = BRIDGES.get(route.incoterm)
    if bridge is None:
        problems.append(f"the route is {route.incoterm!r}, a delivery term with no costed bridge to FOB vessel")
    elif sorted(c for c in seen if c in _BRIDGE_RUNGS) != sorted(bridge):
        problems.append(f"missing rung: a {route.incoterm} route reaches FOB vessel through "
                        f"{', '.join(_LABEL_OF[c] for c in bridge) or 'no rung'}; the waterfall shows "
                        f"{', '.join(_LABEL_OF[c] for c in seen if c in _BRIDGE_RUNGS) or 'none'}")
    used = [held for rung in rungs if (held := stack.get(rung.assumption_id or "")) is not None]
    for side in ("origin", "destination"):
        keys = sorted({getattr(held, side) for held in used} - {"*"})
        if len(keys) > 1:
            problems.append(f"wrong route: the rungs cite assumptions scoped to {side}s {', '.join(keys)} "
                            f"({', '.join(h.id for h in used if getattr(h, side) != '*')})")
    for rung in rungs:
        held = stack.get(rung.assumption_id or "")
        if held is None:
            continue
        if held.component != rung.component:
            problems.append(f"{rung.label} cites {held.id}, a {held.component} assumption")
        if held.unit != _UNIT_OF[rung.component]:
            problems.append(f"{rung.label} cites {held.id} in {held.unit}; the rung is {_UNIT_OF[rung.component]}")
        if held.window_end is not None and held.window_end < route.window:
            problems.append(f"wrong window: {rung.label} uses {held.id}, scoped to shipment ending "
                            f"{held.window_end}, before the requested window starting {route.window}")
        if rung.entered is not None and rung.entered > edition_date:
            problems.append(f"{rung.label} says {held.id} was entered {rung.entered}, after the edition's "
                            f"{edition_date} (assumption vintage)")
        if held.expires < edition_date:
            problems.append(f"{rung.label} uses {held.id}, which section 08 says expired {held.expires}, before the "
                            f"edition's {edition_date} (assumption vintage)")
        if rung.expires != held.expires:
            problems.append(f"{rung.label} says {held.id} expires {rung.expires}; section 08 says {held.expires} "
                            "(assumption vintage)")
    return problems


def _decision_problems(route: Route, total: float, total_decimals: int, decision: Decision) -> list[str]:
    """Section 01 against this route's waterfall total. Raises when the cell cannot be read."""
    cells = [c for c in decision.cells.get(route.window, []) if c.label == route.label]
    if len(cells) != 1:
        return [f"section 01 lists {len(cells)} rows for this route in window {route.window}, expected one"]
    cell = cells[0]
    if cell.text in NOT_SHOWN:
        return [f"section 01 shows {cell.text} for this route while its waterfall totals {route.total_text}"]
    shown, places = _usd(cell.text, "a section 01 landed cell")
    problems = []
    if not within(shown - total, _half(places) + _half(total_decimals)):
        problems.append(f"section 01 shows {cell.text} for this route; its waterfall totals {route.total_text}")
    verdict = decision.verdicts.get(route.window)
    if verdict is not None and cell.rank == "1":
        match = _VERDICT.search(verdict)
        line = float(match.group(1).replace(",", "")) if match else None
        if line is None or not within(line - shown, 1e-9):
            problems.append(f"the section 01 verdict reads {verdict!r}; the rank-1 route's landed cell is {cell.text}")
    return problems


@dataclass
class _Context:
    threshold: float
    fields: dict[str, Any]
    stack: dict[str, Assumption]
    decision: Decision | None    # None: section 01 is withheld, so it is not cross-checked
    edition_date: str


def _grade(ctx: _Context, route: Route) -> record.Record:
    destination = _TOTAL_LABEL.match(route.total_label)
    named = f"{route.label} → {destination.group(1)}" if destination else route.label
    fields = ctx.fields | {"contract_or_window": f"{named}, window {route.window}",
                           "displayed_unit": "USD/MT", "threshold": ctx.threshold}

    def say(**more: Any) -> record.Record:
        return record.Record(**fields | more)

    try:
        if destination is None:
            raise page.PageReadError(f"the total row reads {route.total_label!r}, "
                                     "not 'Landed <destination>, duty paid'")
        total, total_decimals = _usd(route.total_text, "the landed total")
        fields["displayed_value"] = route.total_text.removeprefix("$")
        if not route.rows:
            raise page.PageReadError("the waterfall prints no rung above its total")
        origin_row, rest = route.rows[0], route.rows[1:]
        origin = _rung(origin_row) if origin_row.label == _LABEL_OF["origin_price"] else None
        rungs = [_rung(row) for row in (rest if origin is not None else route.rows)]
        if origin is not None:
            observed = _OBSERVED.findall(origin_row.basis)
            converted = _CONVERTED.findall(origin_row.basis)
            if len(observed) != 1 or len(converted) > 1:
                raise page.PageReadError(f"the origin rung states {len(observed)} observation dates and "
                                         f"{len(converted)} FX dates, expected one and at most one")
            fields["observation_date"], fields["fx_date"] = observed[0], (converted[0] if converted else None)
        problems = _identity_problems(route, origin_row if origin is not None else None, rungs, ctx.stack,
                                      ctx.edition_date)
        if ctx.decision is not None:
            problems += _decision_problems(route, total, total_decimals, ctx.decision)
    except page.PageReadError as exc:
        return say(cause="page unreadable", explanation=f"route unreadable: {exc}")
    if problems or origin is None:
        return say(result="metadata fail", material=True, disposition="unexplained", explanation="; ".join(problems))
    unlisted = [f"{r.label} cites {r.assumption_id or 'no assumption'}" for r in rungs
                if r.assumption_id not in ctx.stack]
    if unlisted:
        return say(cause="page unreadable",
                   explanation=(f"cannot recompute from the public stack: {'; '.join(unlisted)}, which section 08 "
                                "does not list among the entered assumptions"))
    undated = [f"{r.label} cites {held.id} ({held.value_text})" for r in rungs
               if (held := ctx.stack[r.assumption_id or ""]).unit == UNIT_RATE and held.days is None]
    if undated:
        return say(cause="page unreadable",
                   explanation=f"cannot recompute: {'; '.join(undated)}, a rate per annum with no day count")
    unchecked = "; section 01 is withheld, so its landed cells are not cross-checked" if ctx.decision is None else ""

    done = _recompute(origin, rungs, ctx.stack)
    delta = total - done.total
    allowance = done.carried + _half(total_decimals)
    grade = grade_exact(delta, allowance, [Impact(SERIES, delta, ctx.threshold)])
    fields |= {
        "source_value": round(done.total, 6), "source_unit": "USD/MT", "conversion": done.walk,
        "delta_native": round(delta, 6), "delta_usd_mt": round(delta, 6),
        "tolerance": (f"±{allowance:.4f} USD/MT, the displayed rounding propagated: the origin print's "
                      f"±{_half(origin.decimals):g} carried through every proportional rung (× {done.multiplier:.6f}) "
                      f"= {done.carried:.4f}; the total's ±{_half(total_decimals):g}; section 08 prints each value as "
                      "entered, so it adds none. A rung: its share of the carried rounding + half a unit at its "
                      "places"),
    }
    if done.off or grade.result != "pass":
        material = grade.material or abs(done.worst_rung_delta) > ctx.threshold
        said = [f"the displayed total is {delta:+.4f} USD/MT off the recompute"
                + ("" if grade.result != "pass" else ", inside the propagated rounding")] + done.off
        return say(result="discrepancy", material=material, disposition="unexplained",
                   explanation=f"{'; '.join(said)}; {'above' if material else 'within'} the economic threshold"
                               f"{unchecked}")
    ids = [r.assumption_id for r in rungs]
    return say(result=record.RECOMPUTED, material=False, explanation=(
        f"recompute inside the propagated rounding, but no leg is verified: the origin price {origin.text} "
        f"(observed {fields['observation_date']}) has no record of its own on this page, and the {len(rungs)} rungs "
        f"are entered assumptions with no publisher to verify them ({', '.join(str(i) for i in ids)}){unchecked}"))


# --- the check --------------------------------------------------------------------------

def check(
    edition: Path,
    page_name: str = DEFAULT_PAGE,
    *,
    now: datetime,
    tolerances_path: Path = tolerances.DEFAULT_PATH,
    ledger_edition: str | None = None,
) -> list[record.Record]:
    """The stratum-8 records for one edition's origins page: one per displayed landed total."""
    try:
        tol = tolerances.load(tolerances_path)
        block = tol.stratum(STRATUM)
        # Stratum 8's threshold is one number for every derived number (owner #477 Q1,
        # bean-scale); the file's API keys it by product, so ask as beans (as stratum 7).
        threshold = tol.threshold_usd_mt(block, "bean")
    except (OSError, tolerances.ToleranceFileError) as exc:
        raise SetupError(f"tolerance file: {exc}") from exc
    if block["kind"] != KIND:
        raise SetupError(f"tolerance file grades stratum {STRATUM} as {block['kind']!r}; this check recomputes")
    try:
        verifier = identity.verifier_identity(SCRIPT)
    except identity.IdentityError as exc:
        raise SetupError(str(exc)) from exc
    path = edition / page_name
    html = path.read_bytes() if path.is_file() else None
    fields: dict[str, Any] = {
        "ledger_edition": ledger_edition, "site_edition": None, "page": page_name,
        "page_sha256": hashlib.sha256(html).hexdigest() if html is not None else None,
        "stratum": STRATUM, "series": SERIES, "displayed_value": None, "displayed_unit": None,
        "observation_date": None, "contract_or_window": None, "fx_date": None, "event_class": "ordinary",
        "tier": block["tier"], "kind": KIND, "source_identity": SOURCE_IDENTITY, "source_url": None,
        "source_vintage": SOURCE_VINTAGE, "transport": TRANSPORT, "source_value": None, "source_unit": None,
        "conversion": None, "delta_native": None, "delta_usd_mt": None, "tolerance": None, "threshold": None,
        "band": None, "tolerance_version": tol.stamp, "result": "not checked", "material": None,
        "disposition": None, "explanation": None, "owner": None, "issue": None, "verifier": verifier,
        "verified_at": now.astimezone(timezone.utc).isoformat(timespec="seconds").replace("+00:00", "Z"),
        "publisher": None, "cause": None,
    }
    # #807: stratum 8 has no publisher; every number not checked is the page's own gap
    # (its sections, its locators, its entered assumption stack), never a source's.
    page_gap = {"cause": "page unreadable"}
    if html is None:
        return [record.Record(**fields | page_gap | {"explanation": f"the edition has no {page_name}"})]
    try:
        soup = BeautifulSoup(html.decode("utf-8"), "html.parser")
        fields["site_edition"] = page.site_edition(soup)
        located = BLOCK in (page.located_blocks(soup) or ())
        decision_s, waterfall_s = _section(soup, "section-decision"), _section(soup, "section-waterfall")
        empty = {name: why for name, s in (("decision", decision_s), ("waterfall", waterfall_s))
                 if (why := _withheld(s))}
        decision = _read_decision(decision_s) if "decision" not in empty else None
        routes = _read_waterfall(waterfall_s, located=located) if "waterfall" not in empty else []
        if not routes and "waterfall" not in empty and (decision is None or decision.count()):
            # No route costed is the page's answer only where section 01 lists no route either
            # (a quiet ingest, each window saying so); beside a listed route it is a lost section.
            raise page.PageReadError("section 03 renders no waterfall total")
    except (page.PageReadError, UnicodeDecodeError) as exc:
        return [record.Record(**fields | page_gap | {"explanation": f"page unreadable: {exc}"})]

    shown = [r for r in routes if r.displayed]
    cells = [(w, c) for w, cs in (decision.cells.items() if decision else ()) for c in cs if c.text not in NOT_SHOWN]
    verdicts = decision.verdicts if decision else {}
    if not shown and not cells and not verdicts:
        said = [f"{decision.count() if decision else 0} landed cells read n/a",
                f"{len(routes)} waterfall totals read '{NOT_COMPUTED}'"]
        said += list(empty.values())
        distinct = list(dict.fromkeys(decision.reasons if decision else []))
        reason = f"; decision: Not comparable — {' | '.join(distinct)}" if distinct else ""
        return [record.Record(**fields | {"result": "nothing to verify", "explanation": (
            f"the origins page is fail-closed, no landed total is displayed ({', '.join(said)}){reason}")})]

    try:
        stack = _read_stack(_section(soup, "section-inputs"))
    except page.PageReadError as exc:
        what = [f"{r.label} {r.total_text}" for r in shown] + [f"{c.label} {c.text}" for _, c in cells]
        return [record.Record(**fields | page_gap | {"explanation": (
            f"a landed total is displayed ({'; '.join(what[:3])}{' …' if len(what) > 3 else ''}) but the assumption "
            f"stack it is recomputed against cannot be read: {exc}")})]

    ctx = _Context(threshold=threshold, fields=fields, stack=stack, decision=decision,
                   edition_date=str(fields["site_edition"])[:10])
    out = [_grade(ctx, route) for route in shown]
    totals = {(r.window, r.label) for r in shown}
    for window, cell in cells:
        if (window, cell.label) not in totals:
            out.append(record.Record(**fields | page_gap | {
                "contract_or_window": f"{cell.label}, window {window}", "displayed_value": cell.text.removeprefix("$"),
                "displayed_unit": "USD/MT",
                "explanation": (f"section 01 shows a landed {cell.text} for {cell.label} in window {window}, but its "
                                "waterfall shows no total to recompute")}))
    for window, line in verdicts.items():
        ranked = [c for c in (decision.cells.get(window, []) if decision else []) if c.rank == "1"]
        if not any(c.text not in NOT_SHOWN for c in ranked):
            out.append(record.Record(**fields | page_gap | {"explanation": (
                f"section 01's verdict in window {window} reads {line!r}, but no ranked route shows a landed cell")}))
    return out
