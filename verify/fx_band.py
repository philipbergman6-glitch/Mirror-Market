"""Stratum 6: ZAR and INR per USD vs the ECB cross (band); BRL per USD vs BCB PTAX (exact) (AL8 #647).

**ZAR and INR** are Yahoo London-day bars (B20 #482), so the ECB's 14:10 CET
fix is a different definition: a **band** check, recorded as "Tier 2
(definition differs: …)". The band is the **volatile-day rule** (default
V4-Q4, no owner answer on #477): the fix must lie inside the displayed bar's
[Low, High], which the page prints as a "London-day range" caption on the rate
card. V3's % band is kept only as a cap (ZAR 0.8 %; INR none): it bounds the
explained band and explains nothing by itself, so a fix outside the bar is
unexplained even inside the cap. A rate inside its display rounding of the fix
passes.

**BRL** has been the BCB PTAX closing rate since #701: one fix a day, with no
bar range. PTAX is its publisher of record, so BRL vs PTAX is Tier 1
**exact** (allowance: our display rounding), read from the PTAX closing CSV,
a different document from the fetcher's OData (``verify.ptax``). BRL is not
compared with the ECB cross (owner 2026-12-08): with no bar, the only band
left would be a cap, and a cap explains nothing by itself.

Material and explained are separate fields (spec #639). Materiality is taken
on the leg the rate moves: every located price leg whose visible home print is
in the rate's currency, against that leg's economic threshold. When the price
block shows only its own empty state (withheld, #653) no such leg is shown:
the rate is still graded, a pass stays a pass, and a miss counts material
because its USD/MT effect cannot be derived (owner 2026-12-09, #792); the
volatile-day rule still decides whether a band miss is explained.

**The FX date (A1).** Each leg the rate moves must be struck at the rate of its
own price date, or at a prior close at most ``fx_date_max_prior_days`` old
that the leg labels ("struck at FX D (Nd prior)"). A leg dated after the only
rate on the page with no such label, a label older than the cap, or a label
whose day count disagrees with its dates is a **metadata fail**, material at
any delta, recorded on every record of the pair.

A document that ends before a fix that was due is stale: not checked, never
"not yet published" forever. A date the ECB fixed nothing for (a TARGET
holiday) leaves a London-day bar with nothing to compare: ``unverifiable`` for
that session, never a wrong date. PTAX is BRL's publisher of record, so a BRL
date with no closing bulletin is a wrong FX date.

Attribution: ``source_value`` is committed with its publisher's ("Source: ECB ·
derived cross", "Banco Central do Brasil (PTAX)"). Licensing never gates data
(owner rule 2026-12-01). CFETS, SARB and FBIL are not read: no pair here needs
them.
"""

from __future__ import annotations

import argparse
import dataclasses
import hashlib
import re
import sys
from collections.abc import Callable, Sequence
from dataclasses import dataclass
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from typing import Any

from bs4 import BeautifulSoup, Tag

from verify import ecb, events, identity, page, ptax, record, tolerances
from verify.grade import Impact, grade_exact, within

SCRIPT = "verify/fx_band.py"
STRATUM = "6"
DEFAULT_OUT = Path("verification/records")
TRANSPORT = "independent document"
# How far either side of the displayed date a matching PTAX bulletin is looked
# for when naming a wrong FX date: a week covers a weekend and a holiday.
MATCH_WINDOW_DAYS = 7

_RANGE = re.compile(r"\bLondon-day range (\S+) – (\S+)")
_AS_OF = re.compile(r"\bas of (\d{4}-\d{2}-\d{2})\b")
_STRUCK = re.compile(r"\bstruck at FX (\d{4}-\d{2}-\d{2}) \((\d+)d prior\)")
_WITHHELD = "USD/MT withheld"
CURRENCY_BLOCK = "currency"
# The block whose home/MT legs the rate converts; withheld, the rate is still graded (#792).
LEG_BLOCK = "price"


@dataclass(frozen=True)
class Pair:
    """One band pair: the census check that reads it and the page it renders on."""

    name: str       # the census check, e.g. "fx-zar"
    market: str     # the market page's slug
    series: str     # e.g. "ZAR/USD"
    foreign: str    # e.g. "ZAR"
    publisher: str  # "ecb" (band vs the cross) or "bcb_ptax" (exact vs the closing bulletin)

    @property
    def page(self) -> str:
        return f"markets/{self.market}.html"

    @property
    def reads(self) -> tuple[str, ...]:
        """The located blocks the check reads: the rate, and the legs it moves (its start, #778)."""
        return (f"{self.market}/{CURRENCY_BLOCK}", f"{self.market}/price")

    @property
    def registered_with(self) -> tuple[str, ...]:
        """Blocks first listed by the build that printed the London-day range an ECB pair reads (#791).

        That build (#781, commit 23849b59) is the first whose manifest lists
        india/price. The range is no located block of its own, and
        south_africa's blocks were located before it (#782), so an ECB pair
        also waits for india/price: an edition between the two would be graded
        on a range it never printed. BRL is graded on PTAX, never the range.
        """
        return ("india/price",) if self.publisher == "ecb" else ()


BRL = Pair("fx-brl", "brazil", "BRL/USD", "BRL", publisher="bcb_ptax")
ZAR = Pair("fx-zar", "south_africa", "ZAR/USD", "ZAR", publisher="ecb")
INR = Pair("fx-inr", "india", "INR/USD", "INR", publisher="ecb")
PAIRS = (BRL, ZAR, INR)


def by_name(name: str) -> Pair:
    for pair in PAIRS:
        if pair.name == name:
            return pair
    raise KeyError(f"no band pair {name!r}; known: {[p.name for p in PAIRS]}")


def source_identity(pair: Pair) -> str:
    if pair.publisher == "bcb_ptax":
        return (f"{ptax.IDENTITY}: venda, BRL per USD (the product's fetcher reads the Olinda OData service, "
                "a different document)")
    return (f"{ecb.IDENTITY}: USD and {pair.foreign} per EUR on one reference date, derived cross, "
            "against a Yahoo London-day bar (definition differs)")


def source_url(pair: Pair) -> str:
    """The document the census names for ``pair`` (PTAX's live URL also carries the dated window)."""
    return ptax.SERVICE_URL if pair.publisher == "bcb_ptax" else ecb.HIST_90D_URL


class SetupError(RuntimeError):
    """Nothing can be graded: the run itself is misconfigured (exit 2, no record)."""


# ---------------------------------------------------------------------------
# Reading the page
# ---------------------------------------------------------------------------
@dataclass(frozen=True)
class Bar:
    """The displayed London-day range, in USD per foreign unit, widened by its display rounding."""

    low: float
    high: float
    text: str  # "[0.05690, 0.05725] USD per ZAR", as shown


@dataclass(frozen=True)
class LegDate:
    price_date: date
    struck: tuple[date, int] | None  # the "struck at FX D (Nd prior)" label, when shown
    withheld: bool                   # no USD figure: nothing was struck


def _cards(soup: BeautifulSoup, series: str) -> list[Tag]:
    return list(soup.select(f'[data-verify-figure="fx-rate"][data-verify-series="{series}"]'))


def _read_bar(soup: BeautifulSoup, pair: Pair, figures: Sequence[page.Figure]) -> Bar | None:
    found = []
    for card, figure in zip(_cards(soup, pair.series), figures, strict=True):
        for low_text, high_text in _RANGE.findall(page.visible_text(card)):
            found.append((figure, low_text, high_text))
    if not found:
        return None
    if len(found) > 1:
        raise page.PageReadError(f"the {pair.series} block shows {len(found)} London-day ranges, expected one")
    figure, low_text, high_text = found[0]
    (low, low_places), (high, high_places) = page.parse_number(low_text), page.parse_number(high_text)
    if not 0 < low <= high:
        raise page.PageReadError(f"the {pair.series} London-day range {low_text} – {high_text} is not Low ≤ High")
    low -= 0.5 * 10 ** -low_places
    high += 0.5 * 10 ** -high_places
    if not _usd_per_foreign_unit(figure, pair):
        low, high = 1.0 / high, 1.0 / low
    return Bar(low=low, high=high, text=f"[{low_text}, {high_text}] {figure.unit}")


def _read_leg_dates(soup: BeautifulSoup) -> dict[str, LegDate]:
    dates: dict[str, LegDate] = {}
    for card in soup.select("[data-verify-leg]"):
        labels = card.select(".mc-label")
        if len(labels) != 1:
            raise page.PageReadError(f"a located leg card shows {len(labels)} labels, expected one")
        label, text = page.visible_text(labels[0]), page.visible_text(card)
        as_of = _AS_OF.findall(text)
        if len(as_of) != 1:
            raise page.PageReadError(f"leg {label!r} shows {len(as_of)} 'as of' dates, expected one")
        struck = _STRUCK.findall(text)
        if len(struck) > 1:
            raise page.PageReadError(f"leg {label!r} shows {len(struck)} 'struck at FX' labels, expected one")
        dates[label] = LegDate(
            price_date=date.fromisoformat(as_of[0]),
            struck=(date.fromisoformat(struck[0][0]), int(struck[0][1])) if struck else None,
            withheld=_WITHHELD in text,
        )
    return dates


def _usd_per_foreign_unit(figure: page.Figure, pair: Pair) -> bool:
    return (figure.numerator, figure.denominator) == ("USD", pair.foreign)


# ---------------------------------------------------------------------------
# Records
# ---------------------------------------------------------------------------
@dataclass(frozen=True)
class _Source:
    """One verifying publisher's comparison: what every record of it states."""

    series: str
    block: dict[str, Any]
    publisher: str
    identity: str
    url: str | None  # None until a live PTAX window is chosen from the displayed date


@dataclass(frozen=True)
class _Context:
    pair: Pair
    page: str
    page_sha256: str
    tolerances: tolerances.Tolerances
    verifier: str
    verified_at: str
    ledger_edition: str | None
    checked_at: datetime


def _base(ctx: _Context, src: _Source, reading: page.FxBlockReading | None, figure: page.Figure | None,
          **fields: Any) -> record.Record:
    defaults: dict[str, Any] = {
        "ledger_edition": ctx.ledger_edition,
        "site_edition": reading.site_edition if reading else None,
        "page": ctx.page,
        "page_sha256": ctx.page_sha256,
        "stratum": STRATUM,
        "series": src.series,
        "displayed_value": figure.text if figure else None,
        "displayed_unit": figure.unit if figure else None,
        "observation_date": reading.observation_date if reading else None,
        "contract_or_window": None,
        "fx_date": reading.observation_date if reading else None,
        "event_class": "ordinary",
        "tier": src.block["tier"],
        "kind": src.block["kind"],
        "source_identity": src.identity,
        "source_url": src.url,
        "source_vintage": None,
        "transport": TRANSPORT,
        "source_value": None,
        "source_unit": figure.unit if figure else None,
        "conversion": None,
        "delta_native": None,
        "delta_usd_mt": None,
        "tolerance": None,
        "threshold": None,
        "band": None,
        "tolerance_version": ctx.tolerances.stamp,
        "result": "not checked",
        "material": None,
        "disposition": None,
        "explanation": None,
        "cause": None,
        "owner": None,
        "issue": None,
        "verifier": ctx.verifier,
        "verified_at": ctx.verified_at,
        "publisher": src.publisher,
    }
    defaults.update(fields)
    return record.Record(**defaults)


def _not_checked(ctx: _Context, src: _Source, reading: page.FxBlockReading | None,
                 figures: Sequence[page.Figure], cause: str, reason: str) -> list[record.Record]:
    targets: list[page.Figure | None] = list(figures) or [None]
    return [_base(ctx, src, reading, figure, result="not checked", cause=cause, explanation=reason)
            for figure in targets]


def _tolerance_text(ctx: _Context, src: _Source, figure: page.Figure) -> tuple[float, str]:
    allowance = ctx.tolerances.native_allowance(src.block, figure.decimals)
    native = src.block["native_tolerance"]
    return allowance, (f"±{allowance:g} {figure.unit} (native {native['value']:g}, plus "
                       f"{native.get('plus', 'nothing')} at {figure.decimals} dp)")


def _impacts(ctx: _Context, src: _Source, legs: list[tuple[page.Leg, str]], shift: float) -> list[Impact]:
    return [Impact(leg=leg.label, delta_usd_mt=leg.home_value * shift,
                   threshold_usd_mt=ctx.tolerances.threshold_usd_mt(src.block, product)) for leg, product in legs]


def _usd_per_foreign(figure: page.Figure, pair: Pair, value: float) -> float:
    return value if _usd_per_foreign_unit(figure, pair) else 1.0 / value


def _conversion(pair: Pair, legs_text: str, binding: str) -> str:
    return (f"{legs_text}; USD/MT effect = Δ USD per {pair.foreign} × the displayed {pair.foreign}/MT print "
            f"of {binding} (the leg it moves furthest against its threshold)")


def _materiality(ctx: _Context, src: _Source, figure: page.Figure, source: float, delta: float, allowance: float,
                 legs: list[tuple[page.Leg, str]], legs_text: str, unshown: page.EmptyState | None,
                 graded: dict[str, Any]) -> tuple[bool, str] | None:
    """Fill ``graded``'s USD/MT fields; ``None`` for a pass, else (material, the materiality clause).

    ``unshown``: the legs' block showing only its own empty state, so no leg: a
    miss counts material, its USD/MT effect underivable (owner 2026-12-09, #792).
    """
    pair = ctx.pair
    if unshown is not None:
        graded["conversion"] = f"{legs_text}; no USD/MT effect: the page shows no {pair.foreign}/MT leg"
        return None if within(delta, allowance) else (True, unshown.legs_unshown(pair.foreign))
    shift = _usd_per_foreign(figure, pair, figure.value) - _usd_per_foreign(figure, pair, source)
    grade = grade_exact(delta, allowance, _impacts(ctx, src, legs, shift))
    graded.update(conversion=_conversion(pair, legs_text, grade.binding.leg),
                  delta_usd_mt=round(grade.binding.delta_usd_mt, 4), threshold=grade.binding.threshold_usd_mt)
    if grade.result == "pass":
        return None
    where = "above" if grade.material else "within"
    return grade.material, f"{where} the economic threshold on {grade.binding.leg}"


# ---------------------------------------------------------------------------
# ECB: the band
# ---------------------------------------------------------------------------
def _band_text(src: _Source, bar: Bar) -> str:
    cap = src.block["band"]["cap_pct"]
    cap_text = f"capped at ±{cap:g} % of the displayed rate" if cap is not None else "no cap"
    return f"volatile-day: explained when the ECB fix lies inside the displayed London-day bar {bar.text}; {cap_text}"


def _ecb_cross(rates: ecb.ReferenceRates, day: date, figure: page.Figure, pair: Pair) -> tuple[float, str] | None:
    legs = rates.by_date.get(day)
    if legs is None or "USD" not in legs or pair.foreign not in legs:
        return None
    usd, foreign = legs["USD"], legs[pair.foreign]
    if _usd_per_foreign_unit(figure, pair):
        return usd / foreign, f"ECB USD {usd:g} ÷ {pair.foreign} {foreign:g} per EUR ({day.isoformat()})"
    return foreign / usd, f"ECB {pair.foreign} {foreign:g} ÷ USD {usd:g} per EUR ({day.isoformat()})"


def _fix_usd(rates: ecb.ReferenceRates, day: date, pair: Pair) -> float | None:
    legs = rates.by_date.get(day)
    if legs is None or "USD" not in legs or pair.foreign not in legs:
        return None
    return legs["USD"] / legs[pair.foreign]


def _grade_band(ctx: _Context, src: _Source, reading: page.FxBlockReading, figure: page.Figure,
                rates: ecb.ReferenceRates, legs: list[tuple[page.Leg, str]], bar: Bar,
                unshown: page.EmptyState | None = None) -> record.Record:
    pair = ctx.pair
    shown = date.fromisoformat(reading.observation_date)
    allowance, tolerance_text = _tolerance_text(ctx, src, figure)
    graded: dict[str, Any] = {"tolerance": tolerance_text, "band": _band_text(src, bar)}

    if shown > rates.last and ctx.checked_at >= ecb.due_by(shown):
        due = ecb.due_by(shown).isoformat(timespec="minutes").replace("+00:00", "Z")
        return _base(ctx, src, reading, figure, **graded, result="not checked", cause="source stale",
                     source_vintage=f"document ends at reference date {rates.last}; {ecb.VINTAGE_NOTE}",
                     explanation=f"source stale: the ECB document ends at {rates.last}, but the fix for {shown} "
                                 f"was due by {due}; a stale or cached copy, or {shown} had no fix, which a "
                                 "document ending before it cannot show")
    if shown > rates.last:
        return _base(ctx, src, reading, figure, **graded, result="not yet published",
                     source_vintage=f"document ends at reference date {rates.last}; {ecb.VINTAGE_NOTE}",
                     explanation=f"the ECB document ends at {rates.last}; the page shows a rate dated {shown}")
    if shown < rates.first:
        return _base(ctx, src, reading, figure, **graded, result="not checked", cause="source has no figure",
                     explanation=f"the ECB document covers {rates.first}..{rates.last}, not {shown}")
    cross = _ecb_cross(rates, shown, figure, pair)
    if cross is None:
        what = (f"no reference rate for {shown}" if shown not in rates.by_date
                else f"no {pair.foreign} or USD rate on {shown}")
        # AL12 #652: a bar dated a day the ECB fixed nothing is an FX-date boundary.
        return _base(ctx, src, reading, figure, **graded, result="unverifiable", event_class="fx_boundary",
                     source_vintage=f"no USD/{pair.foreign} cross for {shown} in the document; {ecb.VINTAGE_NOTE}",
                     explanation=f"the ECB document carries {what} (a TARGET holiday, or the currency not fixed), "
                                 f"so the {pair.series} rate shown for that session has no fix to compare")

    source, legs_text = cross
    delta = figure.value - source
    graded.update(source_value=round(source, 8), source_vintage=f"reference date {shown}; {ecb.VINTAGE_NOTE}",
                  delta_native=round(delta, 10))
    missed = _materiality(ctx, src, figure, source, delta, allowance, legs, legs_text, unshown, graded)
    if missed is None:
        return _base(ctx, src, reading, figure, **graded, result="pass", material=False)
    material, materiality = missed

    fix = _fix_usd(rates, shown, pair)
    assert fix is not None  # the cross above exists
    findings: list[str] = []
    event = "ordinary"
    in_range = bar.low <= fix <= bar.high
    if in_range:
        findings.append(f"the ECB fix ({fix:.8g} USD per {pair.foreign}) lies inside the displayed London-day "
                        f"bar {bar.text}")
    else:
        side = "below its Low" if fix < bar.low else "above its High"
        findings.append(f"the ECB fix ({fix:.8g} USD per {pair.foreign}) lies outside the displayed London-day "
                        f"bar {bar.text}, {side}")
        neighbours = [day.isoformat() for day in (shown - timedelta(days=1), shown + timedelta(days=1))
                      if (other := _fix_usd(rates, day, pair)) is not None and bar.low <= other <= bar.high]
        if neighbours:
            findings.append(f"the ECB fix of {', '.join(neighbours)} lies inside the bar, so a one-day label "
                            "shift (B20) is one explanation to rule out")
            event = "fx_boundary"  # AL12 #652: the London-day edge
    cap = src.block["band"]["cap_pct"]
    in_cap: bool | None = None
    if cap is not None:
        rel = abs(delta) / source * 100
        in_cap = rel <= cap + 1e-12
        findings.append(f"{rel:.2f} % from the displayed rate, {'inside' if in_cap else 'beyond'} the {cap:g} % cap")
    explained = in_range and in_cap is not False
    if not in_range and in_cap:
        findings.append("the cap bounds the band and explains nothing by itself")
    lead = ("explained by the definition difference" if explained else "unexplained")
    return _base(ctx, src, reading, figure, **graded, result="discrepancy", material=material,
                 disposition="explained" if explained else "unexplained", event_class=event,
                 explanation=f"{lead}: " + "; ".join(findings) + f"; {materiality}")


# ---------------------------------------------------------------------------
# PTAX: exact
# ---------------------------------------------------------------------------
def _ptax_value(rates: ptax.PtaxRates, day: date, figure: page.Figure, pair: Pair) -> tuple[float, str] | None:
    bulletin = rates.by_date.get(day)
    if bulletin is None:
        return None
    if _usd_per_foreign_unit(figure, pair):
        return 1.0 / bulletin.venda, f"1 ÷ PTAX venda {bulletin.venda:g} BRL per USD ({day.isoformat()})"
    return bulletin.venda, f"PTAX venda {bulletin.venda:g} BRL per USD ({day.isoformat()})"


def _ptax_matching_days(rates: ptax.PtaxRates, figure: page.Figure, around: date, tolerance: float,
                        pair: Pair) -> list[str]:
    days = []
    for offset in range(-MATCH_WINDOW_DAYS, MATCH_WINDOW_DAYS + 1):
        day = around + timedelta(days=offset)
        value = _ptax_value(rates, day, figure, pair) if day != around else None
        if value is not None and within(figure.value - value[0], tolerance):
            days.append(day.isoformat())
    return days


def _grade_ptax(ctx: _Context, src: _Source, reading: page.FxBlockReading, figure: page.Figure,
                rates: ptax.PtaxRates, legs: list[tuple[page.Leg, str]], *, date_confirmed: bool,
                unshown: page.EmptyState | None = None) -> record.Record:
    pair = ctx.pair
    shown = date.fromisoformat(reading.observation_date)
    allowance, tolerance_text = _tolerance_text(ctx, src, figure)
    graded: dict[str, Any] = {"tolerance": tolerance_text}

    if shown > rates.last and ctx.checked_at >= ptax.due_by(shown):
        due = ptax.due_by(shown).isoformat(timespec="minutes").replace("+00:00", "Z")
        return _base(ctx, src, reading, figure, **graded, result="not checked", cause="source stale",
                     source_vintage=f"document ends at bulletin date {rates.last}; {ptax.VINTAGE_NOTE}",
                     explanation=f"source stale: the PTAX document ends at {rates.last}, but the closing bulletin "
                                 f"for {shown} was due by {due}; a stale or cached copy")
    if shown > rates.last:
        return _base(ctx, src, reading, figure, **graded, result="not yet published",
                     source_vintage=f"document ends at bulletin date {rates.last}; {ptax.VINTAGE_NOTE}",
                     explanation=f"the PTAX document ends at {rates.last}; the page shows a rate dated {shown}")
    if shown < rates.first:
        return _base(ctx, src, reading, figure, **graded, result="not checked", cause="source has no figure",
                     explanation=f"the PTAX document covers {rates.first}..{rates.last}, not {shown}")
    value = _ptax_value(rates, shown, figure, pair)
    if value is None:
        elsewhere = _ptax_matching_days(rates, figure, shown, allowance, pair)
        found = f"; the displayed value matches the bulletin of {', '.join(elsewhere)}" if elsewhere else ""
        return _base(ctx, src, reading, figure, **graded, result="metadata fail", material=True,
                     disposition="unexplained", event_class="fx_boundary",
                     source_vintage=f"no closing bulletin for {shown} in the document; {ptax.VINTAGE_NOTE}",
                     explanation=f"wrong FX date: the page dates its rate {shown}, but PTAX, BRL's publisher of "
                                 f"record, carries no closing bulletin for {shown}{found}")

    source, legs_text = value
    delta = figure.value - source
    graded.update(source_value=round(source, 8), source_vintage=f"bulletin date {shown}; {ptax.VINTAGE_NOTE}",
                  delta_native=round(delta, 10))
    missed = _materiality(ctx, src, figure, source, delta, allowance, legs, legs_text, unshown, graded)
    if missed is None:
        return _base(ctx, src, reading, figure, **graded, result="pass", material=False)
    material, materiality = missed
    elsewhere = [] if date_confirmed else _ptax_matching_days(rates, figure, shown, allowance, pair)
    if elsewhere:
        return _base(ctx, src, reading, figure, **graded, result="metadata fail", material=True,
                     disposition="unexplained",
                     explanation=f"wrong FX date: the displayed value misses the PTAX bulletin of {shown}, the "
                                 f"date the page shows, and matches the bulletin of {', '.join(elsewhere)}")
    return _base(ctx, src, reading, figure, **graded, result="discrepancy", material=material,
                 disposition="unexplained",
                 explanation=f"outside the native tolerance; {materiality}"
                             + ("; another figure on the block matches the bulletin of its date, so this is not "
                                "a wrong FX date" if date_confirmed else ""))


def _ptax_date_confirmed(ctx: _Context, src: _Source, reading: page.FxBlockReading, rates: ptax.PtaxRates) -> bool:
    shown = date.fromisoformat(reading.observation_date)
    for figure in reading.figures:
        value = _ptax_value(rates, shown, figure, ctx.pair)
        if value is not None and within(figure.value - value[0], ctx.tolerances.native_allowance(src.block,
                                                                                                  figure.decimals)):
            return True
    return False


# ---------------------------------------------------------------------------
# The FX date (A1)
# ---------------------------------------------------------------------------
def _fx_date_faults(reading: page.FxBlockReading, legs: list[tuple[page.Leg, str]],
                    dates: dict[str, LegDate], max_prior: int) -> list[str]:
    shown = date.fromisoformat(reading.observation_date)
    faults = []
    for leg, _product in legs:
        when = dates.get(leg.label)
        if when is None:
            raise page.PageReadError(f"leg {leg.label!r} shows no date")
        if when.withheld:
            continue  # no USD figure was struck, so no FX date was used
        if when.struck is not None:
            fx_day, said = when.struck
            gap = (when.price_date - fx_day).days
            if gap != said:
                faults.append(f"{leg.label} labels 'struck at FX {fx_day} ({said}d prior)', but its price is dated "
                              f"{when.price_date}, {gap} days after that rate")
            elif gap < 1:
                faults.append(f"{leg.label} is struck at FX {fx_day}, not before its price date {when.price_date}")
            elif gap > max_prior:
                faults.append(f"{leg.label} (price {when.price_date}) is struck at a prior close {gap} days old "
                              f"(FX {fx_day}); A1 allows a labelled prior close at most {max_prior} days old")
        elif shown < when.price_date:
            faults.append(f"{leg.label} is dated {when.price_date}, but the only {reading.series} rate on the page "
                          f"is dated {shown} and the leg carries no prior-close label")
    return faults


def _as_metadata_fail(row: record.Record, faults: list[str]) -> record.Record:
    finding = row.explanation or row.result
    return dataclasses.replace(
        row, result="metadata fail", material=True, disposition="unexplained", cause=None,
        explanation=f"wrong FX date (A1): {'; '.join(faults)}. The value check alone read: {row.result} · {finding}",
    )


# ---------------------------------------------------------------------------
# The check
# ---------------------------------------------------------------------------
def verifier_identity() -> str:
    try:
        return identity.verifier_identity(SCRIPT)
    except identity.IdentityError as exc:
        raise SetupError(str(exc)) from exc


def _blocks(tol: tolerances.Tolerances, pair: Pair) -> tuple[dict[str, Any], int]:
    block = tol.for_series(STRATUM, pair.series)
    if block.get("verifying_publisher") != pair.publisher:
        raise SetupError(f"tolerance file names {block.get('verifying_publisher')!r} as {pair.series}'s verifying "
                         f"publisher; this check reads {pair.publisher!r}")
    want = "exact" if pair.publisher == "bcb_ptax" else "band"
    if block["kind"] != want:
        raise SetupError(f"tolerance file grades {pair.series} as {block['kind']!r}; this check implements {want}")
    if want == "band":
        rule = block.get("band")
        if not isinstance(rule, dict) or "range" not in rule or "cap_pct" not in rule:
            raise SetupError(f"{pair.series}: the band names no 'range' and 'cap_pct'")
        if rule["range"] is None:
            raise SetupError(f"{pair.series}: a band pair needs the displayed bar's range; a cap explains nothing")
        cap = rule["cap_pct"]
        if cap is not None and not (isinstance(cap, (int, float)) and not isinstance(cap, bool) and cap > 0):
            raise SetupError(f"{pair.series}: cap_pct {cap!r} is neither null nor a positive number")
    tol.native_allowance(block, 0)
    for product in tolerances.PRODUCTS:
        tol.threshold_usd_mt(block, product)
    max_prior = block.get("fx_date_max_prior_days")
    if not isinstance(max_prior, int) or isinstance(max_prior, bool) or max_prior < 0:
        raise SetupError(f"stratum {STRATUM}: fx_date_max_prior_days {max_prior!r} is not a day count")
    return block, max_prior


def check(
    edition: Path,
    pair: Pair,
    *,
    tolerances_path: Path,
    now: datetime,
    ecb_document: bytes | None = None,
    ecb_url: str = ecb.HIST_90D_URL,
    ptax_document: bytes | None = None,
    ptax_url: str | None = None,
    ledger_edition: str | None = None,
    page_name: str | None = None,
) -> list[record.Record]:
    """Grade every displayed rate of ``pair`` on its market page of a built edition."""
    page_name = page_name or pair.page
    page_path = edition / page_name
    if not page_path.is_file():
        raise SetupError(f"{page_path} is not a file: point --edition at a built site")
    try:
        tol = tolerances.load(tolerances_path)
        block, max_prior = _blocks(tol, pair)
    except (OSError, tolerances.ToleranceFileError) as exc:
        raise SetupError(f"tolerance file: {exc}") from exc
    html = page_path.read_bytes()
    ctx = _Context(
        pair=pair, page=page_name, page_sha256=hashlib.sha256(html).hexdigest(), tolerances=tol,
        verifier=verifier_identity(),
        verified_at=now.astimezone(timezone.utc).isoformat(timespec="seconds").replace("+00:00", "Z"),
        ledger_edition=ledger_edition, checked_at=now.astimezone(timezone.utc),
    )
    # PTAX's live URL follows the displayed date's window (set in _run_ptax); a saved copy names itself.
    src = _Source(series=pair.series, block=block, publisher=pair.publisher, identity=source_identity(pair),
                  url=ecb_url if pair.publisher == "ecb" else ptax_url)

    def everyone(reading: page.FxBlockReading | None, figures: Sequence[page.Figure], cause: str,
                 why: str) -> list[record.Record]:
        return _not_checked(ctx, src, reading, figures, cause, why)

    try:
        text = html.decode("utf-8")
        # The rate's own block, withheld (#653) or empty, shows no rate: nothing to verify (#792).
        if (empty := page.empty_block(text, CURRENCY_BLOCK)) is not None:
            stamp, state = empty
            return [_base(ctx, src, None, None, site_edition=stamp, result="nothing to verify",
                          explanation=state.explanation)]
        reading = page.read_fx_block(text, series=pair.series)
        soup = BeautifulSoup(text, "html.parser")
        figures = list(reading.figures)
        bad_units = [f.unit for f in figures if {f.numerator, f.denominator} != {"USD", pair.foreign}]
        if bad_units:
            return everyone(reading, figures, "page unreadable",
                            f"the {pair.series} block states units {bad_units}, not {pair.foreign}/USD")
        bar = _read_bar(soup, pair, figures)
        leg_dates = _read_leg_dates(soup)
    except (page.PageReadError, UnicodeDecodeError, ValueError) as exc:
        return everyone(None, [], "page unreadable", f"page could not be read: {exc}")
    if reading.stratum != STRATUM:
        return everyone(reading, figures, "page unreadable",
                        f"the page locates the {pair.series} rate under stratum {reading.stratum}, not {STRATUM}")

    home_legs = [leg for leg in reading.legs if leg.home_unit == f"{pair.foreign}/MT"]
    unshown: page.EmptyState | None = None
    if not home_legs:
        # The legs' own block showing only its empty state (withheld, #653) still lets the rate be graded (#792).
        try:
            legs_block = page.empty_block(text, LEG_BLOCK)
        except page.PageReadError as exc:
            return everyone(reading, figures, "page unreadable", f"page could not be read: {exc}")
        if legs_block is None:
            return everyone(reading, figures, "page unreadable",
                            f"no located leg on the page shows a {pair.foreign}/MT print, so the USD/MT effect of a "
                            "delta cannot be computed")
        unshown = legs_block[1]
    try:
        legs = [(leg, tol.product_of(leg.label)) for leg in home_legs]
    except tolerances.UnknownProductError as exc:
        return everyone(reading, figures, "verifier cannot grade", f"no economic threshold applies: {exc}")
    try:
        faults = _fx_date_faults(reading, legs, leg_dates, max_prior)
    except page.PageReadError as exc:
        return everyone(reading, figures, "page unreadable", f"page could not be read: {exc}")

    shown = date.fromisoformat(reading.observation_date)
    # Materiality is taken on the legs the displayed rate converted: not a
    # withheld leg, nor one dated before the rate (struck at its own day's FX).
    moved = [(leg, product) for leg, product in legs if _struck_at(leg_dates[leg.label], shown)]
    if moved:
        legs = moved
    if pair.publisher == "bcb_ptax":
        rows = _run_ptax(ctx, src, reading, legs, ptax_document, shown, unshown)
    elif bar is None:
        rows = _not_checked(ctx, src, reading, figures, "page unreadable",
                            f"the page shows no London-day range for the {pair.series} bar, so the volatile-day "
                            "rule cannot run (the cap alone never explains a band pair)")
    else:
        rows = _run_ecb(ctx, src, reading, legs, ecb_document, bar, unshown)
    if faults:
        rows = [_as_metadata_fail(row, faults) for row in rows]
    if not moved and unshown is None:
        rows = [_no_leg_struck(row, shown) for row in rows]
    # AL12 #652: a leg struck at this rate as a labelled prior close (A1) makes the session an FX boundary.
    return events.fx_rate_boundary(rows, text)


def _struck_at(when: LegDate, shown: date) -> bool:
    """Whether the displayed rate dated ``shown`` converted this leg's USD/MT figure."""
    if when.withheld:
        return False
    return (when.struck[0] if when.struck is not None else when.price_date) == shown


def _no_leg_struck(row: record.Record, shown: date) -> record.Record:
    if row.delta_usd_mt is None:
        return row
    note = (f"no displayed USD/MT figure on the page was struck at this rate ({shown}); the USD/MT effect is "
            "what the delta would move on the leg named")
    return dataclasses.replace(row, explanation=f"{row.explanation}; {note}" if row.explanation else note)


def _run_ecb(ctx: _Context, src: _Source, reading: page.FxBlockReading, legs: list[tuple[page.Leg, str]],
             document: bytes | None, bar: Bar, unshown: page.EmptyState | None = None) -> list[record.Record]:
    try:
        rates = ecb.parse(document if document is not None else ecb.fetch(src.url or ecb.HIST_90D_URL))
    except ecb.SourceUnavailable as exc:
        return _not_checked(ctx, src, reading, reading.figures, "source down", f"source down: {exc}")
    except ecb.EcbDocumentError as exc:
        return _not_checked(ctx, src, reading, reading.figures, "source unreadable", f"source unreadable: {exc}")
    return [_grade_band(ctx, src, reading, figure, rates, legs, bar, unshown) for figure in reading.figures]


def _run_ptax(ctx: _Context, src: _Source, reading: page.FxBlockReading, legs: list[tuple[page.Leg, str]],
              document: bytes | None, shown: date, unshown: page.EmptyState | None = None) -> list[record.Record]:
    live_url = ptax.url_for(*ptax.window(shown))
    if document is None:
        src = dataclasses.replace(src, url=live_url)
    try:
        rates = ptax.parse(document if document is not None else ptax.fetch(live_url))
    except ptax.SourceUnavailable as exc:
        return _not_checked(ctx, src, reading, reading.figures, "source down", f"source down: {exc}")
    except ptax.PtaxDocumentError as exc:
        return _not_checked(ctx, src, reading, reading.figures, "source unreadable", f"source unreadable: {exc}")
    confirmed = _ptax_date_confirmed(ctx, src, reading, rates)
    return [_grade_ptax(ctx, src, reading, figure, rates, legs, date_confirmed=confirmed, unshown=unshown)
            for figure in reading.figures]


def census_run(pair: Pair) -> Callable[[Path, datetime, str | None], list[record.Record]]:
    """The census entry for ``pair``: live documents, the default tolerance file."""
    def run(edition: Path, now: datetime, ledger_edition: str | None) -> list[record.Record]:
        return check(edition, pair, tolerances_path=tolerances.DEFAULT_PATH, now=now, ledger_edition=ledger_edition)
    return run


def main(argv: Sequence[str] | None = None, *, now: datetime | None = None) -> int:
    parser = argparse.ArgumentParser(prog="python -m verify fx-band", description=__doc__.splitlines()[0])
    parser.add_argument("--edition", type=Path, required=True, help="root of a built site (e.g. docs/)")
    parser.add_argument("--pair", required=True, choices=[p.name for p in PAIRS])
    parser.add_argument("--page", default=None, help="page under the edition (default the pair's market page)")
    source = parser.add_mutually_exclusive_group()
    source.add_argument("--ecb-xml", type=Path, help="a saved eurofxref XML instead of the live document")
    source.add_argument("--ecb-url", default=ecb.HIST_90D_URL, help="the ECB document to fetch")
    parser.add_argument("--ptax-csv", type=Path, help="a saved PTAX closing CSV instead of the live document (BRL)")
    parser.add_argument("--out", type=Path, default=DEFAULT_OUT, help=f"records directory (default {DEFAULT_OUT})")
    parser.add_argument("--tolerances", type=Path, default=tolerances.DEFAULT_PATH)
    parser.add_argument("--ledger-edition", default=None, help="L-YYYY-MM-DD-n, when run inside a ledger pass")
    args = parser.parse_args(argv)

    pair = by_name(args.pair)
    now = now or datetime.now(timezone.utc)
    try:
        records = check(
            args.edition, pair, page_name=args.page,
            ecb_document=args.ecb_xml.read_bytes() if args.ecb_xml else None,
            ecb_url=f"saved copy: {args.ecb_xml.name}" if args.ecb_xml else args.ecb_url,
            ptax_document=args.ptax_csv.read_bytes() if args.ptax_csv else None,
            ptax_url=f"saved copy: {args.ptax_csv.name}" if args.ptax_csv else None,
            tolerances_path=args.tolerances, now=now, ledger_edition=args.ledger_edition,
        )
    except (SetupError, OSError) as exc:
        print(f"verify fx-band: {exc}", file=sys.stderr)
        return 2
    stamp = now.astimezone(timezone.utc)
    path = record.write(records, args.out / stamp.strftime("%Y-%m-%d"), f"{stamp:%Y%m%dT%H%M%S%fZ}-{pair.name}")
    for row in record.read(path):
        print(f"{row['publisher']:<8} {row['result']:<17} {row['displayed_value'] or '—':>8} "
              f"{row['displayed_unit'] or ''} vs {row['source_value'] if row['source_value'] is not None else '—'} "
              f"Δ {row['delta_native']} · {row['delta_usd_mt']} USD/MT · {row['material']}/{row['disposition']}"
              f"{' · ' + row['explanation'] if row['explanation'] else ''}")
    print(f"wrote {path}")
    return 1 if any(r.result == "not checked" for r in records) else 0
