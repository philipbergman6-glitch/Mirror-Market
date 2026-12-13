"""Stratum 6, CNY: the displayed CNY/USD rate vs the ECB reference-rate cross (AL1 #640).

Tier 1, exact. Since B25 #495 the ECB is CNY's publisher of record, so the
displayed rate and the ECB cross for the displayed date share one definition.
The only allowance is our display rounding (half a unit in the last place
shown). A delta outside it is graded on the legs the rate moves — every price
on the page whose visible home print is in CNY/MT — against each leg's
economic threshold (0.5 USD/MT, oil 1.5). When the price block shows only its
own empty state (withheld, #653) no CNY/MT leg is shown: the rate is still
graded, and a miss counts material because its USD/MT effect cannot be derived
(owner 2026-12-09, #792); a pass stays a pass.

A displayed value that misses its own date's fix but matches another day's is a
**metadata fail** (wrong FX date), material at any delta, and so is a date the
ECB published no fix for. The block has one "as of" date for all its figures,
so a figure on it that matches that date's fix proves the date: another
figure's miss is then a discrepancy, never a wrong date inferred from display
rounding. A document that ends before a fix that was due is stale: not checked,
never "not yet published".
"""

from __future__ import annotations

import argparse
import hashlib
import sys
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from typing import Any

from verify import ecb, events, identity, page, record, tolerances
from verify.grade import Impact, grade_exact, within

SCRIPT = "verify/fx_cny.py"
STRATUM = "6"
SERIES = "CNY/USD"
FOREIGN = "CNY"
# The located block the rate renders in: withheld (#653) or empty, it shows no rate (#792).
BLOCK = "currency"
# The block whose CNY/MT legs the rate converts; withheld, the rate is still graded (#792).
LEG_BLOCK = "price"
PUBLISHER = "ecb"
DEFAULT_PAGE = "markets/dalian.html"
DEFAULT_OUT = Path("verification/records")
# How far either side of the displayed date a matching fix is looked for when
# naming a wrong FX date. A1's prior-close cap is 3 calendar days; a week
# covers it across a weekend.
MATCH_WINDOW_DAYS = 7
TRANSPORT = "independent document"
SOURCE_IDENTITY = (
    f"{ecb.IDENTITY}: USD and CNY per EUR on one reference date, derived cross "
    "(the product's fetcher reads the ECB SDMX API, a different document)"
)


class SetupError(RuntimeError):
    """Nothing can be graded: the run itself is misconfigured (exit 2, no record)."""


@dataclass(frozen=True)
class _Context:
    page: str
    page_sha256: str
    source_url: str
    tolerances: tolerances.Tolerances
    block: dict[str, Any]  # the CNY/USD tolerance block, stratum 6 with its pair overrides
    verifier: str
    verified_at: str
    ledger_edition: str | None
    checked_at: datetime


def verifier_identity() -> str:
    """``verify/fx_cny.py@<commit>`` (``verify.identity``)."""
    try:
        return identity.verifier_identity(SCRIPT)
    except identity.IdentityError as exc:
        raise SetupError(str(exc)) from exc


def _base(
    ctx: _Context, reading: page.FxBlockReading | None, figure: page.Figure | None, **fields: Any
) -> record.Record:
    defaults: dict[str, Any] = {
        "ledger_edition": ctx.ledger_edition,
        "site_edition": reading.site_edition if reading else None,
        "page": ctx.page,
        "page_sha256": ctx.page_sha256,
        "stratum": STRATUM,
        "series": SERIES,
        "displayed_value": figure.text if figure else None,
        "displayed_unit": figure.unit if figure else None,
        "observation_date": reading.observation_date if reading else None,
        "contract_or_window": None,
        "fx_date": reading.observation_date if reading else None,
        "event_class": "ordinary",
        "tier": ctx.block["tier"],
        "kind": ctx.block["kind"],
        "source_identity": SOURCE_IDENTITY,
        "source_url": ctx.source_url,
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
        "publisher": PUBLISHER,
    }
    defaults.update(fields)
    return record.Record(**defaults)


def _not_checked(
    ctx: _Context, reading: page.FxBlockReading | None, figures: list[page.Figure], cause: str, reason: str
) -> list[record.Record]:
    targets: list[page.Figure | None] = list(figures) or [None]
    return [_base(ctx, reading, figure, result="not checked", cause=cause, explanation=reason) for figure in targets]


def _is_usd_per_foreign(figure: page.Figure) -> bool:
    return (figure.numerator, figure.denominator) == ("USD", FOREIGN)


def _is_cny_usd(figure: page.Figure) -> bool:
    return {figure.numerator, figure.denominator} == {"USD", FOREIGN}


def _cross(rates: ecb.ReferenceRates, day: date, figure: page.Figure) -> tuple[float, str] | None:
    legs = rates.by_date.get(day)
    if legs is None or "USD" not in legs or FOREIGN not in legs:
        return None
    usd, cny = legs["USD"], legs[FOREIGN]
    if _is_usd_per_foreign(figure):
        return usd / cny, f"ECB USD {usd:g} ÷ {FOREIGN} {cny:g} per EUR ({day.isoformat()})"
    return cny / usd, f"ECB {FOREIGN} {cny:g} ÷ USD {usd:g} per EUR ({day.isoformat()})"


def _usd_per_foreign(figure: page.Figure, value: float) -> float:
    return value if _is_usd_per_foreign(figure) else 1.0 / value


def _no_fix_reason(rates: ecb.ReferenceRates, day: date) -> str:
    """Why the document has no cross for ``day`` — only what the document itself shows."""
    legs = rates.by_date.get(day)
    if legs is None:
        return f"the ECB document carries no reference date {day} (no fix was published that day)"
    absent = [code for code in ("USD", FOREIGN) if code not in legs]
    return f"the ECB document's {day} carries no {' or '.join(absent)} rate"


def _matching_days(rates: ecb.ReferenceRates, figure: page.Figure, around: date, tolerance: float) -> list[str]:
    days = []
    for offset in range(-MATCH_WINDOW_DAYS, MATCH_WINDOW_DAYS + 1):
        day = around + timedelta(days=offset)
        cross = _cross(rates, day, figure) if day != around else None
        if cross is not None and within(figure.value - cross[0], tolerance):
            days.append(day.isoformat())
    return days


def _date_confirmed(
    ctx: _Context, reading: page.FxBlockReading, rates: ecb.ReferenceRates,
) -> bool:
    """True when some figure on the block matches the fix of the block's own date."""
    shown = date.fromisoformat(reading.observation_date)
    for figure in reading.figures:
        cross = _cross(rates, shown, figure)
        if cross is not None and within(
            figure.value - cross[0], ctx.tolerances.native_allowance(ctx.block, figure.decimals)
        ):
            return True
    return False


def _grade_figure(
    ctx: _Context, reading: page.FxBlockReading, figure: page.Figure, rates: ecb.ReferenceRates,
    legs: list[tuple[page.Leg, str]], *, date_confirmed: bool, unshown: page.EmptyState | None = None,
) -> record.Record:
    """``unshown``: the legs' block, when it shows its own empty state and so no leg (``legs`` is empty)."""
    shown = date.fromisoformat(reading.observation_date)
    allowance = ctx.tolerances.native_allowance(ctx.block, figure.decimals)
    native = ctx.block["native_tolerance"]
    tolerance_text = (
        f"±{allowance:g} {figure.unit} (native {native['value']:g}, plus {native.get('plus', 'nothing')} "
        f"at {figure.decimals} dp)"
    )
    graded: dict[str, object] = {"tolerance": tolerance_text}

    if shown > rates.last and ctx.checked_at >= ecb.due_by(shown):
        due = ecb.due_by(shown).isoformat(timespec="minutes").replace("+00:00", "Z")
        return _base(ctx, reading, figure, **graded, result="not checked", cause="source stale",
                     source_vintage=f"document ends at reference date {rates.last}; {ecb.VINTAGE_NOTE}",
                     explanation=f"source stale: the ECB document ends at {rates.last}, but the fix for {shown} "
                                 f"was due by {due}; a stale or cached copy, or {shown} had no fix, which a "
                                 "document ending before it cannot show")
    if shown > rates.last:
        return _base(ctx, reading, figure, **graded, result="not yet published",
                     source_vintage=f"document ends at reference date {rates.last}; {ecb.VINTAGE_NOTE}",
                     explanation=f"the ECB document ends at {rates.last}; the page shows a rate dated {shown}")
    if shown < rates.first:
        return _base(ctx, reading, figure, **graded, result="not checked", cause="source has no figure",
                     explanation=f"the ECB document covers {rates.first}..{rates.last}, not {shown}")

    cross = _cross(rates, shown, figure)
    if cross is None:
        elsewhere = _matching_days(rates, figure, shown, allowance)
        found = f"; the displayed value matches the ECB fix of {', '.join(elsewhere)}" if elsewhere else ""
        # AL12 #652: a rate dated a day the ECB fixed nothing is an FX-date boundary.
        return _base(ctx, reading, figure, **graded, result="metadata fail", material=True,
                     disposition="unexplained", event_class="fx_boundary",
                     source_vintage=f"no USD/{FOREIGN} cross for {shown} in the document; {ecb.VINTAGE_NOTE}",
                     explanation=f"wrong FX date: the page dates its rate {shown}, but "
                                 f"{_no_fix_reason(rates, shown)}{found}")

    source, legs_text = cross
    delta = figure.value - source
    graded.update(source_value=round(source, 8), source_vintage=f"reference date {shown}; {ecb.VINTAGE_NOTE}",
                  delta_native=round(delta, 10))
    if unshown is not None:
        # Owner 2026-12-09 (#792): no leg is shown, so no USD/MT effect can be derived. A miss counts
        # material, conservatively, so #653's response still fires; a pass stays a pass.
        graded["conversion"] = f"{legs_text}; no USD/MT effect: the page shows no {FOREIGN}/MT leg"
        if within(delta, allowance):
            return _base(ctx, reading, figure, **graded, result="pass", material=False)
        material = True
        why = f"outside the native tolerance; {unshown.legs_unshown(FOREIGN)}"
    else:
        shift = _usd_per_foreign(figure, figure.value) - _usd_per_foreign(figure, source)
        impacts = [
            Impact(leg=leg.label, delta_usd_mt=leg.home_value * shift,
                   threshold_usd_mt=ctx.tolerances.threshold_usd_mt(ctx.block, product))
            for leg, product in legs
        ]
        grade = grade_exact(delta, allowance, impacts)
        graded.update(
            conversion=(f"{legs_text}; USD/MT effect = Δ USD per {FOREIGN} × the displayed {FOREIGN}/MT print of "
                        f"{grade.binding.leg} (the leg it moves furthest against its threshold)"),
            delta_usd_mt=round(grade.binding.delta_usd_mt, 4),
            threshold=grade.binding.threshold_usd_mt,
        )
        if grade.result == "pass":
            return _base(ctx, reading, figure, **graded, result="pass", material=False)
        material = grade.material
        where = "above" if grade.material else "within"
        why = f"outside the native tolerance; {where} the economic threshold on {grade.binding.leg}"

    elsewhere = [] if date_confirmed else _matching_days(rates, figure, shown, allowance)
    if elsewhere:
        return _base(ctx, reading, figure, **graded, result="metadata fail", material=True,
                     disposition="unexplained",
                     explanation=f"wrong FX date: the displayed value misses the ECB fix of {shown}, the date "
                                 f"the page shows, and matches the fix of {', '.join(elsewhere)}")
    return _base(ctx, reading, figure, **graded, result="discrepancy", material=material,
                 disposition="unexplained",
                 explanation=why
                             + ("; another figure on the block matches the fix of its date, so this is not a "
                                "wrong FX date" if date_confirmed else ""))


def check(
    edition: Path,
    page_name: str,
    *,
    ecb_document: bytes | None,
    ecb_url: str,
    tolerances_path: Path,
    now: datetime,
    ledger_edition: str | None = None,
) -> list[record.Record]:
    """Grade every displayed CNY/USD rate on one page of a built edition."""
    page_path = edition / page_name
    if not page_path.is_file():
        raise SetupError(f"{page_path} is not a file: point --edition at a built site")
    try:
        tol = tolerances.load(tolerances_path)
        block = tol.for_series(STRATUM, SERIES)
        tol.native_allowance(block, 0)
        for product in tolerances.PRODUCTS:  # the rate moves a leg of any product
            tol.threshold_usd_mt(block, product)
    except (OSError, tolerances.ToleranceFileError) as exc:
        raise SetupError(f"tolerance file: {exc}") from exc
    if block["kind"] != "exact":
        raise SetupError(f"tolerance file grades {SERIES} as {block['kind']!r}; this check implements exact only")
    html = page_path.read_bytes()
    ctx = _Context(
        page=page_name,
        page_sha256=hashlib.sha256(html).hexdigest(),
        source_url=ecb_url,
        tolerances=tol,
        block=block,
        verifier=verifier_identity(),
        verified_at=now.astimezone(timezone.utc).isoformat(timespec="seconds").replace("+00:00", "Z"),
        ledger_edition=ledger_edition,
        checked_at=now.astimezone(timezone.utc),
    )

    try:
        text = html.decode("utf-8")
        if (empty := page.empty_block(text, BLOCK)) is not None:
            stamp, state = empty
            return [_base(ctx, None, None, site_edition=stamp, result="nothing to verify",
                          explanation=state.explanation)]
        reading = page.read_fx_block(text, series=SERIES)
    except (page.PageReadError, UnicodeDecodeError) as exc:
        return _not_checked(ctx, None, [], "page unreadable", f"page could not be read: {exc}")
    figures = list(reading.figures)
    if reading.stratum != STRATUM:
        return _not_checked(ctx, reading, figures, "page unreadable",
                            f"the page locates the {SERIES} rate under stratum {reading.stratum}, not {STRATUM}")
    bad_units = [f.unit for f in figures if not _is_cny_usd(f)]
    if bad_units:
        return _not_checked(ctx, reading, figures, "page unreadable",
                            f"the {SERIES} block states units {bad_units}, not CNY/USD")

    home_legs = [leg for leg in reading.legs if leg.home_unit == f"{FOREIGN}/MT"]
    unshown: page.EmptyState | None = None
    if not home_legs:
        # The legs' own block showing only its empty state (withheld, #653) still lets the rate be graded (#792).
        try:
            legs_block = page.empty_block(text, LEG_BLOCK)
        except page.PageReadError as exc:
            return _not_checked(ctx, reading, figures, "page unreadable", f"page could not be read: {exc}")
        if legs_block is None:
            return _not_checked(ctx, reading, figures, "page unreadable",
                                f"no leg on the page shows a {FOREIGN}/MT print, so the USD/MT effect of a delta "
                                "cannot be computed")
        unshown = legs_block[1]
    try:
        legs = [(leg, tol.product_of(leg.label)) for leg in home_legs]
    except tolerances.UnknownProductError as exc:
        return _not_checked(ctx, reading, figures, "verifier cannot grade", f"no economic threshold applies: {exc}")
    try:
        document = ecb_document if ecb_document is not None else ecb.fetch(ecb_url)
        rates = ecb.parse(document)
    except ecb.SourceUnavailable as exc:
        return _not_checked(ctx, reading, figures, "source down", f"source down: {exc}")
    except ecb.EcbDocumentError as exc:
        return _not_checked(ctx, reading, figures, "source unreadable", f"source unreadable: {exc}")
    confirmed = _date_confirmed(ctx, reading, rates)
    rows = [_grade_figure(ctx, reading, figure, rates, legs, date_confirmed=confirmed, unshown=unshown)
            for figure in figures]
    # AL12 #652: a leg struck at this rate as a labelled prior close (A1) makes the session an FX boundary.
    return events.fx_rate_boundary(rows, html.decode("utf-8"))


def main(argv: Sequence[str] | None = None, *, now: datetime | None = None) -> int:
    parser = argparse.ArgumentParser(prog="python -m verify fx-cny", description=__doc__.splitlines()[0])
    parser.add_argument("--edition", type=Path, required=True, help="root of a built site (e.g. docs/)")
    parser.add_argument("--page", default=DEFAULT_PAGE, help=f"page under the edition (default {DEFAULT_PAGE})")
    source = parser.add_mutually_exclusive_group()
    source.add_argument("--ecb-xml", type=Path, help="a saved eurofxref XML instead of the live document")
    source.add_argument("--ecb-url", default=ecb.HIST_90D_URL, help="the ECB document to fetch")
    parser.add_argument("--out", type=Path, default=DEFAULT_OUT, help=f"records directory (default {DEFAULT_OUT})")
    parser.add_argument("--tolerances", type=Path, default=tolerances.DEFAULT_PATH)
    parser.add_argument("--ledger-edition", default=None, help="L-YYYY-MM-DD-n, when run inside a ledger pass")
    args = parser.parse_args(argv)

    now = now or datetime.now(timezone.utc)
    try:
        document = args.ecb_xml.read_bytes() if args.ecb_xml else None
        url = f"saved copy: {args.ecb_xml.name}" if args.ecb_xml else args.ecb_url
        records = check(args.edition, args.page, ecb_document=document, ecb_url=url,
                        tolerances_path=args.tolerances, now=now, ledger_edition=args.ledger_edition)
    except (SetupError, OSError) as exc:
        print(f"verify fx-cny: {exc}", file=sys.stderr)
        return 2
    stamp = now.astimezone(timezone.utc)
    path = record.write(records, args.out / stamp.strftime("%Y-%m-%d"), f"{stamp:%Y%m%dT%H%M%S%fZ}-fx-cny")
    for row in record.read(path):
        print(f"{row['result']:<17} {row['displayed_value'] or '—':>8} {row['displayed_unit'] or ''} "
              f"vs ECB {row['source_value'] if row['source_value'] is not None else '—'} "
              f"Δ {row['delta_native']} · {row['delta_usd_mt']} USD/MT"
              f"{' · ' + row['explanation'] if row['explanation'] else ''}")
    print(f"wrote {path}")
    return 1 if any(r.result == "not checked" for r in records) else 0
