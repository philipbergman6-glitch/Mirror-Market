"""Stratum 2: Dalian's DCE prints vs DCE's own daily quotes (AL4 #643, spec #639).

Tier 1, exact: the page shows DCE closes (收盘价), and DCE publishes them by
trade date. The tolerance is 0 CNY/MT plus our display rounding; materiality
is the economic threshold on the leg (0.5 USD/MT, oil 1.5). DCE soybean oil
trades on a 2 CNY/MT grid, so an odd oil print cannot be a DCE price; each oil
record's tolerance says so.

Two kinds of leg:

* **Block 01** prints each variety's CNY/MT close and names no contract. The
  month is **inferred**: the contract(s) DCE closed at the displayed print that
  day, else the nearest close. The record says "(inferred)" and the month
  check is never a pass (map #472) — a weakness stated, not hidden.
* **Block 03's named crush legs** (B29: bean, oil and meal on one named month)
  print USD/MT only. Each is graded against its named contract's close,
  converted at the ECB USD/CNY cross of the FX date the block states (the
  product's CNY rate is that cross since B25 #495; stratum 6 grades the rate
  itself). The tolerance is the same 0 CNY plus the USD print's display rounding.

DCE's value is committed with its attribution (owner rule 2026-12-01:
licensing never gates data; this overrides #643's "withheld" box). DCE states
no publication time (``source_vintage``). A date after DCE's last published
trade date is "not yet published" until ``due_by`` that date, then "not
checked" (#796); a date DCE held no session is a metadata fail, as is a named
contract DCE does not list.
"""

from __future__ import annotations

import argparse
import hashlib
import sys
from collections.abc import Callable, Sequence
from dataclasses import dataclass, field
from datetime import date, datetime, time, timedelta, timezone
from pathlib import Path
from typing import Any
from zoneinfo import ZoneInfo

from verify import dce, ecb, identity, page, record, tolerances
from verify.grade import Impact, grade_exact, within

SCRIPT = "verify/dce_closes.py"
STRATUM = "2"
SERIES = "DCE closes"  # the check's identity before any leg is read (census registry)
PUBLISHER = "dce"
DEFAULT_PAGE = "markets/dalian.html"
DEFAULT_OUT = Path("verification/records")
TRANSPORT = "independent document"
CRUSH_IDENTITY = f"{dce.IDENTITY}; converted at the {ecb.IDENTITY} USD/CNY cross of the FX date the block states"
# DCE's day session closes 15:00 Beijing (LATENCY.md, "DCE"); it states no
# publication time, and a session's quotes were seen at 08:23 UTC the same day
# (research/2026-08-10-issue-146-print-latency.md). A date still missing a day
# after its own close is overdue (as CEPEA and the JSE): the clock starts at the
# shown date, so closed days before it (Golden Week, Spring Festival) never
# count, and the verifier needs no DCE calendar (#796).
CLOSES_AT = time(15, 0)
PUBLICATION_TZ = ZoneInfo("Asia/Shanghai")
OVERDUE_AFTER = timedelta(hours=24)


def due_by(day: date) -> datetime:
    """When ``day``'s quotes are overdue at DCE, in UTC."""
    local = datetime.combine(day, CLOSES_AT, tzinfo=PUBLICATION_TZ) + OVERDUE_AFTER
    return local.astimezone(timezone.utc)


def _utc(moment: datetime) -> str:
    return moment.isoformat(timespec="minutes").replace("+00:00", "Z")


class SetupError(RuntimeError):
    """Nothing can be graded: the run itself is misconfigured (exit 2, no record)."""


def live_source() -> dce.Source:
    """The census's source: dce.com.cn through a headless Chrome (``verify.browser``)."""
    return dce.LiveDce()


@dataclass
class _Context:
    page: str
    page_sha256: str
    site_edition: str | None
    tolerances: tolerances.Tolerances
    block: dict[str, Any]
    verifier: str
    verified_at: str
    checked_at: datetime
    ledger_edition: str | None
    source: dce.Source | None
    ecb_document: bytes | None
    ecb_url: str
    quotes: dict[tuple[str, date], dce.DayQuotes | Exception] = field(default_factory=dict)
    rates: ecb.ReferenceRates | Exception | None = None


def _base(ctx: _Context, series: str, **fields: Any) -> record.Record:
    defaults: dict[str, Any] = {
        "ledger_edition": ctx.ledger_edition, "site_edition": ctx.site_edition, "page": ctx.page,
        "page_sha256": ctx.page_sha256, "stratum": STRATUM, "series": series, "displayed_value": None,
        "displayed_unit": None, "observation_date": None, "contract_or_window": None, "fx_date": None,
        "event_class": "ordinary", "tier": ctx.block["tier"], "kind": ctx.block["kind"],
        "source_identity": dce.IDENTITY, "source_url": dce.ORIGIN, "source_vintage": dce.VINTAGE_NOTE,
        "transport": TRANSPORT, "source_value": None, "source_unit": None, "conversion": None,
        "delta_native": None, "delta_usd_mt": None, "tolerance": None, "threshold": None, "band": None,
        "tolerance_version": ctx.tolerances.stamp, "result": "not checked", "material": None,
        "disposition": None, "explanation": None, "owner": None, "issue": None, "verifier": ctx.verifier,
        "verified_at": ctx.verified_at, "publisher": PUBLISHER, "cause": None,
    }
    defaults.update(fields)
    return record.Record(**defaults)


def _leg_variety(leg: page.PriceLeg) -> str | None:
    try:
        return dce.variety_of_contract(leg.contract) if leg.contract else dce.variety_of_label(leg.series)
    except ValueError:
        return None


def _leg_fields(leg: page.PriceLeg) -> dict[str, Any]:
    variety = _leg_variety(leg)
    return {
        "displayed_value": leg.figure.text, "displayed_unit": leg.figure.unit,
        "observation_date": leg.observation_date, "fx_date": leg.fx_date,
        "contract_or_window": leg.contract,
        "source_identity": CRUSH_IDENTITY if leg.block == "crush" else dce.IDENTITY,
        "source_url": dce.report_url(variety) if variety else dce.ORIGIN,
    }


def _native(ctx: _Context) -> float:
    return float(ctx.block["native_tolerance"]["value"])


def _grid_note(variety: dce.Variety) -> str:
    if variety.grid_cny == 1:
        return ""
    return f"; DCE {variety.name.split(' ', 1)[1]} trades on a {variety.grid_cny} CNY/MT grid"


def _quotes(ctx: _Context, variety: str, day: date) -> dce.DayQuotes:
    """One variety's quotes for one trade date, fetched once per run."""
    key = (variety, day)
    if key not in ctx.quotes:
        try:
            assert ctx.source is not None
            ctx.quotes[key] = ctx.source.day_quotes(variety, day)
        except (dce.SourceUnavailable, dce.DceDocumentError) as exc:
            ctx.quotes[key] = exc
    found = ctx.quotes[key]
    if isinstance(found, Exception):
        raise found
    return found


def _rates(ctx: _Context) -> ecb.ReferenceRates:
    if ctx.rates is None:
        try:
            document = ctx.ecb_document if ctx.ecb_document is not None else ecb.fetch(ctx.ecb_url)
            ctx.rates = ecb.parse(document)
        except (ecb.SourceUnavailable, ecb.EcbDocumentError) as exc:
            ctx.rates = exc
    if isinstance(ctx.rates, Exception):
        raise ctx.rates
    return ctx.rates


def _source_problem(exc: Exception) -> dict[str, str]:
    """The not-checked fields for a DCE source that could not be had: its typed cause (#807) and reason."""
    if isinstance(exc, dce.NoBrowser):
        # Our missing Chrome, never blamed on DCE.
        return {"cause": "verifier cannot grade", "explanation": f"verifier setup: {exc}"}
    if isinstance(exc, dce.SourceUnavailable):
        return {"cause": "source down", "explanation": f"source down: {exc}"}
    return {"cause": "source unreadable", "explanation": f"source unreadable: {exc}"}


def _session(ctx: _Context, leg: page.PriceLeg, variety: str, last: date, fields: dict[str, Any]
             ) -> dce.DayQuotes | record.Record:
    """The variety's quotes on the leg's date, or the record that says why there are none."""
    day = date.fromisoformat(leg.observation_date)
    fields = {**fields, "source_url": ctx.source.url_for(variety, day) if ctx.source else None,
              "source_vintage": f"trade date {day}; {dce.VINTAGE_NOTE}"}
    if day > last and ctx.checked_at >= due_by(day):
        return _base(ctx, leg.series, **fields, result="not checked", cause="source stale",
                     explanation=f"source stale: DCE's last published trade date is {last}, but {day}, the date "
                                 f"the page shows, was due by {_utc(due_by(day))}; a frozen source, or DCE held "
                                 f"no session on {day}, which a last trade date before it cannot show")
    if day > last:
        return _base(ctx, leg.series, **fields, result="not yet published",
                     explanation=f"DCE's last published trade date is {last}; the page shows {day} "
                                 f"(due by {_utc(due_by(day))})")
    try:
        quotes = _quotes(ctx, variety, day)
    except (dce.SourceUnavailable, dce.DceDocumentError) as exc:
        return _base(ctx, leg.series, **fields, result="not checked", **_source_problem(exc))
    if not quotes.quotes:
        return _base(ctx, leg.series, **fields, result="metadata fail", material=True, disposition="unexplained",
                     explanation=f"wrong date: the page dates this print {day}, but DCE's dayQuotes for {day} "
                                 f"list no {variety} contract (no session that day)")
    return quotes


def _grade_block01(ctx: _Context, leg: page.PriceLeg, last: date) -> record.Record:
    fields = _leg_fields(leg)
    try:
        variety = dce.VARIETIES[dce.variety_of_label(leg.series)]
    except ValueError as exc:
        return _base(ctx, leg.series, **fields, result="not checked", cause="page unreadable",
                     explanation=f"page unreadable: {exc}")
    session = _session(ctx, leg, variety.code, last, fields)
    if isinstance(session, record.Record):
        return session
    day, value = session.trade_date, leg.figure.value
    allowance = ctx.tolerances.native_allowance(ctx.block, leg.figure.decimals)
    closes = [q for q in session.quotes if q.close is not None]
    if not closes:
        return _base(ctx, leg.series, **fields, result="not checked", cause="source has no figure",
                     explanation=f"DCE's dayQuotes for {variety.code} on {day} print no close for any contract")
    matches = [q for q in closes if within(value - (q.close or 0.0), allowance)]
    target = matches[0] if matches else min(closes, key=lambda q: (abs(value - (q.close or 0.0)),
                                                                   -(q.open_interest or 0)))
    assert target.close is not None and leg.usd_mt is not None
    delta = value - target.close
    usd_per_cny = leg.usd_mt / value
    threshold = ctx.tolerances.threshold_usd_mt(ctx.block, variety.product)
    grade = grade_exact(delta, allowance, [Impact(leg.series, delta * usd_per_cny, threshold)])

    named = [q.contract for q in matches] or [target.contract]
    if len(matches) == 1:
        how = f"{target.contract} is the only {variety.code} contract DCE closed at {target.close:g} on {day}"
    elif matches:
        how = f"{' and '.join(named)} all closed at {target.close:g} on {day}, so the month is one of them"
    else:
        how = (f"no {variety.code} contract closed at {value:g} on {day}; graded against the nearest close, "
               f"{target.contract} at {target.close:g}")
    notes = [f"contract month inferred, so the month check is not passed: block 01 names no contract; {how}"]
    held = session.most_held
    if held is not None and held.contract not in named:
        notes.append(f"DCE's most-held {variety.code} contract that day is {held.contract}")
    untraded = [q.contract for q in (matches or [target]) if q.volume == 0]
    if untraded:
        notes.append(f"{' and '.join(untraded)} did not trade on {day} (volume 0); DCE's close for it is a "
                     f"carried price, not a traded one")
    if not matches:
        settled = [q for q in session.quotes if q.settlement is not None and within(value - q.settlement, allowance)]
        if settled:
            notes.append(f"the displayed print equals DCE's settlement price (结算价) of "
                         f"{', '.join(q.contract for q in settled)}, not a close")
        if value % variety.grid_cny:
            notes.append(f"{value:g} is off DCE's {variety.grid_cny} CNY/MT grid, so it cannot be a DCE price")
        notes.append(f"outside the native tolerance; {'above' if grade.material else 'within'} the economic "
                     f"threshold on {leg.series}")
    graded = {
        **fields,
        "source_url": ctx.source.url_for(variety.code, day) if ctx.source else None,
        "source_vintage": f"trade date {day}; {dce.VINTAGE_NOTE}",
        "contract_or_window": f"{' or '.join(named)} (inferred)",
        "source_value": target.close, "source_unit": "CNY/MT",
        "conversion": (f"none for the grade (CNY/MT both sides); USD/MT effect = Δ CNY × the leg's own "
                       f"displayed USD/MT ÷ CNY/MT ({leg.usd_mt:g} ÷ {leg.figure.text})"),
        "delta_native": round(delta, 6), "delta_usd_mt": round(grade.binding.delta_usd_mt, 4),
        "tolerance": (f"±{allowance:g} CNY/MT (native {_native(ctx):g} CNY/MT, plus display rounding at "
                      f"{leg.figure.decimals} dp){_grid_note(variety)}"),
        "threshold": threshold, "explanation": "; ".join(notes),
    }
    if grade.result == "pass":
        return _base(ctx, leg.series, **graded, result="pass", material=False)
    return _base(ctx, leg.series, **graded, result="discrepancy", material=grade.material, disposition="unexplained")


def _grade_crush_leg(ctx: _Context, leg: page.PriceLeg, last: date) -> record.Record:
    fields = _leg_fields(leg)
    assert leg.contract is not None
    try:
        variety = dce.VARIETIES[dce.variety_of_contract(leg.contract)]
    except ValueError as exc:
        return _base(ctx, leg.series, **fields, result="not checked", cause="page unreadable",
                     explanation=f"page unreadable: {exc}")
    session = _session(ctx, leg, variety.code, last, fields)
    if isinstance(session, record.Record):
        return session
    day, contract = session.trade_date, leg.contract.lower()
    fields.update(source_url=ctx.source.url_for(variety.code, day) if ctx.source else None,
                  source_vintage=f"trade date {day}; {dce.VINTAGE_NOTE}")
    quote = session.by_contract.get(contract)
    if quote is None:
        return _base(ctx, leg.series, **fields, result="metadata fail", material=True, disposition="unexplained",
                     explanation=f"wrong contract: the page names {leg.contract}, but DCE's dayQuotes for {day} "
                                 f"list no {contract} (listed: {', '.join(session.by_contract)})")
    if quote.close is None:
        return _base(ctx, leg.series, **fields, result="not checked", cause="source has no figure",
                     explanation=f"DCE printed no close for {contract} on {day}")
    fx_day = date.fromisoformat(leg.fx_date)
    try:
        rates = _rates(ctx)
    except (ecb.SourceUnavailable, ecb.EcbDocumentError) as exc:
        down = isinstance(exc, ecb.SourceUnavailable)
        return _base(ctx, leg.series, **fields, result="not checked",
                     cause="source down" if down else "source unreadable",
                     explanation=f"the ECB cross that converts the DCE close could not be read: {exc}")
    legs = rates.by_date.get(fx_day, {})
    if "USD" not in legs or "CNY" not in legs:
        return _base(ctx, leg.series, **fields, result="not checked", cause="source has no figure",
                     explanation=f"the ECB document has no USD/CNY fix for the FX date {fx_day} the block "
                                 f"states (covers {rates.first}..{rates.last}); stratum 6 grades the rate's date")
    usd, cny = legs["USD"], legs["CNY"]
    cross = usd / cny
    source_usd = quote.close * cross
    delta_usd = leg.figure.value - source_usd
    display = ctx.tolerances.native_allowance(ctx.block, leg.figure.decimals) - _native(ctx)
    allowance = _native(ctx) * cross + display
    threshold = ctx.tolerances.threshold_usd_mt(ctx.block, variety.product)
    grade = grade_exact(delta_usd, allowance, [Impact(leg.series, delta_usd, threshold)])
    graded = {
        **fields,
        "contract_or_window": leg.contract,
        "source_value": quote.close, "source_unit": "CNY/MT",
        "conversion": (f"DCE close {quote.close:g} CNY/MT × ECB USD {usd:g} ÷ CNY {cny:g} per EUR ({fx_day}) "
                       f"= {source_usd:.4f} USD/MT"),
        "delta_native": round(delta_usd / cross, 6), "delta_usd_mt": round(delta_usd, 4),
        "tolerance": (f"±{allowance:g} USD/MT (native {_native(ctx):g} CNY/MT, plus display rounding at "
                      f"{leg.figure.decimals} dp of the USD/MT print){_grid_note(variety)}"),
        "threshold": threshold,
    }
    if grade.result == "pass":
        return _base(ctx, leg.series, **graded, result="pass", material=False)
    return _base(ctx, leg.series, **graded, result="discrepancy", material=grade.material, disposition="unexplained",
                 explanation=f"outside the native tolerance; {'above' if grade.material else 'within'} the "
                             f"economic threshold on {leg.series}")


def _grade_all(ctx: _Context, reading: page.DceReading) -> list[record.Record]:
    legs = reading.legs
    last: date | None = None
    problem: dict[str, str] | None = None
    if legs:
        try:
            assert ctx.source is not None
            last = ctx.source.max_trade_date()
        except (dce.SourceUnavailable, dce.DceDocumentError) as exc:
            problem = _source_problem(exc)
    records = []
    for block in reading.blocks:
        if block.withheld is not None:
            records.append(_base(ctx, block.series, result="nothing to verify", explanation=block.withheld))
            continue
        if block.unreadable is not None:
            records.append(_base(ctx, block.series, result="not checked", cause="page unreadable",
                                 explanation=f"page unreadable: {block.unreadable}"))
            continue
        for leg in block.legs:
            if problem is not None or last is None:
                records.append(_base(ctx, leg.series, **_leg_fields(leg), result="not checked",
                                     **(problem or {"cause": "verifier cannot grade",
                                                    "explanation": "no DCE source"})))
            elif leg.block == "price":
                records.append(_grade_block01(ctx, leg, last))
            else:
                records.append(_grade_crush_leg(ctx, leg, last))
    return records


def check(
    edition: Path,
    page_name: str,
    *,
    source: dce.Source | None,
    ecb_document: bytes | None,
    ecb_url: str,
    tolerances_path: Path,
    now: datetime,
    ledger_edition: str | None = None,
    open_source: Callable[[], dce.Source] | None = None,
) -> list[record.Record]:
    """Grade every located DCE print on one page; ``source`` None opens the live one, only if needed."""
    page_path = edition / page_name
    if not page_path.is_file():
        raise SetupError(f"{page_path} is not a file: point --edition at a built site")
    try:
        tol = tolerances.load(tolerances_path)
        block = tol.for_series(STRATUM, SERIES)
        tol.native_allowance(block, 0)
        for product in tolerances.PRODUCTS:
            tol.threshold_usd_mt(block, product)
    except (OSError, tolerances.ToleranceFileError) as exc:
        raise SetupError(f"tolerance file: {exc}") from exc
    if block["kind"] != "exact":
        raise SetupError(f"tolerance file grades stratum {STRATUM} as {block['kind']!r}; this check implements exact")
    html = page_path.read_bytes()
    try:
        verifier = identity.verifier_identity(SCRIPT)
    except identity.IdentityError as exc:
        raise SetupError(str(exc)) from exc
    ctx = _Context(
        page=page_name, page_sha256=hashlib.sha256(html).hexdigest(), site_edition=None, tolerances=tol,
        block=block, verifier=verifier,
        verified_at=now.astimezone(timezone.utc).isoformat(timespec="seconds").replace("+00:00", "Z"),
        checked_at=now, ledger_edition=ledger_edition, source=source, ecb_document=ecb_document, ecb_url=ecb_url,
    )
    try:
        reading = page.read_dce_legs(html.decode("utf-8"))
    except (page.PageReadError, UnicodeDecodeError) as exc:
        return [_base(ctx, SERIES, result="not checked", cause="page unreadable",
                      explanation=f"page could not be read: {exc}")]
    ctx.site_edition = reading.site_edition
    opened: dce.Source | None = None
    if ctx.source is None and reading.legs:
        opened = (open_source or live_source)()
        ctx.source = opened
    try:
        return _grade_all(ctx, reading)
    finally:
        close = getattr(opened, "close", None)
        if close is not None:
            close()  # the browser, never left running


def main(argv: Sequence[str] | None = None, *, now: datetime | None = None) -> int:
    parser = argparse.ArgumentParser(prog="python -m verify dce", description=__doc__.splitlines()[0])
    parser.add_argument("--edition", type=Path, required=True, help="root of a built site (e.g. docs/)")
    parser.add_argument("--page", default=DEFAULT_PAGE, help=f"page under the edition (default {DEFAULT_PAGE})")
    parser.add_argument("--dce-dir", type=Path, help="replay DCE answers saved in this directory instead of fetching")
    parser.add_argument("--save-dce", type=Path, help="save each live DCE answer here (replayable with --dce-dir)")
    parser.add_argument("--ecb-xml", type=Path, help="a saved eurofxref XML instead of the live document")
    parser.add_argument("--out", type=Path, default=DEFAULT_OUT, help=f"records directory (default {DEFAULT_OUT})")
    parser.add_argument("--tolerances", type=Path, default=tolerances.DEFAULT_PATH)
    parser.add_argument("--ledger-edition", default=None, help="L-YYYY-MM-DD-n, when run inside a ledger pass")
    args = parser.parse_args(argv)
    if args.dce_dir and args.save_dce:
        parser.error("--dce-dir replays saved answers; --save-dce saves live ones: pick one")

    now = now or datetime.now(timezone.utc)
    try:
        source: dce.Source | None = dce.SavedDce(args.dce_dir) if args.dce_dir else None
        records = check(
            args.edition, args.page, source=source,
            ecb_document=args.ecb_xml.read_bytes() if args.ecb_xml else None,
            ecb_url=f"saved copy: {args.ecb_xml.name}" if args.ecb_xml else ecb.HIST_90D_URL,
            tolerances_path=args.tolerances, now=now, ledger_edition=args.ledger_edition,
            open_source=(lambda: dce.LiveDce(save_to=args.save_dce)) if args.save_dce else None,
        )
    except (SetupError, OSError) as exc:
        print(f"verify dce: {exc}", file=sys.stderr)
        return 2
    stamp = now.astimezone(timezone.utc)
    path = record.write(records, args.out / stamp.strftime("%Y-%m-%d"), f"{stamp:%Y%m%dT%H%M%S%fZ}-dce")
    for row in record.read(path):
        print(f"{row['result']:<17} {row['series']:<20} {row['displayed_value'] or '—':>9} "
              f"{row['displayed_unit'] or '':<6} {row['contract_or_window'] or '':<18} "
              f"vs DCE {row['source_value'] if row['source_value'] is not None else '—'} "
              f"Δ {row['delta_native']} CNY · {row['delta_usd_mt']} USD/MT"
              f"{' · ' + row['explanation'] if row['explanation'] and row['result'] != 'pass' else ''}")
    print(f"wrote {path}")
    return 1 if any(r.result == "not checked" for r in records) else 0
