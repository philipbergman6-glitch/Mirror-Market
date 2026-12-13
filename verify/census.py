"""The census: every registered check over one built edition (AL3 #642, spec #639).

A census reads every displayed basket number of the strata that have a check,
on one edition, and writes one records file per check. It is what the verify
workflow (``.github/workflows/verify-census.yml``) runs on each published
edition.

A verifier that cannot run is never a silent gap (invariant 1). A check that
crashes, an edition with no page to read, or an edition whose artifact cannot
be had, still writes ``not checked`` records with the reason, and the census
reports itself failed so the workflow goes red. Those records carry only what
is known without the check: the registry's identity, the page's own edition
stamp and hash when the page exists, and the tier and kind from the tolerance
file. Every other field is ``null``, never a guess.

A check starts with the first edition built with the located blocks it reads
(#778). Every page lists those blocks in ``<meta name="mirror-market-verify-
blocks">``, from the product's ``VERIFY_LOCATED_BLOCKS``. An edition whose page
lists none of them, or carries no list, was built before the check existed:
the census skips the check there, writes no record and stays green, and says
so. The start is read from the edition itself, so no date is set by hand. An
edition that lists a block but no longer renders it is graded, and goes red:
a lost locator is a product regression, never a skip. A check that reads no
located block (``reads=()``) runs on every edition. A located block is
``<market>/<block>``, or a page's own section (``origins/landed``, #784).
A check that needs what a later build added to a block it reads also names
the blocks the build that registered it first listed (``registered_with``,
#791), and starts with the edition listing those too.

Every record's ``event_class`` is settled here (AL12 #652, ``verify.events``):
the check's own tag from the page, then a contract roll, a window change or a
prior-close FX date read against the series' newest earlier session among the
records already written (this run's ``out``, then the roots ``run`` is handed).

Every ``not checked`` record carries a typed ``cause`` (#807,
``record.CAUSES``). One whose cause is the source's (``record.SOURCE_CAUSES``:
down, unreadable, moved on) is the publisher's outage, not ours: the census
reports it (``source_outages``) and stays green, and the dead-check relay
(AL15 #771) escalates a number not checked on 3 of its last 5 sessions. Any
other cause, or a crash, fails it: ``source stale`` and ``source has no
figure`` too (owner 2026-12-13), each the same to read as our wrong date.

A ``not yet published`` record is not a failure: the publisher has not posted,
and the workflow retries it until the check's ``retry_cap`` (counted from the
edition's publication) runs out; the last record then stands (spec #639).

Run it::

    python -m verify census --edition DIR [--check fx-cny] [--out DIR] [--ledger-edition L-…]

Exit status: 0 when every check graded every number, or left one ``not
checked`` only for its source's cause (said on stdout); 1 when a check crashed
or a number is ``not checked`` for any other cause; 2 on a usage error (an
unknown check), before any record.
"""

from __future__ import annotations

import argparse
import hashlib
import sys
import traceback
from collections.abc import Callable, Sequence
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from pathlib import Path

from bs4 import BeautifulSoup

from verify import (
    agrural,
    ams,
    ams_archive,
    ams_pdf,
    cepea,
    crush,
    dce,
    dce_closes,
    dinem,
    ecb,
    events,
    fx_band,
    fx_cny,
    identity,
    jse_mtm,
    landed,
    magyp,
    page,
    record,
    tolerances,
)

SCRIPT = "verify/census.py"
DEFAULT_OUT = Path("verification/records")

RunCheck = Callable[[Path, datetime, "str | None"], list[record.Record]]


@dataclass(frozen=True)
class Check:
    """One scripted check, and what is known about it before it runs."""

    name: str
    stratum: str
    series: str
    page: str
    publisher: str | None  # None where no publisher verifies it (stratum 3u)
    source_identity: str
    source_url: str | None
    transport: str | None
    # How long after the edition's publication the workflow keeps retrying a
    # "not yet published" (or "not checked") result before the last record
    # stands. MAGyP's is 72 h (spec #639).
    retry_cap: timedelta
    run: RunCheck
    # The located blocks the check reads, "<market>/<block>": its start (#778).
    # Every check but the two below lists them (tests/test_verify_census.py):
    # fx-cny predates the manifest and agrural reads no number.
    reads: tuple[str, ...] = ()
    # Located blocks first listed by the build that registered the check, beyond
    # those it reads (#791). A check can need what a later build added to a
    # block it reads (fx-zar: the London-day range on south_africa's rate card,
    # #781), and that block was located earlier: the edition listing these was
    # built with everything the check reads, so the check starts there.
    registered_with: tuple[str, ...] = ()
    # AL7 #646: a check whose publisher serves only its newest issue keeps
    # transcripts (verify/ams_archive.py); the census hands it their roots as
    # the keyword ``sources``.
    reads_sources: bool = False
    # AL9 #648: a check graded on other checks' records (the crush's legs) gets
    # the records roots as the keyword ``records``: this run's ``out`` first,
    # then every root ``run`` was handed (the committed tree, in CI).
    reads_records: bool = False


def _fx_cny(edition: Path, now: datetime, ledger_edition: str | None) -> list[record.Record]:
    return fx_cny.check(
        edition, fx_cny.DEFAULT_PAGE, ecb_document=None, ecb_url=ecb.HIST_90D_URL,
        tolerances_path=tolerances.DEFAULT_PATH, now=now, ledger_edition=ledger_edition,
    )


def _dce(edition: Path, now: datetime, ledger_edition: str | None) -> list[record.Record]:
    return dce_closes.check(
        edition, dce_closes.DEFAULT_PAGE, source=None, ecb_document=None, ecb_url=ecb.HIST_90D_URL,
        tolerances_path=tolerances.DEFAULT_PATH, now=now, ledger_edition=ledger_edition,
    )


def _cepea(edition: Path, now: datetime, ledger_edition: str | None) -> list[record.Record]:
    return cepea.check(
        edition, cepea.DEFAULT_PAGE, documents={}, urls={i.name: i.url for i in cepea.INDICATORS},
        tolerances_path=tolerances.DEFAULT_PATH, now=now, ledger_edition=ledger_edition,
    )


def _agrural(edition: Path, now: datetime, ledger_edition: str | None) -> list[record.Record]:
    return agrural.check(edition, agrural.DEFAULT_PAGE, tolerances_path=tolerances.DEFAULT_PATH, now=now,
                         ledger_edition=ledger_edition)


def _magyp(edition: Path, now: datetime, ledger_edition: str | None) -> list[record.Record]:
    return magyp.check(edition, magyp.DEFAULT_PAGE, now=now, ledger_edition=ledger_edition)


def _crush(edition: Path, now: datetime, ledger_edition: str | None,
           records: Sequence[Path] = ()) -> list[record.Record]:
    return crush.check(edition, records=records, tolerances_path=tolerances.DEFAULT_PATH, now=now,
                       ledger_edition=ledger_edition)


def _landed(edition: Path, now: datetime, ledger_edition: str | None) -> list[record.Record]:
    return landed.check(edition, landed.DEFAULT_PAGE, now=now, ledger_edition=ledger_edition)


def _jse_mtm(edition: Path, now: datetime, ledger_edition: str | None) -> list[record.Record]:
    return jse_mtm.check(edition, jse_mtm.DEFAULT_PAGE, now=now, ledger_edition=ledger_edition)


def _ams(run: Callable[..., list[record.Record]], url: str) -> RunCheck:
    def go(edition: Path, now: datetime, ledger_edition: str | None,
           sources: ams_archive.Sources | None = None) -> list[record.Record]:
        return run(edition, ams.DEFAULT_PAGE, document=None, url=url, tolerances_path=tolerances.DEFAULT_PATH,
                   now=now, ledger_edition=ledger_edition, sources=sources)
    return go


def _ams_check(name: str, stratum: str, series: str, source_identity: str, url: str, transport: str,
               run: Callable[..., list[record.Record]], reads: tuple[str, ...]) -> Check:
    # AL7 #646. AMS posts 3147 each trading day and 3511 each week; a day
    # covers any edition that showed an issue before the fixed URL served it.
    return Check(name=name, stratum=stratum, series=series, page=ams.DEFAULT_PAGE, publisher=ams.PUBLISHER,
                 source_identity=source_identity, source_url=url, transport=transport,
                 retry_cap=timedelta(hours=24), run=_ams(run, url), reads=reads,
                 reads_sources=True)


CHECKS: tuple[Check, ...] = (
    Check(
        name="fx-cny",
        stratum=fx_cny.STRATUM,
        series=fx_cny.SERIES,
        page=fx_cny.DEFAULT_PAGE,
        publisher=fx_cny.PUBLISHER,
        source_identity=fx_cny.SOURCE_IDENTITY,
        source_url=ecb.HIST_90D_URL,
        transport=fx_cny.TRANSPORT,
        # The ECB posts each TARGET day's fix around 16:00 CET; a day covers
        # any edition that showed a date before its fix was out.
        retry_cap=timedelta(hours=24),
        run=_fx_cny,
    ),
    Check(
        name="dce",
        stratum=dce_closes.STRATUM,
        series=dce_closes.SERIES,
        page=dce_closes.DEFAULT_PAGE,
        publisher=dce_closes.PUBLISHER,
        source_identity=dce.IDENTITY,
        source_url=dce.report_url("b"),
        transport=dce_closes.TRANSPORT,
        # DCE posts a trade date's quotes after its 15:00 CST close (07:00 UTC);
        # a day covers the 19:00 UTC edition through the next morning (spec #639).
        retry_cap=timedelta(hours=24),
        run=_dce,
        # Block 01 was located for fx-cny; the crush locator is this check's own
        # (AL4 #643), so the check starts with the first edition that lists both.
        reads=("dalian/price", "dalian/crush"),
    ),
    Check(
        name="cepea",
        stratum=cepea.STRATUM,
        series="CEPEA/ESALQ Paraná + Paranaguá",
        page=cepea.DEFAULT_PAGE,
        publisher=cepea.PUBLISHER,
        # Two documents, so no one source_url: a record from the check itself
        # names the one it graded against; this fallback names both here.
        source_identity=(f"CEPEA/ESALQ series XLS, one per indicator (R$ per 60 kg sack): Paraná "
                         f"{cepea.PARANA.url}, Paranaguá {cepea.PARANAGUA.url}"),
        source_url=None,
        transport=cepea.TRANSPORT,
        # CEPEA states no publication time for the series XLS; its indicator
        # page posts after 18:01 Brasília (2015 methodology). Two days covers
        # a next-morning run and one more, past any XLS lag behind the page.
        retry_cap=timedelta(hours=48),
        run=_cepea,
        reads=("brazil/price",),
    ),
    # AL8 #647: BRL (exact vs BCB PTAX), ZAR and INR (band vs the ECB cross),
    # one check per market page.
    *(
        Check(
            name=pair.name,
            stratum=fx_band.STRATUM,
            series=pair.series,
            page=pair.page,
            publisher=pair.publisher,
            source_identity=fx_band.source_identity(pair),
            source_url=fx_band.source_url(pair),
            transport=fx_band.TRANSPORT,
            # The ECB fix posts ~16:00 CET and PTAX ~13:00 Brasília on the
            # displayed day: a day covers an edition built before either.
            retry_cap=timedelta(hours=24),
            run=fx_band.census_run(pair),
            reads=pair.reads,
            registered_with=pair.registered_with,
        )
        for pair in fx_band.PAIRS
    ),
    Check(
        name="agrural",
        stratum=agrural.STRATUM,
        series=agrural.SERIES,
        page=agrural.DEFAULT_PAGE,
        publisher=None,
        source_identity=agrural.SOURCE_IDENTITY,
        source_url=None,
        transport=None,
        # Nothing to wait for: no publisher exists, so no retry can resolve it.
        retry_cap=timedelta(0),
        run=_agrural,
    ),
    Check(
        name="magyp",
        stratum=magyp.STRATUM,
        series=magyp.SERIES,
        page=magyp.DEFAULT_PAGE,
        publisher=magyp.PUBLISHER,
        source_identity=magyp.SOURCE_IDENTITY,
        source_url=dinem.INDEX_URL,
        transport=magyp.TRANSPORT,
        # DINEM's HTML circular lags MAGyP's JSON by 40 h or more (V1 #474):
        # retried until it posts, capped at 72 h; past the circular's own due time
        # (magyp.due_by, #796) the last record reads `not checked`, never pending.
        retry_cap=timedelta(hours=72),
        run=_magyp,
        reads=("argentina/price",),
    ),
    _ams_check("ams-gulf", ams.STRATUM_GULF, ams.SERIES_GULF_LEG, ams.SOURCE_IDENTITY_GULF, ams_pdf.URL_3147,
               ams.SAME_DOCUMENT, ams.check_gulf, ("cbot/basis",)),
    _ams_check("ams-zs", ams.STRATUM_ZS, ams.SERIES_ZS_BOARD, ams.SOURCE_IDENTITY_ZS, ams_pdf.URL_3147,
               ams.INDEPENDENT, ams.check_zs, ("cbot/basis", "cbot/crush")),
    _ams_check("ams-cash", ams.STRATUM_CASH, ams.SERIES_CASH, ams.SOURCE_IDENTITY_CASH, ams_pdf.URL_3511,
               ams.INDEPENDENT, ams.check_cash, ("cbot/crush",)),
    # AL9 #648. After dce and ams-zs: it reads the leg records they just wrote.
    Check(
        name="crush",
        stratum=crush.STRATUM,
        series=f"{crush.CBOT.series} + {crush.DCE.series}",
        page=crush.CBOT.page,
        publisher=None,
        source_identity=crush.SOURCE_IDENTITY,
        source_url=None,
        transport=crush.TRANSPORT,
        # No source of its own: a retry waits only on its legs' records, so it
        # shares the DCE check's next-morning day.
        retry_cap=timedelta(hours=24),
        run=_crush,
        reads=("cbot/crush", "dalian/crush"),
        reads_records=True,
    ),
    Check(
        name="landed",
        stratum=landed.STRATUM,
        series=landed.SERIES,
        page=landed.DEFAULT_PAGE,
        publisher=None,
        source_identity=landed.SOURCE_IDENTITY,
        source_url=None,
        transport=landed.TRANSPORT,
        # Nothing to wait for: the page shows a landed total or it does not.
        retry_cap=timedelta(0),
        run=_landed,
        # The origins page's own located block, its landed waterfall (#784).
        reads=(landed.BLOCK,),
    ),
    Check(
        name="jse-mtm",
        stratum=jse_mtm.STRATUM,
        series=jse_mtm.SERIES,
        page=jse_mtm.DEFAULT_PAGE,
        publisher=jse_mtm.PUBLISHER,
        source_identity=jse_mtm.SOURCE_IDENTITY,
        # One dated file per session: a record from the check itself names the one it graded against.
        source_url=None,
        transport=jse_mtm.TRANSPORT,
        # The JSE posts each session's file around 17:00 Johannesburg; the check
        # itself calls a file overdue 24 h after that. Two days covers a next-
        # morning edition and one more run past the overdue line.
        retry_cap=timedelta(hours=48),
        run=_jse_mtm,
        reads=("south_africa/price",),
    ),
)


@dataclass(frozen=True)
class Outcome:
    check: str
    path: Path | None  # None when skipped: nothing was written
    results: tuple[str, ...]
    crashed: str | None  # the reason when the check did not run to completion
    skipped: str | None = None  # the reason when the edition predates the check
    unchecked: tuple[str, ...] = ()  # the cause of each ``not checked`` record, in order (#807)


def failed(outcomes: Sequence[Outcome]) -> bool:
    """True when a check crashed or a number went unchecked for a cause of ours: the workflow must go red.

    A number unchecked for its source's cause alone is not a failure (#807): ``source_outages``.
    """
    return any(o.crashed is not None or any(c not in record.SOURCE_CAUSES for c in o.unchecked) for o in outcomes)


def source_outages(outcomes: Sequence[Outcome]) -> dict[str, dict[str, int]]:
    """Per check, how many numbers went unchecked for each of the source's causes (#807)."""
    found: dict[str, dict[str, int]] = {}
    for o in outcomes:
        for cause in o.unchecked:
            if cause in record.SOURCE_CAUSES:
                counts = found.setdefault(o.check, {})
                counts[cause] = counts.get(cause, 0) + 1
    return found


def _stamp(now: datetime) -> str:
    return now.astimezone(timezone.utc).isoformat(timespec="seconds").replace("+00:00", "Z")


def _page_facts(edition: Path | None, page_name: str) -> tuple[str | None, str | None]:
    """The page's edition stamp and sha256 when the page exists, else (None, None)."""
    if edition is None:
        return None, None
    path = edition / page_name
    if not path.is_file():
        return None, None
    html = path.read_bytes()
    try:
        stamp: str | None = page.site_edition(BeautifulSoup(html.decode("utf-8"), "html.parser"))
    except (page.PageReadError, UnicodeDecodeError):
        stamp = None
    return stamp, hashlib.sha256(html).hexdigest()


def predates(check: Check, edition: Path) -> str | None:
    """Why ``edition`` was built before ``check`` existed, or ``None`` when the check runs on it.

    A missing page is not a start: the check runs and says ``not checked``.
    """
    if not check.reads:
        return None
    path = edition / check.page
    if not path.is_file():
        return None
    listed = page.located_blocks(BeautifulSoup(path.read_bytes().decode("utf-8"), "html.parser"))
    blocks = ", ".join(check.reads)
    if listed is None:
        return (f"edition built before {check.name} existed: {check.page} carries no {page.LOCATED_META} "
                f"manifest, so its build located none of {blocks}")
    missing = [block for block in check.reads if block not in listed]
    if missing:
        return f"edition built before {check.name} existed: its build did not locate {', '.join(missing)}"
    unregistered = [block for block in check.registered_with if block not in listed]
    if unregistered:
        return (f"edition built before {check.name} existed: its build located {blocks} but not "
                f"{', '.join(unregistered)}, which the build that registered {check.name} first listed")
    return None


def _tier_kind_version(check: Check) -> tuple[str, str | None, str]:
    try:
        tol = tolerances.load(tolerances.DEFAULT_PATH)
        block = tol.for_series(check.stratum, check.series)
    except (OSError, tolerances.ToleranceFileError) as exc:
        return "unknown (tolerance file not loaded)", None, f"not loaded: {exc}"
    kind = block.get("kind")
    # Stratum 3u's kind is "unverifiable", a result, not a comparison kind.
    return str(block["tier"]), kind if kind in record.KINDS else None, tol.stamp


def _not_checked(
    check: Check, edition: Path | None, cause: str, reason: str, *, now: datetime, ledger_edition: str | None
) -> record.Record:
    site_edition, sha256 = _page_facts(edition, check.page)
    tier, kind, version = _tier_kind_version(check)
    return record.Record(
        ledger_edition=ledger_edition, site_edition=site_edition, page=check.page, page_sha256=sha256,
        stratum=check.stratum, series=check.series, displayed_value=None, displayed_unit=None,
        observation_date=None, contract_or_window=None, fx_date=None, event_class="ordinary",
        tier=tier, kind=kind, source_identity=check.source_identity, source_url=check.source_url,
        source_vintage=None, transport=check.transport, source_value=None, source_unit=None, conversion=None,
        delta_native=None, delta_usd_mt=None, tolerance=None, threshold=None, band=None,
        tolerance_version=version, result="not checked", material=None, disposition=None,
        explanation=f"{cause}: {reason}", owner=None, issue=None, verifier=identity.verifier_identity(SCRIPT),
        verified_at=_stamp(now), publisher=check.publisher, cause=cause,
    )


def _write(records: list[record.Record], check: Check, *, out: Path, now: datetime, label: str) -> Path:
    stamp = now.astimezone(timezone.utc)
    return record.write(records, out / stamp.strftime("%Y-%m-%d"), f"{stamp:%Y%m%dT%H%M%S%fZ}-{check.name}-{label}")


def _outcome(check: Check, path: Path, records: list[record.Record], crashed: str | None) -> Outcome:
    unchecked = [r.cause for r in records if r.result == "not checked"]
    if None in unchecked:  # record.write refuses these first; never read a gap as one of ours or the source's
        raise record.RecordError(f"{check.name}: a not checked record without its cause")
    return Outcome(check=check.name, path=path, results=tuple(r.result for r in records), crashed=crashed,
                   unchecked=tuple(c for c in unchecked if c is not None))


def run(
    edition: Path,
    *,
    out: Path,
    now: datetime,
    label: str,
    checks: Sequence[Check] = CHECKS,
    ledger_edition: str | None = None,
    sources: ams_archive.Sources | None = None,
    records: Sequence[Path] = (),
) -> list[Outcome]:
    """Run each check on ``edition``; a check that raises leaves a ``not checked`` record.

    A check the edition predates is skipped: no record, and the outcome says why.

    ``sources``: the transcript roots handed to every check that ``reads_sources``.
    ``records``: further records roots, after ``out``, for every check that ``reads_records``.
    """
    outcomes = []
    # AL12 #652: what each series' newest earlier session displayed, from the records already written.
    prior = events.Prior((out, *records), now.astimezone(timezone.utc).date())
    for check in checks:
        crashed: str | None = None
        try:
            skipped = predates(check, edition)
            if skipped is not None:
                outcomes.append(Outcome(check=check.name, path=None, results=(), crashed=None, skipped=skipped))
                continue
            extra: dict[str, object] = {}
            if check.reads_sources:
                extra["sources"] = sources
            if check.reads_records:
                extra["records"] = (out, *records)
            written = events.tag(check.run(edition, now, ledger_edition, **extra), prior)
            path = _write(written, check, out=out, now=now, label=label)
        except Exception as exc:  # noqa: BLE001 — any crash becomes a stated record, never a gap
            crashed = "".join(traceback.format_exception_only(type(exc), exc)).strip()
            written = [_not_checked(check, edition, "verifier crashed", crashed, now=now,
                                    ledger_edition=ledger_edition)]
            path = _write(written, check, out=out, now=now, label=label)
        outcomes.append(_outcome(check, path, written, crashed))
    return outcomes


def unavailable(
    reason: str,
    *,
    out: Path,
    now: datetime,
    label: str,
    checks: Sequence[Check] = CHECKS,
    ledger_edition: str | None = None,
) -> list[Outcome]:
    """An edition that cannot be read at all: one ``not checked`` record per check."""
    outcomes = []
    for check in checks:
        records = [_not_checked(check, None, "edition unavailable", reason, now=now, ledger_edition=ledger_edition)]
        outcomes.append(_outcome(check, _write(records, check, out=out, now=now, label=label), records, None))
    return outcomes


def by_name(names: Sequence[str]) -> list[Check]:
    known = {check.name: check for check in CHECKS}
    unknown = [name for name in names if name not in known]
    if unknown:
        raise KeyError(f"unknown checks {unknown}; registered: {sorted(known)}")
    return [known[name] for name in names]


def main(argv: Sequence[str] | None = None, *, now: datetime | None = None) -> int:
    parser = argparse.ArgumentParser(prog="python -m verify census", description=__doc__.splitlines()[0])
    parser.add_argument("--edition", type=Path, required=True, help="root of a built site (e.g. docs/)")
    parser.add_argument("--check", action="append", default=None, help="run only this check (repeatable)")
    parser.add_argument("--out", type=Path, default=DEFAULT_OUT, help=f"records directory (default {DEFAULT_OUT})")
    parser.add_argument("--ledger-edition", default=None, help="L-YYYY-MM-DD-n, when this census is the weekly edition")
    parser.add_argument("--label", default="local", help="appended to each records file name")
    parser.add_argument("--sources", type=Path, default=None,
                        help="transcripts root (verification/sources): read, and new issues written there")
    args = parser.parse_args(argv)
    try:
        checks = by_name(args.check) if args.check else list(CHECKS)
    except KeyError as exc:
        print(f"verify census: {exc.args[0]}", file=sys.stderr)
        return 2
    outcomes = run(args.edition, out=args.out, now=now or datetime.now(timezone.utc), label=args.label,
                   checks=checks, ledger_edition=args.ledger_edition,
                   sources=ams_archive.Sources(read=(args.sources,), write=args.sources) if args.sources else None)
    for outcome in outcomes:
        if outcome.skipped is not None:
            print(f"{outcome.check}: skipped · {outcome.skipped}")
            continue
        counts = {result: outcome.results.count(result) for result in dict.fromkeys(outcome.results)}
        crashed = f" · crashed: {outcome.crashed}" if outcome.crashed else ""
        print(f"{outcome.check}: {counts}{crashed} → {outcome.path}")
    for check, causes in source_outages(outcomes).items():
        print(f"{check}: source outage, not ours · " + ", ".join(f"{n} not checked ({c})" for c, n in causes.items()))
    return 1 if failed(outcomes) else 0
