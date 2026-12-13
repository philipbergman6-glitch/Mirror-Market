"""Replay of the known CNY FX-boundary sessions (AL12 #652, spec #639 story 39).

A DCE session on a day the ECB fixed nothing has no same-date CNY rate. A1
then strikes its USD figures at the newest earlier fix, labels them "struck at
FX D (Nd prior)", and refuses a fix more than ``fx_date_max_prior_days`` old.
Three such sessions are known in the 12 months before the regime started
(:data:`SESSIONS`). This check replays each one.

**What it checks from the ECB's own full-history document** (always):

* the session really is a boundary: the document carries no USD/CNY fix for it;
* which fix A1 must fall back to, how many days prior, and that it is inside
  the cap. That fixes the date and the day count the page's caption must state.

**What it checks from a page** (only when handed an edition that displays a
DCE print dated the session, ``--edition``): each such leg's caption against
the one required, and the cap.

**What it cannot check without such an edition**: the caption itself. No
edition that displayed these sessions exists to read (the repo's first commit
is 2026-02-14, after two of them; Pages artifacts are kept 4 days), and
``data/history/`` holds neither DCE prices nor FX rates to rebuild one from.
The record then reads ``not checked`` and says exactly this: the facts above
are stated, the caption is not graded, and nothing is invented (invariant 2).

Owner decision 2026-12-09 (#652): no replay record is committed and no workflow
runs this. The live census tags and checks the next boundary (2026-12-25)
when it happens; this stays a tool to run by hand.

Run it::

    python -m verify fx-replay                       # the three sessions, live ECB history
    python -m verify fx-replay --session 2026-04-03 --edition DIR --ecb-xml saved.xml
"""

from __future__ import annotations

import argparse
import hashlib
import sys
from collections.abc import Sequence
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from typing import Any

from bs4 import BeautifulSoup

from verify import ecb, fx_band, identity, page, record, tolerances

SCRIPT = "verify/fx_replay.py"
STRATUM = "6"
SERIES = "CNY/USD"
FOREIGN = "CNY"
PUBLISHER = "ecb"
DEFAULT_PAGE = "markets/dalian.html"
DEFAULT_OUT = Path("verification/records")
TRANSPORT = "independent document"
# V4-V6 proposals §3.4 (PR #619): the CNY boundary sessions observed in the 12 months to 2026-11.
SESSIONS = ("2025-12-25", "2025-12-26", "2026-04-03")
SOURCE_IDENTITY = (f"{ecb.IDENTITY} (full history): the newest USD and CNY fix before the session, the rate A1 "
                   "falls back to")
NO_EDITION = ("no edition that displayed a DCE print dated {day} can be read: the repo's first commit is "
              "2026-02-14, Pages artifacts are kept 4 days, and data/history/ holds no DCE price or FX rate to "
              "rebuild one from")
# How far back the newest earlier fix is looked for: past the cap, to say how old it is.
_SEARCH_DAYS = 14


class SetupError(RuntimeError):
    """Nothing can be graded: the run itself is misconfigured (exit 2, no record)."""


def required_caption(prior: date, gap: int) -> str:
    return f"struck at FX {prior.isoformat()} ({gap}d prior)"


def _prior_fix(rates: ecb.ReferenceRates, day: date) -> tuple[date, float] | None:
    for back in range(1, _SEARCH_DAYS + 1):
        legs = rates.by_date.get(day - timedelta(days=back), {})
        if "USD" in legs and FOREIGN in legs:
            return day - timedelta(days=back), legs["USD"] / legs[FOREIGN]
    return None


def _session_legs(html: str, session: date) -> list[tuple[str, fx_band.LegDate, str | None]]:
    """Block 01's located legs dated the session: label, dates, and the caption as shown."""
    soup = BeautifulSoup(html, "html.parser")
    section = soup.select_one("section#block-price")
    if section is None:
        raise page.PageReadError("the page has no block-price section")
    dates = fx_band._read_leg_dates(BeautifulSoup(str(section), "html.parser"))
    found = []
    for label, when in dates.items():
        if when.price_date == session:
            shown = required_caption(when.struck[0], when.struck[1]) if when.struck else None
            found.append((label, when, shown))
    return found


def check(
    session: str,
    *,
    ecb_document: bytes | None,
    ecb_url: str,
    tolerances_path: Path,
    now: datetime,
    edition: Path | None = None,
    page_name: str = DEFAULT_PAGE,
    ledger_edition: str | None = None,
) -> list[record.Record]:
    """Replay one FX-boundary session; with ``edition``, grade the caption its Dalian page shows."""
    try:
        day = date.fromisoformat(session)
    except ValueError as exc:
        raise SetupError(f"session {session!r} is not a date") from exc
    try:
        tol = tolerances.load(tolerances_path)
        block = tol.for_series(STRATUM, SERIES)
    except (OSError, tolerances.ToleranceFileError) as exc:
        raise SetupError(f"tolerance file: {exc}") from exc
    cap = block.get("fx_date_max_prior_days")
    if not isinstance(cap, int) or isinstance(cap, bool) or cap < 0:
        raise SetupError(f"stratum {STRATUM}: fx_date_max_prior_days {cap!r} is not a day count")
    try:
        verifier = identity.verifier_identity(SCRIPT)
    except identity.IdentityError as exc:
        raise SetupError(str(exc)) from exc

    html: bytes | None = None
    if edition is not None:
        path = edition / page_name
        if not path.is_file():
            raise SetupError(f"{path} is not a file: point --edition at a built site")
        html = path.read_bytes()
    site_edition: str | None = None
    if html is not None:
        try:
            site_edition = page.site_edition(BeautifulSoup(html.decode("utf-8"), "html.parser"))
        except (page.PageReadError, UnicodeDecodeError):
            site_edition = None

    def say(**fields: Any) -> record.Record:
        defaults: dict[str, Any] = {
            "ledger_edition": ledger_edition, "site_edition": site_edition, "page": page_name,
            "page_sha256": hashlib.sha256(html).hexdigest() if html is not None else None,
            "stratum": STRATUM, "series": SERIES, "displayed_value": None, "displayed_unit": None,
            "observation_date": session, "contract_or_window": None, "fx_date": None,
            "event_class": "fx_boundary", "tier": block["tier"], "kind": block["kind"],
            "source_identity": SOURCE_IDENTITY, "source_url": ecb_url, "source_vintage": None,
            "transport": TRANSPORT, "source_value": None, "source_unit": None, "conversion": None,
            "delta_native": None, "delta_usd_mt": None,
            "tolerance": f"identity (A1): FX date = the newest ECB fix before the price date, labelled, at most "
                         f"{cap} days old",
            "threshold": None, "band": None, "tolerance_version": tol.stamp, "result": "not checked",
            "material": None, "disposition": None, "explanation": None, "owner": None, "issue": None,
            "verifier": verifier,
            "verified_at": now.astimezone(timezone.utc).isoformat(timespec="seconds").replace("+00:00", "Z"),
            "publisher": PUBLISHER, "cause": None,
        }
        defaults.update(fields)
        return record.Record(**defaults)

    lead = f"FX-boundary replay of {session}"
    try:
        rates = ecb.parse(ecb_document if ecb_document is not None else ecb.fetch(ecb_url))
    except ecb.SourceUnavailable as exc:
        return [say(cause="source down", explanation=f"{lead}: source down: {exc}")]
    except ecb.EcbDocumentError as exc:
        return [say(cause="source unreadable", explanation=f"{lead}: source unreadable: {exc}")]
    if not rates.first <= day <= rates.last:
        return [say(cause="source has no figure",
                    explanation=f"{lead}: the ECB document covers {rates.first}..{rates.last}, not {session}")]
    own = rates.by_date.get(day, {})
    if "USD" in own and FOREIGN in own:
        return [say(result="nothing to verify", event_class="ordinary", fx_date=session,
                    explanation=f"{lead}: the ECB document carries a USD/{FOREIGN} fix for {session}, so the "
                                "session is not an FX-date boundary and no prior-close fallback applies")]
    prior = _prior_fix(rates, day)
    if prior is None:
        return [say(cause="source has no figure",
                    explanation=f"{lead}: the ECB document carries no USD/{FOREIGN} fix for {session} nor for "
                                f"the {_SEARCH_DAYS} days before it")]
    prior_day, cross = prior
    gap = (day - prior_day).days
    inside = gap <= cap
    wanted = required_caption(prior_day, gap)
    rule = (f"A1 requires every DCE print dated {session} to read '{wanted}'" if inside else
            f"A1 refuses a prior close {gap} days old (cap {cap}): the USD figure must be withheld with its reason")
    facts = (f"{lead}: checked against the ECB document: it carries no USD/{FOREIGN} fix for {session}; its "
             f"newest earlier fix is {prior_day} ({gap}d prior, {'inside' if inside else 'beyond'} the {cap}-day "
             f"cap), so {rule}")
    known: dict[str, Any] = {
        "fx_date": prior_day.isoformat(), "source_value": round(cross, 8), "source_unit": f"USD per {FOREIGN}",
        "source_vintage": f"reference date {prior_day}; {ecb.VINTAGE_NOTE}",
        "conversion": f"ECB USD {rates.by_date[prior_day]['USD']:g} ÷ {FOREIGN} "
                      f"{rates.by_date[prior_day][FOREIGN]:g} per EUR ({prior_day})",
    }
    if html is None:
        why = NO_EDITION.format(day=session) if session in SESSIONS else "no edition was handed to the replay"
        # #807: no edition displaying the session can be read: ours, never the ECB's.
        return [say(**known, cause="edition unavailable",
                    explanation=f"{facts}. Not checked: the caption itself, because {why}")]
    try:
        legs = _session_legs(html.decode("utf-8"), day)
    except (page.PageReadError, UnicodeDecodeError, ValueError) as exc:
        return [say(**known, cause="page unreadable",
                    explanation=f"{facts}. Not checked: the page could not be read: {exc}")]
    if not legs:
        return [say(**known, cause="edition unavailable",
                    explanation=f"{facts}. Not checked: the edition's {page_name} displays no DCE print "
                                f"dated {session}")]
    rows = []
    for label, when, shown in legs:
        fields = {**known, "contract_or_window": f"leg {label}", "displayed_value": shown}
        if when.withheld:
            if inside:
                rows.append(say(**fields, result="metadata fail", material=True, disposition="unexplained",
                                explanation=f"{facts}. {label} withholds its USD figure although a fix inside "
                                            "the cap exists"))
            else:
                rows.append(say(**fields, result="pass", material=False,
                                explanation=f"{facts}. {label} withholds its USD figure, as A1 requires"))
        elif shown is None:
            rows.append(say(**fields, result="metadata fail", material=True, disposition="unexplained",
                            explanation=f"{facts}. {label} is dated {session} and carries no prior-close label"))
        elif shown != wanted or not inside:
            why = (f"{label} reads '{shown}', not '{wanted}'" if inside else
                   f"{label} reads '{shown}', a prior close beyond the {cap}-day cap")
            rows.append(say(**fields, result="metadata fail", material=True, disposition="unexplained",
                            explanation=f"{facts}. {why}"))
        else:
            rows.append(say(**fields, result="pass", material=False,
                            explanation=f"{facts}. {label} reads '{shown}': the caption and the cap hold"))
    return rows


def main(argv: Sequence[str] | None = None, *, now: datetime | None = None) -> int:
    parser = argparse.ArgumentParser(prog="python -m verify fx-replay", description=__doc__.splitlines()[0])
    parser.add_argument("--session", action="append", default=None,
                        help=f"a session to replay (repeatable; default {', '.join(SESSIONS)})")
    parser.add_argument("--edition", type=Path, default=None,
                        help="root of a built site whose Dalian page displays the session")
    source = parser.add_mutually_exclusive_group()
    source.add_argument("--ecb-xml", type=Path, help="a saved eurofxref-hist XML instead of the live document")
    source.add_argument("--ecb-url", default=ecb.HIST_URL, help="the ECB document to fetch")
    parser.add_argument("--out", type=Path, default=DEFAULT_OUT, help=f"records directory (default {DEFAULT_OUT})")
    parser.add_argument("--tolerances", type=Path, default=tolerances.DEFAULT_PATH)
    parser.add_argument("--label", default="local", help="appended to the records file name")
    args = parser.parse_args(argv)
    now = now or datetime.now(timezone.utc)
    try:
        document = args.ecb_xml.read_bytes() if args.ecb_xml else ecb.fetch(args.ecb_url)
    except ecb.SourceUnavailable:
        document = None  # each session's record says so
    except OSError as exc:
        print(f"verify fx-replay: {exc}", file=sys.stderr)
        return 2
    url = f"saved copy: {args.ecb_xml.name}" if args.ecb_xml else args.ecb_url
    try:
        rows = [row for session in (args.session or SESSIONS)
                for row in check(session, ecb_document=document, ecb_url=url, tolerances_path=args.tolerances,
                                 now=now, edition=args.edition)]
    except SetupError as exc:
        print(f"verify fx-replay: {exc}", file=sys.stderr)
        return 2
    stamp = now.astimezone(timezone.utc)
    path = record.write(rows, args.out / stamp.strftime("%Y-%m-%d"),
                        f"{stamp:%Y%m%dT%H%M%S%fZ}-fx-replay-{args.label}")
    for row in record.read(path):
        print(f"{row['result']:<17} {row['observation_date']} {row['contract_or_window'] or '':<26} "
              f"{row['displayed_value'] or '—'} · {row['explanation']}")
    print(f"wrote {path}")
    return 1 if any(r.result == "not checked" for r in rows) else 0
