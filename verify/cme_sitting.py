"""Stratum 1: the weekly human CME sitting (AL11 #651, spec #639).

A person reads the CME Daily Bulletin (Final) in a browser, T+1 after 10:00
CT, once a week. This aid is the form for that sitting, not a checker of its
own: it reads every displayed ZS/ZL/ZM named-contract close of one session from
the edition's CBOT page, asks the person for the bulletin's value of each
contract, grades each close **exact at 0 ticks plus display and conversion
rounding** (``tolerances.json`` stratum 1; never widened, owner #477), and
writes one human record per displayed close, verifier ``human (<initials>)``.

What it never does:

* **fetch CME's site.** CME's terms forbid scripted reads (V2, owner #477);
  the bulletin is read by a person. ``tests/test_verify_no_cme_fetch.py``
  holds the verifier and the product to it.
* **commit or push.** It writes the record file; the person opens a reviewed
  PR into ``verification/records/`` (spec #639: human records arrive through
  a reviewed PR, never ``data/history/``).
* **round a typed value onto the tick grid.** A value off the grid is a
  misread and is asked again.

The closes it reads, all inside located blocks (``cbot/crush``,
``cbot/basis``): the crush's named legs, the Gulf basis's board leg, and the
AMS 3511 cash panel's board closes. One sitting reads one session (spec #639:
"each sitting covers every displayed ZS/ZL/ZM named month for one session"):
by default the newest the page shows. Closes of another session are named
and left without a record: the bulletin read that day is not theirs.

Editions built before #627 merged (a CBOT bar could be captured before it was
final) are **pre-final captures, cause ours** (owner, spec #639): event class
``pre_final_capture``, result ``discrepancy``, disposition ``explained``, and
material only where the delta also exceeds the economic threshold. Never a
pass, whatever the delta.

Run it (one command; ``--dry-run`` lists what it would ask and writes nothing)::

    python -m verify cme-sitting --initials PB
"""

from __future__ import annotations

import argparse
import hashlib
import re
import sys
import urllib.error
import urllib.request
from collections.abc import Callable, Sequence
from dataclasses import dataclass, field
from datetime import date, datetime, time, timedelta, timezone
from pathlib import Path
from typing import Any
from zoneinfo import ZoneInfo

from bs4 import BeautifulSoup, Tag

from verify import ams_page, record, tolerances
from verify.grade import Impact, grade_exact
from verify.page import PageReadError, site_edition, visible_text
from verify.units import BU_PER_MT_SOYBEANS, LB_PER_MT, MT_PER_SHORT_TON

STRATUM = "1"
PUBLISHER = "cme_bulletin"
PAGE = "markets/cbot.html"
# The edition the reader sees: this project's own published page, never CME's.
DEFAULT_PAGE_URL = "https://philipbergman6-glitch.github.io/Mirror-Market/markets/cbot.html"
DEFAULT_OUT = Path("verification/records")

# #627 (#622): a Yahoo futures bar is final only at 00:00 New York D+1. Its
# merge commit 1675f930 landed on main at this instant; an edition stamped
# before it may show a bar captured before it was final.
FINAL_CAPTURE_FIX = datetime(2026, 11, 26, 11, 49, 2, tzinfo=timezone.utc)
FINAL_CAPTURE_FIX_COMMIT = "1675f930"

CHICAGO = ZoneInfo("America/Chicago")
# Spec #639: the Daily Bulletin (Final) is read T+1 after 10:00 CT.
BULLETIN_FINAL_AT = time(10, 0)
# The residue the product's rounded unit constants allow (2 x 10^-6 relative,
# tests/test_verify_units_tripwire.py): the conversion part of the tolerance.
CONVERSION_RESIDUE = 2e-6

SERIES_CRUSH_LEG = "CBOT crush {role} leg"
SERIES_CRUSH_UNREAD = "CBOT crush legs"
SERIES_BOARD_LEG = "CBOT basis board leg"
SERIES_CASH_BOARD = "CBOT cash panel board close"
SOURCE_IDENTITY = (
    "CME Group Daily Bulletin (Final), trade date {session}: read by a person in a browser and typed into the "
    "sitting aid (verify/cme_sitting.py); the verifier never fetches CME's site"
)

_CONTRACT = re.compile(r"^Z[SLM][FGHJKMNQUVXZ]\d{2}$")
_BOARD_CELL = re.compile(r"(Z[SLM][FGHJKMNQUVXZ]\d{2}) (\$[\d,]+(?:\.\d+)?)")
# What else a board cell may show: a contract with no close ("ZMZ26 n/a"), the
# separator, or the blank dash. Anything left over is a cell the aid misread.
_BOARD_CELL_REST = re.compile(r"Z[SLM][FGHJKMNQUVXZ]\d{2} n/a|·|—")
_STRIKE_SESSION = re.compile(r"\bBoard legs are CBOT closes of (\d{4}-\d{2}-\d{2})\b")
_EIGHTHS = re.compile(r"^(\d+)'([0-7])$")
_DECIMAL = re.compile(r"^\d+(?:\.\d+)?$")


class SetupError(RuntimeError):
    """Nothing can be graded: no sitting is possible on this page, session or clock (exit 2, no record)."""


class TypedValueError(ValueError):
    """What the person typed is not a bulletin value of that contract."""


@dataclass(frozen=True)
class Root:
    """One CBOT soy contract root: its product, the bulletin's unit and tick, and the conversion."""

    name: str
    product: str          # the tolerance file's product key
    unit: str
    tick: float
    example: str
    per_unit_usd_mt: float  # USD/MT per one bulletin unit

    def usd_mt(self, value: float) -> float:
        return value * self.per_unit_usd_mt

    @property
    def tick_usd_mt(self) -> float:
        return self.usd_mt(self.tick)

    def conversion(self, contract: str, value: float) -> str:
        if self.unit == "¢/bu":
            how = f"÷ 100 × {BU_PER_MT_SOYBEANS:.5f} bu/MT"
        elif self.unit == "¢/lb":
            how = f"÷ 100 × {LB_PER_MT:.5f} lb/MT"
        else:
            how = f"÷ {MT_PER_SHORT_TON:.8f} MT/st"
        return f"CME Daily Bulletin {contract} {value:g} {self.unit} {how} = {self.usd_mt(value):.4f} USD/MT"


ROOTS: dict[str, Root] = {
    "ZS": Root("soybeans", "bean", "¢/bu", 0.25, "1254'6 or 1254.75", BU_PER_MT_SOYBEANS / 100),
    "ZL": Root("soybean oil", "oil", "¢/lb", 0.01, "57.37", LB_PER_MT / 100),
    "ZM": Root("soybean meal", "meal", "USD/st", 0.1, "353.4", 1 / MT_PER_SHORT_TON),
}


def root_of(contract: str) -> Root:
    if not _CONTRACT.match(contract):
        raise PageReadError(f"{contract!r} is not a named ZS/ZL/ZM contract")
    return ROOTS[contract[:2]]


def parse_typed(contract: str, text: str) -> float:
    """A bulletin value as typed: on the contract's tick grid, or refused (never rounded onto it)."""
    root = root_of(contract)
    cleaned = text.strip().replace(",", "")
    eighths = _EIGHTHS.match(cleaned)
    if eighths and root.unit == "¢/bu":
        value = int(eighths.group(1)) + int(eighths.group(2)) / 8
    elif _DECIMAL.match(cleaned):
        value = float(cleaned)
    else:
        raise TypedValueError(f"{text!r} is not a {root.unit} value (e.g. {root.example})")
    steps = value / root.tick
    if abs(steps - round(steps)) > 1e-6:
        raise TypedValueError(f"{text!r} is off the {contract} tick grid ({root.tick:g} {root.unit})")
    return value


def final_after(session: str) -> datetime:
    """When the Daily Bulletin (Final) for ``session`` is out: the next weekday, 10:00 CT (UTC).

    Weekdays only: an exchange holiday makes the real Final later, which the
    person reading the bulletin's own "Final" label sees.
    """
    day = date.fromisoformat(session)
    if day.weekday() > 4:
        raise SetupError(f"session {session} is a weekend day")
    nxt = day + timedelta(days=3 if day.weekday() == 4 else 1)
    return datetime.combine(nxt, BULLETIN_FINAL_AT, CHICAGO).astimezone(timezone.utc)


# ---------------------------------------------------------------------------
# Reading the page
# ---------------------------------------------------------------------------
@dataclass(frozen=True)
class Close:
    """One displayed named-contract close, as printed."""

    series: str
    contract: str
    shown: ams_page.Shown
    session: str


def _crush(html: str) -> tuple[list[Close], list[tuple[str, str]]]:
    try:
        crush = ams_page.read_crush(html)
    except PageReadError as exc:
        return [], [(SERIES_CRUSH_UNREAD, f"crush block: {exc}")]
    closes = []
    if crush.legs:
        assert crush.observation_date is not None  # read_crush refuses named legs with no session
        closes = [Close(SERIES_CRUSH_LEG.format(role=leg.name), leg.contract, leg.shown, crush.observation_date)
                  for leg in crush.legs]
    unread: list[tuple[str, str]] = []
    try:
        closes += _cash_board(html)
    except PageReadError as exc:
        unread.append((SERIES_CASH_BOARD, f"cash panel: {exc}"))
    return closes, unread


def _cash_board(html: str) -> list[Close]:
    """The cash panel's board closes, on the one session its caption names."""
    soup = BeautifulSoup(html, "html.parser")
    rows = soup.select('section#block-crush [data-verify-figure="cash-ask"]')
    found: list[tuple[str, str]] = []
    for row in rows:
        cells = row.find_all("td", recursive=False)
        if len(cells) != 7:
            raise PageReadError(f"a cash row shows {len(cells)} cells, expected 7")
        text = visible_text(cells[5])
        if _BOARD_CELL_REST.sub("", _BOARD_CELL.sub("", text)).strip():
            raise PageReadError(f"a board cell reads {text!r}, not '<contract> $<close>' or '<contract> n/a'")
        found += _BOARD_CELL.findall(text)
    if not found:
        return []
    panel = rows[0].find_parent(class_="cash-leg")
    sessions = set(_STRIKE_SESSION.findall(visible_text(panel))) if isinstance(panel, Tag) else set()
    if len(sessions) != 1:
        raise PageReadError(f"the cash panel shows board closes but names {len(sessions)} sessions for them "
                            "('Board legs are CBOT closes of …'), expected one")
    (session,) = sessions
    return [Close(SERIES_CASH_BOARD, contract, ams_page.number(text, "USD/MT"), session)
            for contract, text in found]


def _board_leg(html: str) -> tuple[list[Close], list[tuple[str, str]]]:
    soup = BeautifulSoup(html, "html.parser")
    section = soup.select_one("section#block-basis")
    if section is None:
        return [], [(SERIES_BOARD_LEG, "the page has no block-basis section")]
    if section.select_one('[data-verify-figure="board-leg"]') is None:
        if isinstance(section.find(class_="empty-state", recursive=False), Tag):
            return [], []  # nothing displayed: the block is withheld on this edition
        return [], [(SERIES_BOARD_LEG, "the basis block shows neither a located board leg nor its empty state")]
    try:
        basis = ams_page.read_basis(html)
    except PageReadError as exc:
        return [], [(SERIES_BOARD_LEG, f"basis block: {exc}")]
    if basis.board_contract is None:
        return [], []  # a continuous board leg is no named-contract close
    return [Close(SERIES_BOARD_LEG, basis.board_contract, basis.board, basis.observation_date)], []


def read_closes(html: str) -> tuple[list[Close], list[tuple[str, str]]]:
    """Every displayed named close on the page, and (series, why) for each block that could not be read."""
    crush, crush_unread = _crush(html)
    board, board_unread = _board_leg(html)
    closes, seen = [], set()
    for close in crush + board:
        root_of(close.contract)
        key = (close.series, close.contract, close.shown.text, close.session)
        if key not in seen:  # the cash panel repeats one board close on every row it quotes over
            seen.add(key)
            closes.append(close)
    return closes, crush_unread + board_unread


# ---------------------------------------------------------------------------
# The sitting
# ---------------------------------------------------------------------------
@dataclass(frozen=True)
class Sitting:
    page_sha256: str
    site_edition: str
    session: str | None        # None when the page shows no named close at all
    closes: tuple[Close, ...]  # this session's
    elsewhere: tuple[Close, ...]  # displayed for another session: not this sitting's
    unread: tuple[tuple[str, str], ...]
    contracts: tuple[str, ...] = field(default=())  # asked once each, in page order

    @property
    def pre_final(self) -> bool:
        return _instant(self.site_edition) < FINAL_CAPTURE_FIX


def _instant(stamp: str) -> datetime:
    moment = datetime.fromisoformat(stamp.replace("Z", "+00:00"))
    if moment.tzinfo is None:
        raise SetupError(f"the edition stamp {stamp!r} carries no time zone")
    return moment


def prepare(raw: bytes, *, session: str | None) -> Sitting:
    """What a sitting on this page asks for. Raises ``SetupError`` when no sitting is possible."""
    try:
        html = raw.decode("utf-8")
    except UnicodeDecodeError as exc:
        raise SetupError(f"the page is not UTF-8: {exc}") from exc
    try:
        stamp = site_edition(BeautifulSoup(html, "html.parser"))
    except PageReadError as exc:
        raise SetupError(f"{exc}: a sitting must name the edition it read") from exc
    _instant(stamp)
    try:
        closes, unread = read_closes(html)
    except PageReadError as exc:
        raise SetupError(f"the page could not be read: {exc}") from exc
    sessions = sorted({close.session for close in closes})
    if session is None:
        session = sessions[-1] if sessions else None
    elif session not in sessions:
        raise SetupError(f"the page shows no named close for session {session} (it shows {sessions or 'none'})")
    mine = tuple(c for c in closes if c.session == session)
    return Sitting(
        page_sha256=hashlib.sha256(raw).hexdigest(), site_edition=stamp, session=session, closes=mine,
        elsewhere=tuple(c for c in closes if c.session != session), unread=tuple(unread),
        contracts=tuple(dict.fromkeys(c.contract for c in mine)),
    )


Ask = Callable[[str], str]


def prompt_for(contract: str) -> str:
    root = root_of(contract)
    return (f"{contract} ({root.name}) settle in {root.unit}, tick {root.tick:g} (e.g. {root.example}; "
            "'skip <reason>' if not read): ")


def collect(sitting: Sitting, ask: Ask, *, tell: Callable[[str], None] = print) -> dict[str, float | str]:
    """The person's value for each contract, or the reason it was not read. Off-grid input is asked again."""
    typed: dict[str, float | str] = {}
    for contract in sitting.contracts:
        while True:
            answer = ask(prompt_for(contract)).strip()
            if answer.lower().startswith("skip"):
                typed[contract] = answer[4:].strip() or "skipped"
                break
            try:
                typed[contract] = parse_typed(contract, answer)
                break
            except TypedValueError as exc:
                tell(f"  {exc}: type it again")
    return typed


def grade(sitting: Sitting, typed: dict[str, float | str], *, initials: str, now: datetime,
          tolerances_path: Path = tolerances.DEFAULT_PATH, ledger_edition: str | None = None) -> list[record.Record]:
    """One record per displayed close of the session (and per unread block)."""
    tol = tolerances.load(tolerances_path)
    block = tol.stratum(STRATUM)
    native = block["native_tolerance"]
    if block["kind"] != "exact" or native.get("unit") != "ticks" or native.get("value") != 0:
        raise SetupError(f"tolerance file grades stratum 1 as {block['kind']!r} at {native!r}; this aid "
                         "grades exact at 0 ticks only")
    verified_at = now.astimezone(timezone.utc).isoformat(timespec="seconds").replace("+00:00", "Z")
    event = "pre_final_capture" if sitting.pre_final else "ordinary"

    def make(**fields: Any) -> record.Record:
        session = fields.get("observation_date") or sitting.session
        base: dict[str, Any] = {
            "ledger_edition": ledger_edition, "site_edition": sitting.site_edition, "page": PAGE,
            "page_sha256": sitting.page_sha256, "stratum": STRATUM, "series": None, "displayed_value": None,
            "displayed_unit": None, "observation_date": None, "contract_or_window": None, "fx_date": None,
            "event_class": event, "tier": block["tier"], "kind": block["kind"],
            "source_identity": SOURCE_IDENTITY.format(session=session or "none (no session to read)"),
            "source_url": None,
            "source_vintage": None if session is None else (
                f"Final bulletin for trade date {session}, read {verified_at}; "
                "publication time unknown (the person reads the bulletin, not its posting time)"),
            "transport": "independent document", "source_value": None, "source_unit": None, "conversion": None,
            "delta_native": None, "delta_usd_mt": None, "tolerance": None, "threshold": None, "band": None,
            "tolerance_version": tol.stamp, "result": "not checked", "material": None, "disposition": None,
            "explanation": None, "owner": None, "issue": None, "verifier": f"human ({initials})",
            "verified_at": verified_at, "publisher": PUBLISHER,
        }
        base.update(fields)
        return record.Record(**base)

    records = [make(series=series, result="not checked", explanation=f"page could not be read: {why}")
               for series, why in sitting.unread]
    if not sitting.closes and not records:
        return [make(series=SERIES_CRUSH_UNREAD, result="nothing to verify",
                     explanation="the page shows no named ZS/ZL/ZM close")]
    for close in sitting.closes:
        root = root_of(close.contract)
        shown = {"series": close.series, "displayed_value": close.shown.text, "displayed_unit": close.shown.unit,
                 "observation_date": close.session, "contract_or_window": close.contract}
        answer = typed[close.contract]
        if isinstance(answer, str):
            records.append(make(**shown, result="not checked", explanation=f"not read at the sitting: {answer}"))
            continue
        records.append(_graded(make, shown, close, root, answer, tol, block, pre_final=sitting.pre_final,
                               edition=sitting.site_edition))
    return records


def _graded(make: Callable[..., record.Record], shown: dict[str, Any], close: Close, root: Root, value: float,
            tol: tolerances.Tolerances, block: dict[str, Any], *, pre_final: bool, edition: str) -> record.Record:
    source_usd = root.usd_mt(value)
    tick_usd = root.tick_usd_mt
    delta_usd = close.shown.value - source_usd
    delta_ticks = delta_usd / tick_usd
    residue = abs(source_usd) * CONVERSION_RESIDUE
    allowance = tol.native_allowance(block, close.shown.decimals, conversion=residue / tick_usd,
                                     display_scale=1 / tick_usd)
    threshold = tol.threshold_usd_mt(block, root.product)
    verdict = grade_exact(delta_ticks, allowance, [Impact(leg=f"{close.contract} close", delta_usd_mt=delta_usd,
                                                          threshold_usd_mt=threshold)])
    fields: dict[str, Any] = {
        **shown, "source_value": value, "source_unit": root.unit, "conversion": root.conversion(close.contract, value),
        "delta_native": round(delta_ticks, 6), "delta_usd_mt": round(delta_usd, 4),
        "tolerance": (f"±{allowance:.4g} ticks of {root.tick:g} {root.unit} (0 ticks, plus display and conversion "
                      f"rounding: {close.shown.decimals} dp display = ±{0.5 * 10 ** -close.shown.decimals:g} USD/MT, "
                      f"conversion residue {residue:.2g} USD/MT)"),
        "threshold": threshold,
    }
    said = f"Δ {delta_ticks:+.3f} ticks ({delta_usd:+.4f} USD/MT)"
    where = "above" if verdict.material else "within"
    if pre_final:
        return make(**fields, result="discrepancy", material=verdict.material, disposition="explained",
                    explanation=(f"pre-final capture, cause ours: edition {edition} was built before #627 (merge "
                                 f"{FINAL_CAPTURE_FIX_COMMIT}, {FINAL_CAPTURE_FIX:%Y-%m-%d %H:%M} UTC) made a CBOT "
                                 f"bar final only at 00:00 New York D+1; never counted as a pass; {said}, "
                                 f"{where} the economic threshold"))
    if verdict.result == "pass":
        return make(**fields, result="pass", material=False)
    return make(**fields, result="discrepancy", material=verdict.material, disposition="unexplained",
                explanation=(f"outside 0 ticks plus display and conversion rounding: {said}; "
                             f"{where} the economic threshold"))


def sit(raw: bytes, *, ask: Ask, initials: str, now: datetime, session: str | None,
        tolerances_path: Path = tolerances.DEFAULT_PATH, ledger_edition: str | None = None,
        tell: Callable[[str], None] = print) -> list[record.Record]:
    """A whole sitting: read the page, refuse before the Final, ask, grade."""
    sitting = prepare(raw, session=session)
    if sitting.session is not None and now < final_after(sitting.session):
        raise SetupError(f"the Daily Bulletin (Final) for {sitting.session} is out only after "
                         f"{final_after(sitting.session):%Y-%m-%d %H:%M} UTC (T+1 10:00 CT)")
    typed = collect(sitting, ask, tell=tell)
    return grade(sitting, typed, initials=initials, now=now, tolerances_path=tolerances_path,
                 ledger_edition=ledger_edition)


# ---------------------------------------------------------------------------
# The CLI
# ---------------------------------------------------------------------------
def fetch_page(url: str) -> bytes:
    """This project's own published page (https only)."""
    if not url.startswith("https://"):
        raise SetupError(f"{url!r}: the published page is read over https only")
    request = urllib.request.Request(url, headers={"User-Agent": "mirror-market-verifier"})
    try:
        with urllib.request.urlopen(request, timeout=30) as response:  # noqa: S310 — https only
            body: bytes = response.read()
    except (urllib.error.URLError, TimeoutError, OSError) as exc:
        raise SetupError(f"the published page {url} could not be fetched: {exc}") from exc
    return body


def _describe(sitting: Sitting, where: str) -> list[str]:
    lines = [f"edition {sitting.site_edition} ({where}, sha256 {sitting.page_sha256[:12]})"]
    if sitting.pre_final:
        lines.append(f"  built before #627 ({FINAL_CAPTURE_FIX:%Y-%m-%d %H:%M} UTC): graded as pre-final captures")
    if sitting.session is None:
        lines.append("  the page shows no named ZS/ZL/ZM close")
    else:
        lines.append(f"  read the CME Daily Bulletin (Final) for trade date {sitting.session}, out after "
                     f"{final_after(sitting.session).astimezone(CHICAGO):%Y-%m-%d %H:%M} CT")
        for contract in sitting.contracts:
            shows = "; ".join(f"{c.series} {c.shown.text} {c.shown.unit}" for c in sitting.closes
                              if c.contract == contract)
            lines.append(f"  ask {contract} ({root_of(contract).name}, {root_of(contract).unit}): page shows {shows}")
    for close in sitting.elsewhere:
        lines.append(f"  not in this sitting (session {close.session}): {close.contract} {close.series} "
                     f"{close.shown.text} {close.shown.unit}")
    for series, why in sitting.unread:
        lines.append(f"  not checked: {series}: page could not be read: {why}")
    return lines


def _cell(value: Any, spec: str) -> str:
    return "—" if value is None else format(value, spec)


def _table(rows: list[dict[str, Any]]) -> list[str]:
    out = [f"{'result':<12} {'contract':<8} {'series':<28} {'shown':>11} {'bulletin':>10} {'Δ ticks':>9} "
           f"{'Δ USD/MT':>9}"]
    for row in rows:
        note = f"  · {row['explanation']}" if row["result"] != "pass" and row["explanation"] else ""
        out.append(f"{row['result']:<12} {row['contract_or_window'] or '—':<8} {row['series']:<28} "
                   f"{row['displayed_value'] or '—':>11} {_cell(row['source_value'], 'g'):>10} "
                   f"{_cell(row['delta_native'], '+.3f'):>9} {_cell(row['delta_usd_mt'], '+.4f'):>9}{note}")
    return out


def main(argv: Sequence[str] | None = None, *, now: datetime | None = None, ask: Ask | None = None,
         fetch: Callable[[str], bytes] = fetch_page) -> int:
    parser = argparse.ArgumentParser(prog="python -m verify cme-sitting", description=__doc__.splitlines()[0])
    parser.add_argument("--initials", help="the person reading the bulletin, 2-4 capitals (record: human (XX))")
    parser.add_argument("--session", help="trade date read (YYYY-MM-DD); default the newest the page shows")
    parser.add_argument("--edition", type=Path, help="a built site root (e.g. docs/) instead of the published page")
    parser.add_argument("--page-url", default=DEFAULT_PAGE_URL, help=f"the published page (default {DEFAULT_PAGE_URL})")
    parser.add_argument("--dry-run", action="store_true", help="list what the sitting would ask; ask and write nothing")
    parser.add_argument("--out", type=Path, default=DEFAULT_OUT, help=f"records directory (default {DEFAULT_OUT})")
    parser.add_argument("--tolerances", type=Path, default=tolerances.DEFAULT_PATH)
    parser.add_argument("--ledger-edition", default=None, help="L-YYYY-MM-DD-n, when the sitting names one")
    args = parser.parse_args(argv)
    if not args.dry_run and (args.initials is None or not re.fullmatch(r"[A-Z]{2,4}", args.initials)):
        parser.error("--initials XX (2-4 capitals) is required to sit")

    now = now or datetime.now(timezone.utc)
    try:
        if args.edition is not None:
            where = str(args.edition / PAGE)
            raw = (args.edition / PAGE).read_bytes()
        else:
            where = args.page_url
            raw = fetch(args.page_url)
        sitting = prepare(raw, session=args.session)
        for line in _describe(sitting, where):
            print(line)
        if args.dry_run:
            return 0
        records = sit(raw, ask=ask or input, initials=args.initials, now=now, session=sitting.session,
                      tolerances_path=args.tolerances, ledger_edition=args.ledger_edition)
    except (SetupError, OSError, tolerances.ToleranceFileError) as exc:
        print(f"verify cme-sitting: {exc}", file=sys.stderr)
        return 2
    except (EOFError, KeyboardInterrupt):
        print("verify cme-sitting: sitting interrupted; nothing written", file=sys.stderr)
        return 2
    stamp = now.astimezone(timezone.utc)
    path = record.write(records, args.out / stamp.strftime("%Y-%m-%d"), f"{stamp:%Y%m%dT%H%M%S%fZ}-cme-sitting")
    for line in _table(record.read(path)):
        print(line)
    print(f"wrote {path}: open a reviewed PR with it into verification/records/ (this aid never commits)")
    return 1 if any(r.result == "not checked" for r in records) else 0
