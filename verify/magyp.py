"""Stratum 4: each displayed MAGyP official FOB vs MAGyP's own circular (AL6 #645).

Tier 1, exact. MAGyP prints whole dollars per NCM position and shipment
window, so the native tolerance is 0 and any non-zero delta is a discrepancy;
it is material above the leg's economic threshold (0.5 USD/MT on beans and
meal, 1.5 on the soybean-oil and sunflower-oil legs).

Each located leg card on Argentina's block 01 is read from its visible text:
the product (its label), the USD/MT value, the displayed band and its loading
month (B39 #540), and the "as of" date. The verifying row is the circular of
that date, the verifier's own position for that product, and the displayed
band. Identity checks (spec #639):

* **date** — the circular's own number and date, from its page; a value that
  misses its date's circular but matches a neighbouring circular's same
  position and band is a metadata fail (wrong date), unless another leg on the
  same date matches its own circular exactly, which proves the date;
* **window or band** — a displayed band the circular does not print for that
  position, or a card with no band at all, is a metadata fail; so is a value
  that matches another band of the same position;
* **product position code** — the verifier's own map from the displayed
  product to an NCM position and its bulk description, read off the circular;
  a value that matches a sibling position (the bagged bean line, refined oil)
  is a metadata fail.

A circular DINEM has not posted yet is ``not yet published``: republication
lag is an availability fact, never a discrepancy. The census retries it for
72 h from the edition's publication; the last record then stands. Past
``due_by`` its date the circular is overdue, so the record is ``not checked``
(#796): a DINEM that stops posting is a dead source, never pending forever.

Run it::

    python -m verify magyp --edition docs
"""

from __future__ import annotations

import argparse
import calendar
import dataclasses
import hashlib
import re
import sys
from collections.abc import Callable, Sequence
from dataclasses import dataclass, field
from datetime import date, datetime, time, timedelta, timezone
from pathlib import Path
from typing import Any
from zoneinfo import ZoneInfo

from bs4 import BeautifulSoup, Tag

from verify import dinem, identity, page, record, tolerances
from verify.grade import Impact, grade_exact, within

SCRIPT = "verify/magyp.py"
STRATUM = "4"
SERIES = "Argentina FOB"
PUBLISHER = "magyp"
DEFAULT_PAGE = "markets/argentina.html"
BLOCK = "price"  # the located block the legs render in
DEFAULT_OUT = Path("verification/records")
UNIT = "USD/MT"
TRANSPORT = "independent document"
SOURCE_IDENTITY = (
    f"{dinem.IDENTITY} (the product's fetcher reads MAGyP's JSON web service, a different document)"
)
# MAGyP states no posting time. Its JSON service carries a date's circular
# after ~15:05 UTC (12:05 Buenos Aires) that day, bounded by observation
# (research/2026-08-10-issue-146-print-latency.md); DINEM's HTML lags it by
# 40 h or more (V1 #474), and spec #639 caps that wait at 72 h. A circular
# still missing past both is overdue (#796).
POSTED_AFTER = time(12, 5)
PUBLICATION_TZ = ZoneInfo("America/Argentina/Buenos_Aires")
OVERDUE_AFTER = timedelta(hours=72)


def due_by(day: date) -> datetime:
    """When the circular dated ``day`` is overdue on DINEM, in UTC."""
    local = datetime.combine(day, POSTED_AFTER, tzinfo=PUBLICATION_TZ) + OVERDUE_AFTER
    return local.astimezone(timezone.utc)


def _utc(moment: datetime) -> str:
    return moment.isoformat(timespec="minutes").replace("+00:00", "Z")


@dataclass(frozen=True)
class Position:
    """The verifier's own position for a displayed product: an NCM code and its bulk line."""

    ncm: str
    phrase: str  # a phrase only the bulk line's description carries, case-folded


# Read off the circular's own descriptions (circular 2115, 2026-12-07), not
# from the product's position map. The bean heading prints two lines, bulk and
# bagged; only the bulk one ("a granel con hasta un 15 % embolsado") is the leg.
POSITIONS: dict[str, Position] = {
    "Soybeans": Position("12019000", "a granel con hasta un 15 % embolsado"),
    "Soybean Oil": Position("15071000", "aceite de soja, a granel"),
    "Soybean Meal": Position("23040010", "harina de extracción"),
    "Sunflower Oil": Position("15121110", "aceite de girasol, a granel"),
}

_MONTHS = {calendar.month_abbr[m]: m for m in range(1, 13)}
_LOADING = re.compile(
    r"^(?P<lm>[A-Z][a-z]{2}) loading \((?P<band>band )?(?P<m1>[A-Z][a-z]{2})(?: (?P<y1>\d{4}))?"
    r"(?:–(?P<m2>[A-Z][a-z]{2}) (?P<y2>\d{4}))?\)"
)
_AS_OF = re.compile(r"\bas of (\d{4}-\d{2}-\d{2})\b")
_VALUE = re.compile(r"^(\S+) USD/MT$")
# This session's own move note: a band change inside the loading month, or a
# roll of it (B39 #540). The 21-obs note names an older roll.
_WINDOW_EVENT = re.compile(r"^session move(?: withheld: loading month rolled|: band )")
# AL12 #652: a roll must withhold the session move, name both months and say why.
_ROLL_CAPTION = re.compile(r"^session move withheld: loading month rolled ([A-Z][a-z]{2}) → ([A-Z][a-z]{2}) — \S")
_SESSION_MOVE = re.compile(r"[-+]?\d[\d,.]*% [A-Z]{3}(?:/MT)? session\b")


class SetupError(RuntimeError):
    """Nothing can be graded: the run itself is misconfigured (exit 2, no record)."""


@dataclass(frozen=True)
class Leg:
    """One located leg card, as a reader sees it."""

    product: str
    text: str
    value: float
    window: tuple[str, str] | None
    loading: str | None
    as_of: str
    event_class: str
    event_note: str | None = None  # the card's own caption that makes this a window_change
    roll_fault: str | None = None  # a roll caption that does not withhold the move as B39 requires


@dataclass(frozen=True)
class Unreadable:
    product: str | None
    reason: str


@dataclass(frozen=True)
class _Unavailable:
    """Why a circular could not be graded: the record's result, its reason, and a not-checked's cause (#807)."""

    result: str
    explanation: str
    cause: str | None = None


_LAG = "Republication lag is an availability fact, never a discrepancy"


def _unavailable(exc: Exception) -> _Unavailable:
    """One mapping from a DINEM failure to a result, for the index and every circular."""
    if isinstance(exc, dinem.NotPosted):
        return _Unavailable("not yet published", f"{exc}. {_LAG}")
    if isinstance(exc, dinem.SourceUnavailable):
        return _Unavailable("not checked", f"source down: {exc}", "source down")
    return _Unavailable("not checked", f"source unreadable: {exc}", "source unreadable")


@dataclass(frozen=True)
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
    fetch: Callable[[str], bytes]
    # url → circular, or why it could not be graded; filled as circulars are read (the one mutable part)
    circulars: dict[str, dinem.Circular | _Unavailable] = field(default_factory=dict)

    def circular(self, ref: dinem.CircularRef) -> dinem.Circular | _Unavailable:
        """The circular at ``ref``, fetched once."""
        if ref.url not in self.circulars:
            try:
                circular = dinem.parse_circular(self.fetch(ref.url))
            except (dinem.SourceUnavailable, dinem.DinemDocumentError) as exc:
                self.circulars[ref.url] = _unavailable(exc)
            else:
                if (circular.number, circular.day) != (ref.number, ref.day):
                    self.circulars[ref.url] = _Unavailable("not checked", (
                        f"source unreadable: DINEM answered {ref.url} with circular {circular.number} of "
                        f"{circular.day}, not {ref.number} of {ref.day}"), "source unreadable")
                else:
                    self.circulars[ref.url] = circular
        return self.circulars[ref.url]


def verifier_identity() -> str:
    try:
        return identity.verifier_identity(SCRIPT)
    except identity.IdentityError as exc:
        raise SetupError(str(exc)) from exc


# --- reading the page ---------------------------------------------------------
def _band(match: re.Match[str]) -> tuple[str, str]:
    m1, m2, y1, y2 = match["m1"], match["m2"], match["y1"], match["y2"]
    if m1 not in _MONTHS or (m2 is not None and m2 not in _MONTHS) or match["lm"] not in _MONTHS:
        raise page.PageReadError(f"window {match.group(0)!r} names no calendar month")
    if m2 is None:
        if y1 is None or match["band"]:
            raise page.PageReadError(f"window {match.group(0)!r} is neither one month nor a band")
        start = end = f"{y1}-{_MONTHS[m1]:02d}"
    else:
        if not match["band"]:
            raise page.PageReadError(f"window {match.group(0)!r} spans months without saying 'band'")
        start, end = f"{y1 or y2}-{_MONTHS[m1]:02d}", f"{y2}-{_MONTHS[m2]:02d}"
    if end < start:
        raise page.PageReadError(f"window {match.group(0)!r} ends before it starts")
    return start, end


def _read_leg(card: Tag) -> Leg:
    labels = card.select(".mc-label")
    if len(labels) != 1:
        raise page.PageReadError(f"a located leg card shows {len(labels)} labels, expected one")
    product = page.visible_text(labels[0]).split(" · ")[0].strip()
    values = card.select(".mc-val")
    if len(values) != 1:
        raise page.PageReadError(f"leg {product!r} shows {len(values)} values, expected one")
    shown = _VALUE.match(page.visible_text(values[0]))
    if shown is None:
        raise page.PageReadError(f"leg {product!r} shows {page.visible_text(values[0])!r}, not 'N USD/MT'")
    value, _ = page.parse_number(shown.group(1))
    windows = [m for node in card.select(".mc-delta") if (m := _LOADING.match(page.visible_text(node)))]
    if len(windows) > 1:
        raise page.PageReadError(f"leg {product!r} states {len(windows)} shipment windows, expected one")
    window = _band(windows[0]) if windows else None
    dates = sorted(set(_AS_OF.findall(page.visible_text(card))))
    if len(dates) != 1:
        raise page.PageReadError(f"leg {product!r} shows {len(dates)} 'as of' dates {dates}, expected exactly one")
    captions = [page.visible_text(node) for node in card.select(".caption")]
    events = [c for c in captions if _WINDOW_EVENT.match(c)]
    roll_fault = None
    for caption in events:
        if not caption.startswith("session move withheld"):
            continue
        said = _ROLL_CAPTION.match(caption)
        move = _SESSION_MOVE.search(page.visible_text(card))
        if said is None:
            roll_fault = f"the roll caption {caption!r} does not name both loading months and its reason"
        elif windows and said.group(2) != windows[0]["lm"]:
            roll_fault = (f"the roll caption says the loading month rolled to {said.group(2)}, but the card "
                          f"shows {windows[0]['lm']} loading")
        elif move is not None:
            roll_fault = (f"the card says its session move is withheld across the roll, yet shows a session "
                          f"move ({move.group(0)})")
    return Leg(
        product=product,
        text=shown.group(1),
        value=value,
        window=window,
        loading=windows[0]["lm"] if windows else None,
        as_of=dates[0],
        event_class="window_change" if events else "ordinary",
        event_note=f"window_change: the card says '{events[0]}'" if events else None,
        roll_fault=roll_fault,
    )


def read_block(html: str) -> tuple[str, list[Leg | Unreadable]]:
    """The page's edition stamp and every located leg on the stratum-4 block."""
    soup = BeautifulSoup(html, "html.parser")
    edition = page.site_edition(soup)
    sections = soup.select(f'[data-verify-stratum="{STRATUM}"]')
    if len(sections) != 1:
        raise page.PageReadError(f"the page carries {len(sections)} stratum-{STRATUM} blocks, expected one")
    cards = sections[0].select("[data-verify-leg]")
    if not cards:
        raise page.PageReadError(f"the stratum-{STRATUM} block locates no leg (data-verify-leg)")
    legs: list[Leg | Unreadable] = []
    for card in cards:
        try:
            legs.append(_read_leg(card))
        except page.PageReadError as exc:
            # The series is named from the visible label when there is exactly one, never from the locator.
            labels = card.select(".mc-label")
            product = page.visible_text(labels[0]).split(" · ")[0].strip() if len(labels) == 1 else None
            legs.append(Unreadable(product=product or None, reason=str(exc)))
    return edition, legs


# --- records ------------------------------------------------------------------
def _window_text(leg: Leg | None) -> str | None:
    if leg is None:
        return None
    if leg.window is None:
        return "none displayed"
    start, end = leg.window
    band = start if start == end else f"{start}..{end}"
    return f"band {band} ({leg.loading} loading), as displayed"


def _series(product: str | None) -> str:
    return f"{SERIES} · {product}" if product else SERIES


def _base(ctx: _Context, leg: Leg | None, product: str | None, **fields: Any) -> record.Record:
    native = ctx.block["native_tolerance"]
    allowance = ctx.tolerances.native_allowance(ctx.block, 0)
    defaults: dict[str, Any] = {
        "ledger_edition": ctx.ledger_edition,
        "site_edition": ctx.site_edition,
        "page": ctx.page,
        "page_sha256": ctx.page_sha256,
        "stratum": STRATUM,
        "series": _series(product),
        "displayed_value": leg.text if leg else None,
        "displayed_unit": UNIT if leg else None,
        "observation_date": leg.as_of if leg else None,
        "contract_or_window": _window_text(leg),
        "fx_date": None,
        "event_class": leg.event_class if leg else "ordinary",
        "tier": ctx.block["tier"],
        "kind": ctx.block["kind"],
        "source_identity": SOURCE_IDENTITY,
        "source_url": dinem.INDEX_URL,
        "source_vintage": None,
        "transport": TRANSPORT,
        "source_value": None,
        "source_unit": UNIT,
        "conversion": None,
        "delta_native": None,
        "delta_usd_mt": None,
        "tolerance": f"±{allowance:g} {UNIT} (native {native['value']:g}, plus {native.get('plus', 'nothing')})",
        "threshold": None,
        "band": None,
        "tolerance_version": ctx.tolerances.stamp,
        "result": "not checked",
        "material": None,
        "disposition": None,
        "explanation": None,
        "owner": None,
        "issue": None,
        "verifier": ctx.verifier,
        "verified_at": ctx.verified_at,
        "publisher": PUBLISHER,
        "cause": None,
    }
    defaults.update(fields)
    if defaults["result"] == "not yet published" and leg is not None:
        # Every path to a pending circular (index ends, numbering gap, empty shell) meets its due time here.
        due = due_by(date.fromisoformat(leg.as_of))
        lag = f". {_LAG}"
        if ctx.checked_at >= due:
            defaults["result"], defaults["cause"] = "not checked", "source stale"
            defaults["explanation"] = (f"source stale: the circular dated {leg.as_of} was due by {_utc(due)}; "
                                       f"{defaults['explanation'].removesuffix(lag)}")
        else:
            defaults["explanation"] += f" (due by {_utc(due)})"
    return record.Record(**defaults)


def _matches_note(found: Sequence[dinem.Row]) -> str:
    return f"; the displayed value matches {', '.join(map(_describe, found))}" if found else ""


def _describe(row: dinem.Row) -> str:
    window = "no window" if row.window is None else (
        row.window[0] if row.window[0] == row.window[1] else f"{row.window[0]}..{row.window[1]}")
    return f"NCM {row.ncm} '{row.description}' {window} at {row.price}"


# --- grading --------------------------------------------------------------------
@dataclass(frozen=True)
class _Dated:
    """The circular the index lists for one displayed date, and its neighbours."""

    ref: dinem.CircularRef
    neighbours: tuple[dinem.CircularRef, ...]


@dataclass(frozen=True)
class _Undated:
    """A displayed date the index cannot grade, with the record's result and fields."""

    fields: dict[str, Any]


def _locate(index: Sequence[dinem.CircularRef], shown: date) -> _Dated | _Undated:
    refs = [ref for ref in index if ref.day == shown]
    ordered = sorted(index, key=lambda ref: ref.day)
    first, last = ordered[0], ordered[-1]
    if len(refs) > 1:
        return _Undated({"result": "not checked", "cause": "verifier cannot grade", "explanation": (
            f"DINEM lists {len(refs)} circulars dated {shown} ({', '.join(str(r.number) for r in refs)}): "
            "which one the page shows is ambiguous")})
    if refs:
        at = ordered.index(refs[0])
        return _Dated(refs[0], tuple(ordered[i] for i in (at - 1, at + 1) if 0 <= i < len(ordered)))
    if shown > last.day:
        return _Undated({"result": "not yet published", "explanation": (
            f"DINEM's index ends at circular {last.number} of {last.day}; the page shows a price dated {shown}. "
            f"{_LAG}")})
    if shown < first.day:
        return _Undated({"result": "not checked", "cause": "source has no figure", "explanation": (
            f"DINEM's index page lists circulars {first.day}..{last.day}, not {shown}")})
    before = max((ref for ref in ordered if ref.day < shown), key=lambda ref: ref.day)
    after = min((ref for ref in ordered if ref.day > shown), key=lambda ref: ref.day)
    if after.number == before.number + 1:
        # Circulars are numbered one per publication day: consecutive numbers leave no room for one dated `shown`.
        return _Undated({"result": "metadata fail", "material": True, "disposition": "unexplained",
                         "explanation": (
                             f"wrong date: MAGyP published circular {before.number} on {before.day} and "
                             f"{after.number} on {after.day}, consecutive numbers, so no circular is dated "
                             f"{shown}, the date the page shows")})
    return _Undated({"result": "not yet published", "explanation": (
        f"DINEM lists circular {before.number} of {before.day} and {after.number} of {after.day} but none dated "
        f"{shown}; the numbering leaves room for an unlisted circular. {_LAG}")})


def _position_rows(circular: dinem.Circular, position: Position
                   ) -> tuple[list[dinem.Row], str | None, str | None]:
    """The position's rows, else why not and its cause: no line has no figure, several are ambiguous (#807)."""
    rows = [r for r in circular.rows if r.ncm == position.ncm and position.phrase in r.description.casefold()]
    descriptions = sorted({r.description for r in rows})
    if len(descriptions) == 1:
        return rows, None, None
    printed = sorted({r.description for r in circular.rows if r.ncm == position.ncm})
    return [], (
        f"circular {circular.number} of {circular.day} prints {len(descriptions)} lines for NCM {position.ncm} "
        f"carrying '{position.phrase}' (lines printed under that NCM: {printed or 'none'}): the position "
        "cannot be named"), "source has no figure" if not descriptions else "verifier cannot grade"


def _grade_leg(
    ctx: _Context, leg: Leg, tolerance_product: str, dated: _Dated, *, date_confirmed: bool,
) -> record.Record:
    position = POSITIONS[leg.product]
    ref = dated.ref
    circular = ctx.circular(ref)
    vintage = f"circular {ref.number} of {ref.day}; {dinem.VINTAGE_NOTE}"
    if isinstance(circular, _Unavailable):
        return _base(ctx, leg, leg.product, source_url=ref.url, result=circular.result,
                     explanation=circular.explanation, cause=circular.cause)
    rows, problem, cause = _position_rows(circular, position)
    if problem:
        return _base(ctx, leg, leg.product, source_url=ref.url, source_vintage=vintage, explanation=problem,
                     cause=cause)
    threshold = ctx.tolerances.threshold_usd_mt(ctx.block, tolerance_product)
    allowance = ctx.tolerances.native_allowance(ctx.block, 0)
    identified = {
        "source_url": ref.url,
        "source_vintage": vintage,
        "source_identity": f"{dinem.IDENTITY}: NCM {position.ncm} '{rows[0].description}' (the product's fetcher "
                           "reads MAGyP's JSON web service, a different document)",
        "threshold": threshold,
    }
    printed = ", ".join(_describe(r) for r in rows)
    heading = [r for r in circular.rows if r.ncm[:4] == position.ncm[:4]]

    def matching(rows_: Sequence[dinem.Row], skip: dinem.Row | None = None) -> list[dinem.Row]:
        return [r for r in rows_ if r is not skip and within(leg.value - r.price, allowance)]

    if leg.window is None or leg.loading != calendar.month_abbr[int(leg.window[0][5:])]:
        found = matching(heading)
        why = ("the card states no shipment window" if leg.window is None else
               f"the card's loading month {leg.loading} is not its band's first month {leg.window[0]}")
        return _base(ctx, leg, leg.product, **identified, result="metadata fail", material=True,
                     disposition="unexplained",
                     explanation=f"window not identified: {why}; circular {circular.number} prints {printed}"
                                 + _matches_note(found))
    exact = [r for r in rows if r.window == leg.window]
    if not exact:
        found = matching(heading)
        return _base(ctx, leg, leg.product, **identified, result="metadata fail", material=True,
                     disposition="unexplained",
                     explanation=f"window mismatch: circular {circular.number} of {circular.day} does not print "
                                 f"the displayed band {_window_text(leg)} for NCM {position.ncm}; it prints {printed}"
                                 + _matches_note(found))
    if len(exact) > 1:
        return _base(ctx, leg, leg.product, **identified, cause="verifier cannot grade",
                     explanation=f"circular {circular.number} prints the displayed band twice for NCM "
                                 f"{position.ncm}: {', '.join(map(_describe, exact))}")
    row = exact[0]
    delta = leg.value - row.price
    grade = grade_exact(delta, allowance, [Impact(leg=leg.product, delta_usd_mt=delta, threshold_usd_mt=threshold)])
    graded = {
        **identified,
        "source_value": float(row.price),
        "conversion": f"none: MAGyP prints {UNIT}, compared as printed",
        "delta_native": round(delta, 6),
        "delta_usd_mt": round(delta, 6),
    }
    if grade.result == "pass":
        return _base(ctx, leg, leg.product, **graded, result="pass", material=False)

    # A whole-dollar value can equal another printed row by chance, so a match names
    # the cause only when the delta is material on its own; otherwise it is a note.
    elsewhere = matching(heading, skip=row)
    if elsewhere and grade.material:
        same_position = all(r.ncm == row.ncm and r.description == row.description for r in elsewhere)
        kind = "wrong window" if same_position else "wrong product position code"
        return _base(ctx, leg, leg.product, **graded, result="metadata fail", material=True,
                     disposition="unexplained",
                     explanation=f"{kind}: the displayed value misses {_describe(row)} on circular {circular.number} "
                                 f"and matches {', '.join(map(_describe, elsewhere))} on the same circular")
    other_days: list[str] = []
    unread: list[str] = []
    if not date_confirmed:
        for neighbour in dated.neighbours:
            other = ctx.circular(neighbour)
            if isinstance(other, _Unavailable):
                unread.append(f"circular {neighbour.number} of {neighbour.day} ({other.explanation})")
                continue
            same, _, _ = _position_rows(other, position)
            if matching([r for r in same if r.window == leg.window]):
                other_days.append(f"circular {other.number} of {other.day}")
    if other_days and grade.material:
        return _base(ctx, leg, leg.product, **graded, result="metadata fail", material=True,
                     disposition="unexplained",
                     explanation=f"wrong date: the displayed value misses {_describe(row)} on circular "
                                 f"{circular.number} of {circular.day}, the date the page shows, and matches the "
                                 f"same position and band on {', '.join(other_days)}")
    where = "above" if grade.material else "within"
    notes = []
    if elsewhere:
        notes.append(f"the displayed value also equals {', '.join(map(_describe, elsewhere))}, too small a "
                     "delta to name as its cause")
    if other_days:
        notes.append(f"the displayed value also equals the same position and band on {', '.join(other_days)}, "
                     "too small a delta to name as its cause")
    if date_confirmed:
        notes.append("another leg dated the same day matches its circular row, so this is not a wrong date")
    if unread:
        notes.append(f"wrong date not ruled out: {'; '.join(unread)} could not be read")
    return _base(ctx, leg, leg.product, **graded, result="discrepancy", material=grade.material,
                 disposition="unexplained",
                 explanation=f"outside the native tolerance (whole dollars); {where} the economic threshold on "
                             f"{leg.product}" + "".join(f"; {note}" for note in notes))


def check(
    edition: Path,
    page_name: str = DEFAULT_PAGE,
    *,
    tolerances_path: Path = tolerances.DEFAULT_PATH,
    now: datetime,
    ledger_edition: str | None = None,
) -> list[record.Record]:
    """Grade every located MAGyP leg on one page of a built edition."""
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
        raise SetupError(
            f"tolerance file grades stratum {STRATUM} as {block['kind']!r}; this check implements exact only")
    html = page_path.read_bytes()
    unread: str | None = None
    site_edition: str | None = None
    legs: list[Leg | Unreadable] = []
    empty: page.EmptyState | None = None
    try:
        text = html.decode("utf-8")
        # The price block, withheld (#653) or empty, shows no leg: nothing to verify (#792).
        if (shown := page.empty_block(text, BLOCK)) is not None:
            site_edition, empty = shown
        else:
            site_edition, legs = read_block(text)
    except (page.PageReadError, UnicodeDecodeError) as exc:
        unread = f"page could not be read: {exc}"
    ctx = _Context(
        page=page_name, page_sha256=hashlib.sha256(html).hexdigest(), site_edition=site_edition, tolerances=tol,
        block=block, verifier=verifier_identity(),
        verified_at=now.astimezone(timezone.utc).isoformat(timespec="seconds").replace("+00:00", "Z"),
        checked_at=now, ledger_edition=ledger_edition, fetch=dinem.fetch,
    )
    if unread is not None:
        return [_base(ctx, None, None, explanation=unread, cause="page unreadable")]
    if empty is not None:
        return [_base(ctx, None, None, result="nothing to verify", explanation=empty.explanation)]

    out: list[record.Record | None] = [None] * len(legs)
    readable: list[tuple[int, Leg, str]] = []
    for i, leg in enumerate(legs):
        if isinstance(leg, Unreadable):
            out[i] = _base(ctx, None, leg.product, explanation=f"page could not be read: {leg.reason}",
                           cause="page unreadable")
        elif leg.product not in POSITIONS:
            out[i] = _base(ctx, leg, leg.product, cause="verifier cannot grade", explanation=(
                f"no MAGyP position is known for the displayed product {leg.product!r} "
                f"(known: {sorted(POSITIONS)})"))
        else:
            try:
                readable.append((i, leg, tol.product_of(leg.product)))
            except tolerances.UnknownProductError as exc:
                out[i] = _base(ctx, leg, leg.product, explanation=f"no economic threshold applies: {exc}",
                               cause="verifier cannot grade")
    if readable:
        try:
            index = dinem.parse_index(ctx.fetch(dinem.INDEX_URL))
        except (dinem.SourceUnavailable, dinem.DinemDocumentError) as exc:
            failure = _unavailable(exc)
            for i, leg, _ in readable:
                out[i] = _base(ctx, leg, leg.product, result=failure.result, explanation=failure.explanation,
                               cause=failure.cause)
        else:
            located = {leg.as_of: _locate(index, date.fromisoformat(leg.as_of)) for _, leg, _ in readable}
            pending: list[tuple[int, Leg, str, _Dated]] = []
            for i, leg, tolerance_product in readable:
                where = located[leg.as_of]
                if isinstance(where, _Undated):
                    out[i] = _base(ctx, leg, leg.product, **where.fields)
                else:
                    pending.append((i, leg, tolerance_product, where))
            # A leg that matches its own date's circular exactly proves that date for every leg dated the same.
            first = {i: _grade_leg(ctx, leg, tp, dated, date_confirmed=True) for i, leg, tp, dated in pending}
            confirmed = {leg.as_of for i, leg, _, _ in pending if first[i].result == "pass"}
            for i, leg, tp, dated in pending:
                needs_date_search = first[i].result == "discrepancy" and leg.as_of not in confirmed
                out[i] = _grade_leg(ctx, leg, tp, dated, date_confirmed=False) if needs_date_search else first[i]
    return [_with_event(legs[i], r) for i, r in enumerate(out) if r is not None]


def _with_event(leg: Leg | Unreadable, row: record.Record) -> record.Record:
    """The card's own window-change caption on its record; a roll that does not withhold its move fails (B39)."""
    if isinstance(leg, Unreadable) or leg.event_note is None or row.displayed_value is None:
        return row
    row = dataclasses.replace(row, explanation=f"{row.explanation}; {leg.event_note}" if row.explanation
                              else leg.event_note)
    if leg.roll_fault is None or row.result not in ("pass", "discrepancy", "metadata fail"):
        return row
    return dataclasses.replace(
        row, result="metadata fail", material=True, disposition="unexplained",
        explanation=f"roll move not withheld (B39): {leg.roll_fault}. The value check alone read: {row.result} · "
                    f"{row.explanation}")


def main(argv: Sequence[str] | None = None, *, now: datetime | None = None) -> int:
    parser = argparse.ArgumentParser(prog="python -m verify magyp", description=__doc__.splitlines()[0])
    parser.add_argument("--edition", type=Path, required=True, help="root of a built site (e.g. docs/)")
    parser.add_argument("--page", default=DEFAULT_PAGE, help=f"page under the edition (default {DEFAULT_PAGE})")
    parser.add_argument("--out", type=Path, default=DEFAULT_OUT, help=f"records directory (default {DEFAULT_OUT})")
    parser.add_argument("--tolerances", type=Path, default=tolerances.DEFAULT_PATH)
    parser.add_argument("--ledger-edition", default=None, help="L-YYYY-MM-DD-n, when run inside a ledger pass")
    args = parser.parse_args(argv)

    now = now or datetime.now(timezone.utc)
    try:
        records = check(args.edition, args.page, tolerances_path=args.tolerances, now=now,
                        ledger_edition=args.ledger_edition)
    except (SetupError, OSError) as exc:
        print(f"verify magyp: {exc}", file=sys.stderr)
        return 2
    stamp = now.astimezone(timezone.utc)
    path = record.write(records, args.out / stamp.strftime("%Y-%m-%d"), f"{stamp:%Y%m%dT%H%M%S%fZ}-magyp")
    for row in record.read(path):
        print(f"{row['result']:<17} {row['series']:<32} {row['displayed_value'] or '—':>8} vs MAGyP "
              f"{row['source_value'] if row['source_value'] is not None else '—'} Δ {row['delta_native']}"
              f"{' · ' + row['explanation'] if row['explanation'] else ''}")
    print(f"wrote {path}")
    return 1 if any(r.result == "not checked" for r in records) else 0
