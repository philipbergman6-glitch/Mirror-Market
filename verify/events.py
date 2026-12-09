"""Event classes: the days where defects live (AL12 #652, spec #639).

Every record carries one ``event_class``. A tag is read from what the page and
the committed records show, never from product code:

* ``contract_roll``: the named contract a series displays differs from the one
  its newest earlier session on record displayed (a CBOT named contract, the
  DCE crush's main month). A check may also set it from the page's own roll
  caption (the JSE MTM card).
* ``window_change``: the shipment band a series displays differs from its
  newest earlier session's, inside one loading month; or the loading month
  itself rolled (B39). A roll must withhold its session move with the reason:
  ``verify.magyp`` reads that from the card, and a roll the records show that
  the card does not caption is a **metadata fail** here.
* ``fx_boundary``: a USD figure struck at a labelled prior close (A1: the
  record's FX date is before its observation date, or a located leg on the
  page says "struck at FX D (Nd prior)"); a rate dated a day its publisher
  fixed nothing; or a London-day bar whose neighbour day's fix fits it (B20).
* ``pre_final_capture`` / ``provider_revision``: a value the committed history
  later changed (``verify.revisions``); and stratum 1's pre-#627 editions.

One record, one class: where two apply, :data:`PRECEDENCE` decides, and the
note of each is kept in the record's explanation.
"""

from __future__ import annotations

import dataclasses
import json
import re
from collections.abc import Iterable, Sequence
from datetime import date, timedelta
from pathlib import Path
from typing import Any

from bs4 import BeautifulSoup

from verify import record

# Strongest first. A revision is a fact about the number itself; a roll changes
# which instrument is shown; a window change which cargo; an FX boundary only
# which day's rate converted it.
PRECEDENCE = ("pre_final_capture", "provider_revision", "contract_roll", "window_change", "fx_boundary", "ordinary")
assert set(PRECEDENCE) == set(record.EVENT_CLASSES)

# How far back the newest earlier session is looked for among committed
# records (their directories are named by the day they were verified). Two
# weeks covers a holiday run on any venue in the basket.
PRIOR_LOOKBACK_DAYS = 14

_CBOT_CONTRACT = re.compile(r"\bZ[SLM][FGHJKMNQUVXZ]\d{2}\b")
_DCE_CONTRACT = re.compile(r"\b[A-Za-z]{1,2}\d{4}\b")
_INFERRED = "(inferred)"
_BAND = re.compile(r"^band (\S+) \(([A-Z][a-z]{2}) loading\)")
# The card's own caption of a loading-month roll (B39), as verify.magyp quotes it into the explanation.
_ROLL_CAPTIONED = "session move withheld: loading month rolled"
_STRUCK = re.compile(r"\bstruck at FX (\d{4}-\d{2}-\d{2}) \((\d+)d prior\)")


def stronger(a: str, b: str) -> str:
    return a if PRECEDENCE.index(a) <= PRECEDENCE.index(b) else b


def tagged(row: record.Record, event_class: str, note: str) -> record.Record:
    """``row`` with the stronger of its class and ``event_class``, and the note in its explanation."""
    explanation = f"{row.explanation}; {note}" if row.explanation else note
    return dataclasses.replace(row, event_class=stronger(row.event_class, event_class), explanation=explanation)


# -- the page: A1's prior-close label -------------------------------------------
def prior_close_labels(html: str) -> list[tuple[str, int]]:
    """Every "struck at FX D (Nd prior)" a located leg or block on the page shows, as (D, N)."""
    soup = BeautifulSoup(html, "html.parser")
    found: list[tuple[str, int]] = []
    for node in soup.select("[data-verify-leg], [data-verify-stratum]"):
        if node.find_parent(attrs={"data-verify-leg": True}) is not None:
            continue
        clone = BeautifulSoup(str(node), "html.parser")
        for hidden in clone.find_all(["script", "style", "template"]) + clone.select("[hidden]"):
            hidden.decompose()
        for day, n in _STRUCK.findall(" ".join(clone.get_text(" ").split())):
            if (day, int(n)) not in found:
                found.append((day, int(n)))
    return found


def fx_rate_boundary(rows: Sequence[record.Record], html: str) -> list[record.Record]:
    """Tag a rate's records when a located leg on its page is struck at that rate as a labelled prior close."""
    labels = prior_close_labels(html)
    out = []
    for row in rows:
        mine = [(day, n) for day, n in labels if day == row.observation_date]
        if mine:
            day, n = mine[0]
            row = tagged(row, "fx_boundary",
                         f"fx_boundary: a leg on the page is struck at FX {day} ({n}d prior), this rate as a prior "
                         "close (A1)")
        out.append(row)
    return out


# -- the records: what the newest earlier session displayed ---------------------
def contracts_named(text: str | None) -> tuple[str, ...]:
    """The named contracts a record's ``contract_or_window`` displays; none where the month is inferred."""
    if not text or _INFERRED in text:
        return ()
    cbot = _CBOT_CONTRACT.findall(text)
    return tuple(cbot) if cbot else tuple(_DCE_CONTRACT.findall(text))


def _band_of(text: str | None) -> tuple[str, str] | None:
    match = _BAND.match(text or "")
    return (match.group(1), match.group(2)) if match else None


class Prior:
    """The committed records of the last :data:`PRIOR_LOOKBACK_DAYS`, read once."""

    def __init__(self, roots: Iterable[Path], today: date) -> None:
        self._roots = tuple(roots)
        self._today = today
        self._rows: list[dict[str, Any]] | None = None

    def rows(self) -> list[dict[str, Any]]:
        if self._rows is None:
            loaded: list[dict[str, Any]] = []
            for root in self._roots:
                for back in range(PRIOR_LOOKBACK_DAYS + 1):
                    folder = root / (self._today - timedelta(days=back)).isoformat()
                    if folder.is_dir():
                        for path in sorted(folder.glob("*.jsonl")):
                            loaded.extend(json.loads(line) for line in
                                          path.read_text(encoding="utf-8").splitlines() if line.strip())
            self._rows = loaded
        return self._rows

    def earlier_session(self, row: record.Record, shows: Any) -> dict[str, Any] | None:
        """The newest record of ``row``'s series on an earlier session for which ``shows(record)`` is truthy."""
        if not row.observation_date:
            return None
        found = [r for r in self.rows()
                 if (r["page"], r["stratum"], r["series"]) == (row.page, row.stratum, row.series)
                 and r["observation_date"] and r["observation_date"] < row.observation_date
                 and shows(r["contract_or_window"])]
        return max(found, key=lambda r: (r["observation_date"], r["verified_at"])) if found else None


def _roll(row: record.Record, prior: Prior) -> record.Record:
    named = contracts_named(row.contract_or_window)
    if not named:
        return row
    before = prior.earlier_session(row, contracts_named)
    if before is None or contracts_named(before["contract_or_window"]) == named:
        return row
    was = " / ".join(contracts_named(before["contract_or_window"]))
    return tagged(row, "contract_roll",
                  f"contract_roll: displays {' / '.join(named)} on {row.observation_date}; the newest earlier "
                  f"session on record ({before['observation_date']}) displayed {was}")


def _adjacent(earlier: str, row: record.Record) -> bool:
    """Whether ``earlier`` is the weekday right before the record's session.

    Only then is the record's session known to be the roll session itself: a
    caption is owed on the roll day, and a day with no record in between
    could have carried it.
    """
    assert row.observation_date is not None
    day = date.fromisoformat(row.observation_date)
    back = 3 if day.weekday() == 0 else 1
    return date.fromisoformat(earlier) == day - timedelta(days=back)


def _window(row: record.Record, prior: Prior) -> record.Record:
    band = _band_of(row.contract_or_window)
    if band is None:
        return row
    before = prior.earlier_session(row, _band_of)
    if before is None:
        return row
    was = _band_of(before["contract_or_window"])
    assert was is not None
    if was == band:
        return row
    if was[1] != band[1]:
        what = (f"loading month rolled {was[1]} → {band[1]} since the newest earlier session on record "
                f"({before['observation_date']})")
        if row.event_class == "window_change" and _ROLL_CAPTIONED in (row.explanation or ""):
            return tagged(row, "window_change", f"window_change: {what}")
        if row.result in ("pass", "discrepancy", "metadata fail") and _adjacent(before["observation_date"], row):
            return dataclasses.replace(
                tagged(row, "window_change", f"window_change: {what}"), result="metadata fail", material=True,
                disposition="unexplained",
                explanation=(f"roll not captioned (B39): {what}, but the card shows no '{_ROLL_CAPTIONED}' "
                             f"caption. The value check alone read: {row.result}"
                             + (f" · {row.explanation}" if row.explanation else "")))
        return tagged(row, "window_change", f"window_change: {what}")
    return tagged(row, "window_change",
                  f"window_change: band {was[0]} → {band[0]} inside the {band[1]} loading month since the newest "
                  f"earlier session on record ({before['observation_date']})")


def _fx_prior_close(row: record.Record) -> record.Record:
    if not row.fx_date or not row.observation_date or row.fx_date >= row.observation_date:
        return row
    gap = (date.fromisoformat(row.observation_date) - date.fromisoformat(row.fx_date)).days
    return tagged(row, "fx_boundary",
                  f"fx_boundary: dated {row.observation_date}, struck at the FX of {row.fx_date}, a prior close "
                  f"{gap}d old (A1)")


def tag(rows: Sequence[record.Record], prior: Prior) -> list[record.Record]:
    """Each record with the event class its own fields and the earlier records show."""
    return [_fx_prior_close(_window(_roll(row, prior), prior)) for row in rows]
