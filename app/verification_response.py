"""What a failed accuracy check triggers (AL13 #653, spec #639 "What a failure triggers").

Read from the **committed verification records alone** (``verification/records/``,
validated by ``app.accuracy_ledger.load_records``). The product never calls the
verifier, and nothing here can fail a deploy: a caller that cannot read the
records says so loudly and withholds nothing (``AssessmentRefused``).

The owner's response table (decided 2026-12-09):

* **material · unexplained** (a ``discrepancy`` that is material with
  disposition ``unexplained``): the number stays shown, the briefing carries a
  ``warning`` signal, and the verify workflow files a ``backlog:integrity`` +
  ``accuracy-discrepancy`` issue (``scripts/ci_accuracy_discrepancy.py``).
* **the series material · unexplained on**
  ``config.ACCURACY_WITHHOLD_AFTER_PASSES`` **consecutive graded passes**
  (whichever sessions' prints they graded): the series is withheld and the
  signal becomes ``alert``.
* **metadata fail** (``unexplained``): withheld from the next edition (signal
  ``warning``).
* **immaterial delta on an exact dataset**: a ``backlog:integrity`` defect
  (the relay's job); nothing on the site changes.

**The number** is a *series*: one ``(page, stratum, series)``. A *print* is
that series at one ``observation_date``. A pass is the records sharing one
``verified_at`` (one census run, as on the ledger). Only graded results count
(``pass``, ``discrepancy``, ``metadata fail``): a pass that could not grade the
series neither extends nor breaks its run.

**What clears it.** Every print that failed stays *open* until a later record
grades **that print** ``pass`` or marks it ``explained``: a later session's
print passing clears nothing (owner 2026-12-09). The issue closes when no
failing print is open. **What releases a withholding**: the same, by a
**person** (a record whose ``verifier`` is ``human (XX)``, committed to
``verification/records`` by review) — the verifier reads the rendered page, so
it cannot grade a withheld block, and a new session's print never lifts a
withholding (invariant 11: a wrong number is worse than a gap).

**How it is withheld.** Through the block envelope (``app.blocks``): the block
that renders the series (``config.VERIFY_WITHHOLD_ROUTES``) becomes ``empty``
with a reason naming the number and a link to its ledger row
(``accuracy.html#<anchor>``), labelled ``withheld``. No number invented,
nothing removed silently.
"""

from __future__ import annotations

import re
from collections import defaultdict
from collections.abc import Iterable, Sequence
from dataclasses import dataclass, replace
from datetime import datetime
from pathlib import Path
from typing import Any

import config
from app.accuracy_ledger import LedgerRecordError, ledger_anchor, load_records, material_unexplained
from app.blocks import STATE_EMPTY, Block
from verify import publishers

SeriesKey = tuple[str, str, str]  # (page, stratum, series)

GRADED = ("pass", "discrepancy", "metadata fail")
# A verdict: one pass's judgement of one print.
OK, UNEXPLAINED, METADATA = "ok", "unexplained", "metadata"
# Why a series is withheld.
WHY_PASSES, WHY_METADATA = "consecutive", "metadata"
SIGNAL_TYPE = "accuracy_discrepancy"
UNTIL = "It stays withheld until it is re-verified or explained"
_MARKET_PAGE = re.compile(r"^markets/([a-z_]+)\.html$")


class AssessmentRefused(ValueError):
    """The committed records cannot be read: nothing is withheld on them, and the caller says so."""


def immaterial_exact(row: dict[str, Any]) -> bool:
    """An immaterial delta on an exact dataset: a defect to fix, not a V7 failure."""
    return row["result"] == "discrepancy" and row["material"] is False and row["kind"] == "exact"


def instant(text: str) -> datetime:
    return datetime.fromisoformat(text.replace("Z", "+00:00"))


def by_person(row: dict[str, Any]) -> bool:
    """A record a person committed (``verify/record.py``: verifier ``human (XX)``)."""
    return str(row["verifier"]).startswith("human (")


def clears(row: dict[str, Any]) -> bool:
    """A record that clears its print: graded ``pass``, or a failure marked ``explained``."""
    return row["result"] == "pass" or (row["result"] in GRADED and row["disposition"] == "explained")


@dataclass(frozen=True)
class SeriesState:
    """A series' state after its newest graded pass: what the site, the briefing and the relay read."""

    key: SeriesKey
    open: tuple[tuple[str | None, dict[str, Any]], ...]  # failing prints not yet cleared, oldest first
    failing: dict[str, Any] | None   # the newest failing record still open
    run: int                         # consecutive failing graded passes ending at the newest
    held: str | None                 # WHY_* while withheld
    held_by: dict[str, Any] | None   # the record the withholding rests on
    held_run: int                    # the run when it was withheld
    cleared_by: dict[str, Any] | None  # the record that cleared the last open print (nothing open)
    defect: dict[str, Any] | None    # an immaterial exact delta on the newest pass

    @property
    def anchor(self) -> str:
        return ledger_anchor(*self.key)

    @property
    def unexplained(self) -> bool:
        return bool(self.open)

    @property
    def record(self) -> dict[str, Any]:
        """The record the state is told by: the one it is withheld on, else the newest open failure."""
        row = self.held_by or self.failing
        if row is None:
            raise ValueError(f"{self.key}: no failing record to describe")
        return row

    @property
    def signature(self) -> str:
        """What changed, for the relay: a print opened or cleared, a new failing pass, withheld."""
        if not self.open:
            return "clear"
        dates = ",".join(obs or "-" for obs, _ in self.open)
        return f"open {dates}|{self.held or 'shown'}|run {self.run}"


@dataclass(frozen=True)
class Withholding:
    key: SeriesKey
    observation_date: str | None
    why: str
    record: dict[str, Any]
    passes: int
    route: tuple[str, str] | None  # (market slug, block id); None when no route exists

    @property
    def anchor(self) -> str:
        return ledger_anchor(*self.key)

    @property
    def reason(self) -> str:
        _, _, series = self.key
        when = f" as of {self.observation_date}" if self.observation_date else ""
        if self.why == WHY_METADATA:
            cause = f"failed its metadata check ({self.record['explanation']})"
        else:
            cause = (f"differed materially from {publisher_line(self.record)} on {self.passes} consecutive "
                     "verification passes, and nobody has explained why")
        return f"withheld: {series}{when} {cause}. {UNTIL}"


@dataclass(frozen=True)
class Assessment:
    series: dict[SeriesKey, SeriesState]
    withholdings: tuple[Withholding, ...]

    def unroutable(self) -> list[Withholding]:
        return [w for w in self.withholdings if w.route is None]


def publisher_line(row: dict[str, Any]) -> str:
    return publishers.attribution(row["publisher"]) if row["publisher"] else "the verifying publisher"


def _verdict(rows: Sequence[dict[str, Any]]) -> tuple[str, dict[str, Any]]:
    for row in rows:
        if row["result"] == "metadata fail" and row["disposition"] == "unexplained":
            return METADATA, row
    for row in rows:
        if material_unexplained(row):
            return UNEXPLAINED, row
    return OK, rows[0]


def route_for(key: SeriesKey) -> tuple[str, str] | None:
    page, stratum, series = key
    match = _MARKET_PAGE.match(page)
    if match is None:
        return None
    for slug, route_stratum, prefix, block_id in config.VERIFY_WITHHOLD_ROUTES:
        if slug == match.group(1) and route_stratum == stratum and series.startswith(prefix):
            return slug, block_id
    return None


def _walk(key: SeriesKey, passes: dict[str, list[dict[str, Any]]]) -> SeriesState:
    """Replay one series' graded passes, oldest first."""
    open_prints: dict[str | None, dict[str, Any]] = {}
    run, held_run = 0, 0
    held: str | None = None
    held_by: dict[str, Any] | None = None
    cleared_by: dict[str, Any] | None = None
    newest: list[dict[str, Any]] = []
    for at in sorted(passes, key=instant):
        newest = passes[at]
        prints: dict[str | None, list[dict[str, Any]]] = defaultdict(list)
        for row in newest:
            prints[row["observation_date"]].append(row)
        failed_now: dict[str, Any] | None = None
        for observed, rows in sorted(prints.items(), key=lambda item: item[0] or ""):
            verdict, row = _verdict(rows)
            if verdict != OK:
                failed_now = open_prints[observed] = row
                if verdict == METADATA and held is None:
                    held, held_by, held_run = WHY_METADATA, row, 0
                continue
            clearing = [r for r in rows if clears(r) and (held is None or by_person(r))]
            if observed in open_prints and clearing:
                del open_prints[observed]
                cleared_by = clearing[0]
        run = run + 1 if failed_now is not None else 0
        if failed_now is not None and held is None and run >= config.ACCURACY_WITHHOLD_AFTER_PASSES:
            held, held_by, held_run = WHY_PASSES, failed_now, run
        if not open_prints:  # released: every failing print re-verified or explained
            held, held_by, held_run = None, None, 0
            continue
        cleared_by = None
        if held_by is not None and held_by["observation_date"] not in open_prints:
            held_by = max(open_prints.values(), key=lambda r: instant(r["verified_at"]))  # still held on the rest
    failing = max(open_prints.values(), key=lambda r: instant(r["verified_at"])) if open_prints else None
    defects = [r for r in newest if immaterial_exact(r)]
    return SeriesState(key=key, open=tuple(open_prints.items()), failing=failing, run=run, held=held,
                       held_by=held_by, held_run=held_run, cleared_by=cleared_by,
                       defect=defects[0] if defects else None)


def assess(rows: Iterable[dict[str, Any]]) -> Assessment:
    """Every series' state and every series withheld, from validated records."""
    groups: dict[SeriesKey, dict[str, list[dict[str, Any]]]] = defaultdict(lambda: defaultdict(list))
    for row in rows:
        if row["result"] in GRADED:
            groups[(row["page"], row["stratum"], row["series"])][row["verified_at"]].append(row)
    series = {key: _walk(key, groups[key]) for key in sorted(groups)}
    withholdings = tuple(
        Withholding(key=key, observation_date=state.held_by["observation_date"], why=state.held,
                    record=state.held_by, passes=state.held_run, route=route_for(key))
        for key, state in series.items() if state.held is not None and state.held_by is not None
    )
    return Assessment(series=series, withholdings=withholdings)


def assess_directory(directory: Path) -> Assessment:
    try:
        return assess(load_records(directory))
    except LedgerRecordError as exc:
        raise AssessmentRefused(f"verification records unreadable: {exc}") from exc


# ---------------------------------------------------------------------------
# The product's answer: withheld blocks
# ---------------------------------------------------------------------------
def withhold_blocks(blocks: Sequence[Block], slug: str, withholdings: Iterable[Withholding], *,
                    ledger_anchors: frozenset[str]) -> list[Block]:
    """The market's blocks with every withheld series' block in the empty state, labelled ``withheld``.

    Whatever session the block now shows: a new print never lifts a withholding.
    The reason links the ledger row only when ``ledger_anchors`` (the ids the
    built ``accuracy.html`` renders) holds it: the promotion contract fails a
    dead anchor, and a verification result must never block a deploy. A row
    the ledger does not render (it refused, or the row left its window) leaves
    the reason standing without the link.
    """
    due: dict[str, list[Withholding]] = defaultdict(list)
    for each in withholdings:
        if each.route is not None and each.route[0] == slug:
            due[each.route[1]].append(each)
    out = []
    for block in blocks:
        hits = due.get(block.id, []) if block.is_ok else []
        if not hits:
            out.append(block)
            continue
        out.append(replace(
            block, state=STATE_EMPTY, reason="; ".join(w.reason for w in hits), data=None,
            extra={**block.extra, "withheld": True,
                   "withheld_ledger": [f"accuracy.html#{w.anchor}" for w in hits if w.anchor in ledger_anchors]},
        ))
    return out


# ---------------------------------------------------------------------------
# The briefing signal
# ---------------------------------------------------------------------------
def briefing_signals(assessment: Assessment) -> list[dict[str, Any]]:
    """``alert`` for a series withheld after consecutive failing passes; ``warning`` for one withheld on a
    metadata fail, or with a material discrepancy open and still shown."""
    signals = []
    for key, state in assessment.series.items():
        if not state.unexplained:
            continue
        page, _, series = key
        row = state.record
        observed = row["observation_date"] or ""
        when = f" as of {observed}" if observed else ""
        ledger = f"ledger: accuracy.html#{state.anchor}"
        if state.held == WHY_PASSES:
            severity = "alert"
            text = (f"Accuracy: {series} ({page}){when} differed materially from {publisher_line(row)} on "
                    f"{state.held_run} consecutive verification passes, unexplained — withheld "
                    f"from the site until it is re-verified or explained; {ledger}")
        elif state.held == WHY_METADATA:
            severity = "warning"
            text = (f"Accuracy: {series} ({page}){when} failed its metadata check ({row['explanation']}) — "
                    f"withheld from the next edition until it is re-verified or explained; {ledger}")
        else:
            severity = "warning"
            delta = f" by {row['delta_usd_mt']:+.2f} USD/MT" if row["delta_usd_mt"] is not None else ""
            text = (f"Accuracy: {series} ({page}){when} differed materially from {publisher_line(row)}{delta}, "
                    f"unexplained — still shown; an issue is filed for the owner; {ledger}")
        signals.append({"date": observed, "commodity": series, "signal_type": SIGNAL_TYPE,
                        "severity": severity, "description": text})
    return signals


def briefing_signals_from(directory: Path) -> list[dict[str, Any]]:
    """The briefing's accuracy signals; unreadable records are a warning signal, never a raised briefing."""
    try:
        return briefing_signals(assess_directory(directory))
    except Exception as exc:  # noqa: BLE001 — a verification result never fails the briefing (spec #639)
        why = (str(exc) if isinstance(exc, AssessmentRefused)
               else f"accuracy response failed: {type(exc).__name__}: {exc}")
        return [{"date": "", "commodity": "", "signal_type": SIGNAL_TYPE, "severity": "warning",
                 "description": f"Accuracy: {why} — no number is withheld on them and no signal is drawn "
                                "from them until they read"}]
