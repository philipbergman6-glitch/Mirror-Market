"""What a failed accuracy check triggers (AL13 #653, spec #639 "What a failure triggers").

Read from the **committed verification records alone** (``verification/records/``,
validated by ``app.accuracy_ledger.load_records``). The product never calls the
verifier, and nothing here can fail a deploy: a caller that cannot read the
records says so loudly and withholds nothing (``AssessmentRefused``).

The owner's response table, as decided here:

* **material · unexplained** (a ``discrepancy`` or ``metadata fail`` that is
  material with disposition ``unexplained``): the number stays shown, the
  next briefing carries a ``warning`` signal, and the verify workflow files a
  ``backlog:integrity`` + ``accuracy-discrepancy`` issue
  (``scripts/ci_accuracy_discrepancy.py``).
* **the same number material-unexplained on**
  ``config.ACCURACY_WITHHOLD_AFTER_PASSES`` **consecutive passes**: the product
  withholds it and the signal becomes ``alert``.
* **metadata fail**: withheld on the next edition (signal ``warning``).
* **immaterial delta on an exact dataset**: a ``backlog:integrity`` defect
  (the relay's job); nothing on the site changes.

**What "the same number" is.** A *printed number*: one series on one page
(``page``, ``stratum``, ``series``) at one ``observation_date``. A pass is the
records sharing one ``verified_at`` (one census run, as on the ledger). Only
graded results count (``pass``, ``discrepancy``, ``metadata fail``): a pass
that could not grade the number neither extends nor breaks its run.

**Why the print, not the series, is withheld.** The verifier reads the
rendered page, so a withheld block can never be graded again: a withholding
keyed on the series alone could never lift. Keyed on the print, it holds while
the block still shows that session's number and lifts when either a later pass
grades the same print as not material-unexplained (it re-verified) or the
block moves on to a new session's print, which is shown and checked afresh.

**How it is withheld.** Through the block envelope (``app.blocks``): the block
that renders the number becomes ``empty`` with a reason naming the number and
a link to its ledger row (``accuracy.html#<anchor>``). No new state word, no
number invented, nothing removed silently. The block is found by
``config.VERIFY_WITHHOLD_ROUTES``; it is withheld when it shows the print's
date (``as_of`` / ``week_end`` in its data) or shows no date at all (a wrong
number is worse than a gap, invariant 11).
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
from app.accuracy_ledger import LedgerRecordError, ledger_anchor, load_records
from app.blocks import STATE_EMPTY, Block
from verify import publishers

SeriesKey = tuple[str, str, str]  # (page, stratum, series)

GRADED = ("pass", "discrepancy", "metadata fail")
# A verdict: one pass's judgement of one printed number.
OK, UNEXPLAINED, METADATA = "ok", "unexplained", "metadata"
# Why a print is withheld.
WHY_PASSES, WHY_METADATA = "consecutive", "metadata"
SIGNAL_TYPE = "accuracy_discrepancy"
_MARKET_PAGE = re.compile(r"^markets/([a-z_]+)\.html$")
# Block data keys that carry the date a block shows (ISO strings).
_DATE_KEYS = ("as_of", "week_end")


class AssessmentRefused(ValueError):
    """The committed records cannot be read: nothing is withheld on them, and the caller says so."""


def material_unexplained(row: dict[str, Any]) -> bool:
    return row["result"] in ("discrepancy", "metadata fail") and row["material"] is True \
        and row["disposition"] == "unexplained"


def immaterial_exact(row: dict[str, Any]) -> bool:
    """An immaterial delta on an exact dataset: a defect to fix, not a V7 failure."""
    return row["result"] == "discrepancy" and row["material"] is False and row["kind"] == "exact"


def instant(text: str) -> datetime:
    return datetime.fromisoformat(text.replace("Z", "+00:00"))


@dataclass(frozen=True)
class Verdict:
    verified_at: datetime
    verdict: str                 # OK | UNEXPLAINED | METADATA
    record: dict[str, Any]       # the record the verdict rests on (the worst of the pass)


@dataclass(frozen=True)
class Print:
    """One printed number's graded history, oldest pass first."""

    key: SeriesKey
    observation_date: str | None
    verdicts: tuple[Verdict, ...]

    @property
    def failing_run(self) -> int:
        """Consecutive failing passes ending at the newest one."""
        run = 0
        for v in reversed(self.verdicts):
            if v.verdict == OK:
                break
            run += 1
        return run

    @property
    def withheld(self) -> str | None:
        """WHY_METADATA / WHY_PASSES when the print is withheld, else None."""
        if not self.verdicts:
            return None
        if self.verdicts[-1].verdict == METADATA:
            return WHY_METADATA
        if self.failing_run >= config.ACCURACY_WITHHOLD_AFTER_PASSES:
            return WHY_PASSES
        return None


@dataclass(frozen=True)
class SeriesState:
    """A number's state as of its newest graded pass: what the briefing and the relay read."""

    key: SeriesKey
    latest: Print                # the print the newest graded pass checked
    record: dict[str, Any]       # that pass's worst record
    unexplained: bool            # material · unexplained on the newest pass
    withheld: str | None         # WHY_* when that print is withheld
    defect: dict[str, Any] | None  # an immaterial exact delta on the newest pass

    @property
    def anchor(self) -> str:
        return ledger_anchor(*self.key)

    @property
    def signature(self) -> str:
        """What changed, for the relay: a new print, a new failing pass, withholding or re-verify."""
        return (f"{'unexplained' if self.unexplained else 'clear'}|{self.withheld or 'shown'}|"
                f"{self.latest.observation_date}|{self.latest.failing_run}")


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
        page, _, series = self.key
        when = f" as of {self.observation_date}" if self.observation_date else ""
        if self.why == WHY_METADATA:
            cause = f"failed its metadata check ({self.record['explanation']})"
        else:
            cause = (f"differed materially from {publisher_line(self.record)} on {self.passes} consecutive "
                     "verification passes, and nobody has explained why")
        return f"withheld: {series}{when} {cause}. It stays withheld until it re-verifies"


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
        if row["result"] == "metadata fail":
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


def assess(rows: Iterable[dict[str, Any]]) -> Assessment:
    """Every number's state and every print withheld, from validated records."""
    groups: dict[tuple[SeriesKey, str | None], dict[str, list[dict[str, Any]]]] = defaultdict(
        lambda: defaultdict(list))
    for row in rows:
        if row["result"] not in GRADED:
            continue
        key = (row["page"], row["stratum"], row["series"])
        groups[(key, row["observation_date"])][row["verified_at"]].append(row)

    prints: dict[tuple[SeriesKey, str | None], Print] = {}
    for (key, observed), passes in groups.items():
        verdicts = []
        for at in sorted(passes, key=instant):
            verdict, record = _verdict(passes[at])
            verdicts.append(Verdict(instant(at), verdict, record))
        prints[(key, observed)] = Print(key, observed, tuple(verdicts))

    newest: dict[SeriesKey, Print] = {}
    for (key, _), each in prints.items():
        known = newest.get(key)
        if known is None or (each.verdicts[-1].verified_at, each.observation_date or "") > (
                known.verdicts[-1].verified_at, known.observation_date or ""):
            newest[key] = each

    series = {}
    for key, latest in sorted(newest.items()):
        last = latest.verdicts[-1]
        same_pass = groups[(key, latest.observation_date)][last.record["verified_at"]]
        defects = [r for r in same_pass if immaterial_exact(r)]
        series[key] = SeriesState(
            key=key, latest=latest, record=last.record,
            unexplained=any(material_unexplained(r) for r in same_pass),
            withheld=latest.withheld, defect=defects[0] if defects else None,
        )

    withholdings = tuple(
        Withholding(key=each.key, observation_date=each.observation_date, why=why,
                    record=each.verdicts[-1].record, passes=each.failing_run, route=route_for(each.key))
        for (_, _), each in sorted(prints.items(), key=lambda item: (item[0][0], item[0][1] or ""))
        if (why := each.withheld) is not None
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
def _shown_dates(data: Any) -> set[str]:
    found: set[str] = set()
    if isinstance(data, dict):
        for key, value in data.items():
            if key in _DATE_KEYS and isinstance(value, str):
                found.add(value[:10])
            else:
                found |= _shown_dates(value)
    elif isinstance(data, list | tuple):
        for value in data:
            found |= _shown_dates(value)
    return found


def _shows(block: Block, withholding: Withholding) -> bool:
    """The block shows the withheld print: its date, or no date at all (fail closed)."""
    if withholding.observation_date is None:
        return True
    shown = _shown_dates(block.data)
    return not shown or withholding.observation_date in shown


def withhold_blocks(blocks: Sequence[Block], slug: str, withholdings: Iterable[Withholding], *,
                    ledger_anchors: frozenset[str]) -> list[Block]:
    """The market's blocks with every withheld print's block in the empty state.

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
        hits = [w for w in due.get(block.id, []) if block.is_ok and _shows(block, w)]
        if not hits:
            out.append(block)
            continue
        out.append(replace(
            block, state=STATE_EMPTY, reason="; ".join(w.reason for w in hits), data=None,
            extra={**block.extra, "withheld_ledger": [f"accuracy.html#{w.anchor}" for w in hits
                                                       if w.anchor in ledger_anchors]},
        ))
    return out


# ---------------------------------------------------------------------------
# The briefing signal
# ---------------------------------------------------------------------------
def briefing_signals(assessment: Assessment) -> list[dict[str, Any]]:
    """``alert`` for a print withheld after consecutive failing passes; ``warning`` for an
    unexplained material discrepancy still shown, or a metadata fail."""
    signals = []
    for key, state in assessment.series.items():
        if not (state.unexplained or state.withheld):
            continue
        page, _, series = key
        observed = state.latest.observation_date or ""
        row = state.record
        when = f" as of {observed}" if observed else ""
        ledger = f"ledger: accuracy.html#{state.anchor}"
        if state.withheld == WHY_PASSES:
            severity = "alert"
            text = (f"Accuracy: {series} ({page}){when} differed materially from {publisher_line(row)} on "
                    f"{state.latest.failing_run} consecutive verification passes, unexplained — withheld "
                    f"from the site until it re-verifies; {ledger}")
        elif state.withheld == WHY_METADATA:
            severity = "warning"
            text = (f"Accuracy: {series} ({page}){when} failed its metadata check ({row['explanation']}) — "
                    f"withheld from the next edition until it re-verifies; {ledger}")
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
