"""CI relay: a failed accuracy check becomes owner work (AL13 #653, spec #639 "What a failure triggers").

Runs in the verify workflow after the records are committed, and reads them
alone (``app.verification_response``, the same decision the site and the
briefing make). One issue per *number* (``page`` + ``stratum`` + ``series``):

- **a material · unexplained print open** on the number: opens a
  ``backlog:integrity`` + ``accuracy-discrepancy`` issue, assigned to the
  repository owner with a ``config.ACCURACY_ISSUE_DEADLINE_BUSINESS_DAYS``
  business-day deadline, linking the ledger row (``accuracy.html#<anchor>``);
  the label is created if missing. It is commented **only when the number's
  state changes** (a print failing or cleared, a new failing pass, withheld)
  and closed only when every failing print is re-graded ``pass`` or marked
  ``explained`` — a later session's print passing closes nothing (owner
  2026-12-09).
- **an immaterial delta on an exact dataset**: opens a ``backlog:integrity``
  defect for the number (it does not count against V7). A defect is a person's
  to close: it is never commented or closed here.

"Before" is what the open issue last said (a marker in each body/comment), as
in ``scripts/ci_briefing_blocks.py``, so the relay keeps no memory of its own.
Each issue's title carries the number's ledger anchor, which is how the ledger
page links it without writing anything back.

A relay, not a gate: the workflow step is ``continue-on-error`` and nothing
here touches a deploy. One that cannot decide (records unreadable, a ``gh``
call failing) says so as an ``::error`` annotation and exits 1, never a guess.

Usage:
    python scripts/ci_accuracy_discrepancy.py --records verification/records \\
        --records "$RUNNER_TEMP/verification/records"
    python scripts/ci_accuracy_discrepancy.py --records verification/records --dry-run
"""

from __future__ import annotations

import argparse
import json
import os
import re
import subprocess
import sys
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import date, timedelta
from pathlib import Path
from typing import Any, Protocol

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

import config  # noqa: E402 — needs the project root on sys.path
from app import verification_response as response  # noqa: E402
from app.accuracy_ledger import DISCREPANCY_LABEL, LedgerRecordError, load_records  # noqa: E402

INTEGRITY_LABEL = "backlog:integrity"
DISCREPANCY = "discrepancy"
DEFECT = "defect"
_MARKER = re.compile(r"<!-- accuracy-(discrepancy|defect): (\{.*?\}) -->")


class RelayError(RuntimeError):
    """The relay cannot tell what the records or the open issues say."""


# --- GitHub ------------------------------------------------------------------------
class GitHub(Protocol):
    def open_issues(self, label: str) -> list[dict[str, Any]]: ...  # number, title, body
    def thread(self, number: int) -> list[str]: ...                   # body, then each comment
    def ensure_label(self, name: str, description: str, color: str) -> None: ...
    def create(self, title: str, labels: Sequence[str], body: str, assignee: str) -> None: ...
    def comment(self, number: int, body: str) -> None: ...
    def close(self, number: int, body: str) -> None: ...


def _gh(*args: str) -> str:
    return subprocess.run(["gh", *args], capture_output=True, text=True, check=True).stdout


class GhCli:
    """Issues through ``gh`` (``GH_TOKEN`` in the workflow)."""

    def open_issues(self, label: str) -> list[dict[str, Any]]:
        found: list[dict[str, Any]] = json.loads(_gh(
            "issue", "list", "--label", label, "--state", "open", "--json", "number,title,body", "--limit", "500"))
        return found

    def thread(self, number: int) -> list[str]:
        view = json.loads(_gh("issue", "view", str(number), "--json", "body,comments"))
        return [view.get("body") or "", *[c.get("body") or "" for c in view.get("comments") or []]]

    def ensure_label(self, name: str, description: str, color: str) -> None:
        _gh("label", "create", name, "--force", "--description", description, "--color", color)

    def create(self, title: str, labels: Sequence[str], body: str, assignee: str) -> None:
        args = ["issue", "create", "--title", title, "--body", body, "--assignee", assignee]
        for label in labels:
            args += ["--label", label]
        _gh(*args)

    def comment(self, number: int, body: str) -> None:
        _gh("issue", "comment", str(number), "--body", body)

    def close(self, number: int, body: str) -> None:
        _gh("issue", "close", str(number), "--comment", body)


# --- what the issues say ----------------------------------------------------------
def marker(kind: str, key: response.SeriesKey, signature: str) -> str:
    return f"<!-- accuracy-{kind}: {json.dumps({'key': list(key), 'state': signature}, ensure_ascii=False)} -->"


def _markers(text: str) -> list[tuple[str, response.SeriesKey, str]]:
    out = []
    for kind, raw in _MARKER.findall(text):
        try:
            payload = json.loads(raw)
            key = tuple(str(part) for part in payload["key"])
            state = str(payload["state"])
        except (json.JSONDecodeError, KeyError, TypeError) as exc:
            print(f"::warning title=Unreadable accuracy issue marker::{type(exc).__name__}: {exc} — "
                  "the marker is ignored, so its issue may be duplicated or left as it is")
            continue
        if len(key) != 3:
            print(f"::warning title=Unreadable accuracy issue marker::key {list(key)} is not page, stratum, "
                  "series — ignored")
            continue
        out.append((kind, (key[0], key[1], key[2]), state))
    return out


def open_by_key(gh: GitHub, label: str, kind: str) -> dict[response.SeriesKey, int]:
    """The open issue of each number, read from the marker its body carries (oldest issue wins)."""
    found: dict[response.SeriesKey, int] = {}
    for issue in sorted(gh.open_issues(label), key=lambda i: int(i["number"])):
        for marked, key, _ in _markers(issue.get("body") or ""):
            if marked != kind:
                continue
            if key in found:
                print(f"::warning title=Duplicate accuracy issue::#{issue['number']} repeats #{found[key]} "
                      f"for {key[2]} on {key[0]} — only #{found[key]} is kept up to date")
            else:
                found[key] = int(issue["number"])
    return found


def last_said(thread: Sequence[str], kind: str) -> str | None:
    for text in reversed(thread):
        for marked, _, state in reversed(_markers(text)):
            if marked == kind:
                return state
    return None


# --- what to say ------------------------------------------------------------------
def business_days_after(start: date, days: int) -> date:
    """``days`` Mon-Fri days after ``start``; public holidays are not counted."""
    when = start
    while days:
        when += timedelta(days=1)
        if when.weekday() < 5:
            days -= 1
    return when


def ledger_url(state: response.SeriesState) -> str:
    return f"{config.SITE_URL}accuracy.html#{state.anchor}"


def _run_url() -> str:
    repo, run_id = os.environ.get("GITHUB_REPOSITORY", ""), os.environ.get("GITHUB_RUN_ID", "")
    if repo and run_id:
        return f"{os.environ.get('GITHUB_SERVER_URL', 'https://github.com')}/{repo}/actions/runs/{run_id}"
    return "(run URL unavailable — not running in GitHub Actions?)"


def _value(value: Any, unit: Any) -> str:
    return "—" if value is None else f"{value} {unit or ''}".strip()


def _facts(state: response.SeriesState, row: dict[str, Any] | None = None) -> list[str]:
    row = state.record if row is None else row
    open_dates = ", ".join(obs or "(no date)" for obs, _ in state.open)
    delta = "—" if row["delta_usd_mt"] is None else f"{row['delta_usd_mt']:+.4f} USD/MT"
    threshold = "—" if row["threshold"] is None else f"{row['threshold']} USD/MT"
    return [
        f"- **Number:** {row['series']} on `{row['page']}`, stratum {row['stratum']}, "
        f"as of {row['observation_date'] or '(no observation date recorded)'}"
        + (f" · **failing prints open:** {open_dates}" if open_dates else ""),
        f"- **Shown:** {_value(row['displayed_value'], row['displayed_unit'])} · "
        f"**verifying value:** {_value(row['source_value'], row['source_unit'])} "
        f"({response.publisher_line(row)})",
        f"- **Difference:** {delta} (material above {threshold}) · result `{row['result']}`, "
        f"{'material' if row['material'] else 'immaterial'}, {row['disposition']}",
        f"- **What the verifier found:** {row['explanation']}",
        f"- **Checked:** {row['verified_at']} by `{row['verifier']}`, edition generated {row['site_edition']}",
        f"- **Ledger row:** {ledger_url(state)}",
    ]


_RELEASE = ("a person's record in `verification/records` (verifier `human (XX)`) re-grading the failing "
            "print `pass` or marking it `explained`")


def _site_line(state: response.SeriesState) -> str:
    run = state.run
    if state.held == response.WHY_PASSES:
        return (f"**On the site:** withheld after {state.held_run} consecutive failing passes, whatever session "
                f"it shows, until {_RELEASE}; the briefing carries an `alert`.")
    if state.held == response.WHY_METADATA:
        return (f"**On the site:** a metadata fail, so withheld from the next edition, whatever session it shows, "
                f"until {_RELEASE}; the briefing carries a `warning`.")
    return (f"**On the site:** still shown ({run} consecutive failing pass{'es' if run != 1 else ''}; "
            f"withheld at {config.ACCURACY_WITHHOLD_AFTER_PASSES}); the briefing carries a `warning`.")


def title(state: response.SeriesState, kind: str) -> str:
    page, stratum, series = state.key
    head = "Accuracy discrepancy" if kind == DISCREPANCY else "Accuracy defect (immaterial, exact dataset)"
    return f"{head}: {series} on {page} (stratum {stratum}) [{state.anchor}]"


def open_body(state: response.SeriesState) -> str:
    deadline = business_days_after(response.instant(state.record["verified_at"]).date(),
                                   config.ACCURACY_ISSUE_DEADLINE_BUSINESS_DAYS)
    return "\n".join([
        "The accuracy check found this number **materially different** from its verifying publisher, "
        "and nobody has explained why yet.",
        "",
        *_facts(state),
        "",
        _site_line(state),
        "",
        f"**Owner:** explain or fix within {config.ACCURACY_ISSUE_DEADLINE_BUSINESS_DAYS} business days, "
        f"**by {deadline.isoformat()}** (weekends skipped; public holidays not counted). The issue closes "
        "itself only when every failing print is re-graded `pass` or marked `explained` in "
        "`verification/records`; a later session's print passing does not close it.",
        "",
        "Filed by the verify workflow from the committed records (`scripts/ci_accuracy_discrepancy.py`, "
        "AL13 #653, spec #639). Deploys are never blocked by it.",
        f"Run: {_run_url()}",
        marker(DISCREPANCY, state.key, state.signature),
    ])


def change_body(state: response.SeriesState) -> str:
    return "\n".join([
        "**State changed** on the newest pass:", "", *_facts(state), "", _site_line(state), "",
        f"Run: {_run_url()}", marker(DISCREPANCY, state.key, state.signature),
    ])


def close_body(state: response.SeriesState, row: dict[str, Any]) -> str:
    graded = "`pass`" if row["result"] == "pass" else f"`{row['result']}`, explained ({row['explanation']})"
    word = "Re-verified" if row["result"] == "pass" else "Explained"
    return "\n".join([
        f"**{word}:** the record at {row['verified_at']} by `{row['verifier']}` graded {row['series']} "
        f"(as of {row['observation_date']}) {graded}. No failing print is open, so nothing is withheld "
        "on it. Closing.",
        "", f"Ledger row: {ledger_url(state)}", f"Run: {_run_url()}",
        marker(DISCREPANCY, state.key, state.signature),
    ])


def defect_body(state: response.SeriesState) -> str:
    facts = _facts(state, state.defect)
    return "\n".join([
        "The accuracy check found an **immaterial** difference on an **exact** dataset: below the economic "
        "threshold, so it does not count against V7, but an exact source should match to its display "
        "rounding. Something in the chain is off.",
        "", *facts, "",
        "A person closes this once the cause is found; the relay never closes or comments on it.",
        "",
        "Filed by the verify workflow from the committed records (`scripts/ci_accuracy_discrepancy.py`, "
        "AL13 #653, spec #639).",
        f"Run: {_run_url()}",
        marker(DEFECT, state.key, "open"),
    ])


# --- the relay ---------------------------------------------------------------------
@dataclass(frozen=True)
class Plan:
    open: list[response.SeriesState]
    comment: list[tuple[int, response.SeriesState]]
    close: list[tuple[int, response.SeriesState, dict[str, Any]]]
    defects: list[response.SeriesState]


def plan(assessment: response.Assessment, gh: GitHub | None) -> Plan:
    wanted = {key: s for key, s in assessment.series.items() if s.unexplained}
    defects = {key: s for key, s in assessment.series.items() if s.defect is not None}
    if gh is None:  # dry run: as if no issue were open
        return Plan(list(wanted.values()), [], [], list(defects.values()))
    existing = open_by_key(gh, DISCREPANCY_LABEL, DISCREPANCY)
    to_open, to_comment, to_close = [], [], []
    for key, state in wanted.items():
        number = existing.get(key)
        if number is None:
            to_open.append(state)
        elif last_said(gh.thread(number), DISCREPANCY) != state.signature:
            to_comment.append((number, state))
    for key, number in existing.items():
        if key in wanted:
            continue
        graded = assessment.series.get(key)
        if graded is None or graded.cleared_by is None:
            print(f"::warning title=Accuracy issue left open::#{number} names {key[2]} on {key[0]}, which no "
                  "record clears: left as it is")
            continue
        to_close.append((number, graded, graded.cleared_by))
    open_defects = open_by_key(gh, INTEGRITY_LABEL, DEFECT)
    return Plan(to_open, to_comment, to_close, [s for key, s in defects.items() if key not in open_defects])


def read(directories: Sequence[Path]) -> response.Assessment:
    rows = []
    for directory in directories:
        try:
            rows += load_records(directory)
        except LedgerRecordError as exc:
            raise RelayError(f"verification records unreadable: {exc}") from exc
    return response.assess(rows)


def main(argv: Sequence[str] | None = None, *, gh: GitHub | None = None) -> int:
    try:
        return _relay(argv, gh)
    except (RelayError, subprocess.CalledProcessError, OSError, KeyError, ValueError) as exc:
        detail = getattr(exc, "stderr", None) or ""
        message = " ".join(f"{type(exc).__name__}: {exc} {detail}".split())  # one line for the annotation
        print(f"::error title=Accuracy discrepancy relay could not decide::{message}")
        return 1


def _relay(argv: Sequence[str] | None, gh: GitHub | None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--records", type=Path, action="append", default=None,
                        help="a verification records directory (repeatable: committed tree, then this run's)")
    parser.add_argument("--owner", default=os.environ.get("GITHUB_REPOSITORY_OWNER"),
                        help="who an issue is assigned to (default: $GITHUB_REPOSITORY_OWNER)")
    parser.add_argument("--dry-run", action="store_true", help="print what would be filed; never call GitHub")
    args = parser.parse_args(argv)
    committed, *new = args.records or [config.VERIFICATION_RECORDS_DIR]
    directories = [committed]  # the committed tree must exist: load_records refuses a missing one
    for directory in new:
        if directory.is_dir():
            directories.append(directory)
        else:
            print(f"No records from this run under {directory}: judging the committed tree alone.")
    assessment = read(directories)

    if args.dry_run:
        dry = plan(assessment, None)
        print(f"Dry run over {', '.join(map(str, directories))}: {len(assessment.series)} graded number(s), "
              f"{len(assessment.withholdings)} series withheld.")
        for state in dry.open:
            print(f"WOULD OPEN  [{DISCREPANCY_LABEL}, {INTEGRITY_LABEL}] {title(state, DISCREPANCY)}")
        for state in dry.defects:
            print(f"WOULD OPEN  [{INTEGRITY_LABEL}] {title(state, DEFECT)}")
        for each in assessment.withholdings:
            print(f"WITHHELD    {each.reason} (route {each.route or 'none'})")
        if not (dry.open or dry.defects or assessment.withholdings):
            print("Nothing to file and nothing withheld.")
        return 0

    if not args.owner:
        raise RelayError("no owner to assign: --owner / GITHUB_REPOSITORY_OWNER is not set")
    gh = gh or GhCli()
    todo = plan(assessment, gh)
    if todo.open:
        gh.ensure_label(DISCREPANCY_LABEL, "Automated: an accuracy check found a number materially wrong, "
                        "unexplained (AL13 #653)", "B60205")
    for state in todo.open:
        print(f"Opening: {title(state, DISCREPANCY)}")
        gh.create(title(state, DISCREPANCY), (INTEGRITY_LABEL, DISCREPANCY_LABEL), open_body(state), args.owner)
    for number, state in todo.comment:
        print(f"State changed on #{number} ({state.signature}) — commenting")
        gh.comment(number, change_body(state))
    for number, state, row in todo.close:
        print(f"Re-verified or explained — closing #{number}")
        gh.close(number, close_body(state, row))
    for state in todo.defects:
        print(f"Opening defect: {title(state, DEFECT)}")
        gh.create(title(state, DEFECT), (INTEGRITY_LABEL,), defect_body(state), args.owner)
    if not (todo.open or todo.comment or todo.close or todo.defects):
        print("No accuracy issue to open, comment on or close.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
