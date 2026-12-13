"""CI driver for the event-triggered census (AL12 #652, spec #639).

Every revision of a basket print in the committed history is an event, and
each one triggers a mandatory check of the edition that displayed the old
print: every event when it happens, never a weekly quota.
``.github/workflows/verify-census.yml`` runs this in its own step. Like
``ci_verify.py`` it decides from state alone:

1. **Which prints were revised.** ``verify.revisions`` diffs every pair of
   consecutive ``data/history/`` snapshot commits inside the census lookback
   (read-only: ``git log``/``diff``/``show``). Revisions of one table and
   session between one pair of snapshots are one event.
2. **What has been done.** The event logs already committed under
   ``verification/events/`` (``--history``). An event whose check left a
   ``not checked`` or ``not yet published`` record is retried while it is
   inside the lookback.
3. **Which edition displayed the old print.** A deploy commits its snapshot
   before it publishes, so the edition that displayed the old print is the
   first one published from the table's last commit holding it up to the
   commit of the new one.
   Where none was published in between, the log says so and no record is
   written: nothing displayed the old print.
4. **The check.** Every scripted check of the table's strata runs on that
   edition's own Pages artifact. Its records dated the revised session (and,
   for a CBOT bar, naming the revised contract) are kept, tagged
   ``provider_revision`` or ``pre_final_capture`` with both prints in the
   explanation. A ``pre_final_capture`` is never a pass (as the CME sitting
   grades it, #651): a pass becomes ``discrepancy``, immaterial, explained.
   A stratum with no scripted check (stratum 1: the weekly human CME
   sitting) is named in the log.

Writes, under ``--out``: ``records/<date>/<stamp>-event-<check>-run<id>.jsonl``
and ``events/<date>/<stamp>-events.json``.

Exit status: 0 when every event's check was graded, or left a number ``not
checked`` only for its source's cause (warned, retried; #807), or none was due;
1 when any left a number ``not checked`` for a cause of ours (a crash, an
edition that could not be read, the page, the verifier); 2 when the history or
the publishers' runs could not be read.

Usage:
    python scripts/ci_verify_events.py --repo . --history verification --out "$RUNNER_TEMP/verification"
"""

from __future__ import annotations

import argparse
import dataclasses
import json
import os
import subprocess
import sys
import tarfile
import tempfile
import zipfile
from collections.abc import Sequence
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from scripts import ci_verify  # noqa: E402
from verify import census, events, record, revisions  # noqa: E402

NO_SCRIPTED_CHECK = {"1": "stratum 1 has no scripted check: the weekly human CME sitting (#651) grades it"}
NEVER_A_PASS = "pre-final capture, cause ours: never counted as a pass"


@dataclasses.dataclass(frozen=True)
class Event:
    """The revisions of one table and session between one pair of snapshots."""

    revisions: tuple[revisions.Revision, ...]

    @property
    def first(self) -> revisions.Revision:
        return self.revisions[0]

    @property
    def event_class(self) -> str:
        found = self.first.event_class
        for revision in self.revisions[1:]:
            found = events.stronger(found, revision.event_class)
        return found

    @property
    def note(self) -> str:
        """Both prints of every revision, for the record's explanation."""
        return "; ".join(r.both_prints for r in self.revisions)


    @property
    def contracts(self) -> frozenset[str]:
        return frozenset(r.contract for r in self.revisions if r.contract)

    @property
    def what(self) -> str:
        named = f"for {' / '.join(sorted(self.contracts))} " if self.contracts else ""
        return f"{named}dated {self.first.session}"

    @property
    def slug(self) -> str:
        """Unique per event in one run: the new snapshot, the table and the session."""
        return f"{self.first.after.sha[:12]}-{self.first.table}-{self.first.session}"

    def is_about(self, row: record.Record) -> bool:
        """Whether a record is of this event's print: its session, and its contract where the table names one."""
        if row.observation_date != self.first.session:
            return False
        shown = events.contracts_named(f"{row.series} {row.contract_or_window or ''}")
        return not self.contracts or bool(self.contracts.intersection(shown))


def group(found: Sequence[revisions.Revision]) -> list[Event]:
    by: dict[tuple[str, str, str, str], list[revisions.Revision]] = {}
    for revision in found:
        by.setdefault((revision.before.sha, revision.after.sha, revision.table, revision.session), []).append(revision)
    return [Event(tuple(members)) for members in by.values()]


def handled(history: Path) -> set[str]:
    """The revision ids a committed event log already closed."""
    done: set[str] = set()
    for path in sorted((history / "events").rglob("*.json")):
        for entry in json.loads(path.read_text(encoding="utf-8"))["events"]:
            if entry["closed"]:
                done.update(entry["revisions"])
    return done


def displayed_in(event: Event, editions: Sequence[ci_verify.Edition]) -> ci_verify.Edition | None:
    """The first edition published while the old print was the committed one."""
    first = event.first
    between = [e for e in editions if first.before.committed_at <= e.published_at < first.after.committed_at]
    return min(between, key=lambda e: e.published_at) if between else None


def _retag(row: record.Record, event: Event) -> record.Record:
    row = events.tagged(row, event.event_class, event.note)
    if event.event_class == "pre_final_capture" and row.result == "pass":
        return dataclasses.replace(row, result="discrepancy", material=False, disposition="explained",
                                   explanation=f"{NEVER_A_PASS}; {row.explanation}")
    if event.event_class == "pre_final_capture" and row.result == "discrepancy":
        return dataclasses.replace(row, disposition="explained", explanation=f"{NEVER_A_PASS}; {row.explanation}")
    return row


def execute(event: Event, edition: ci_verify.Edition, gh: ci_verify.GitHub, *, out: Path, now: datetime,
            history: Path, checks: Sequence[census.Check]) -> dict[str, Any]:
    """Run the event's checks on the edition; the log entry of what was written."""
    stamp = now.astimezone(timezone.utc)
    label = f"run{edition.run_id}"
    written: dict[str, Any] = {}
    with tempfile.TemporaryDirectory() as scratch:
        staging = Path(scratch) / "records"
        problem = edition.problem
        if edition.artifact is not None:
            site = Path(scratch) / "site"
            try:
                ci_verify._extract(gh.download(edition.artifact["id"]), site)
            except (subprocess.CalledProcessError, OSError, ValueError, tarfile.TarError, zipfile.BadZipFile) as exc:
                problem = (f"the Pages artifact {edition.artifact['id']} of run {edition.run_id} "
                           f"could not be read: {exc}")
            else:
                outcomes = census.run(site, out=staging, now=now, label=label, checks=checks,
                                      sources=ci_verify.sources_for(history, out),
                                      records=(out / "records", history / "records"))
        if problem is not None:
            outcomes = census.unavailable(problem, out=staging, now=now, label=label, checks=checks)
        for outcome in outcomes:
            if outcome.path is None:
                written[outcome.check] = {"records": None, "results": [], "unchecked": [], "skipped": outcome.skipped}
                continue
            rows = [record.Record(**row) for row in record.read(outcome.path)]
            # The check graded the whole page; the event is about one session's print.
            kept = [_retag(row, event) for row in rows if event.is_about(row) or row.result == "not checked"]
            if not kept:
                written[outcome.check] = {
                    "records": None, "results": [], "unchecked": [],
                    "skipped": (f"the edition displays no {outcome.check} number {event.what}; earlier "
                                "editions were not searched")}
                continue
            path = record.write(kept, out / "records" / stamp.strftime("%Y-%m-%d"),
                                f"{stamp:%Y%m%dT%H%M%S%fZ}-event-{outcome.check}-{label}-{event.slug}")
            written[outcome.check] = {"records": path.relative_to(out).as_posix(),
                                      "results": [row.result for row in kept],
                                      # #807: each not checked number's typed cause (record.write refused none without)
                                      "unchecked": [row.cause for row in kept if row.result == "not checked"],
                                      "skipped": None}
    return written


def _shallow_floor(repo: Path) -> datetime | None:
    """The oldest commit a shallow clone holds, or None for a full one."""
    def git(*args: str) -> str:
        return subprocess.run(["git", "-C", str(repo), *args], capture_output=True, check=True, text=True).stdout
    if git("rev-parse", "--is-shallow-repository").strip() != "true":
        return None
    stamps = git("log", "--format=%cI").split()
    return min(datetime.fromisoformat(stamp) for stamp in stamps)


def main(argv: Sequence[str] | None = None, *, gh: ci_verify.GitHub | None = None, now: datetime | None = None,
         checks: Sequence[census.Check] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--repo", type=Path, default=Path("."), help="the checkout whose data/history/ is diffed")
    parser.add_argument("--history", type=Path, default=Path("verification"),
                        help="the committed verification/ tree (its events/ say what is done)")
    parser.add_argument("--out", type=Path, required=True, help="where this run's records and event log go")
    args = parser.parse_args(argv)
    now = now or datetime.now(timezone.utc)
    checks = census.CHECKS if checks is None else checks
    if gh is None:
        repo = os.environ.get("GITHUB_REPOSITORY", "")
        if not repo:
            print("ci_verify_events: GITHUB_REPOSITORY is not set", file=sys.stderr)
            return 2
        gh = ci_verify.GhCli(repo)

    since = now - ci_verify.LOOKBACK
    try:
        floor = _shallow_floor(args.repo)
        if floor is not None and floor > since:
            raise revisions.HistoryReadError(
                f"the clone is shallow from {ci_verify._iso(floor)}, after the lookback's start "
                f"{ci_verify._iso(since)}: snapshots would be missed")
        scan = revisions.detect(args.repo, since=since)
        done = handled(args.history)
        due = [event for event in group(scan.revisions) if not {r.id for r in event.revisions} <= done]
        editions = ci_verify.published_editions(gh, since) if due else []
    except (subprocess.CalledProcessError, revisions.HistoryReadError, RuntimeError, KeyError, ValueError) as exc:
        detail = exc.stderr if isinstance(exc, subprocess.CalledProcessError) else exc
        print(f"::error title=Event census could not read its state::{detail}", file=sys.stderr)
        return 2
    lines = [f"Event census: {len(scan.revisions)} revision(s) on basket keys in {scan.pairs} snapshot pair(s) "
             f"since {ci_verify._iso(since)}; {len(due)} event(s) due."]
    lines += [f"not compared: {note}" for note in scan.not_compared]
    if not due:
        ci_verify._summary(lines)
        return 0

    lines += ["", "| event | session | prints | edition | check | results |", "|---|---|---|---|---|---|"]
    entries = []
    failed = False
    outages: list[str] = []
    for event in due:
        first = event.first
        mine = [check for check in checks if check.stratum in first.strata]
        unscripted = [why for stratum, why in NO_SCRIPTED_CHECK.items() if stratum in first.strata]
        edition = displayed_in(event, editions)
        entry: dict[str, Any] = {
            "revisions": [r.id for r in event.revisions], "event_class": event.event_class, "table": first.table,
            "session": first.session, "strata": list(first.strata), "prints": [r.both_prints for r in event.revisions],
            "before": {"sha": first.before.sha, "committed_at": ci_verify._iso(first.before.committed_at)},
            "after": {"sha": first.after.sha, "committed_at": ci_verify._iso(first.after.committed_at)},
            "edition": None, "checks": {}, "unscripted": unscripted, "note": None, "closed": True,
        }
        where = "—"
        if edition is None:
            entry["note"] = "no edition was published between the two snapshots: nothing displayed the old print"
        elif not mine:
            entry["note"] = "no scripted check reads this table's strata"
        if edition is not None:
            entry["edition"] = {"workflow": edition.workflow, "run_id": edition.run_id,
                                "published_at": ci_verify._iso(edition.published_at)}
            where = f"{edition.workflow} run {edition.run_id}"
        if edition is not None and mine:
            entry["checks"] = execute(event, edition, gh, out=args.out, now=now, history=args.history, checks=mine)
            results = {result for written in entry["checks"].values() for result in written["results"]}
            # Retried by the next run while inside the lookback, as the census retries (not yet published too).
            entry["closed"] = not ci_verify.RETRY_RESULTS.intersection(results)
            for name, written in entry["checks"].items():
                ours = [cause for cause in written["unchecked"] if cause not in record.SOURCE_CAUSES]
                failed = failed or bool(ours)
                theirs = [cause for cause in written["unchecked"] if cause in record.SOURCE_CAUSES]
                if theirs:
                    outages.append(f"{name} on {where} ({first.table} {first.session}): " + ", ".join(
                        f"{theirs.count(c)} not checked ({c})" for c in dict.fromkeys(theirs)))
        entries.append(entry)
        shown = entry["checks"] or {"—": {"results": [], "skipped": entry["note"]}}
        for name, outcome in shown.items():
            counts = (outcome["skipped"] if outcome["skipped"] else
                      ", ".join(f"{outcome['results'].count(r)} {r}" for r in dict.fromkeys(outcome["results"])))
            lines.append(f"| {event.event_class} · {first.table} | {first.session} | {len(event.revisions)} | "
                         f"{where} | {name} | {counts} |")
    stamp = now.astimezone(timezone.utc)
    log_dir = args.out / "events" / stamp.strftime("%Y-%m-%d")
    log_dir.mkdir(parents=True, exist_ok=True)
    verify_run = None
    if os.environ.get("GITHUB_RUN_ID"):
        verify_run = (f"{os.environ.get('GITHUB_SERVER_URL', 'https://github.com')}/"
                      f"{os.environ.get('GITHUB_REPOSITORY')}/actions/runs/{os.environ['GITHUB_RUN_ID']}")
    with (log_dir / f"{stamp:%Y%m%dT%H%M%S%fZ}-events.json").open("x", encoding="utf-8") as handle:
        json.dump({"verified_at": ci_verify._iso(now), "verify_run": verify_run, "task": "event",
                   "since": ci_verify._iso(since), "not_compared": list(scan.not_compared), "events": entries},
                  handle, ensure_ascii=False, indent=1)
        handle.write("\n")
    if outages:
        lines += ["", "**Source outages** (the publisher's, not ours: warned and retried, never red):", "",
                  *(f"- {line}" for line in outages)]
    ci_verify._summary(lines)
    if outages:
        print("::warning title=Event census: source outage::" + "; ".join(outages)
              + ". The not-checked records are committed with their cause and retried.", file=sys.stderr)
    if failed:
        print("::error title=Event census: numbers not checked::an event's check crashed, the edition could not "
              "be read, or a number is not checked for a cause of ours. The not-checked records are committed "
              "with their cause.", file=sys.stderr)
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
