"""CI driver for the verify workflow: census every published edition (AL3 #642, spec #639).

``.github/workflows/verify-census.yml`` runs this after every Pages publisher
finishes and on a backstop schedule. Each run decides from state alone, never
from the event that woke it, so a run GitHub cancelled or never started is
caught up by the next one:

1. **Which editions were published.** Every run of a Pages publisher
   (``PUBLISHERS``) on main inside the lookback whose last deploy step that
   ran succeeded. A ``continue-on-error`` deploy step that failed still reads
   ``success`` in the API, so success is judged on the *last* one that ran:
   each failure starts the next retry step, so a later one running says the
   earlier one failed.
2. **What has been done.** The run logs already committed under
   ``verification/runs/`` (``--history``).
3. **What to do now.** A census of every check on each edition not yet
   censused; a retry of each check whose newest result on an edition is
   ``not yet published``, ``not checked`` or ``recomputed; legs not yet
   verified`` (a crush whose leg records may still land), until the check's
   ``retry_cap`` from the edition's publication runs out (then the last
   record stands). A ledger week runs from Friday 18:00 UTC to the next; the
   newest edition of its first census run is the weekly ledger edition, and
   its records carry ``L-YYYY-MM-DD-n``. A week whose Friday edition failed
   is stamped by the next census, never skipped.
   A check the edition was built before (its page lists none of the
   located blocks the check reads, #778) is logged ``skipped`` with the
   reason, writes no record, stays green and is never retried.

The page read is the deployed one: the publisher run's own Pages artifact
(``artifact.tar``, the bytes ``actions/deploy-pages`` published), never the
database. Its sha256 goes in the run log beside the artifact id and GitHub's
digest; each record carries its page's own sha256. An edition that cannot be
read (artifact expired, missing or ambiguous) gets ``not checked`` records
with the reason and turns the run red, like a check that crashed. A number not
checked only because its source was down, unreadable or moved on
(``record.SOURCE_CAUSES``, the record's typed ``cause``, #807) is the
publisher's outage: committed with its reason, a ``::warning::`` and the step
summary say so, the run stays green, and the dead-check relay (AL15 #771)
escalates a number not checked on 3 of its last 5 sessions. A stale source,
or one with no figure for what the page shows, is red (owner 2026-12-13).

Writes, under ``--out`` (the workflow commits them into ``verification/``):
``records/<date>/<stamp>-<check>-run<id>.jsonl`` and
``runs/<date>/<stamp>-run<id>.json``.

Exit status: 0 when every number planned was graded, or was ``not checked``
only for its source's cause (or nothing was due); 1 when a check crashed, an
edition could not be read, or a number is ``not checked`` for any other cause
of ours; 2 when the publishers' runs could not be listed.

Usage:
    python scripts/ci_verify.py --history verification --out "$RUNNER_TEMP/verification"
"""

from __future__ import annotations

import argparse
import hashlib
import io
import json
import os
import subprocess
import sys
import tarfile
import tempfile
import zipfile
from collections.abc import Sequence
from dataclasses import dataclass, field
from datetime import datetime, time, timedelta, timezone
from pathlib import Path
from typing import Any, Protocol

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from verify import ams_archive, census, record  # noqa: E402

# Every workflow that calls actions/deploy-pages. Each names its deploy steps
# with DEPLOY_STEP_PREFIX and keeps its Pages artifact ARTIFACT_RETENTION_DAYS
# (tests/test_verify_workflow.py pins both).
PUBLISHERS = ("deploy-dashboard.yml", "refresh-prices.yml", "world-edition.yml")
DEPLOY_STEP_PREFIX = "Deploy to GitHub Pages"
# Longer than the longest retry cap (MAGyP 72 h) plus a weekend of no runs.
ARTIFACT_RETENTION_DAYS = 4
# How far back an edition is still censused if a run missed it. Inside the
# artifact retention, so a missed edition is still readable.
LOOKBACK = timedelta(days=3)
# Before this PR, Pages artifacts were kept one day. The regime starts at its
# first run log, and reaches back only this far past it: an edition older than
# that was published before the regime and its artifact is gone.
FIRST_RUN_LOOKBACK = timedelta(hours=20)
# The weekly ledger edition (spec #639, V6). A ledger week opens Friday 18:00
# UTC and runs to the next; its first census carries the edition, so a week
# whose Friday edition failed is stamped by the next census, never skipped.
LEDGER_WEEKDAY, LEDGER_FROM = 4, time(18, 0)
# A run is created before it deploys: list runs created this much before the
# census window opens, then keep those whose deploy finished inside it.
RUN_TO_DEPLOY_SLACK = timedelta(days=1)
# AL9 #648: a crush recomputed while a leg was unverified is re-graded when a
# retry of that leg's own check (DCE's next morning) may have verified it.
RETRY_RESULTS = frozenset({"not yet published", "not checked", record.RECOMPUTED})


class GitHub(Protocol):
    def list_runs(self, workflow: str, created_since: datetime) -> list[dict[str, Any]]: ...
    def list_jobs(self, run_id: int) -> list[dict[str, Any]]: ...
    def list_artifacts(self, run_id: int) -> list[dict[str, Any]]: ...
    def download(self, artifact_id: int) -> bytes: ...


class GhCli:
    """The GitHub REST API through ``gh api`` (``GH_TOKEN`` in the workflow)."""

    def __init__(self, repo: str) -> None:
        self.repo = repo

    def _api(self, path: str, *fields: str) -> bytes:
        args = ["gh", "api", "-X", "GET", path]
        for value in fields:
            args += ["-f", value]
        return subprocess.run(args, capture_output=True, check=True).stdout

    def _json(self, path: str, *fields: str) -> dict[str, Any]:
        body: dict[str, Any] = json.loads(self._api(path, *fields))
        return body

    def list_runs(self, workflow: str, created_since: datetime) -> list[dict[str, Any]]:
        runs: list[dict[str, Any]] = []
        for page in range(1, 51):
            body = self._json(
                f"repos/{self.repo}/actions/workflows/{workflow}/runs", "branch=main", "status=completed",
                f"created=>={_iso(created_since)}", "per_page=100", f"page={page}",
            )
            total = int(body["total_count"])  # absent is malformed, never "no runs"
            runs.extend(body["workflow_runs"])
            if len(runs) >= total or not body["workflow_runs"]:
                if len(runs) != total:
                    raise RuntimeError(f"{workflow}: listed {len(runs)} runs of {total} since {_iso(created_since)}")
                return runs
        raise RuntimeError(f"{workflow}: more than 50 pages of runs since {_iso(created_since)}")

    def list_jobs(self, run_id: int) -> list[dict[str, Any]]:
        jobs: list[dict[str, Any]] = self._json(f"repos/{self.repo}/actions/runs/{run_id}/jobs", "per_page=100")["jobs"]
        return jobs

    def list_artifacts(self, run_id: int) -> list[dict[str, Any]]:
        found: list[dict[str, Any]] = self._json(
            f"repos/{self.repo}/actions/runs/{run_id}/artifacts", "per_page=100")["artifacts"]
        return found

    def download(self, artifact_id: int) -> bytes:
        return self._api(f"repos/{self.repo}/actions/artifacts/{artifact_id}/zip")


def _iso(when: datetime) -> str:
    return when.astimezone(timezone.utc).isoformat(timespec="seconds").replace("+00:00", "Z")


def _parse(stamp: str) -> datetime:
    return datetime.fromisoformat(stamp.replace("Z", "+00:00"))


@dataclass(frozen=True)
class Edition:
    workflow: str
    run_id: int
    run_attempt: int
    run_url: str | None
    published_at: datetime
    artifact: dict[str, Any] | None  # None exactly when `problem` says why it cannot be read
    problem: str | None = None

    def __post_init__(self) -> None:
        if (self.artifact is None) == (self.problem is None):
            raise ValueError(f"run {self.run_id}: an edition has an artifact or a reason it has none, not both/neither")


def deployed_at(jobs: list[dict[str, Any]]) -> datetime | None:
    """When the run's Pages deploy succeeded, or None when it published nothing."""
    ran = [step for job in jobs for step in job.get("steps", [])
           if str(step.get("name", "")).startswith(DEPLOY_STEP_PREFIX)
           and step.get("conclusion") not in (None, "skipped")]
    if not ran:
        return None
    last = max(ran, key=lambda step: _parse(step["completed_at"]))
    return _parse(last["completed_at"]) if last["conclusion"] == "success" else None


def pages_artifact(
    run_id: int, attempt: int, artifacts: list[dict[str, Any]]
) -> tuple[dict[str, Any] | None, str | None]:
    """The one Pages artifact of this attempt, or (None, why not)."""
    names = {"github-pages", f"github-pages-{attempt}"}
    matching = [a for a in artifacts if a.get("name") in names]
    if len(matching) != 1:
        return None, (f"run {run_id} attempt {attempt} carries {len(matching)} Pages artifacts named "
                      f"{sorted(names)}, expected one")
    artifact = matching[0]
    if artifact.get("expired"):
        return None, (f"the Pages artifact {artifact['name']} ({artifact['id']}) of run {run_id} expired "
                      f"{artifact.get('expires_at') or 'at an unstated time'}")
    return artifact, None


def published_editions(gh: GitHub, since: datetime) -> list[Edition]:
    editions = []
    for workflow in PUBLISHERS:
        for run in gh.list_runs(workflow, since - RUN_TO_DEPLOY_SLACK):
            when = deployed_at(gh.list_jobs(run["id"]))
            if when is None or when < since:
                continue
            attempt = int(run["run_attempt"])
            artifact, problem = pages_artifact(run["id"], attempt, gh.list_artifacts(run["id"]))
            editions.append(Edition(workflow, run["id"], attempt, run.get("html_url"), when, artifact, problem))
    return sorted(editions, key=lambda e: e.published_at)


# --- what has been done ------------------------------------------------------
@dataclass
class History:
    first_run: datetime | None = None
    # run id -> check -> (verified_at, results) of the newest attempt
    latest: dict[int, dict[str, tuple[datetime, list[str]]]] = field(default_factory=dict)
    ledger_editions: list[tuple[datetime, str]] = field(default_factory=list)


def read_history(root: Path) -> History:
    history = History()
    for path in sorted((root / "runs").rglob("*.json")):
        log = json.loads(path.read_text(encoding="utf-8"))
        when = _parse(log["verified_at"])
        history.first_run = when if history.first_run is None else min(history.first_run, when)
        if log.get("ledger_edition"):
            history.ledger_editions.append((when, log["ledger_edition"]))
        checks = history.latest.setdefault(int(log["edition"]["run_id"]), {})
        for name, outcome in log["checks"].items():
            if name not in checks or checks[name][0] <= when:
                checks[name] = (when, list(outcome["results"]))
    return history


# --- what to do now ----------------------------------------------------------
@dataclass(frozen=True)
class Task:
    edition: Edition
    kind: str  # "census" | "retry"
    checks: tuple[census.Check, ...]
    ledger_edition: str | None = None


def census_since(history: History, now: datetime) -> datetime:
    """The oldest publication time still censused."""
    start = history.first_run or now
    return max(now - LOOKBACK, start - FIRST_RUN_LOOKBACK)


def ledger_edition_due(history: History, now: datetime) -> str | None:
    """``L-<today>-1`` when the current ledger week (opened while the regime ran) has none yet.

    One edition per ledger week, so ``n`` is 1; a higher ``n`` is for a
    re-issued edition, which nothing issues yet.
    """
    back = (now.weekday() - LEDGER_WEEKDAY) % 7
    opens = datetime.combine((now - timedelta(days=back)).date(), LEDGER_FROM, tzinfo=timezone.utc)
    if opens > now:
        opens -= timedelta(days=7)
    if history.first_run is None or history.first_run >= opens:
        return None  # the regime was not running when this ledger week opened
    if any(when >= opens for when, _ in history.ledger_editions):
        return None
    return f"L-{now.date().isoformat()}-1"


def plan(editions: Sequence[Edition], history: History, now: datetime,
         checks: Sequence[census.Check] | None = None) -> list[Task]:
    checks = census.CHECKS if checks is None else checks  # the registry as it stands when called
    tasks = []
    for edition in editions:
        done = history.latest.get(edition.run_id)
        if done is None:
            tasks.append(Task(edition, "census", tuple(checks)))
            continue
        pending = tuple(
            check for check in checks
            if check.name not in done
            or (RETRY_RESULTS.intersection(done[check.name][1]) and now < edition.published_at + check.retry_cap)
        )
        if pending:
            tasks.append(Task(edition, "retry", pending))
    ledger = ledger_edition_due(history, now)
    censuses = [i for i, task in enumerate(tasks) if task.kind == "census"]
    if ledger and censuses:
        newest = censuses[-1]
        tasks[newest] = Task(tasks[newest].edition, "census", tasks[newest].checks, ledger)
    return tasks


# --- doing it ------------------------------------------------------------------
def _extract(blob: bytes, into: Path) -> str:
    """Unpack the Pages artifact zip's artifact.tar into ``into``; the tar's sha256."""
    with zipfile.ZipFile(io.BytesIO(blob)) as archive:
        names = archive.namelist()
        if names != ["artifact.tar"]:
            raise ValueError(f"a Pages artifact holds exactly artifact.tar, this one holds {names}")
        tar_bytes = archive.read("artifact.tar")
    with tarfile.open(fileobj=io.BytesIO(tar_bytes)) as tar:
        tar.extractall(into, filter="data")
    return hashlib.sha256(tar_bytes).hexdigest()


def sources_for(history: Path | None, out: Path) -> ams_archive.Sources:
    """AL7 #646: transcripts are read from the committed tree and this run's, and written to this run's
    ``sources/``, which the workflow commits into ``verification/sources/`` beside the records."""
    read = (history / "sources",) if history is not None else ()
    return ams_archive.Sources(read=(*read, out / "sources"), write=out / "sources")


def execute(task: Task, gh: GitHub, *, out: Path, now: datetime, verify_run: str | None,
            history: Path | None = None) -> list[census.Outcome]:
    edition = task.edition
    label = f"run{edition.run_id}"
    provenance: dict[str, Any] = {
        "workflow": edition.workflow, "run_id": edition.run_id, "run_attempt": edition.run_attempt,
        "run_url": edition.run_url, "published_at": _iso(edition.published_at),
        "artifact_id": edition.artifact["id"] if edition.artifact else None,
        "artifact_name": edition.artifact["name"] if edition.artifact else None,
        "artifact_digest": edition.artifact.get("digest") if edition.artifact else None,
        "artifact_tar_sha256": None,
    }
    problem = edition.problem
    records = out / "records"
    if edition.artifact is not None:
        with tempfile.TemporaryDirectory() as scratch:
            site = Path(scratch) / "site"
            try:
                provenance["artifact_tar_sha256"] = _extract(gh.download(edition.artifact["id"]), site)
            except (subprocess.CalledProcessError, OSError, ValueError, tarfile.TarError, zipfile.BadZipFile) as exc:
                problem = (f"the Pages artifact {edition.artifact['id']} of run {edition.run_id} "
                           f"could not be read: {exc}")
            else:
                outcomes = census.run(site, out=records, now=now, label=label, checks=task.checks,
                                      ledger_edition=task.ledger_edition, sources=sources_for(history, out),
                                      records=(history / "records",) if history is not None else ())
    if problem is not None:
        outcomes = census.unavailable(problem, out=records, now=now, label=label, checks=task.checks,
                                      ledger_edition=task.ledger_edition)
    stamp = now.astimezone(timezone.utc)
    log = {
        "verified_at": _iso(now),
        "verify_run": verify_run,
        "task": task.kind,
        "ledger_edition": task.ledger_edition,
        "edition": provenance,
        "unavailable": problem,
        "checks": {
            # A skipped check (the edition predates it, #778) writes no records and
            # no results: read_history counts it done, so it is never retried.
            o.check: {"records": o.path.relative_to(out).as_posix() if o.path is not None else None,
                      "results": list(o.results), "crashed": o.crashed, "skipped": o.skipped}
            for o in outcomes
        },
    }
    log_dir = out / "runs" / stamp.strftime("%Y-%m-%d")
    log_dir.mkdir(parents=True, exist_ok=True)
    with (log_dir / f"{stamp:%Y%m%dT%H%M%S%fZ}-{label}.json").open("x", encoding="utf-8") as handle:
        json.dump(log, handle, ensure_ascii=False, indent=1)
        handle.write("\n")
    return outcomes


def _summary(lines: list[str]) -> None:
    print("\n".join(lines))
    target = os.environ.get("GITHUB_STEP_SUMMARY")
    if target:
        with open(target, "a", encoding="utf-8") as handle:
            handle.write("\n".join(lines) + "\n")


def main(argv: Sequence[str] | None = None, *, gh: GitHub | None = None, now: datetime | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--history", type=Path, default=Path("verification"),
                        help="the committed verification/ tree (its runs/ say what is done)")
    parser.add_argument("--out", type=Path, required=True, help="where this run's records and run logs go")
    args = parser.parse_args(argv)
    now = now or datetime.now(timezone.utc)
    if gh is None:
        repo = os.environ.get("GITHUB_REPOSITORY", "")
        if not repo:
            print("ci_verify: GITHUB_REPOSITORY is not set", file=sys.stderr)
            return 2
        gh = GhCli(repo)
    verify_run = None
    if os.environ.get("GITHUB_RUN_ID"):
        verify_run = (f"{os.environ.get('GITHUB_SERVER_URL', 'https://github.com')}/"
                      f"{os.environ.get('GITHUB_REPOSITORY')}/actions/runs/{os.environ['GITHUB_RUN_ID']}")

    history = read_history(args.history)
    since = census_since(history, now)
    try:
        editions = published_editions(gh, since)
    except (subprocess.CalledProcessError, RuntimeError, KeyError, ValueError) as exc:
        detail = exc.stderr.decode(errors="replace") if isinstance(exc, subprocess.CalledProcessError) else exc
        print(f"::error title=Verify census could not list editions::{detail}", file=sys.stderr)
        return 2
    tasks = plan(editions, history, now)
    if not tasks:
        _summary([f"Verify census: nothing due ({len(editions)} edition(s) published since {_iso(since)}, "
                  "all done)."])
        return 0

    lines = ["## Verify census", "", "| edition | task | check | results |", "|---|---|---|---|"]
    failed = False
    outages: list[str] = []
    for task in tasks:
        outcomes = execute(task, gh, out=args.out, now=now, verify_run=verify_run, history=args.history)
        failed = failed or census.failed(outcomes)
        for check, causes in census.source_outages(outcomes).items():
            outages.append(f"{check} on {task.edition.workflow} run {task.edition.run_id}: "
                           + ", ".join(f"{n} not checked ({c})" for c, n in causes.items()))
        for o in outcomes:
            lines.append(f"| {task.edition.workflow} run {task.edition.run_id} | {task.kind}"
                         f"{' · ' + task.ledger_edition if task.ledger_edition else ''} | {o.check} | "
                         f"{_counts(o)}{' · crashed: ' + o.crashed if o.crashed else ''} |")
    if outages:
        lines += ["", "**Source outages** (the publisher's, not ours: warned, never red; the dead-check relay "
                  "escalates a streak):", "", *(f"- {line}" for line in outages)]
    _summary(lines)
    if outages:
        print("::warning title=Verify census: source outage::" + "; ".join(outages)
              + ". The not-checked records are committed with their cause.", file=sys.stderr)
    if failed:
        print("::error title=Verify census failed::a check crashed, an edition could not be read, or a number "
              "is not checked for a cause of ours (page, verifier). The not-checked records are committed with "
              "their cause.", file=sys.stderr)
    return 1 if failed else 0


def _counts(o: census.Outcome) -> str:
    """One check's results, each ``not checked`` split by its typed cause (#807)."""
    if o.skipped is not None:
        return f"skipped · {o.skipped}"
    parts = [f"{o.results.count(r)} {r}" for r in dict.fromkeys(o.results) if r != "not checked"]
    parts += [f"{o.unchecked.count(c)} not checked ({c})" for c in dict.fromkeys(o.unchecked)]
    return ", ".join(parts)


if __name__ == "__main__":
    sys.exit(main())
