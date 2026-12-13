"""CI relay: a verification check ``not checked`` on consecutive sessions is a dead check (AL15 #771, spec #639).

The verify workflow only warns on a ``not checked`` record whose cause is the
source's (#807), and a warning reads the same for a publisher down for a day
and one down for a week. This relay
keeps a rolling issue (label ``ci-dead-check``) for the second case, as
``scripts/ci_dead_source.py`` does for layers:

- a check ``not checked`` on ``config.DEAD_SOURCE_SESSIONS`` consecutive
  sessions → open the issue, or comment on it;
- a dead check that recovers → comment, with the streak it closed;
- nothing dead → close the issue.

It comments **only on a state change**. The streak is read from the committed
``verification/`` tree alone (``runs/`` logs and the ``records/`` files they
name), never a second store. "Before" is the same computation without this
run's files (``--new``), so the relay needs no memory of its own.

**What a check is:** the check that wrote the record plus the record's
``stratum`` + ``series``, so one number of a check can be dead while its
other numbers pass.

**What a session is:** the UTC date an edition was published. Per check, a
session's edition is the newest edition published that day on which the check
ran (not skipped), and its verdict is the check's newest outcome there (the
last retry wins, as in ``ci_verify.read_history``):

- ``not checked`` → extends the streak;
- a crashed check, or an edition that could not be read → every number of
  the check is unchecked: extends every one of its streaks;
- ``not yet published`` never counts (#771): it neither extends nor breaks,
  like a session with no edition. CEPEA, AMS, JSE MTM and the ECB/PTAX FX
  checks turn an overdue publication into ``not checked`` themselves, so a
  publisher gone for good escalates; ``dce`` (page date past DCE's last trade
  date) and ``magyp`` (no DINEM circular yet) have no due time and can stay
  ``not yet published`` forever, which this relay never sees;
- any other result breaks it. ``pass``, ``discrepancy``, ``metadata fail``
  and ``recomputed; legs not yet verified`` were graded; ``unverifiable`` and
  ``nothing to verify`` are the check working as designed;
- a number the check did not write on an edition it ran on breaks it (the
  check works; the number is not displayed, or a crash record's check-level
  series is no longer needed);
- a session with no edition, or one whose every edition skipped the check
  (it predates the check, #778), is neutral: it neither extends nor breaks.

A relay, not a gate: the workflow step is ``continue-on-error``. A relay that
cannot decide (a malformed run log, a records file it names missing, a ``gh``
call failing) says so as an ``::error`` annotation and exits 1, never a guess.

Usage:
    python scripts/ci_dead_check.py --history verification --new "$RUNNER_TEMP/verification"
    python scripts/ci_dead_check.py --history verification --dry-run   # print the streaks, touch nothing
"""

from __future__ import annotations

import argparse
import json
import os
import subprocess
import sys
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import date, datetime
from pathlib import Path
from typing import Protocol

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

import config  # noqa: E402 — needs the project root on sys.path
from verify import record  # noqa: E402

DEAD_LABEL = "ci-dead-check"
DEAD_TITLE = "CI: dead check — verification not checked for consecutive sessions"
NOT_CHECKED = "not checked"
NOT_YET_PUBLISHED = "not yet published"

Key = tuple[str, str, str]  # (check, stratum, series)


class VerificationUnreadable(ValueError):
    """The committed verification/ tree cannot be read as ci_verify writes it."""


# --- reading verification/ -----------------------------------------------------
@dataclass(frozen=True)
class Outcome:
    """One check's result on one edition, from one verify run log."""

    check: str
    run_id: int
    published_at: datetime
    verified_at: datetime
    skipped: bool
    # Set when no number of the check was graded: the check crashed, or the
    # edition could not be read.
    unchecked_whole: str | None
    # (stratum, series) -> (result, explanation): the series' first not-checked
    # record in the file, else its first record (one file = one run of the check).
    numbers: dict[tuple[str, str], tuple[str, str | None]]


def _parse(stamp: str) -> datetime:
    return datetime.fromisoformat(stamp.replace("Z", "+00:00"))


def _numbers(path: Path) -> dict[tuple[str, str], tuple[str, str | None]]:
    if not path.is_file():
        raise VerificationUnreadable(f"{path}: named by a run log but missing")
    numbers: dict[tuple[str, str], tuple[str, str | None]] = {}
    for n, line in enumerate(path.read_text(encoding="utf-8").splitlines(), 1):
        if not line.strip():
            continue
        row = json.loads(line)
        if row["result"] not in record.RESULTS:
            raise VerificationUnreadable(f"{path}:{n}: result {row['result']!r} is not one of {record.RESULTS}")
        key = (str(row["stratum"]), str(row["series"]))
        # Several records can share a series (one per displayed contract, fx-zar):
        # one of them not checked leaves the series not checked.
        if key not in numbers or (row["result"] == NOT_CHECKED and numbers[key][0] != NOT_CHECKED):
            numbers[key] = (row["result"], row.get("explanation"))
    if not numbers:
        raise VerificationUnreadable(f"{path}: a records file with no record")
    return numbers


def read_verification(roots: Sequence[Path]) -> list[Outcome]:
    """Every check outcome logged under each root's ``runs/``; records resolved under the same root."""
    outcomes = []
    for root in roots:
        for path in sorted((root / "runs").rglob("*.json")):
            try:
                log = json.loads(path.read_text(encoding="utf-8"))
                run_id = int(log["edition"]["run_id"])
                published, verified = _parse(log["edition"]["published_at"]), _parse(log["verified_at"])
                for name, entry in log["checks"].items():
                    skipped = entry.get("skipped") is not None
                    if skipped:
                        outcomes.append(Outcome(name, run_id, published, verified, True, None, {}))
                        continue
                    if not entry["records"]:
                        raise VerificationUnreadable(f"check {name!r} names no records file and was not skipped")
                    whole = (f"verifier crashed: {entry['crashed']}" if entry.get("crashed")
                             else f"edition unavailable: {log['unavailable']}" if log.get("unavailable") else None)
                    outcomes.append(Outcome(name, run_id, published, verified, False, whole,
                                            _numbers(root / entry["records"])))
            except (KeyError, TypeError, ValueError) as exc:
                raise VerificationUnreadable(f"{path}: {type(exc).__name__}: {exc}") from exc
    return outcomes


# --- the streak ------------------------------------------------------------------
@dataclass(frozen=True)
class Streak:
    """An open ``not checked`` streak of one number of one check, counted in sessions."""

    check: str
    stratum: str
    series: str
    sessions: int
    first_session: date
    last_session: date
    reason: str | None  # the newest not-checked record's explanation
    # The streak runs from the check's first session on record: the record
    # cannot see further back, so ``sessions`` is a floor (as for layers, #566).
    opens_at_record_start: bool


def dead_checks(outcomes: Sequence[Outcome], *, threshold: int | None = None) -> dict[Key, Streak]:
    """Numbers of checks ``not checked`` on the last ``threshold``+ sessions (default 3)."""
    threshold = config.DEAD_SOURCE_SESSIONS if threshold is None else threshold
    if threshold < 1:
        raise ValueError(f"threshold {threshold}: a streak is at least 1 session")
    # The newest outcome per (edition, check): a retry supersedes the census.
    newest: dict[tuple[int, str], Outcome] = {}
    for o in outcomes:
        known = newest.get((o.run_id, o.check))
        if known is None or known.verified_at <= o.verified_at:
            newest[(o.run_id, o.check)] = o
    # Per check, per session (UTC publication date): the newest edition it ran on.
    by_check: dict[str, dict[date, Outcome]] = {}
    for o in newest.values():
        if o.skipped:
            continue
        day = by_check.setdefault(o.check, {})
        session = o.published_at.date()
        if session not in day or (day[session].published_at, day[session].run_id) < (o.published_at, o.run_id):
            day[session] = o
    out = {}
    for check, days in sorted(by_check.items()):
        ordered = [days[d] for d in sorted(days)]
        keys = sorted({k for o in newest.values() if o.check == check for k in o.numbers})
        for stratum, series in keys:
            unchecked: list[tuple[date, str | None]] = []  # (session, reason), newest first
            broken = False
            for o in reversed(ordered):
                if o.unchecked_whole is not None:
                    unchecked.append((o.published_at.date(), o.unchecked_whole))
                    continue
                result, why = o.numbers.get((stratum, series), (None, None))
                if result == NOT_YET_PUBLISHED:
                    continue  # never counts: neither extends nor breaks (#771)
                if result != NOT_CHECKED:
                    broken = True
                    break
                unchecked.append((o.published_at.date(), why))
            if len(unchecked) >= threshold:
                out[(check, stratum, series)] = Streak(
                    check, stratum, series, len(unchecked), unchecked[-1][0], unchecked[0][0], unchecked[0][1],
                    opens_at_record_start=not broken,
                )
    return out


# --- the relay ---------------------------------------------------------------------
class GitHub(Protocol):
    def open_issue(self) -> int | None: ...
    def create(self, title: str, label: str, body: str) -> None: ...
    def comment(self, number: int, body: str) -> None: ...
    def close(self, number: int, body: str) -> None: ...


def _gh(*args: str) -> str:
    return subprocess.run(["gh", *args], capture_output=True, text=True, check=True).stdout


class GhCli:
    """The rolling issue through ``gh`` (``GH_TOKEN`` in the workflow)."""

    def open_issue(self) -> int | None:
        """By label, else by exact title: a label listing can lag a fresh label (#725, ci_dead_source)."""
        issues = json.loads(_gh("issue", "list", "--label", DEAD_LABEL, "--state", "open",
                                "--json", "number", "--limit", "1"))
        if issues:
            return int(issues[0]["number"])
        listed = json.loads(_gh("api", "repos/{owner}/{repo}/issues?state=open&per_page=100"))
        titled = sorted(int(i["number"]) for i in listed if i.get("title") == DEAD_TITLE)
        if titled:
            print(f"::warning::the label listing shows no open {DEAD_LABEL} issue but #{titled[0]} "
                  "carries its title — using it")
            return titled[0]
        return None

    def create(self, title: str, label: str, body: str) -> None:
        _gh("label", "create", label, "--force", "--description",
            "Automated alert: a verification check not checked for consecutive sessions", "--color", "B60205")
        _gh("issue", "create", "--title", title, "--label", label, "--body", body)

    def comment(self, number: int, body: str) -> None:
        _gh("issue", "comment", str(number), "--body", body)

    def close(self, number: int, body: str) -> None:
        _gh("issue", "close", str(number), "--comment", body)


def _name(key: Key) -> str:
    check, stratum, series = key
    return f"`{check}` · stratum {stratum} · {series}"


def _line(streak: Streak) -> str:
    key = (streak.check, streak.stratum, streak.series)
    if streak.opens_at_record_start:
        span = (f"at least {streak.sessions} consecutive sessions — every one on record for the check "
                f"(through {streak.last_session.isoformat()})")
    else:
        span = (f"{streak.sessions} consecutive sessions "
                f"({streak.first_session.isoformat()} → {streak.last_session.isoformat()})")
    return f"- {_name(key)}: not checked {span}; newest reason: {streak.reason or '(none recorded)'}"


def _run_url() -> str:
    repo, run_id = os.environ.get("GITHUB_REPOSITORY", ""), os.environ.get("GITHUB_RUN_ID", "")
    if repo and run_id:
        return f"{os.environ.get('GITHUB_SERVER_URL', 'https://github.com')}/{repo}/actions/runs/{run_id}"
    return "(run URL unavailable — not running in GitHub Actions?)"


def build_body(now: dict[Key, Streak], newly: list[Key], recovered: dict[Key, Streak]) -> str:
    lines: list[str] = []
    if newly:
        lines += [f"**Now dead** (≥ {config.DEAD_SOURCE_SESSIONS} sessions not checked):",
                  *[_line(now[key]) for key in newly], ""]
    if recovered:
        lines += ["**Recovered:**", *[
            f"- {_name(key)} is checked again after {streak.sessions} not-checked session(s) "
            f"({streak.first_session.isoformat()} → {streak.last_session.isoformat()})"
            for key, streak in sorted(recovered.items())
        ], ""]
    still = sorted(set(now) - set(newly))
    if still:
        lines += ["**Still dead:**", *[_line(now[key]) for key in still], ""]
    lines += [
        "A session is an edition's UTC publication date; a day with no edition is neutral. "
        "`not yet published` never counts. Record: `verification/runs/` + `verification/records/` "
        "(`scripts/ci_dead_check.py`).",
        f"Run: {_run_url()}",
    ]
    return "\n".join(lines)


def main(argv: Sequence[str] | None = None, *, gh: GitHub | None = None) -> int:
    try:
        return _relay(argv, gh)
    except (VerificationUnreadable, subprocess.CalledProcessError, OSError, KeyError, ValueError) as exc:
        detail = getattr(exc, "stderr", None) or ""
        message = " ".join(f"{exc} {detail}".split())  # one line: a workflow command ends at the newline
        print(f"::error title=Dead-check relay could not decide::{message}")
        return 1


def _relay(argv: Sequence[str] | None, gh: GitHub | None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--history", type=Path, default=Path("verification"),
                        help="the committed verification/ tree, before this run's files")
    parser.add_argument("--new", type=Path, default=None,
                        help="this run's records and run logs (ci_verify --out), committed by the step before")
    parser.add_argument("--dry-run", action="store_true", help="print every open streak; never call GitHub")
    args = parser.parse_args(argv)
    if not (args.history / "runs").is_dir():
        raise VerificationUnreadable(f"{args.history}/runs is not a directory: not a verification/ tree")

    roots = [args.history]
    if args.new is not None and (args.new / "runs").is_dir():
        roots.append(args.new)
    elif args.new is not None:
        print(f"No run logs from this run under {args.new}: judging the committed tree alone.")
    outcomes = read_verification(roots)
    now = dead_checks(outcomes)

    if args.dry_run:
        open_streaks = dead_checks(outcomes, threshold=1)
        print(f"{len(open_streaks)} open not-checked streak(s); dead at {config.DEAD_SOURCE_SESSIONS} sessions:")
        for key, streak in open_streaks.items():
            plural = "s" if streak.sessions != 1 else ""
            floor = " (at least: every session on record)" if streak.opens_at_record_start else ""
            print(f"{'DEAD' if key in now else 'open'}  {_name(key)}: {streak.sessions} session{plural}{floor}, "
                  f"{streak.first_session.isoformat()} → {streak.last_session.isoformat()}; {streak.reason}")
        return 0

    before = dead_checks(read_verification([args.history]))
    newly = sorted(set(now) - set(before))
    recovered = {key: before[key] for key in sorted(set(before) - set(now))}
    gh = gh or GhCli()
    existing = gh.open_issue()

    if not now:
        if existing is None:
            print(f"No dead check and no open {DEAD_LABEL} issue — nothing to do.")
            return 0
        print(f"No dead check — closing #{existing}.")
        gh.close(existing, build_body(now, newly, recovered))
        return 0
    if existing is None:
        print(f"Dead check(s): {', '.join(_name(k) for k in now)} — opening a {DEAD_LABEL} issue.")
        gh.create(DEAD_TITLE, DEAD_LABEL, build_body(now, sorted(now), recovered))
        return 0
    if newly or recovered:
        print(f"Dead-check state changed: {len(newly)} new, {len(recovered)} recovered — commenting on #{existing}.")
        gh.comment(existing, build_body(now, newly, recovered))
    else:
        print(f"Dead checks unchanged ({len(now)}) — no comment.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
