"""CI relay: a v1-vs-trusted reconciliation divergence opens a rolling issue (#239).

Owner decision on #239 (2026-11-25): the ``reconcile-trusted`` job stays as a
drift detector on probation until the 2027-03-01 checkpoint. Its alarm is one
rolling issue (label ``ci-reconcile-divergence``), **never a red Update
Dashboard run**: a red deploy run must keep meaning "the edition did not go
out", and this job does not gate the publish.

Per pilot, from its JSON report in ``data/reconciliation/`` and the exit code
the workflow captured for its step:

- exit 0/1 with a matching report → graded: ``reconciled``, ``diverged``, or a
  no-session/no-circular day (nothing to compare);
- exit 2 → ``unavailable`` (upstream down or a payload that would not parse —
  not evidence about the trusted path, so one such run never opens the issue);
- no exit code and step outcome ``failure``/``cancelled`` → ``unavailable``:
  the step was killed by its own ``timeout-minutes`` before recording a code
  (#668; the step budgets sum below the job's, so this relay still runs);
- no exit code otherwise → ``not_run`` (the step was skipped, e.g. after a
  failed install);
- anything else — exit 1 without a diverged report, exit 0 without a report, an
  unknown code → ``errored``. A crashed reconciler is a dead detector, and a
  detector that dies silently is the failure invariant 1 forbids, so it alarms.

A pilot that graded nothing this run (no session, unavailable, not run,
errored) **carries** its previous divergences: not re-checking a leg is not
the same as it having recovered. An ``errored`` key clears only when the
reconciler next writes a report; an unavailable or skipped run carries it. The state is the set of alarm keys
(``cbot:Soybean Meal``, ``fx:ZAR/USD``, ``magyp:FOB``, ``<pilot>:errored``,
``<pilot>:unavailable``), written into each issue body or comment as a hidden
marker; "before" is the newest marker on the open issue.

**A blind detector alarms (#668).** A pilot ``unavailable`` for
``config.RECONCILE_UNAVAILABLE_ALARM_RUNS`` runs in a row raises
``<pilot>:unavailable``; it clears on the first run whose step gets an answer.
The streak is read from earlier runs, not kept: this relay writes the run's
pilot states to ``data/reconciliation/relay_outcome.json``, the workflow
uploads it in the ``trusted-reconciliation`` artifact, and a later run walks
back over completed main runs' artifacts (``unavailable_streaks`` has the
counting rule). No issue, DB or committed file holds the count. If that
read fails, this run's own alarms are still raised: streaks count this run
only, the issue body says the lookback failed, and the relay exits 1.

It comments **only on a state change**, and closes the issue once nothing is
diverged. FX pairs in ``trust.read_path.V1_SOURCE_DIFFERS`` (CNY, BRL) are never
graded by ``scripts/reconcile_fx.py``; they are listed here as "not compared:
v1 source differs" and cannot open the issue.

Like ``scripts/ci_dead_source.py`` it is a relay: the workflow step is
``continue-on-error`` and a broken relay never reddens a run. On a CI runner
``data/reconciliation/`` is gitignored, so every report it reads is this run's.

Usage:
    python scripts/ci_reconcile_alert.py --exit magyp=0 --exit cbot=1 --exit fx=0 [--report-dir PATH]
"""

from __future__ import annotations

import argparse
import json
import logging
import os
import re
import subprocess
import sys
import tempfile
from collections.abc import Iterable, Iterator, Mapping
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

PROJECT_ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(PROJECT_ROOT))

import config  # noqa: E402 — needs the project root on sys.path

logging.basicConfig(level=logging.INFO, format="%(levelname)s — %(message)s")
logger = logging.getLogger(__name__)

ALARM_LABEL = "ci-reconcile-divergence"
ALARM_TITLE = "CI: trusted reconciliation alarm"
DEFAULT_REPORT_DIR = PROJECT_ROOT / "data" / "reconciliation"
WORKFLOW_FILE = "deploy-dashboard.yml"
#: The artifact the workflow uploads from ``data/reconciliation/`` after this
#: relay ran, and the file in it that records this run's pilot states (#668).
ARTIFACT_NAME = "trusted-reconciliation"
OUTCOME_FILE = "relay_outcome.json"

#: Pilot key → (report file, display name), in body order.
PILOTS: dict[str, tuple[str, str]] = {
    "magyp": ("magyp_fob.json", "MAGyP FOB"),
    "cbot": ("cbot_benchmarks.json", "CBOT named contracts (DT-16)"),
    "fx": ("fx.json", "Required FX"),
}

GRADED_STATUSES = frozenset({"reconciled", "diverged"})
NOTHING_TO_COMPARE = frozenset({"no_session", "no_circular"})
#: ``steps.<id>.outcome`` values of a step that started and was then killed.
KILLED_OUTCOMES = frozenset({"failure", "cancelled"})

_MARKER = "reconcile-alarm-state"
_MARKER_RE = re.compile(r"<!-- " + _MARKER + r": (.*?) -->")


@dataclass
class PilotResult:
    """What one pilot's step said this run."""

    pilot: str
    state: str  # reconciled | diverged | nothing_to_compare | unavailable | not_run | errored
    detail: str
    diverged: dict[str, str] = field(default_factory=dict)  # alarm key → one-line reason
    not_compared: list[str] = field(default_factory=list)
    streak: int = 0  # consecutive unavailable runs, this one included (#668); 0 unless unavailable

    @property
    def graded(self) -> bool:
        return self.state in GRADED_STATUSES


def _gh(*args: str) -> str:
    result = subprocess.run(["gh", *args], capture_output=True, text=True, check=True)
    return result.stdout


def run_url() -> str:
    server = os.environ.get("GITHUB_SERVER_URL", "https://github.com")
    repo = os.environ.get("GITHUB_REPOSITORY", "")
    run_id = os.environ.get("GITHUB_RUN_ID", "")
    if repo and run_id:
        return f"{server}/{repo}/actions/runs/{run_id}"
    return "(run URL unavailable — not running in GitHub Actions?)"


# ---------------------------------------------------------------------------
# Reading the reports
# ---------------------------------------------------------------------------


def _counts(reconciliation: dict[str, Any]) -> str:
    return (
        f"{reconciliation.get('matched_rows', 0)} matched, "
        f"{len(reconciliation.get('missing_in_trusted') or [])} only in v1, "
        f"{len(reconciliation.get('missing_in_legacy') or [])} only in trusted, "
        f"{len(reconciliation.get('field_differences') or [])} field differences"
    )


def _diverged_items(pilot: str, report: dict[str, Any]) -> dict[str, str]:
    if pilot == "magyp":
        reconciliation = report.get("reconciliation") or {}
        return {"magyp:FOB": f"circular {report.get('resolved_day')}: {_counts(reconciliation)}"}
    if pilot == "cbot":
        rules = report.get("rejected_by_rule") or {}
        rule_note = (
            "; ledger rejected by rule: " + ", ".join(f"`{rule}` ×{n}" for rule, n in sorted(rules.items()))
            if rules else ""
        )
        return {
            f"cbot:{item['commodity']}": _counts(item["reconciliation"]) + rule_note
            for item in report.get("commodities") or []
            if not (item.get("reconciliation") or {}).get("reconciled", False)
        }
    if pilot == "fx":
        session = report.get("session")
        by_pair = {item.get("pair"): item for item in report.get("pairs") or []}
        return {
            f"fx:{pair}": f"session {session}: "
            + _counts((by_pair.get(pair) or {}).get("reconciliation") or {})
            for pair in report.get("diverged_pairs") or []
        }
    raise ValueError(f"unknown pilot {pilot!r}")


def classify(pilot: str, exit_code: str | None, report_dir: Path, outcome: str | None = None) -> PilotResult:
    """One pilot's state from its step's exit code, its step outcome and its report.

    ``outcome`` is the workflow's ``steps.<id>.outcome`` (before
    ``continue-on-error``). A step records its exit code as its last act, so
    no code means the step either never started (outcome ``skipped`` or
    unknown → ``not_run``) or was killed before it could record one. What kills
    a reconcile step while the relay still runs is its own ``timeout-minutes``:
    a cancelled run never reaches this relay (``if: !cancelled()``), and the
    steps' budgets sum below the job's, so a step timeout cannot take the
    relay down with it (#668).
    A killed step (outcome ``failure`` or ``cancelled``) is ``unavailable``:
    the upstream did not answer in time, which says nothing about the trusted
    path. A step that *succeeded* without recording its code is ``errored``.
    """
    filename, _ = PILOTS[pilot]
    path = report_dir / filename
    report: dict[str, Any] | None = None
    if path.exists():
        try:
            report = json.loads(path.read_text(encoding="utf-8"))
        except json.JSONDecodeError as exc:
            return PilotResult(pilot, "errored", f"report {filename} is not JSON ({exc})")
    not_compared = [
        f"{item.get('pair')} — {item.get('reason')}" for item in (report or {}).get("not_compared") or []
    ]

    code = (exit_code or "").strip()
    step_outcome = (outcome or "").strip()
    if code == "" and step_outcome in KILLED_OUTCOMES:
        return PilotResult(pilot, "unavailable",
                           f"the step timed out before recording an exit code (outcome `{step_outcome}`)")
    if code == "" and step_outcome == "success":
        return PilotResult(pilot, "errored", "the step succeeded but recorded no exit code")
    if code == "":
        return PilotResult(pilot, "not_run", "the step did not run", not_compared=not_compared)
    if code == "2":
        return PilotResult(pilot, "unavailable", "upstream unavailable or unparseable (exit 2)")
    if code not in {"0", "1"}:
        return PilotResult(pilot, "errored", f"unexpected exit code {code}")
    if report is None:
        return PilotResult(pilot, "errored", f"exit {code} but no report {filename} — the reconciler crashed")

    status = str(report.get("status"))
    if code == "1" and status != "diverged":
        return PilotResult(pilot, "errored", f"exit 1 with report status `{status}` — the reconciler crashed")
    if code == "0" and status == "diverged":
        return PilotResult(pilot, "errored", "exit 0 with a diverged report — the exit code and report disagree")
    if status in NOTHING_TO_COMPARE:
        return PilotResult(pilot, "nothing_to_compare", f"`{status}`: nothing published to compare",
                           not_compared=not_compared)
    if status not in GRADED_STATUSES:
        return PilotResult(pilot, "errored", f"report status `{status}` is not one this relay knows")
    diverged = _diverged_items(pilot, report) if status == "diverged" else {}
    if status == "diverged" and not diverged:
        return PilotResult(pilot, "errored", "report says diverged but names no diverged leg")
    return PilotResult(pilot, status, "reconciled" if status == "reconciled" else "diverged",
                       diverged=diverged, not_compared=not_compared)


# ---------------------------------------------------------------------------
# Unavailable streaks (#668)
# ---------------------------------------------------------------------------

#: Pilot states that are no evidence about the upstream either way: the step
#: never ran. Like a run with no outcome record at all, they are skipped.
_NO_EVIDENCE = frozenset({"not_run"})


def unavailable_streaks(
    this_run: Mapping[str, str], prior: Iterable[Mapping[str, str] | None], *, cap: int,
) -> dict[str, int]:
    """Consecutive ``unavailable`` runs per pilot that is unavailable this run.

    ``this_run`` is pilot → state for this run; ``prior`` yields the outcome
    records of earlier runs, newest first, ``None`` for a run that left none.
    The count starts at 1 (this run) and walks back:

    - ``unavailable`` → +1;
    - ``not_run``, a pilot missing from the record, or no record → skipped:
      a run that never reached the upstream neither extends nor breaks it;
    - any other state (graded, nothing to compare, errored) → the streak ends.

    Counting stops at ``cap`` (the alarm threshold), so history is read only
    as far as the answer needs, and not at all when nothing is unavailable.
    """
    streaks = {pilot: 1 for pilot, state in this_run.items() if state == "unavailable"}
    counting = {pilot for pilot, count in streaks.items() if count < cap}
    if not counting:
        return streaks
    for record in prior:
        for pilot in list(counting):
            state = (record or {}).get(pilot)
            if state is None or state in _NO_EVIDENCE:
                continue
            if state == "unavailable":
                streaks[pilot] += 1
                if streaks[pilot] < cap:
                    continue
            counting.discard(pilot)
        if not counting:
            break
    return streaks


PILOT_STATES = frozenset({"reconciled", "diverged", "nothing_to_compare", "unavailable", "not_run", "errored"})


def write_outcome(results: list[PilotResult], report_dir: Path) -> Path:
    """Record this run's pilot states where the workflow uploads them.

    The ``trusted-reconciliation`` artifact is the record a later run reads its
    streak from: no new store, nothing committed, nothing in ``data/history/``.
    """
    report_dir.mkdir(parents=True, exist_ok=True)
    path = report_dir / OUTCOME_FILE
    payload = {"run_id": os.environ.get("GITHUB_RUN_ID", ""), "pilots": {r.pilot: r.state for r in results}}
    path.write_text(json.dumps(payload, indent=2) + "\n", encoding="utf-8")
    return path


def read_outcome(path: Path) -> dict[str, str] | None:
    """Pilot → state from one run's record; None when the run left none.

    A record that exists but does not parse, or names a state this relay does
    not know, raises: it is this relay's own output, so a bad one is a bug.
    """
    if not path.exists():
        return None
    try:
        payload = json.loads(path.read_text(encoding="utf-8"))
    except json.JSONDecodeError as exc:
        raise ValueError(f"{path} is not JSON ({exc})") from exc
    pilots = payload.get("pilots") if isinstance(payload, dict) else None
    if not isinstance(pilots, dict):
        raise ValueError(f"{path} has no `pilots` mapping")
    unknown = {f"{p}={s}" for p, s in pilots.items() if p not in PILOTS or s not in PILOT_STATES}
    if unknown:
        raise ValueError(f"{path} names unknown pilots or states: {sorted(unknown)}")
    return {str(p): str(s) for p, s in pilots.items()}


def _prior_outcome(run_id: str) -> dict[str, str] | None:
    """One earlier run's record, from its ``trusted-reconciliation`` artifact."""
    listing = json.loads(_gh("api", f"repos/{{owner}}/{{repo}}/actions/runs/{run_id}/artifacts?name={ARTIFACT_NAME}"))
    live = [a for a in listing.get("artifacts") or [] if a.get("name") == ARTIFACT_NAME and not a.get("expired")]
    if not live:
        return None
    with tempfile.TemporaryDirectory() as tmp:
        _gh("run", "download", run_id, "--name", ARTIFACT_NAME, "--dir", tmp)
        return read_outcome(Path(tmp) / OUTCOME_FILE)


def prior_outcomes(current_run_id: str, limit: int) -> Iterator[dict[str, str] | None]:
    """Earlier completed main runs' records, newest first, fetched lazily.

    Lists the workflow's completed runs on ``main`` and skips this run. A
    failing ``gh`` call raises: a streak silently read as zero would be the
    blind detector this exists to catch.
    """
    runs = json.loads(_gh("run", "list", "--workflow", WORKFLOW_FILE, "--branch", "main",
                          "--status", "completed", "--limit", str(limit), "--json", "databaseId"))
    for item in runs:
        run_id = str(item["databaseId"])
        if run_id == current_run_id:
            continue
        yield _prior_outcome(run_id)


# ---------------------------------------------------------------------------
# State
# ---------------------------------------------------------------------------


def marker(keys: set[str]) -> str:
    return f"<!-- {_MARKER}: {json.dumps(sorted(keys))} -->"


def parse_state(text: str) -> set[str] | None:
    """The alarm keys of the newest marker in ``text``; None when there is none."""
    found = _MARKER_RE.findall(text)
    if not found:
        return None
    return set(json.loads(found[-1]))


def current_keys(
    results: list[PilotResult], before: set[str], *, unavailable_after: int = config.RECONCILE_UNAVAILABLE_ALARM_RUNS,
) -> tuple[set[str], set[str]]:
    """This run's alarm keys, and which of them were carried rather than re-checked.

    ``<pilot>:unavailable`` is raised once a pilot's ``streak`` reaches
    ``unavailable_after`` (#668). It clears on any run in which the step got
    an answer (graded, nothing to compare, or errored); a not-run day carries it.
    """
    now: set[str] = set()
    carried: set[str] = set()
    for result in results:
        errored_key = f"{result.pilot}:errored"
        blind_key = f"{result.pilot}:unavailable"
        if result.state == "errored":
            now.add(errored_key)
        if result.graded:
            now |= set(result.diverged)
            continue
        prior = {key for key in before if key.startswith(f"{result.pilot}:")}
        if result.state in {"nothing_to_compare", "errored"}:
            # The reconciler ran and wrote a report (or crashed again, which
            # re-adds the key above): its earlier crash is re-checked, not carried,
            # and so is an earlier blind streak — the step got an answer.
            prior -= {errored_key, blind_key}
        if result.state == "unavailable" and result.streak >= unavailable_after:
            now.add(blind_key)
            prior.discard(blind_key)  # re-checked this run, not carried
        now |= prior
        carried |= prior
    return now, carried


def find_open_issue() -> int | None:
    out = _gh("issue", "list", "--label", ALARM_LABEL, "--state", "open", "--json", "number", "--limit", "1")
    issues = json.loads(out)
    return issues[0]["number"] if issues else None


def issue_state(number: int) -> set[str] | None:
    thread = json.loads(_gh("issue", "view", str(number), "--json", "body,comments"))
    texts = [thread.get("body") or "", *[(c.get("body") or "") for c in thread.get("comments") or []]]
    state: set[str] | None = None
    for text in texts:
        found = parse_state(text)
        if found is not None:
            state = found
    return state


# ---------------------------------------------------------------------------
# Body
# ---------------------------------------------------------------------------


def build_body(results: list[PilotResult], now: set[str], before: set[str], carried: set[str]) -> str:
    lines: list[str] = []
    newly = sorted(now - before)
    recovered = sorted(before - now)
    reasons = {key: reason for result in results for key, reason in result.diverged.items()}
    errored = {f"{r.pilot}:errored": r.detail for r in results if r.state == "errored"}
    blind = {
        f"{r.pilot}:unavailable": f"unavailable {r.streak} runs in a row ({r.detail}): this pilot is blind, "
        "so a divergence on it could not be seen"
        for r in results if r.state == "unavailable"
    }

    def describe(key: str) -> str:
        if key in carried:
            return f"- `{key}` — carried: not re-checked this run"
        return f"- `{key}` — {reasons.get(key) or errored.get(key) or blind.get(key) or 'see the run'}"

    def recovery(key: str) -> str:
        if key.endswith(":errored"):
            return f"- `{key}` cleared: the reconciler ran and wrote its report"
        if key.endswith(":unavailable"):
            return f"- `{key}` cleared: the reconciler reached its upstream again"
        return f"- `{key}` reconciles again"

    if newly:
        lines += ["**Now alarming:**", *[describe(k) for k in newly], ""]
    if recovered:
        lines += ["**Recovered:**", *[recovery(k) for k in recovered], ""]
    still = sorted(now & before)
    if still:
        lines += ["**Still alarming:**", *[describe(k) for k in still], ""]
    if not now:
        lines += ["Every graded leg reconciles with v1 this run.", ""]

    lines += ["| Pilot | This run |", "|---|---|"]
    for result in results:
        lines.append(f"| {PILOTS[result.pilot][1]} | `{result.state}` — {result.detail} |")
    lines.append("")
    not_compared = [item for result in results for item in result.not_compared]
    if not_compared:
        lines += ["Not graded (never opens this issue):", *[f"- {item}" for item in not_compared], ""]
    lines += [
        "A divergence means the v1 and trusted paths parsed **one shared download** differently. "
        "It is a drift alarm, not a publish gate: the edition went out regardless, and this never "
        "reddens the Update Dashboard run (owner decision, #239). Reports: the run's "
        "`trusted-reconciliation` artifact.",
        f"Run: {run_url()}",
        "",
        marker(now),
    ]
    return "\n".join(lines)


# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------


def _parse_pairs(flag: str, values: list[str]) -> dict[str, str]:
    pairs: dict[str, str] = {}
    for value in values:
        pilot, sep, code = value.partition("=")
        if not sep or pilot not in PILOTS:
            raise SystemExit(f"{flag} expects <pilot>=<value> with pilot in {sorted(PILOTS)}; got {value!r}")
        pairs[pilot] = code
    return pairs


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--report-dir", type=Path, default=DEFAULT_REPORT_DIR)
    parser.add_argument("--exit", action="append", default=[], dest="exits",
                        help="<pilot>=<exit code> for each reconcile step (empty code = not run)")
    parser.add_argument("--outcome", action="append", default=[], dest="outcomes",
                        help="<pilot>=<steps.<id>.outcome> for each reconcile step (tells a timeout from a skip)")
    args = parser.parse_args(argv)
    exits = _parse_pairs("--exit", args.exits)
    outcomes = _parse_pairs("--outcome", args.outcomes)

    results = [classify(pilot, exits.get(pilot), args.report_dir, outcomes.get(pilot)) for pilot in PILOTS]
    # Recorded before any network call, so the next run sees this one even if
    # the history read or the issue calls below fail.
    write_outcome(results, args.report_dir)
    this_run = {result.pilot: result.state for result in results}
    # A failed read of earlier runs must not swallow this run's own alarms
    # (review of #696): fall back to this run alone, which is a lower bound on
    # every streak (it never invents a blind alarm, and a standing one is
    # carried by current_keys), say so in the issue, and exit 1 at the end so
    # the step is marked failed.
    lookback_error: str | None = None
    try:
        streaks = unavailable_streaks(
            this_run,
            prior_outcomes(os.environ.get("GITHUB_RUN_ID", ""), config.RECONCILE_UNAVAILABLE_LOOKBACK_RUNS),
            cap=config.RECONCILE_UNAVAILABLE_ALARM_RUNS,
        )
    except (subprocess.CalledProcessError, OSError, ValueError, KeyError) as exc:
        lookback_error = f"{type(exc).__name__}: {exc}"
        logger.error("Streak lookback failed (%s) — counting this run only", lookback_error)
        streaks = {pilot: 1 for pilot, state in this_run.items() if state == "unavailable"}
    for result in results:
        result.streak = streaks.get(result.pilot, 0)
        streak_note = (f" (streak {result.streak}/{config.RECONCILE_UNAVAILABLE_ALARM_RUNS})"
                       if result.state == "unavailable" else "")
        logger.info("%s: %s — %s%s", result.pilot, result.state, result.detail, streak_note)

    existing = find_open_issue()
    before: set[str] = set()
    known_before = True
    if existing is not None:
        found = issue_state(existing)
        known_before = found is not None
        before = found or set()
    now, carried = current_keys(results, before)

    def body(prior: set[str]) -> str:
        text = build_body(results, now, prior, carried)
        if lookback_error is None:
            return text
        return (f"**Warning: streak lookback failed** ({lookback_error}). Unavailable streaks count this "
                f"run only, so a blind pilot may be alarming later than it should.\n\n{text}")

    failed = 1 if lookback_error is not None else 0

    if not now:
        if existing is None:
            logger.info("Nothing alarming and no open %s issue — nothing to do", ALARM_LABEL)
            return failed
        logger.info("Nothing alarming — closing #%d", existing)
        _gh("issue", "close", str(existing), "--comment", body(before))
        return failed

    if existing is None:
        logger.warning("Reconciliation alarm: %s — opening a %s issue", ", ".join(sorted(now)), ALARM_LABEL)
        _gh("label", "create", ALARM_LABEL, "--force", "--description",
            "Automated alert: the trusted path diverged from v1, or a reconciler is blind (#239, #668)",
            "--color", "B60205")
        _gh("issue", "create", "--title", ALARM_TITLE, "--label", ALARM_LABEL,
            "--body", body(set()))
        return failed

    if now != before or not known_before:
        logger.warning("Reconciliation alarm changed: %s → %s", sorted(before), sorted(now))
        _gh("issue", "comment", str(existing), "--body", body(before))
    else:
        logger.info("Reconciliation alarm unchanged (%s) — no comment", ", ".join(sorted(now)))
    return failed


if __name__ == "__main__":
    sys.exit(main())
