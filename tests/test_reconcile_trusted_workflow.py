"""The reconcile-trusted job always reaches its relay (#668).

Before #668 the job had one 10-minute timeout and no step timeouts. A hung
reconciler would have run the job out of time, and a timed-out job skips the
relay (`if: !cancelled()`), so the alarm went quiet exactly when the detector
was blind. Now every step carries its own `timeout-minutes`, and their sum
stays under the job's. The job timeout therefore cannot fire first: a hung
step is killed alone, the relay reads it as `unavailable`, and the streak
counts it. The relay's record must also reach the artifact the next run reads.
These tests pin that shape.
"""

from __future__ import annotations

from pathlib import Path

import yaml

WORKFLOW = Path(__file__).resolve().parent.parent / ".github" / "workflows" / "deploy-dashboard.yml"
PILOT_STEPS = {"magyp": "reconcile_magyp", "cbot": "reconcile_cbot", "fx": "reconcile_fx"}
RELAY = "Relay reconciliation divergences"


def _workflow() -> dict:
    return yaml.safe_load(WORKFLOW.read_text(encoding="utf-8"))


def _job() -> dict:
    return _workflow()["jobs"]["reconcile-trusted"]


def _name(step: dict) -> str:
    return str(step.get("id") or step.get("name") or step.get("uses"))


def _relay_index(steps: list[dict]) -> int:
    return next(i for i, step in enumerate(steps) if step.get("name") == RELAY)


def test_every_step_up_to_the_relay_has_its_own_timeout() -> None:
    steps = _job()["steps"]
    for step in steps[: _relay_index(steps) + 1]:
        minutes = step.get("timeout-minutes")
        assert isinstance(minutes, int) and minutes > 0, f"{_name(step)}: no step timeout"


def test_the_step_budgets_sum_below_the_job_timeout() -> None:
    """So the job timeout can never be what kills a run: a hung step dies alone."""
    job = _job()
    total = sum(step.get("timeout-minutes", 0) for step in job["steps"])
    assert all("timeout-minutes" in step for step in job["steps"]), "a step without a budget defaults to the job's"
    assert total < job["timeout-minutes"], f"steps {total} min ≥ job {job['timeout-minutes']} min"


def test_the_job_holds_the_pages_group_no_longer_than_the_publish_job_could() -> None:
    """The run (and the `pages` concurrency group) waits for every job; a
    reconcile budget within build-deploy's adds no worst-case delay to the next run."""
    jobs = _workflow()["jobs"]
    assert jobs["reconcile-trusted"]["timeout-minutes"] <= jobs["build-deploy"]["timeout-minutes"]


def test_the_relay_is_told_each_steps_outcome_so_a_timeout_is_not_a_skip() -> None:
    relay = _job()["steps"][_relay_index(_job()["steps"])]
    for pilot, step_id in PILOT_STEPS.items():
        assert f'--outcome "{pilot}=${{{{ steps.{step_id}.outcome }}}}"' in relay["run"]


def test_a_timed_out_step_still_lets_the_later_steps_run() -> None:
    steps = {_name(step): step for step in _job()["steps"]}
    for step_id in PILOT_STEPS.values():
        assert steps[step_id]["continue-on-error"] is True
    for later in ("reconcile_cbot", "reconcile_fx", RELAY):
        assert "!cancelled()" in str(steps[later]["if"])


def test_the_upload_carries_the_relays_record_to_the_next_run() -> None:
    steps = _job()["steps"]
    uploads = [i for i, step in enumerate(steps) if str(step.get("uses", "")).startswith("actions/upload-artifact@")]
    assert len(uploads) == 1
    upload = steps[uploads[0]]
    assert uploads[0] > _relay_index(steps), "upload before the relay ships no relay_outcome.json"
    assert upload["with"]["name"] == "trusted-reconciliation"
    assert upload["with"]["path"] == "data/reconciliation/"
    assert "!cancelled()" in str(upload["if"])


def test_the_relay_may_read_earlier_runs_artifacts() -> None:
    assert _workflow()["permissions"]["actions"] in {"read", "write"}
