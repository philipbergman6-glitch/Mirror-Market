"""A queued refresh builds from main's tip, not from its dispatched SHA (#686).

Run 45837985968 was dispatched at eeca3d7. It queued in the `pages` group
behind deploy 45837713564, which committed eia's new observation (b1905a2).
The refresh then built from eeca3d7's older data_freshness.csv, and the
promotion gate refused it with "eia: observation went backwards". The refusal
was correct, but the run was a guaranteed red. These tests pin the fix: a run
on main resolves main's tip once, after the wait, and both jobs build that
one SHA, which is recorded.
"""

from __future__ import annotations

from pathlib import Path

import yaml

WORKFLOW = Path(__file__).resolve().parent.parent / ".github" / "workflows" / "refresh-prices.yml"


def _doc() -> dict:
    return yaml.safe_load(WORKFLOW.read_text(encoding="utf-8"))


def _checkout(job: dict) -> dict:
    steps = [s for s in job["steps"] if str(s.get("uses", "")).startswith("actions/checkout@")]
    assert len(steps) == 1, "one checkout per job"
    return steps[0]


def test_concurrency_is_workflow_level_so_checkout_follows_the_wait():
    doc = _doc()
    assert doc["concurrency"]["group"] == "pages"
    for name, job in doc["jobs"].items():
        assert "concurrency" not in job, f"{name}: a job-level group would let checkout run before the wait"


def test_slot_checks_out_main_tip_on_main_and_its_own_sha_elsewhere():
    ref = _checkout(_doc()["jobs"]["slot"]).get("with", {}).get("ref", "")
    assert ref == "${{ github.ref == 'refs/heads/main' && 'main' || github.sha }}"


def test_refresh_builds_the_sha_the_slot_resolved():
    jobs = _doc()["jobs"]
    assert jobs["refresh"]["needs"] == "slot"
    assert _checkout(jobs["refresh"])["with"]["ref"] == "${{ needs.slot.outputs.build_sha }}"
    assert jobs["slot"]["outputs"]["build_sha"] == "${{ steps.build_sha.outputs.sha }}"


def test_built_sha_is_recorded_beside_the_dispatched_one():
    steps = _doc()["jobs"]["slot"]["steps"]
    record = next(s for s in steps if s.get("id") == "build_sha")
    assert steps.index(record) == steps.index(_checkout(_doc()["jobs"]["slot"])) + 1
    run = record["run"]
    assert "git rev-parse HEAD" in run
    assert "GITHUB_STEP_SUMMARY" in run and "GITHUB_OUTPUT" in run
    assert record["env"]["DISPATCHED"] == "${{ github.sha }}"
