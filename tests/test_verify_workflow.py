"""AL3 #642: the verify workflow's structure.

The verify workflow (``verify-census.yml``) must never be able to touch a
deploy (spec #639: "a deploy is never blocked by a failing check"), must not
sit in the Pages concurrency group, must commit records outside
``data/history/``, and must read editions that are still there to read.
"""

from __future__ import annotations

import math
from pathlib import Path

import yaml

from scripts import ci_verify
from verify import census

WORKFLOWS = Path(__file__).resolve().parent.parent / ".github" / "workflows"
VERIFY = WORKFLOWS / "verify-census.yml"


def _load(path: Path) -> dict:
    data = yaml.safe_load(path.read_text(encoding="utf-8"))
    data["on"] = data.pop(True, data.get("on"))  # YAML 1.1 reads a bare `on:` key as True
    return data


def _steps(workflow: dict) -> list[dict]:
    return [step for job in workflow["jobs"].values() for step in job.get("steps", [])]


def _concurrency_groups(workflow: dict) -> list[str]:
    blocks = [workflow.get("concurrency")] + [job.get("concurrency") for job in workflow["jobs"].values()]
    return [str(block["group"] if isinstance(block, dict) else block) for block in blocks if block]


def _publishers() -> dict[str, dict]:
    return {
        path.name: _load(path) for path in sorted(WORKFLOWS.glob("*.yml"))
        if any("actions/deploy-pages" in str(step.get("uses", "")) for step in _steps(_load(path)))
    }


VERIFY_FLOW = _load(VERIFY)
VERIFY_NAME = VERIFY_FLOW["name"]


# --- the deploy has no dependency on this workflow ----------------------------
def test_no_other_workflow_waits_on_calls_or_names_the_verify_workflow():
    for path in WORKFLOWS.glob("*.yml"):
        if path == VERIFY:
            continue
        flow = _load(path)
        # A comment pointing at it is not a dependency; any YAML that names it might be.
        code = "\n".join(line for line in path.read_text(encoding="utf-8").splitlines()
                         if not line.strip().startswith("#"))
        assert "verify-census" not in code and VERIFY_NAME not in code, path.name
        triggers = flow["on"] if isinstance(flow["on"], dict) else {}
        upstream = (triggers.get("workflow_run") or {}).get("workflows", [])
        assert VERIFY_NAME not in upstream, f"{path.name} would run after the verify workflow"


def test_the_verify_workflow_cannot_be_called_and_never_deploys():
    assert "workflow_call" not in VERIFY_FLOW["on"]
    for step in _steps(VERIFY_FLOW):
        uses = str(step.get("uses", ""))
        assert "deploy-pages" not in uses and "upload-pages-artifact" not in uses
    assert VERIFY_FLOW["permissions"] == {"contents": "write", "actions": "read", "issues": "write"}


def test_the_verify_workflow_is_outside_the_pages_concurrency_group():
    groups = _concurrency_groups(VERIFY_FLOW)
    assert groups and "pages" not in groups
    assert VERIFY_FLOW["concurrency"]["cancel-in-progress"] is False


# --- it runs after every edition, and on its own clock -------------------------
def test_it_runs_after_every_pages_publisher_and_on_a_backstop_schedule():
    names = sorted(flow["name"] for flow in _publishers().values())
    run_after = VERIFY_FLOW["on"]["workflow_run"]
    assert sorted(run_after["workflows"]) == names
    assert run_after["types"] == ["completed"] and run_after["branches"] == ["main"]
    assert VERIFY_FLOW["on"]["schedule"]
    assert "workflow_dispatch" in VERIFY_FLOW["on"]


def test_the_driver_knows_every_publisher_and_their_deploy_steps():
    publishers = _publishers()
    assert sorted(ci_verify.PUBLISHERS) == sorted(publishers)
    for name, flow in publishers.items():
        deploys = [step for step in _steps(flow) if "actions/deploy-pages" in str(step.get("uses", ""))]
        assert all(step["name"].startswith(ci_verify.DEPLOY_STEP_PREFIX) for step in deploys), name


def test_publishers_keep_their_pages_artifact_past_the_longest_retry_cap():
    longest = max(check.retry_cap for check in census.CHECKS).total_seconds() / 86400
    assert max(math.ceil(longest), 3) + 1 <= ci_verify.ARTIFACT_RETENTION_DAYS  # MAGyP's 72 h, plus a day
    assert ci_verify.LOOKBACK.days < ci_verify.ARTIFACT_RETENTION_DAYS
    for name, flow in _publishers().items():
        uploads = [step for step in _steps(flow) if "upload-pages-artifact" in str(step.get("uses", ""))]
        assert uploads, name
        for step in uploads:
            assert step["with"]["retention-days"] == ci_verify.ARTIFACT_RETENTION_DAYS, name


# --- records are committed outside data/history/, and a failure is loud ----------
def test_records_are_committed_to_verification_never_data_history():
    runs = [str(step.get("run", "")) for step in _steps(VERIFY_FLOW)]
    assert not any("data/history" in run for run in runs)
    commit = next(step for step in _steps(VERIFY_FLOW) if step.get("id") == "commit")
    assert "add verification" in commit["run"] and "[skip ci]" in commit["run"]
    assert commit["if"] == "${{ !cancelled() }}"  # a red census still commits its not-checked records


def test_a_failed_census_fails_the_run_after_its_records_are_committed():
    steps = _steps(VERIFY_FLOW)
    ids = [step.get("id") for step in steps]
    census_step = steps[ids.index("census")]
    assert census_step["continue-on-error"] is True
    assert "scripts/ci_verify.py" in census_step["run"]
    loud = steps[ids.index("fail_loudly")]
    assert ids.index("commit") < ids.index("fail_loudly")
    assert "steps.census.outcome == 'failure'" in loud["if"] and "exit 1" in loud["run"]


def test_the_discrepancy_relay_runs_after_the_record_commit_and_never_gates():
    # AL13 #653: issues are filed from committed records, so the relay runs only
    # once they are committed; a broken relay never reddens the run.
    steps = _steps(VERIFY_FLOW)
    ids = [step.get("id") for step in steps]
    relay = steps[ids.index("discrepancies")]
    assert ids.index("commit") < ids.index("discrepancies") < ids.index("fail_loudly")
    assert relay["continue-on-error"] is True
    assert "steps.commit.outcome == 'success'" in relay["if"] and "!cancelled()" in relay["if"]
    assert "scripts/ci_accuracy_discrepancy.py" in relay["run"]
    assert '--records "$RUNNER_TEMP/verification/records"' in relay["run"]


def test_no_deploy_workflow_runs_the_accuracy_response_relay():
    # AL13 #653: no path from a verification result to a deploy failure. The
    # deploys read the records only through the site build and the briefing,
    # which never raise on them (tests/test_verification_response.py).
    for path in WORKFLOWS.glob("*.yml"):
        if path != VERIFY:
            assert "ci_accuracy_discrepancy" not in path.read_text(encoding="utf-8"), path.name


def test_the_dead_check_relay_runs_after_the_record_commit_and_never_gates():
    # AL15 #771: the streak is read from committed records, so the relay runs only
    # once they are committed; a broken relay never reddens the run.
    steps = _steps(VERIFY_FLOW)
    ids = [step.get("id") for step in steps]
    relay = steps[ids.index("dead_check")]
    assert ids.index("commit") < ids.index("dead_check") < ids.index("fail_loudly")
    assert relay["continue-on-error"] is True
    assert "steps.commit.outcome == 'success'" in relay["if"] and "!cancelled()" in relay["if"]
    assert "scripts/ci_dead_check.py" in relay["run"] and '--new "$RUNNER_TEMP/verification"' in relay["run"]


def test_it_checks_out_main_tip_so_it_sees_the_last_runs_records():
    checkout = next(step for step in _steps(VERIFY_FLOW) if "actions/checkout" in str(step.get("uses", "")))
    assert checkout["with"]["ref"] == "main"


# --- the two known traps are stated where the next editor will read them --------
def test_the_workflow_states_both_known_traps():
    text = VERIFY.read_text(encoding="utf-8")
    comments = "\n".join(line.strip().lstrip("#").strip() for line in text.splitlines() if line.strip().startswith("#"))
    flat = " ".join(comments.split()).lower()
    assert "a push to main cancels queued `workflow_dispatch` runs" in flat and "`pages`" in flat
    assert "bot commits do not reset" in flat and "#6" in flat


def test_the_census_has_a_pinned_headless_chrome_for_the_dce_check():
    # AL4 #643: dce.com.cn answers only a JavaScript browser.
    steps = _steps(VERIFY_FLOW)
    ids = [step.get("id") for step in steps]
    chrome = steps[ids.index("chrome")]
    assert "browser-actions/setup-chrome" in chrome["uses"]
    assert chrome["with"]["chrome-version"] == "stable"
    assert ids.index("chrome") < ids.index("census")
    census_step = steps[ids.index("census")]
    assert census_step["env"]["VERIFY_CHROME"] == "${{ steps.chrome.outputs.chrome-path }}"


# --- AL12 #652: the event-triggered census is its own step ----------------------
def test_every_history_revision_is_checked_in_its_own_step_before_the_census():
    steps = _steps(VERIFY_FLOW)
    ids = [step.get("id") for step in steps]
    event = steps[ids.index("events")]
    assert "scripts/ci_verify_events.py" in event["run"] and "scripts/ci_verify.py" not in event["run"]
    assert event["continue-on-error"] is True  # its not-checked records are still committed
    assert event["env"]["VERIFY_CHROME"] == "${{ steps.chrome.outputs.chrome-path }}"
    # Before the census: the census's records of the newest edition are then the newest pass.
    assert ids.index("chrome") < ids.index("events") < ids.index("census") < ids.index("commit")
    loud = steps[ids.index("fail_loudly")]
    assert "steps.events.outcome == 'failure'" in loud["if"]


def test_the_event_step_deepens_the_clone_past_the_lookback():
    # The detector diffs consecutive snapshot commits; a depth-1 checkout holds one.
    steps = _steps(VERIFY_FLOW)
    deepen = steps[[step.get("id") for step in steps].index("deepen")]
    days = int(deepen["env"]["HISTORY_DAYS"])
    assert days > ci_verify.LOOKBACK.days
    assert "--shallow-since" in deepen["run"] and "origin main" in deepen["run"]
