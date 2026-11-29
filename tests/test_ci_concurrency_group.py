"""Push CI and the deploy's nested CI never share a concurrency group.

deploy-dashboard.yml calls ci.yml as a reusable workflow; inside a called
workflow the github context is the caller's, so a group keyed only by
`github.ref` put both runs in "ci-refs/heads/main" and cancel-in-progress
cancelled one of them (main CI read "cancelled" on 9f549c8, 8d0eee8,
a0ccdb9, 5d0b30c and 3494c84).
"""

from __future__ import annotations

from pathlib import Path

import yaml

WORKFLOWS = Path(__file__).resolve().parent.parent / ".github" / "workflows"


def test_ci_group_is_keyed_by_the_calling_workflow():
    ci = yaml.safe_load((WORKFLOWS / "ci.yml").read_text(encoding="utf-8"))
    group = ci["concurrency"]["group"]
    assert "${{ github.workflow }}" in group and "${{ github.ref }}" in group
    assert ci["concurrency"]["cancel-in-progress"] is True


def test_the_deploy_still_calls_ci_as_a_reusable_workflow():
    # The reason for the key above; if this stops being true the key is merely harmless.
    deploy = (WORKFLOWS / "deploy-dashboard.yml").read_text(encoding="utf-8")
    assert "uses: ./.github/workflows/ci.yml" in deploy
