"""Which commit a deploy run builds (2026-12-02 audit, run 46935847855).

A push event GitHub delivered 16 minutes late (0eeb2f7, #720) cancelled the
run already building the newer 7ff1363 (#722). Whichever run survives the
`pages` group must build main as it now stands, so the resolver picks the
branch tip when it is the event commit or descends from it, and refuses
anything else. gh is stubbed; nothing here touches the network.
"""

from __future__ import annotations

import json
from pathlib import Path

import pytest

from scripts import ci_build_sha as resolver

EVENT = "0eeb2f76397fcb0744461e7db15ddef844928395"
TIP = "7ff1363e734047a761ee771a9b3a2aeeee8cc458"


@pytest.mark.parametrize(("status", "tip"), [("identical", EVENT), ("ahead", TIP)])
def test_builds_the_tip_when_it_is_or_descends_from_the_event_commit(status: str, tip: str) -> None:
    assert resolver.decide(EVENT, tip, status) == tip


@pytest.mark.parametrize("status", ["behind", "diverged", "", "unknown"])
def test_refuses_a_tip_that_does_not_descend_from_the_event_commit(status: str) -> None:
    with pytest.raises(resolver.BuildShaError, match=status or "''"):
        resolver.decide(EVENT, TIP, status)


@pytest.fixture
def github_files(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> tuple[Path, Path]:
    output, summary = tmp_path / "output", tmp_path / "summary"
    monkeypatch.setenv("GITHUB_OUTPUT", str(output))
    monkeypatch.setenv("GITHUB_STEP_SUMMARY", str(summary))
    return output, summary


def _stub_gh(monkeypatch: pytest.MonkeyPatch, tip: str, status: str) -> list[tuple[str, ...]]:
    calls: list[tuple[str, ...]] = []

    def fake_gh(*args: str) -> str:
        calls.append(args)
        if args[1].endswith("/commits/main"):
            return json.dumps({"sha": tip})
        if "/compare/" in args[1]:
            return json.dumps({"status": status})
        raise AssertionError(args)

    monkeypatch.setattr(resolver, "_gh", fake_gh)
    return calls


def test_the_late_push_run_builds_the_newer_tip_and_says_why(
    github_files: tuple[Path, Path], monkeypatch: pytest.MonkeyPatch, capsys,
) -> None:
    output, summary = github_files
    calls = _stub_gh(monkeypatch, TIP, "ahead")
    assert resolver.main(["--event-sha", EVENT, "--branch", "main", "--event", "push"]) == 0
    assert output.read_text() == f"sha={TIP}\n"
    assert any(f"/compare/{EVENT}...{TIP}" in c[1] for c in calls)
    # The choice and its reason are on the run page, not only in the log.
    text = summary.read_text()
    for part in (EVENT, TIP, "ahead", "push"):
        assert part in text
    assert TIP in capsys.readouterr().out


def test_a_refused_tip_fails_the_job_loudly_and_writes_no_sha(
    github_files: tuple[Path, Path], monkeypatch: pytest.MonkeyPatch, capsys,
) -> None:
    output, _ = github_files
    _stub_gh(monkeypatch, TIP, "diverged")
    assert resolver.main(["--event-sha", EVENT, "--branch", "main", "--event", "schedule"]) == 1
    assert not output.exists()
    assert "::error" in capsys.readouterr().out


def test_a_failed_api_call_fails_the_job_loudly(
    github_files: tuple[Path, Path], monkeypatch: pytest.MonkeyPatch, capsys,
) -> None:
    import subprocess

    def broken_gh(*args: str) -> str:
        raise subprocess.CalledProcessError(1, ["gh", *args], stderr="HTTP 502")

    monkeypatch.setattr(resolver, "_gh", broken_gh)
    assert resolver.main(["--event-sha", EVENT, "--branch", "main", "--event", "push"]) == 1
    assert not github_files[0].exists()
    out = capsys.readouterr().out
    assert "::error" in out and "HTTP 502" in out


def test_a_malformed_sha_is_refused_before_any_call(
    github_files: tuple[Path, Path], monkeypatch: pytest.MonkeyPatch,
) -> None:
    calls = _stub_gh(monkeypatch, TIP, "ahead")
    assert resolver.main(["--event-sha", "main", "--branch", "main", "--event", "push"]) == 1
    assert calls == []
