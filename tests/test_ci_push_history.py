"""The history snapshot push never moves the checkout (2026-12-02 audit, P1).

Run 46935847855 ran main.py on 0eeb2f7 (43 layers); *Commit history
snapshots* was rejected, ran `git pull --rebase -X theirs --autostash origin
main` in the checkout, and every step after it ran #722's code (44 layers)
over 0eeb2f7's data — `FAIL: source/layer count mismatch: catalog=44,
metadata=43, health=43`. The push now happens from a separate worktree: the
same commit message, the same `-X theirs` rebase, the same three attempts,
while the checkout stays on the code that produced the data.

Real git against throwaway repos under tmp_path: a bare origin, a depth-1
clone as the runner's checkout (actions/checkout's default), and a second
clone that moves main mid-run with a code change and a conflicting CSV row.
"""

from __future__ import annotations

import subprocess
from pathlib import Path

import pytest

from scripts import ci_push_history as pusher

MESSAGE = "chore(data): daily history snapshot [skip ci]"


def git(cwd: Path, *args: str) -> str:
    return subprocess.run(
        ["git", "-c", "user.name=t", "-c", "user.email=t@example.invalid", *args],
        cwd=cwd, capture_output=True, text=True, check=True,
    ).stdout.strip()


def _write(root: Path, rel: str, text: str) -> None:
    path = root / rel
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(text, encoding="utf-8")


@pytest.fixture
def repos(tmp_path: Path) -> dict[str, Path]:
    origin, seed, runner, other = (tmp_path / n for n in ("origin.git", "seed", "runner", "other"))
    git(tmp_path, "init", "-q", "--bare", "-b", "main", str(origin))
    git(tmp_path, "init", "-q", "-b", "main", str(seed))
    _write(seed, "config.py", "LAYERS = 43\n")
    _write(seed, "data/history/prices.csv", "date,close\n2026-12-01,100\n")
    git(seed, "add", ".")
    git(seed, "commit", "-q", "-m", "base")
    for i in range(3):  # depth to cut, so the runner's clone is genuinely shallow
        _write(seed, "notes.txt", f"{i}\n")
        git(seed, "add", "notes.txt")
        git(seed, "commit", "-q", "-m", f"filler {i}")
    git(seed, "push", "-q", str(origin), "main")
    git(tmp_path, "clone", "-q", "--depth=1", f"file://{origin}", str(runner))
    git(tmp_path, "clone", "-q", f"file://{origin}", str(other))
    return {"origin": origin, "runner": runner, "other": other, "tmp": tmp_path}


def _main_moves_with_a_code_change_and_a_conflicting_row(other: Path) -> None:
    _write(other, "config.py", "LAYERS = 44\n")
    _write(other, "data/history/prices.csv", "date,close\n2026-12-01,99\n")
    git(other, "commit", "-q", "-am", "#722 adds a layer; a refresh rewrote a row")
    git(other, "push", "-q", "origin", "main")


def _run(repos: dict[str, Path]) -> int:
    return pusher.main([
        "--repo", str(repos["runner"]), "--worktree", str(repos["tmp"] / "snapshot"), "--branch", "main",
    ])


def test_a_rejected_push_rebases_in_the_worktree_and_leaves_the_checkout_on_its_code(
    repos: dict[str, Path],
) -> None:
    runner, origin = repos["runner"], repos["origin"]
    pipeline_sha = git(runner, "rev-parse", "HEAD")
    assert git(runner, "rev-parse", "--is-shallow-repository") == "true"
    _write(runner, "data/history/prices.csv", "date,close\n2026-12-01,100.5\n2026-12-02,101\n")
    _write(runner, "data/history/new_layer.csv", "date,v\n2026-12-02,1\n")
    _main_moves_with_a_code_change_and_a_conflicting_row(repos["other"])

    assert _run(repos) == 0

    # The checkout never moved: every later step runs the code that made the data.
    assert git(runner, "rev-parse", "HEAD") == pipeline_sha
    assert (runner / "config.py").read_text() == "LAYERS = 43\n"
    # Main got the snapshot on top of the moved main, byte-identical message,
    # and `-X theirs` kept this run's export on the conflicting row.
    assert git(origin, "log", "-1", "--format=%B", "main") == MESSAGE
    assert git(origin, "show", "main:config.py") == "LAYERS = 44"
    assert git(origin, "show", "main:data/history/prices.csv") == "date,close\n2026-12-01,100.5\n2026-12-02,101"
    assert git(origin, "show", "main:data/history/new_layer.csv") == "date,v\n2026-12-02,1"
    assert git(origin, "log", "-1", "--format=%s", "main~1") == "#722 adds a layer; a refresh rewrote a row"
    # The worktree is gone; nothing is left registered.
    assert not (repos["tmp"] / "snapshot").exists()
    assert len(git(runner, "worktree", "list").splitlines()) == 1


def test_an_unmoved_main_takes_the_first_push(repos: dict[str, Path]) -> None:
    runner, origin = repos["runner"], repos["origin"]
    pipeline_sha = git(runner, "rev-parse", "HEAD")
    _write(runner, "data/history/prices.csv", "date,close\n2026-12-01,100\n2026-12-02,101\n")
    assert _run(repos) == 0
    assert git(origin, "rev-parse", "main~1") == pipeline_sha
    assert git(origin, "log", "-1", "--format=%B", "main") == MESSAGE


def test_no_history_change_pushes_nothing(repos: dict[str, Path], capsys) -> None:
    origin = repos["origin"]
    before = git(origin, "rev-parse", "main")
    assert _run(repos) == 0
    assert git(origin, "rev-parse", "main") == before
    assert "No history snapshot changes." in capsys.readouterr().out


def test_only_data_history_is_committed(repos: dict[str, Path]) -> None:
    runner, origin = repos["runner"], repos["origin"]
    _write(runner, "data/history/prices.csv", "date,close\n2026-12-02,101\n")
    _write(runner, "config.py", "LAYERS = 'edited by a step'\n")
    assert _run(repos) == 0
    assert git(origin, "diff", "--name-only", "main~1", "main") == "data/history/prices.csv"


def test_a_push_refused_three_times_fails_loudly(repos: dict[str, Path], capsys) -> None:
    runner, origin = repos["runner"], repos["origin"]
    hook = origin / "hooks" / "pre-receive"
    hook.write_text("#!/bin/sh\necho refused >&2\nexit 1\n", encoding="utf-8")
    hook.chmod(0o755)
    pipeline_sha = git(runner, "rev-parse", "HEAD")
    _write(runner, "data/history/prices.csv", "date,close\n2026-12-02,101\n")
    assert _run(repos) == 1
    out = capsys.readouterr().out
    assert "::error::history snapshot push failed after 3 attempts" in out
    assert git(runner, "rev-parse", "HEAD") == pipeline_sha
    assert not (repos["tmp"] / "snapshot").exists()


def test_a_clean_run_logs_no_git_fatal_line(repos: dict[str, Path], capsys) -> None:
    # Deploy run 46966523372: the pre-clean `git worktree remove` of a path
    # that did not exist printed "fatal: … is not a working tree" on a green run.
    _write(repos["runner"], "data/history/prices.csv", "date,close\n2026-12-02,101\n")
    assert _run(repos) == 0
    assert "fatal:" not in capsys.readouterr().out


def test_a_leftover_worktree_from_an_earlier_attempt_is_replaced(repos: dict[str, Path]) -> None:
    runner, origin = repos["runner"], repos["origin"]
    git(runner, "worktree", "add", "--detach", str(repos["tmp"] / "snapshot"), "HEAD")
    _write(repos["tmp"] / "snapshot", "data/history/stale.csv", "left behind\n")
    _write(runner, "data/history/prices.csv", "date,close\n2026-12-02,101\n")
    assert _run(repos) == 0
    assert git(origin, "diff", "--name-only", "main~1", "main") == "data/history/prices.csv"
    assert not (repos["tmp"] / "snapshot").exists()
