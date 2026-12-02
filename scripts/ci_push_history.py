"""Commit and push data/history from a separate worktree; the checkout never moves.

The deploy workflow's *Commit history snapshots* step. Until 2026-12-02 it
committed in the checkout and, on a rejected push, ran ``git pull --rebase``
there — so a PR merged mid-run moved the code under every later step. Run
46935847855 ran main.py on 0eeb2f7 (43 layers), rebased onto #722 (44), and
the promotion contract then read #722's catalog over 0eeb2f7's data:
``FAIL: source/layer count mismatch: catalog=44, metadata=43, health=43``.

Now the commit is made in a detached worktree at the checkout's HEAD, holding
a copy of the checkout's ``data/history``, and the push/rebase loop runs
there. Everything else is unchanged, because Refresh Prices and the backfills
push to the same branch and rely on it:

- the commit message, ``chore(data): daily history snapshot [skip ci]``
  (``[skip ci]`` keeps the data commit from retriggering workflows);
- push first, and only on rejection ``git pull --rebase -X theirs
  --autostash`` onto the moved branch, three attempts. ``-X theirs`` reads
  backwards: a rebase replays our commit onto upstream, so "theirs" is our
  freshly exported snapshot. data/history is generated, never authored: this
  run seeded its DB from the committed CSVs and added today's fetch, and
  ``export_history()``'s empty/shrink/column guards already refused a
  regression. Only data/history is staged, so no other path can conflict.
  (#218: two runs wrote the same ``briefings`` key with different text, and
  a bare rebase stopped on the conflict.)

Exit 0 when pushed or nothing changed; 1, with an ``::error`` annotation,
when every attempt was refused. The worktree is removed either way.

Usage:
    python scripts/ci_push_history.py --worktree "$RUNNER_TEMP/history-snapshot"
"""

from __future__ import annotations

import argparse
import shutil
import subprocess
import sys
from pathlib import Path

MESSAGE = "chore(data): daily history snapshot [skip ci]"
HISTORY = Path("data") / "history"
ATTEMPTS = 3
BOT = ("github-actions[bot]", "github-actions[bot]@users.noreply.github.com")


def _git(cwd: Path, *args: str, check: bool = True) -> subprocess.CompletedProcess[str]:
    result = subprocess.run(
        ["git", "-c", f"user.name={BOT[0]}", "-c", f"user.email={BOT[1]}", *args],
        cwd=cwd, capture_output=True, text=True,
    )
    # Echo git's own output: the run log is where a rejected push is diagnosed.
    sys.stdout.write(result.stdout + result.stderr)
    if check and result.returncode != 0:
        raise subprocess.CalledProcessError(result.returncode, ["git", *args], result.stdout, result.stderr)
    return result


def _remove_worktree(repo: Path, worktree: Path) -> None:
    # Only a path that exists can be removed: asking for one that does not
    # made git print "fatal: … is not a working tree" on every green run
    # (deploy run 46966523372). `prune` drops a registration whose directory
    # has gone.
    if worktree.exists():
        _git(repo, "worktree", "remove", "--force", str(worktree), check=False)
    _git(repo, "worktree", "prune", check=False)


def push_history(repo: Path, worktree: Path, branch: str) -> int:
    _remove_worktree(repo, worktree)
    _git(repo, "worktree", "add", "--detach", str(worktree), "HEAD")
    try:
        target = worktree / HISTORY
        if target.exists():
            shutil.rmtree(target)
        shutil.copytree(repo / HISTORY, target)
        _git(worktree, "add", str(HISTORY))
        if _git(worktree, "diff", "--staged", "--quiet", check=False).returncode == 0:
            print("No history snapshot changes.")
            return 0
        _git(worktree, "commit", "-m", MESSAGE)
        for attempt in range(1, ATTEMPTS + 1):
            if _git(worktree, "push", "origin", f"HEAD:{branch}", check=False).returncode == 0:
                return 0
            print(f"Push rejected (attempt {attempt}) — rebasing onto moved {branch}.")
            # A failed rebase is fatal, as under the step's `bash -e` before:
            # the next push would otherwise send a half-rebased state.
            _git(worktree, "pull", "--rebase", "-X", "theirs", "--autostash", "origin", branch)
        print(f"::error::history snapshot push failed after {ATTEMPTS} attempts")
        return 1
    finally:
        _remove_worktree(repo, worktree)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--repo", type=Path, default=Path.cwd(), help="the checkout (default: cwd)")
    parser.add_argument("--worktree", type=Path, required=True, help="where to make the snapshot worktree")
    parser.add_argument("--branch", default="main", help="the branch to push to (default: main)")
    args = parser.parse_args(argv)
    try:
        return push_history(args.repo.resolve(), args.worktree.resolve(), args.branch)
    except subprocess.CalledProcessError as exc:
        print(f"::error::history snapshot push failed: {' '.join(exc.cmd)} exited {exc.returncode}")
        return 1


if __name__ == "__main__":
    sys.exit(main())
