"""Which commit a deploy run builds: the branch tip, when it descends from the event.

Run 46935847855 (2026-12-02): GitHub created the push run for 0eeb2f7 (#720)
16 minutes late. Joining the `pages` concurrency group, it cancelled the run
already building the newer 7ff1363 (#722) and then built 0eeb2f7. The
cancellation happens when a run is created, before any step can object, so
the fix is what the surviving run builds: the branch as it stands now. Then
whichever run survives, the newest commit is deployed, and a superseded run
never costs a newer commit its deploy.

The GitHub compare API says how the tip relates to the event commit:

- ``identical`` or ``ahead`` (the tip is the event commit or descends from it):
  build the tip;
- ``behind`` or ``diverged`` (main moved backwards or was rewritten), or any
  other answer: refuse. Nothing is built from a history this run cannot place.

The choice and its reason go to the job summary and the log. Writes
``sha=<chosen>`` to ``$GITHUB_OUTPUT``; both the CI ``check`` job and
``build-deploy`` check that one commit out.

Usage:
    python scripts/ci_build_sha.py --event-sha SHA --branch main --event push
"""

from __future__ import annotations

import argparse
import json
import os
import re
import subprocess
import sys

_SHA = re.compile(r"^[0-9a-f]{40}$")
BUILDABLE = ("identical", "ahead")


class BuildShaError(RuntimeError):
    """The tip cannot be placed relative to the event commit."""


def _gh(*args: str) -> str:
    result = subprocess.run(["gh", *args], capture_output=True, text=True, check=True)
    return result.stdout


def decide(event_sha: str, tip_sha: str, status: str) -> str:
    """The commit to build, or a refusal naming the compare status."""
    if status in BUILDABLE:
        return tip_sha
    raise BuildShaError(
        f"compare {event_sha[:7]}...{tip_sha[:7]} is {status!r}, not one of {BUILDABLE}: "
        "the branch tip does not descend from the event commit — refusing to build either"
    )


def _sha(value: str, what: str) -> str:
    if not _SHA.match(value):
        raise BuildShaError(f"{what} is not a 40-character commit SHA: {value!r}")
    return value


def _append(env_name: str, text: str) -> None:
    path = os.environ.get(env_name)
    if not path:
        raise BuildShaError(f"{env_name} is not set — not running in GitHub Actions?")
    with open(path, "a", encoding="utf-8") as handle:
        handle.write(text)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--event-sha", required=True, help="github.sha")
    parser.add_argument("--branch", required=True, help="github.ref_name")
    parser.add_argument("--event", required=True, help="github.event_name, for the summary")
    args = parser.parse_args(argv)
    try:
        event_sha = _sha(args.event_sha, "--event-sha")
        tip = _sha(json.loads(_gh("api", f"repos/{{owner}}/{{repo}}/commits/{args.branch}"))["sha"],
                   f"the tip of {args.branch}")
        status = json.loads(_gh("api", f"repos/{{owner}}/{{repo}}/compare/{event_sha}...{tip}"))["status"]
        chosen = decide(event_sha, tip, status)
        reason = (
            f"{args.event} event for `{event_sha}`; `{args.branch}` tip `{tip}`; "
            f"compare status `{status}` → building `{chosen}`"
        )
        _append("GITHUB_STEP_SUMMARY", f"### Build commit\n\n{reason}\n")
        _append("GITHUB_OUTPUT", f"sha={chosen}\n")
    except (BuildShaError, subprocess.CalledProcessError, json.JSONDecodeError, KeyError, TypeError) as exc:
        detail = getattr(exc, "stderr", None) or ""
        message = " ".join(f"{exc} {detail}".split())
        print(f"::error title=Build commit not resolved::{message}")
        return 1
    if chosen != event_sha:
        print(f"::notice title=Building the newer {args.branch} tip::{reason}")
    else:
        print(f"Building the event commit: {reason}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
