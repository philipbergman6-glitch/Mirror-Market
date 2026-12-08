"""Who wrote a record: ``<script>@<commit>`` (spec #639, field ``verifier``)."""

from __future__ import annotations

import os
import subprocess
from pathlib import Path


class IdentityError(RuntimeError):
    """The verifier's commit cannot be named, so its records could not be re-checked."""


def verifier_identity(script: str) -> str:
    """``<script>@<commit>``: ``+dirty`` when the verifier differs from that commit,
    ``+tree-unchecked`` when no git was available to say (CI's ``GITHUB_SHA`` alone)."""
    here = Path(__file__).resolve().parent
    try:
        sha = subprocess.run(
            ["git", "-C", str(here), "rev-parse", "HEAD"], capture_output=True, text=True, check=True
        ).stdout.strip()
        dirty = subprocess.run(
            ["git", "-C", str(here), "status", "--porcelain", "--", str(here)],
            capture_output=True, text=True, check=True,
        ).stdout.strip()
        suffix = "+dirty" if dirty else ""
    except (OSError, subprocess.CalledProcessError):
        sha, suffix = os.environ.get("GITHUB_SHA", "").strip(), "+tree-unchecked"
    if not sha:
        raise IdentityError("cannot name the verifier's commit (no git, no GITHUB_SHA): a record must be re-checkable")
    return f"{script}@{sha}{suffix}"
