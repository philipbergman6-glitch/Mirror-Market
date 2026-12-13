"""CI supply-chain + stuck-job hardening (#812).

A tag (`actions/checkout@v4`) is a mutable pointer: whoever controls the
action's repo can move it, and every run here — including the deploy that
holds the R2 and Pages credentials — executes the new code unannounced. A
full commit SHA cannot move. The tag stays as a trailing comment so a human
(and dependabot, which rewrites both) can read which release it is.

A job with no `timeout-minutes` runs GitHub's default of 6 h when it hangs.
"""

from __future__ import annotations

import re
from fnmatch import fnmatch
from pathlib import Path

import yaml

ROOT = Path(__file__).resolve().parent.parent
WORKFLOWS = ROOT / ".github" / "workflows"

# `uses: owner/repo[/path]@<40 hex>  # <tag>` — the comment names the release.
PINNED = re.compile(
    r"^\s*(?:-\s+)?uses:\s+[\w.-]+/[\w./-]+@[0-9a-f]{40}\s+#\s*v?\d[\w.-]*\s*$"
)
USES = re.compile(r"^\s*(?:-\s+)?uses:\s+(\S+)")


def _workflow_files() -> list[Path]:
    files = sorted(WORKFLOWS.glob("*.yml")) + sorted(WORKFLOWS.glob("*.yaml"))
    assert files, f"no workflows found under {WORKFLOWS}"
    return files


def _remote_uses_lines() -> list[tuple[str, int, str]]:
    out = []
    for path in _workflow_files():
        for n, line in enumerate(path.read_text(encoding="utf-8").splitlines(), 1):
            m = USES.match(line)
            # A local reusable workflow (`./.github/workflows/ci.yml`) is this
            # repo's own code at the caller's commit — nothing to pin.
            if m and not m.group(1).startswith("./"):
                out.append((path.name, n, line))
    return out


def test_the_scan_sees_the_workflows_actions():
    # Guards the regex: a scan that matched nothing would pass the pin test vacuously.
    names = {line.split("uses:")[1].split("@")[0].strip() for _, _, line in _remote_uses_lines()}
    assert {"actions/checkout", "actions/setup-python", "actions/deploy-pages"} <= names


def test_every_remote_action_is_pinned_to_a_commit_sha_with_its_tag_in_a_comment():
    unpinned = [f"{f}:{n}: {line.strip()}" for f, n, line in _remote_uses_lines() if not PINNED.match(line)]
    assert not unpinned, "pin to a full commit SHA, tag in a trailing comment:\n" + "\n".join(unpinned)


def test_every_ci_job_has_a_timeout():
    ci = yaml.safe_load((WORKFLOWS / "ci.yml").read_text(encoding="utf-8"))
    missing = [name for name, job in ci["jobs"].items() if "timeout-minutes" not in job]
    assert not missing, f"ci.yml jobs without timeout-minutes (default is 6 h): {missing}"


ALL_UPDATE_TYPES = {"major", "minor", "patch"}


def test_dependabot_updates_the_action_pins_and_the_pip_requirements():
    cfg = yaml.safe_load((ROOT / ".github" / "dependabot.yml").read_text(encoding="utf-8"))
    assert cfg["version"] == 2
    ecosystems = {u["package-ecosystem"]: u for u in cfg["updates"]}
    assert {"github-actions", "pip"} <= set(ecosystems)
    for eco in ("github-actions", "pip"):
        assert ecosystems[eco]["schedule"]["interval"] == "monthly"
        groups = ecosystems[eco].get("groups")
        assert groups, f"{eco} updates must be grouped"
        # One PR per ecosystem: a single catch-all group at every update type,
        # so no bump (a major included) opens a PR of its own.
        assert len(groups) == 1, f"{eco}: one group, not {sorted(groups)}"
        (group,) = groups.values()
        assert group["patterns"] == ["*"] and not group.get("exclude-patterns"), group
        # No update-types = every bump (pip ranges carry no current version
        # to classify, so an update-types rule would match nothing).
        assert set(group.get("update-types", ALL_UPDATE_TYPES)) == ALL_UPDATE_TYPES, group


def _first_group(groups: dict, dep: str) -> str | None:
    # Dependabot puts a dependency in the first group (file order) whose
    # patterns match and whose exclude-patterns do not.
    for name, g in groups.items():
        if any(fnmatch(dep, p) for p in g.get("patterns", [])) and not any(
            fnmatch(dep, p) for p in g.get("exclude-patterns", [])
        ):
            return name
    return None


def test_pillow_and_pdfplumber_always_move_in_one_pr():
    # pdfplumber 0.11.11 requires Pillow>=13.0.0: a bump of either alone can
    # leave requirements.txt uninstallable, so neither may ride a group the
    # other is not in, at any update type.
    cfg = yaml.safe_load((ROOT / ".github" / "dependabot.yml").read_text(encoding="utf-8"))
    pip = next(u for u in cfg["updates"] if u["package-ecosystem"] == "pip")
    first = {dep: _first_group(pip["groups"], dep) for dep in ("pillow", "pdfplumber")}
    assert first["pillow"] is not None and first["pillow"] == first["pdfplumber"], first
    group = pip["groups"][first["pillow"]]
    assert "update-types" not in group, "pip ranges have no version to classify"
