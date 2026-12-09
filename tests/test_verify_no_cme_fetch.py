"""AL11 #651: no code path in the verifier or the product contacts a cmegroup.com host.

CME's terms forbid scripted reads (V2; owner, #477): the stratum-1 read of the
CME Daily Bulletin is a person in a browser, typed into ``verify/cme_sitting.py``.
Two checks:

* a grep over every tracked code file (Python, workflow YAML, shell,
  JavaScript, TOML) for a cmegroup.com host, outside the allowlist below;
* an AST walk over the verifier package: no string constant names one
  (a host split across two constants would pass both checks; review is the
  guard there).
"""

from __future__ import annotations

import ast
import re
import subprocess
from pathlib import Path

import pytest

REPO = Path(__file__).resolve().parents[1]
VERIFY = REPO / "verify"
_CME_HOST = re.compile(r"cmegroup\.com", re.IGNORECASE)
_CODE = ("*.py", "*.yml", "*.yaml", "*.sh", "*.js", "*.mjs", "*.cjs", "*.toml")
# Not a product or verifier code path: the tests (no outbound connect, tests/_guards.py),
# which must name the host to test for it, and the saved third-party pages they read.
_NOT_CODE = ("tests/",)
# Known, named, and waiting on the owner (raised on #651's PR): the world
# edition's option book reads CME's public PRF file (option expiries and
# deltas) over FTP, not the Daily Bulletin. One line, pinned: any other
# reference, or a second one here, fails.
ALLOWED = {
    "world/mods/export_options.py": ('CME_PRF_URL = "ftp://ftp.cmegroup.com/fprf/csv/cmeg.cbt.opt.prf.{d}.csv.zip"',),
}


def _tracked_code() -> list[str]:
    out = subprocess.run(["git", "ls-files", "--", *_CODE], cwd=REPO, capture_output=True, text=True, check=True)
    paths = [p for p in out.stdout.splitlines() if p and not p.startswith(_NOT_CODE)]
    assert paths, "git ls-files listed no code: the scan would pass on nothing"
    return paths


def _hits(path: str) -> tuple[str, ...]:
    text = (REPO / path).read_text(encoding="utf-8", errors="replace")
    return tuple(line.strip() for line in text.splitlines() if _CME_HOST.search(line))


def test_no_tracked_code_names_a_cmegroup_host_outside_the_allowlist():
    found = {path: hits for path in _tracked_code() if (hits := _hits(path))}
    assert found == ALLOWED


def test_the_scan_covers_the_verifier_the_product_and_the_workflows():
    paths = _tracked_code()
    for expected in ("verify/cme_sitting.py", "verify/ams.py", "config.py", "fetchers/", "app/", "world/",
                     ".github/workflows/"):
        assert any(p == expected or p.startswith(expected) for p in paths), expected


@pytest.mark.parametrize("path", sorted(VERIFY.rglob("*.py")), ids=lambda p: p.name)
def test_no_verifier_string_names_a_cmegroup_host(path):
    for node in ast.walk(ast.parse(path.read_text(encoding="utf-8"))):
        if isinstance(node, ast.Constant) and isinstance(node.value, str):
            assert not _CME_HOST.search(node.value), f"{path.name}:{node.lineno} names a cmegroup.com host"


def test_a_planted_cme_fetch_is_caught(tmp_path):
    planted = 'import urllib.request\nurllib.request.urlopen("https://www.CMEGroup.com/ftp/bulletin/x.pdf")\n'
    assert any(_CME_HOST.search(line) for line in planted.splitlines())
    tree = ast.parse(planted)
    assert any(isinstance(n, ast.Constant) and isinstance(n.value, str) and _CME_HOST.search(n.value)
               for n in ast.walk(tree))
