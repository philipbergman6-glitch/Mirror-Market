"""AL1 #640: the verifier's independence is enforced, not promised (spec #639).

Two checks, because each misses what the other catches (#684):

* **AST walk** over every module in ``verify/``. An import whose top-level name
  is a package of this repo (``tests`` included), or an LLM SDK, fails. So does
  any *dynamic* way in: ``exec``/``eval``/``compile``/``__import__``/
  ``import_module`` by bare name, ``.import_module``/``.__import__`` by
  attribute, and any import of ``importlib``, ``runpy``, ``imp``, ``pkgutil``
  or ``builtins``. A string can name ``config`` where no static walk reads it.
  This is the only check that sees an ``exec`` inside a function nobody calls
  at import time.
* **Runtime check.** A fresh interpreter at the repo root imports every
  ``verify.*`` module except ``__main__`` and lists ``sys.modules``: no repo
  package, no ``tests`` (its helpers load product code), no LLM SDK. This sees
  what an import-time evasion actually loaded, however it was spelled.

Prior art: tests/test_connection.py (forbids Turso symbols) and
tests/test_matif_private_gate.py.

The repo's packages are read from the repo root rather than listed by hand, so
a new top-level package is forbidden the day it appears.
"""

from __future__ import annotations

import ast
import json
import subprocess
import sys
from pathlib import Path

import pytest

REPO = Path(__file__).resolve().parents[1]
VERIFY = REPO / "verify"

LLM_SDKS = frozenset({
    "anthropic", "openai", "google.generativeai", "google.genai", "vertexai", "cohere", "mistralai",
    "langchain", "langchain_core", "langchain_community", "llama_index", "litellm", "groq", "transformers",
    "ollama", "together", "replicate",
})


def _repo_packages() -> frozenset[str]:
    names = set()
    for entry in REPO.iterdir():
        if entry.name.startswith(".") or entry.name in {"verify", "tests", "docs", "data"}:
            continue
        if entry.is_dir() and (entry / "__init__.py").exists():
            names.add(entry.name)
        elif entry.is_dir() and any(entry.glob("*.py")):
            names.add(entry.name)  # namespace-style dirs (scripts/) count too
        elif entry.suffix == ".py":
            names.add(entry.stem)
    return frozenset(names)


REPO_PACKAGES = _repo_packages()
# ``tests`` is not product, but its helpers load it: tests/_guards.py imports config.
FORBIDDEN_TOP_LEVEL = REPO_PACKAGES | {"tests"}

# Dynamic import and code execution: banned outright, whatever the argument.
DYNAMIC_NAMES = frozenset({"exec", "eval", "compile", "__import__", "import_module"})
# ``.compile`` is deliberately absent: ``re.compile`` is how verify/page.py and
# verify/record.py parse.
DYNAMIC_ATTRIBUTES = frozenset({"import_module", "__import__"})
DYNAMIC_MODULES = frozenset({"importlib", "runpy", "imp", "pkgutil", "builtins"})


def _is_llm_sdk(module: str) -> bool:
    return any(module == sdk or module.startswith(sdk + ".") for sdk in LLM_SDKS)


def forbidden_imports(source: str) -> list[str]:
    """Every import in ``source`` that crosses the boundary, as 'module'."""
    found = []
    for node in ast.walk(ast.parse(source)):
        if isinstance(node, ast.Import):
            modules = [alias.name for alias in node.names]
        elif isinstance(node, ast.ImportFrom):
            if node.level:  # relative: stays inside verify/
                continue
            modules = [node.module or ""]
        elif (
            isinstance(node, ast.Call)
            and isinstance(node.func, (ast.Name, ast.Attribute))
            and getattr(node.func, "id", getattr(node.func, "attr", "")) in {"import_module", "__import__"}
            and node.args
            and isinstance(node.args[0], ast.Constant)
            and isinstance(node.args[0].value, str)
        ):
            modules = [node.args[0].value]
        else:
            continue
        for module in modules:
            if module.split(".")[0] in FORBIDDEN_TOP_LEVEL or _is_llm_sdk(module):
                found.append(module)
    return found


def dynamic_imports(source: str) -> list[str]:
    """Every dynamic-import or code-execution device in ``source``, as 'kind name'."""
    found = []
    for node in ast.walk(ast.parse(source)):
        if isinstance(node, ast.Name) and node.id in DYNAMIC_NAMES:
            found.append(f"name {node.id}")
        elif isinstance(node, ast.Attribute) and node.attr in DYNAMIC_ATTRIBUTES:
            found.append(f"attribute .{node.attr}")
        elif isinstance(node, ast.Import):
            found += [f"import {a.name}" for a in node.names if a.name.split(".")[0] in DYNAMIC_MODULES]
        elif isinstance(node, ast.ImportFrom) and not node.level:
            module = node.module or ""
            if module.split(".")[0] in DYNAMIC_MODULES:
                found.append(f"import {module}")
    return found


# Run in a child, so nothing this test process already imported (conftest
# loads config) can mask, or fake, what the verifier loads.
_PROBE = """
import importlib, json, sys
paths, modules = json.loads(sys.argv[1]), json.loads(sys.argv[2])
sys.path[:0] = paths
for name in modules:
    importlib.import_module(name)
print(json.dumps(sorted(sys.modules)))
"""


def verifier_modules(root: Path) -> list[str]:
    """Every ``verify.*`` module under ``root``, dotted, except ``__main__`` (it runs; it is not imported)."""
    names = []
    for path in sorted((root / "verify").rglob("*.py")):
        parts = path.relative_to(root).with_suffix("").parts
        if parts[-1] == "__main__":
            continue
        names.append(".".join(parts[:-1] if parts[-1] == "__init__" else parts))
    if not names:
        raise AssertionError(f"no verify modules under {root}: the runtime check would prove nothing")
    return names


def modules_loaded_by_the_verifier(root: Path = REPO, also_on_path: tuple[Path, ...] = ()) -> list[str]:
    """``sys.modules`` of a fresh interpreter (cwd ``root``) after importing every verifier module.

    ``-I``: the child's path is ``root``, then ``also_on_path``, then
    site-packages. No PYTHONPATH, no user site, no implicit cwd entry.
    """
    result = subprocess.run(
        [sys.executable, "-I", "-c", _PROBE, json.dumps([str(root), *map(str, also_on_path)]),
         json.dumps(verifier_modules(root))],
        cwd=root, capture_output=True, text=True, timeout=180, check=False,
    )
    if result.returncode != 0:  # an import error is a failure, never "nothing loaded"
        raise AssertionError(f"importing the verifier failed (exit {result.returncode}):\n{result.stderr}")
    loaded: list[str] = json.loads(result.stdout.strip().splitlines()[-1])
    return loaded


def boundary_crossings(loaded: list[str]) -> list[str]:
    """The loaded modules that are product, test helpers or an LLM SDK."""
    return sorted(m for m in loaded if m.split(".")[0] in FORBIDDEN_TOP_LEVEL or _is_llm_sdk(m))


def test_the_known_product_packages_are_in_the_forbidden_set():
    assert {"config", "fetchers", "pipeline", "pricing", "trust", "analysis", "app", "main", "mirror_mcp",
            "scripts", "latency"} <= REPO_PACKAGES
    assert "tests" in FORBIDDEN_TOP_LEVEL
    assert "verify" not in FORBIDDEN_TOP_LEVEL


@pytest.mark.parametrize("path", sorted(VERIFY.rglob("*.py")), ids=lambda p: str(p.relative_to(REPO)))
def test_no_verifier_module_imports_the_product_or_an_llm_sdk(path):
    assert not forbidden_imports(path.read_text(encoding="utf-8")), (
        f"{path.relative_to(REPO)} crosses the independence boundary (spec #639; reversal condition in CLAUDE.md "
        "invariant 7: a verifier that imports product code is no longer independent)"
    )


@pytest.mark.parametrize("path", sorted(VERIFY.rglob("*.py")), ids=lambda p: str(p.relative_to(REPO)))
def test_no_verifier_module_imports_dynamically(path):
    found = dynamic_imports(path.read_text(encoding="utf-8"))
    assert not found, (
        f"{path.relative_to(REPO)} uses {found}: a dynamic import or exec can name product code in a string "
        "no static check reads (#684)"
    )


def test_importing_the_verifier_loads_no_product_test_helper_or_llm_sdk():
    loaded = modules_loaded_by_the_verifier()
    assert "verify.fx_cny" in loaded  # the probe really imported the verifier
    crossings = boundary_crossings(loaded)
    assert not crossings, (
        f"importing verify/ loaded {crossings}: across the independence boundary "
        "(spec #639, CLAUDE.md invariant 7)"
    )


@pytest.mark.parametrize("planted", [
    "import config",
    "from pipeline import units",
    "from pipeline.units import POUNDS_PER_MT",
    "import fetchers.ecb_fx",
    "from app.blocks import Block",
    "import anthropic",
    "from openai import OpenAI",
    "import google.generativeai as genai",
    "importlib.import_module('pricing.semantics')",
    "__import__('trust')",
    "def later():\n    import config",
    "import tests._guards",
    "from tests import _guards",
])
def test_a_planted_import_is_caught(planted):
    assert forbidden_imports(f"import json\n{planted}\n"), planted


# #684's mutation table: the evasions the plain-import walk missed, and kin.
@pytest.mark.parametrize("planted", [
    "from importlib import import_module as im\nim('config')",
    "import importlib\nimportlib.import_module('pricing')",
    "import importlib as il\nil.import_module('pricing')",
    "exec('import con' + 'fig')",
    "def later():\n    exec('import con' + 'fig')",
    "eval(\"__import__('config')\")",
    "code = compile('import config', '<s>', 'exec')",
    "__import__('con' + 'fig')",
    "import builtins\nbuiltins.__import__('config')",
    "from builtins import exec as run\nrun('import config')",
    "import runpy\nrunpy.run_module('config')",
    "import imp",
    "import pkgutil",
    "import importlib.util",
    "loader = sys.modules['importlib'].import_module",
])
def test_a_planted_dynamic_import_is_caught(planted):
    assert dynamic_imports(f"import json\n{planted}\n"), planted


@pytest.mark.parametrize("allowed", [
    "import re\n_N = re.compile(r'\\d+')",  # verify/page.py and verify/record.py parse with re.compile
    "import json\njson.loads('{}')",
    "import subprocess",
    "from verify import page",
    "from . import page",
])
def test_ordinary_verifier_code_is_not_a_dynamic_import(allowed):
    assert not dynamic_imports(allowed), allowed


@pytest.mark.parametrize("allowed", [
    "import json", "from bs4 import BeautifulSoup", "import urllib.request", "from verify import page",
    "from . import page", "import xml.etree.ElementTree as ET",
])
def test_stdlib_third_party_and_the_verifier_itself_are_allowed(allowed):
    assert not forbidden_imports(allowed)


def _planted_verifier(tmp_path: Path, body: str) -> Path:
    """A stand-in ``verify`` package under ``tmp_path`` holding one planted module."""
    package = tmp_path / "verify"
    package.mkdir()
    (package / "__init__.py").write_text("")
    (package / "planted.py").write_text(body)
    return tmp_path


# The runtime check against the import-time evasions, each in a real interpreter.
@pytest.mark.parametrize("body, crossing", [
    ("from importlib import import_module as im\nim('config')\n", "config"),
    ("exec('import con' + 'fig')\n", "config"),
    ("import tests._guards\n", "tests"),
    ("import config\n", "config"),
])
def test_the_runtime_check_catches_what_an_import_loaded(tmp_path, body, crossing):
    # The planted package shadows the real verify/; REPO stays on the path, so
    # the product and tests/ import exactly as they would from the repo.
    root = _planted_verifier(tmp_path, body)
    crossings = boundary_crossings(modules_loaded_by_the_verifier(root, also_on_path=(REPO,)))
    assert crossing in {m.split(".")[0] for m in crossings}, body


def test_the_runtime_check_passes_a_clean_planted_verifier(tmp_path):
    root = _planted_verifier(tmp_path, "import json\n")
    assert not boundary_crossings(modules_loaded_by_the_verifier(root, also_on_path=(REPO,)))


def test_the_runtime_check_fails_loudly_when_the_verifier_cannot_import(tmp_path):
    root = _planted_verifier(tmp_path, "import no_such_module_684\n")
    with pytest.raises(AssertionError, match="no_such_module_684"):
        modules_loaded_by_the_verifier(root, also_on_path=(REPO,))
