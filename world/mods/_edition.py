"""Shared seam for every mod exporter (mods/export_<name>.py).

Run from the Mirror-Market repo root with the repo's venv:
    cd ~/Documents/Coding_Projects/Mirror-Market && .venv/bin/python <worktree>/mods/export_<name>.py

Where it reads and writes (`python -m world.build` sets all three; the Mac's refresh.sh sets none):
  MW_DB    the edition DB every DB seam points at. Default: <build>/.cache/mirror_market.db.
  MW_OUT   the edition dir: `write()` puts data/<name>.json in it, and an exporter reads an
           earlier exporter's file from DATA. Default: <build> (so <build>/data/).
  MW_WORK  scratch for files an exporter generates for its own use (landed's freight YAML and
           register). Default: <build>/mods, where the Mac build keeps them.
  MW_PREV  optional (world.build --prev): the previous edition bundle. An exporter that compares
           against the last edition (EU revisions, policy change flags) reads ONLY
           MW_PREV/state/<name>.json via `read_state`, and writes its updated state with
           `write_state` to OUT/state/<name>.json. State is history for comparison, never data
           shown again. Unset under world.build: no prior edition. On the Mac: <build>/state.
The repo DB and data/history are never opened for writing.
`refresh(...)` re-runs named public layers INTO THE EDITION DB only (pipeline code unchanged);
under `--no-refresh` (NO_REFRESH) it raises: nothing may re-fetch into a frozen edition.
`write(name, payload)` runs the privacy check and writes DATA/<name>.json.
"""
from __future__ import annotations

import json
import os
import sys
from dataclasses import asdict, is_dataclass
from datetime import date, datetime, timezone
from pathlib import Path
from typing import Any

BUILD = Path(__file__).resolve().parents[1]
REPO = Path.cwd()
if not (REPO / "config.py").exists() or not (REPO / "data" / "history").is_dir():
    sys.exit(f"run from the Mirror-Market repo root (cwd={REPO})")
sys.path.insert(0, str(REPO))

import config  # noqa: E402

_ENV = ("MW_DB", "MW_OUT", "MW_WORK")
_set = [k for k in _ENV if os.environ.get(k)]
if _set and len(_set) != len(_ENV):  # half a build env would mix this run's paths with the Mac build's
    sys.exit(f"set all of {', '.join(_ENV)} or none (set: {', '.join(_set)})")
if _set:
    DB, OUT, WORK = (Path(os.environ[k]).resolve() for k in _ENV)
else:
    DB, OUT, WORK = BUILD / ".cache" / "mirror_market.db", BUILD, BUILD / "mods"
DATA = OUT / "data"
STATE = OUT / "state"
if os.environ.get("MW_PREV"):
    PREV: Path | None = Path(os.environ["MW_PREV"]).resolve()
    if not PREV.is_dir():
        sys.exit(f"MW_PREV {PREV} is not a directory")
else:
    PREV = None if _set else BUILD  # world.build without --prev: no prior edition
NO_REFRESH = "--no-refresh" in sys.argv
# --fetch-only (export_options' evening read) never opens the DB, so it may run where none exists.
# Anything else hard-fails here: sqlite would otherwise create an empty DB at the path and every
# exporter would read "never learned" as the edition.
if not DB.is_file() and "--fetch-only" not in sys.argv:
    sys.exit(f"no edition DB at {DB}: pass MW_DB (world.build --db) or copy it into the build's .cache/ first")
config.DB_PATH = str(DB)
config.STORAGE_DIR = str(DB.parent)
import pipeline.connection as _pc  # noqa: E402

_pc.DB_PATH = str(DB)
_pc.STORAGE_DIR = str(DB.parent)


def _scraper_layers(_main) -> dict[str, Any]:
    """Scraper layers refresh() can run, with exactly the arguments main.py passes them.

    Layer 37 (MATIF ECO) is a FetchResult scraper layer, not a DictLayer, so the dict-layer
    loop never sees it. It is public and ungated (PR #703, owner rule: no licence gating), so
    this is main.py's own call, with no run_if and no environment switch
    (world/tests/test_matif_ungated.py fails if either comes back).
    """

    def matif() -> bool:
        return _main._run_scraper_layer(
            "matif", "Layer 37", "Euronext MATIF rapeseed (ECO) delayed trades",
            fetch=lambda: _main.fetch_matif_trades(known=_main.read_matif_instruments()),
            save=lambda n, d: _main.save_matif_futures(n, d),
            clean=lambda d: _main.clean_matif(d),
            empty_fails=False,
        )

    return {"matif": matif}


def refresh(*keys: str) -> dict[str, bool]:
    """Re-run layers into the edition copy (dict layers, plus the scraper layers in _scraper_layers)."""
    if NO_REFRESH:
        raise RuntimeError(f"refresh{keys} under --no-refresh: the edition DB is frozen for this run")
    import main as _main

    out = {}
    for layer in _main._build_dict_layers(history_period="3mo"):
        if layer.key in keys:
            out[layer.key] = bool(_main._run_dict_layer(layer))
    for key, run in _scraper_layers(_main).items():
        if key in keys:
            out[key] = bool(run())
    missing = set(keys) - set(out)
    if missing:
        raise SystemExit(f"unknown layer keys: {sorted(missing)}")
    return out


def plain(o: Any) -> Any:
    """JSON-safe copy. Dates to ISO strings, dataclasses to dicts, NaN to None (a blank is never a zero)."""
    if is_dataclass(o) and not isinstance(o, type):
        return plain(asdict(o))
    if isinstance(o, dict):
        return {str(k): plain(v) for k, v in o.items()}
    if isinstance(o, (list, tuple, set)):
        return [plain(v) for v in o]
    if isinstance(o, (datetime, date)):
        return o.isoformat()
    if isinstance(o, float):
        return None if o != o else o
    if hasattr(o, "value") and hasattr(o, "name") and not isinstance(o, (str, int)):
        return plain(o.value)
    if hasattr(o, "item") and callable(o.item):
        return plain(o.item())
    return o


def read_state(name: str) -> dict | None:
    """The previous edition's comparison state for mod `name`, or None when there is no prior edition.

    Reads only PREV/state/<name>.json. A file that is there but does not parse hard-fails."""
    if PREV is None:
        return None
    p = PREV / "state" / f"{name}.json"
    if not p.exists():
        return None
    state = json.loads(p.read_text())
    if not isinstance(state, dict):
        raise SystemExit(f"{p}: state is not an object")
    return state


def prior_note(name: str, state: dict | None) -> dict:
    """What the payload says about its comparison base: the prior edition's state, or none."""
    if state is None:
        return {"state": "none", "reason": "no prior edition: nothing to compare against on this run"}
    return {"state": "ok", "written_at": state.get("written_at")}


def write_state(name: str, state: dict) -> Path:
    """This edition's comparison state for mod `name`, to OUT/state/<name>.json (the next edition's prior)."""
    from analysis.futures.privacy import assert_no_client_records

    state = plain({"written_at": datetime.now(timezone.utc).isoformat(timespec="seconds"), **state})
    assert_no_client_records(state, where=f"mirror-world mod state {name}")
    out = STATE / f"{name}.json"
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(json.dumps(state, ensure_ascii=False, separators=(",", ":")))
    return out


def write(name: str, payload: dict) -> Path:
    from analysis.futures.privacy import assert_no_client_records

    payload = plain({"generated_at": datetime.now(timezone.utc).isoformat(timespec="seconds"), **payload})
    assert_no_client_records(payload, where=f"mirror-world mod {name}")
    if "--private" in json.dumps(payload) or "data/workspace" in json.dumps(payload):
        raise RuntimeError("mod export references a private path")
    out = DATA / f"{name}.json"
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(json.dumps(payload, ensure_ascii=False, separators=(",", ":")))
    print(f"wrote {out} ({out.stat().st_size // 1024} KB)", file=sys.stderr)
    return out
