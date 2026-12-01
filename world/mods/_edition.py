"""Shared seam for every mod exporter (mods/export_<name>.py).

Run from the Mirror-Market repo root with the repo's venv:
    cd ~/Documents/Coding_Projects/Mirror-Market && .venv/bin/python <worktree>/mods/export_<name>.py

Where it reads and writes (`python -m world.build` sets all three; the Mac's refresh.sh sets none):
  MW_DB    the edition DB every DB seam points at. Default: <build>/.cache/mirror_market.db.
  MW_OUT   the edition dir: `write()` puts data/<name>.json in it, and an exporter reads an
           earlier exporter's file from DATA. Default: <build> (so <build>/data/).
  MW_WORK  scratch for files an exporter generates for its own use (landed's freight YAML and
           register). Default: <build>/mods, where the Mac build keeps them.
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
    loop never sees it. Its run_if gate (MATIF_PRIVATE_FETCH) is opened for this process only.
    """
    import os

    def matif() -> bool:
        os.environ.setdefault(_main.MATIF_FETCH_ENV, "1")
        return _main._run_scraper_layer(
            "matif", "Layer 37", "Euronext MATIF rapeseed (ECO) delayed trades (private)",
            fetch=lambda: _main.fetch_matif_trades(known=_main.read_matif_instruments()),
            save=lambda n, d: _main.save_matif_futures(n, d),
            clean=lambda d: _main.clean_matif(d),
            empty_fails=False,
            run_if=_main.SCRAPER_LAYER_RUN_IF["matif"],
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
