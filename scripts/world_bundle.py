"""Carry the Mirror World edition and the evening option books through Cloudflare R2.

    python scripts/world_bundle.py push --dir DIR         # world.build's --out → world/edition.tar.gz
    python scripts/world_bundle.py pull --dir DIR         # world/edition.tar.gz → DIR (for generate_site)
    python scripts/world_bundle.py push-book --dir BOOK   # one session's book → world/options/<session>.tar.gz
    python scripts/world_bundle.py pull-books --dir DIR   # every stored book → DIR/<session>/

Contract C3 (plan for steps 2+3, 2026-12-01). The morning world-edition run
pushes the bundle; the nightly build and the price refreshes pull it, so every
deploy carries the globe without re-running the ~22 minutes of exporters.

The R2 settings and client are ``pipeline.db_snapshot``'s (same four secrets,
same bucket), so the seed and the bundle cannot drift apart. Unlike the DB
seed, an unconfigured store is a hard fail here: a front page without its
globe is never published, so there is no degraded path to fall back to.

Exit codes: 0 done; 1 any failure (missing credentials, a missing edition, a
corrupt or incomplete archive), one ``::error`` line naming it.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import logging
import shutil
import sys
import tarfile
import tempfile
import zlib
from collections.abc import Callable
from pathlib import Path
from typing import Protocol

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from pipeline import db_snapshot  # noqa: E402 — needs the project root on sys.path

logger = logging.getLogger("world_bundle")

EDITION_KEY = "world/edition.tar.gz"
META_SHA256 = db_snapshot.META_SHA256

# What makes a directory an edition (contract C1): world.json is the one
# exporter whose failure fails the build, and edition.json carries the states.
EDITION_REQUIRED = ("edition.json", "data/world.json")


class BundleError(RuntimeError):
    """The bundle could not be pushed or pulled; nothing was placed."""


class BundleStore(Protocol):
    def put(self, key: str, path: Path, metadata: dict[str, str]) -> None: ...

    def get(self, key: str, path: Path) -> dict[str, str] | None: ...

    def list_keys(self, prefix: str) -> list[str]: ...

    def delete(self, key: str) -> None: ...


class R2BundleStore(db_snapshot.R2Store):
    """``db_snapshot.R2Store`` plus the listing and deletion the book rotation needs."""

    def list_keys(self, prefix: str) -> list[str]:
        keys: list[str] = []
        paginator = self._client.get_paginator("list_objects_v2")
        for page in paginator.paginate(Bucket=self._bucket, Prefix=prefix):
            keys.extend(obj["Key"] for obj in page.get("Contents", []))
        return sorted(keys)

    def delete(self, key: str) -> None:
        self._client.delete_object(Bucket=self._bucket, Key=key)


def open_store() -> BundleStore:
    cfg = db_snapshot.config_from_env()
    if cfg is None:
        raise BundleError(
            "R2 credentials are not set (R2_ACCOUNT_ID, R2_ACCESS_KEY_ID, "
            "R2_SECRET_ACCESS_KEY, R2_BUCKET)"
        )
    return R2BundleStore(cfg)


# ── archives ─────────────────────────────────────────────────────────


def _sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as fh:
        for chunk in iter(lambda: fh.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def _pack(src: Path, archive: Path) -> None:
    with tarfile.open(archive, "w:gz") as tar:
        for path in sorted(src.rglob("*")):
            tar.add(path, arcname=path.relative_to(src).as_posix(), recursive=False)


def _upload(store: BundleStore, key: str, src: Path) -> None:
    with tempfile.TemporaryDirectory() as tmp:
        archive = Path(tmp) / "bundle.tar.gz"
        _pack(src, archive)
        store.put(key, archive, {META_SHA256: _sha256(archive)})


def _download(store: BundleStore, key: str, dest: Path, check: Callable[[Path], None]) -> None:
    """Fetch ``key``, verify it and extract it into the new directory ``dest``.

    Everything happens in a staging directory beside ``dest``; only a bundle
    that matched its checksum, extracted cleanly and passed ``check`` is
    renamed into place, so a failure leaves nothing behind.
    """
    if dest.exists():
        raise BundleError(f"{dest} already exists; a pull never merges into an older copy")
    dest.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(dir=dest.parent) as tmp:
        archive = Path(tmp) / "bundle.tar.gz"
        metadata = store.get(key, archive)
        if metadata is None:
            raise BundleError(f"nothing at {key} in R2")
        expected = metadata.get(META_SHA256)
        if not expected:
            raise BundleError(f"{key} carries no sha256 metadata; refusing an unverifiable bundle")
        actual = _sha256(archive)
        if actual != expected:
            raise BundleError(f"{key} checksum mismatch: metadata {expected}, body {actual}")
        staged = Path(tmp) / "staged"
        try:
            with tarfile.open(archive, "r:gz") as tar:
                tar.extractall(staged, filter="data")
        except (tarfile.TarError, EOFError, OSError, zlib.error) as exc:
            raise BundleError(f"corrupt archive at {key}: {type(exc).__name__}: {exc}") from exc
        check(staged)
        staged.rename(dest)


def _check_edition(root: Path) -> None:
    for name in EDITION_REQUIRED:
        path = root / name
        if not path.is_file():
            raise BundleError(f"not a world edition: {name} is missing under {root}")
        try:
            parsed = json.loads(path.read_text(encoding="utf-8"))
        except (UnicodeDecodeError, json.JSONDecodeError) as exc:
            raise BundleError(f"not a world edition: {name} is not JSON ({exc})") from exc
        if not isinstance(parsed, dict):
            raise BundleError(f"not a world edition: {name} is not a JSON object")


# ── commands ─────────────────────────────────────────────────────────


def push_edition(store: BundleStore, src: Path) -> None:
    _check_edition(src)
    _upload(store, EDITION_KEY, src)
    print(f"::notice title=World bundle saved::{EDITION_KEY} from {src}", flush=True)


def pull_edition(store: BundleStore, dest: Path) -> None:
    _download(store, EDITION_KEY, dest, _check_edition)
    edition = json.loads((dest / "edition.json").read_text(encoding="utf-8"))
    print(
        f"::notice title=World bundle restored::edition {edition.get('edition_date')} "
        f"generated {edition.get('generated_at')}",
        flush=True,
    )


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=(__doc__ or "").split("\n", 1)[0])
    sub = parser.add_subparsers(dest="command", required=True)
    for name, help_text in (
        ("push", "upload world.build's output directory as the edition bundle"),
        ("pull", "restore the edition bundle into a new directory"),
    ):
        cmd = sub.add_parser(name, help=help_text)
        cmd.add_argument("--dir", type=Path, required=True)
    args = parser.parse_args(argv)

    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(name)s: %(message)s")
    try:
        store = open_store()
        if args.command == "push":
            push_edition(store, args.dir)
        else:
            pull_edition(store, args.dir)
        return 0
    except Exception as exc:  # every failure is one loud line, then exit 1
        print(f"::error title=World bundle {args.command} failed::{type(exc).__name__}: {exc}", flush=True)
        logger.exception("world bundle %s failed", args.command)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
