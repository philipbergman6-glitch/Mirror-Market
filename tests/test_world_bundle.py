"""scripts/world_bundle.py: the Mirror World edition and option books in R2 (contract C3).

Seams: the CLI ``main(argv)`` over an in-memory store (``open_store`` is the
one place a real R2 client is made), and the R2 adapter's list/delete over a
mocked boto3 client.
"""

from __future__ import annotations

import importlib.util
import json
import tarfile
from pathlib import Path
from types import ModuleType

import pytest

FULL_ENV = {
    "R2_ACCOUNT_ID": "acct",
    "R2_ACCESS_KEY_ID": "key",
    "R2_SECRET_ACCESS_KEY": "secret",
    "R2_BUCKET": "mirror-market-db",
}


class MemoryStore:
    def __init__(self) -> None:
        self.objects: dict[str, tuple[bytes, dict[str, str]]] = {}

    def put(self, key: str, path: Path, metadata: dict[str, str]) -> None:
        self.objects[key] = (path.read_bytes(), dict(metadata))

    def get(self, key: str, path: Path) -> dict[str, str] | None:
        if key not in self.objects:
            return None
        body, metadata = self.objects[key]
        path.write_bytes(body)
        return dict(metadata)

    def list_keys(self, prefix: str) -> list[str]:
        return sorted(k for k in self.objects if k.startswith(prefix))

    def delete(self, key: str) -> None:
        del self.objects[key]


def _cli() -> ModuleType:
    path = Path(__file__).resolve().parent.parent / "scripts" / "world_bundle.py"
    spec = importlib.util.spec_from_file_location("world_bundle_cli", path)
    assert spec and spec.loader
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


@pytest.fixture
def store() -> MemoryStore:
    return MemoryStore()


@pytest.fixture
def cli(monkeypatch: pytest.MonkeyPatch, store: MemoryStore) -> ModuleType:
    module = _cli()
    monkeypatch.setattr(module, "open_store", lambda: store)
    return module


def _edition(root: Path) -> Path:
    """A C1-shaped world.build output."""
    (root / "data").mkdir(parents=True)
    (root / "data" / "world.json").write_text('{"edition": "2026-12-01"}')
    (root / "data" / "calendar.json").write_text('{"state": "ok"}')
    (root / "edition.json").write_text(
        json.dumps({"edition_date": "2026-12-01", "generated_at": "2026-12-01T07:00:00Z",
                    "session": "2026-11-30", "exporters": {}})
    )
    return root


# ── edition ──────────────────────────────────────────────────────────


def test_edition_round_trips_through_r2(cli: ModuleType, store: MemoryStore, tmp_path: Path) -> None:
    src = _edition(tmp_path / "out")

    assert cli.main(["push", "--dir", str(src)]) == 0
    assert list(store.objects) == ["world/edition.tar.gz"]

    dest = tmp_path / "pulled"
    assert cli.main(["pull", "--dir", str(dest)]) == 0
    assert json.loads((dest / "data" / "world.json").read_text()) == {"edition": "2026-12-01"}
    assert (dest / "data" / "calendar.json").read_text() == '{"state": "ok"}'
    assert json.loads((dest / "edition.json").read_text())["session"] == "2026-11-30"


def test_pulling_an_edition_that_was_never_pushed_fails_loudly(
    cli: ModuleType, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    dest = tmp_path / "pulled"

    assert cli.main(["pull", "--dir", str(dest)]) == 1
    out = capsys.readouterr().out
    assert "::error title=World bundle pull failed::" in out
    assert "nothing at world/edition.tar.gz" in out
    assert not dest.exists()


@pytest.mark.parametrize("command", ["push", "pull", "push-book", "pull-books"])
def test_missing_credentials_are_a_hard_fail(
    command: str, monkeypatch: pytest.MonkeyPatch, tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    for key in FULL_ENV:
        monkeypatch.delenv(key, raising=False)
    src = _edition(tmp_path / "out")

    assert _cli().main([command, "--dir", str(src)]) == 1
    assert "R2 credentials are not set" in capsys.readouterr().out


def test_a_partial_r2_configuration_is_a_hard_fail(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    for key, value in FULL_ENV.items():
        monkeypatch.setenv(key, value)
    monkeypatch.delenv("R2_BUCKET")

    assert _cli().main(["pull", "--dir", str(tmp_path / "pulled")]) == 1
    assert "missing: R2_BUCKET" in capsys.readouterr().out


def _tar(path: Path, members: dict[str, bytes]) -> bytes:
    import io

    buf = io.BytesIO()
    with tarfile.open(fileobj=buf, mode="w:gz") as tar:
        for name, body in members.items():
            info = tarfile.TarInfo(name)
            info.size = len(body)
            tar.addfile(info, io.BytesIO(body))
    return buf.getvalue()


def _sha(body: bytes) -> str:
    import hashlib

    return hashlib.sha256(body).hexdigest()


@pytest.mark.parametrize(
    ("body", "metadata", "reason"),
    [
        (b"not a gzip at all", None, "corrupt"),
        (_tar(Path(), {"edition.json": b"{}", "data/world.json": b"{}"}), {"sha256": "0" * 64}, "checksum"),
        (_tar(Path(), {"edition.json": b"{}", "data/world.json": b"{}"}), {}, "no sha256"),
        (_tar(Path(), {"edition.json": b"{}"}), None, "data/world.json"),
        (_tar(Path(), {"edition.json": b"{", "data/world.json": b"{}"}), None, "edition.json"),
        (_tar(Path(), {"../escape.json": b"{}"}), None, "corrupt"),
    ],
    ids=["not-gzip", "checksum-mismatch", "no-checksum", "no-world-json", "bad-edition-json", "path-escape"],
)
def test_a_corrupt_or_incomplete_edition_is_refused_and_nothing_placed(
    cli: ModuleType, store: MemoryStore, tmp_path: Path, capsys: pytest.CaptureFixture[str],
    body: bytes, metadata: dict[str, str] | None, reason: str,
) -> None:
    store.objects["world/edition.tar.gz"] = (body, {"sha256": _sha(body)} if metadata is None else metadata)
    dest = tmp_path / "pulled"

    assert cli.main(["pull", "--dir", str(dest)]) == 1
    assert reason in capsys.readouterr().out
    assert not dest.exists()
    assert not (tmp_path / "escape.json").exists()


@pytest.mark.parametrize("missing", ["edition.json", "data/world.json"])
def test_push_refuses_a_directory_that_is_not_an_edition(
    cli: ModuleType, store: MemoryStore, tmp_path: Path, capsys: pytest.CaptureFixture[str],
    missing: str,
) -> None:
    src = _edition(tmp_path / "out")
    (src / missing).unlink()

    assert cli.main(["push", "--dir", str(src)]) == 1
    assert missing in capsys.readouterr().out
    assert store.objects == {}


def test_pull_refuses_to_merge_into_an_existing_directory(
    cli: ModuleType, store: MemoryStore, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    assert cli.main(["push", "--dir", str(_edition(tmp_path / "out"))]) == 0
    dest = tmp_path / "pulled"
    dest.mkdir()
    (dest / "stale.json").write_text("{}")

    assert cli.main(["pull", "--dir", str(dest)]) == 1
    assert "already exists" in capsys.readouterr().out
    assert sorted(p.name for p in dest.iterdir()) == ["stale.json"]
