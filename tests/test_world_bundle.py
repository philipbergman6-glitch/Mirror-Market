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


def test_missing_ok_lets_a_first_run_go_without_a_previous_edition(
    cli: ModuleType, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    # world-edition.yml pulls the previous bundle for world.build --prev; on the
    # very first run there is none, which is a notice, not a failure.
    dest = tmp_path / "prev"

    assert cli.main(["pull", "--dir", str(dest), "--missing-ok"]) == 0
    out = capsys.readouterr().out
    assert "::notice title=No previous world edition::" in out
    assert "::error" not in out
    assert not dest.exists()


def test_missing_ok_still_refuses_a_corrupt_edition(
    cli: ModuleType, store: MemoryStore, tmp_path: Path
) -> None:
    body = b"not a gzip at all"
    store.objects["world/edition.tar.gz"] = (body, {"sha256": _sha(body)})

    assert cli.main(["pull", "--dir", str(tmp_path / "prev"), "--missing-ok"]) == 1


def test_the_build_state_travels_with_the_edition(cli: ModuleType, tmp_path: Path) -> None:
    # C1 (amended): world.build's --prev reads the previous bundle's state/.
    src = _edition(tmp_path / "out")
    (src / "state").mkdir()
    (src / "state" / "overnight.json").write_text('{"briefing": "2026-11-30"}')

    assert cli.main(["push", "--dir", str(src)]) == 0
    dest = tmp_path / "prev"
    assert cli.main(["pull", "--dir", str(dest)]) == 0
    assert (dest / "state" / "overnight.json").read_text() == '{"briefing": "2026-11-30"}'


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


_EDITION_JSON = json.dumps(
    {"edition_date": "2026-12-01", "generated_at": "2026-12-01T07:00:00Z", "session": "2026-11-30", "exporters": {}}
).encode()


def _sha(body: bytes) -> str:
    import hashlib

    return hashlib.sha256(body).hexdigest()


@pytest.mark.parametrize(
    ("body", "metadata", "reason"),
    [
        (b"not a gzip at all", None, "corrupt"),
        (_tar(Path(), {"edition.json": _EDITION_JSON, "data/world.json": b"{}"}), {"sha256": "0" * 64}, "checksum"),
        (_tar(Path(), {"edition.json": _EDITION_JSON, "data/world.json": b"{}"}), {}, "no sha256"),
        (_tar(Path(), {"edition.json": _EDITION_JSON}), None, "data/world.json"),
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


@pytest.mark.parametrize("key", ["edition_date", "generated_at", "session", "exporters"])
def test_an_edition_json_without_a_c1_field_is_not_an_edition(
    cli: ModuleType, store: MemoryStore, tmp_path: Path, capsys: pytest.CaptureFixture[str], key: str
) -> None:
    src = _edition(tmp_path / "out")
    edition = json.loads((src / "edition.json").read_text())
    del edition[key]
    (src / "edition.json").write_text(json.dumps(edition))

    assert cli.main(["push", "--dir", str(src)]) == 1
    assert key in capsys.readouterr().out
    assert store.objects == {}


def test_every_stored_book_is_pulled_even_past_the_keep_count(
    cli: ModuleType, store: MemoryStore, tmp_path: Path
) -> None:
    # Eviction runs only on push; if one failed, the extra book is still a book, not a secret.
    for day in range(10, 21):  # 11 sessions placed directly, no eviction
        body = _tar(Path(), {"manifest.json": b"{}"})
        store.objects[f"world/options/2026-11-{day:02d}.tar.gz"] = (body, {"sha256": _sha(body)})

    books = tmp_path / "books"
    assert cli.main(["pull-books", "--dir", str(books)]) == 0
    assert len(list(books.iterdir())) == 11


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


# ── option books ─────────────────────────────────────────────────────


def _book(sessions: Path, session: str) -> Path:
    """One session's stored book, as export_options --fetch-only leaves it."""
    book = sessions / session
    book.mkdir(parents=True)
    (book / "manifest.json").write_text(json.dumps({"session": session}))
    (book / "tv_futures.json").write_text('{"response": {}}')
    return book


def test_a_book_round_trips_under_its_session(cli: ModuleType, store: MemoryStore, tmp_path: Path) -> None:
    book = _book(tmp_path / "sessions", "2026-11-30")

    assert cli.main(["push-book", "--dir", str(book)]) == 0
    assert list(store.objects) == ["world/options/2026-11-30.tar.gz"]

    books = tmp_path / "books"
    assert cli.main(["pull-books", "--dir", str(books)]) == 0
    assert [p.name for p in books.iterdir()] == ["2026-11-30"]
    assert json.loads((books / "2026-11-30" / "manifest.json").read_text()) == {"session": "2026-11-30"}
    assert (books / "2026-11-30" / "tv_futures.json").read_text() == '{"response": {}}'


def test_only_the_newest_ten_books_are_kept(cli: ModuleType, store: MemoryStore, tmp_path: Path) -> None:
    sessions = [f"2026-11-{day:02d}" for day in range(10, 22)]  # 12 sessions, pushed oldest first
    for session in sessions:
        assert cli.main(["push-book", "--dir", str(_book(tmp_path / "sessions", session))]) == 0

    assert sorted(store.objects) == [f"world/options/{s}.tar.gz" for s in sessions[2:]]

    books = tmp_path / "books"
    assert cli.main(["pull-books", "--dir", str(books)]) == 0
    assert sorted(p.name for p in books.iterdir()) == sessions[2:]


def test_pushing_an_older_book_late_does_not_evict_a_newer_one(
    cli: ModuleType, store: MemoryStore, tmp_path: Path
) -> None:
    sessions = [f"2026-11-{day:02d}" for day in range(11, 21)]
    for session in sessions:
        assert cli.main(["push-book", "--dir", str(_book(tmp_path / "sessions", session))]) == 0

    assert cli.main(["push-book", "--dir", str(_book(tmp_path / "late", "2026-11-01"))]) == 0

    assert sorted(store.objects) == [f"world/options/{s}.tar.gz" for s in sessions]


@pytest.mark.parametrize(
    ("name", "manifest", "reason"),
    [("latest", True, "not a session date"), ("2026-11-31", True, "not a session date"),
     ("2026-11-30", False, "manifest.json")],
    ids=["not-a-date", "impossible-date", "no-manifest"],
)
def test_push_book_refuses_a_directory_that_is_not_one_stored_book(
    cli: ModuleType, store: MemoryStore, tmp_path: Path, capsys: pytest.CaptureFixture[str],
    name: str, manifest: bool, reason: str,
) -> None:
    book = tmp_path / name
    book.mkdir()
    if manifest:
        (book / "manifest.json").write_text("{}")

    assert cli.main(["push-book", "--dir", str(book)]) == 1
    assert reason in capsys.readouterr().out
    assert store.objects == {}


def test_no_stored_books_is_said_out_loud_not_failed(
    cli: ModuleType, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    books = tmp_path / "books"

    assert cli.main(["pull-books", "--dir", str(books)]) == 0
    assert "::warning title=No option books in R2::" in capsys.readouterr().out
    assert books.is_dir() and list(books.iterdir()) == []


def test_an_unexpected_object_under_the_books_prefix_is_a_hard_fail(
    cli: ModuleType, store: MemoryStore, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    store.objects["world/options/notes.txt"] = (b"x", {})

    assert cli.main(["pull-books", "--dir", str(tmp_path / "books")]) == 1
    assert "world/options/notes.txt" in capsys.readouterr().out


def test_a_corrupt_book_fails_the_pull(
    cli: ModuleType, store: MemoryStore, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    body = _tar(Path(), {"tv_futures.json": b"{}"})  # no manifest.json
    store.objects["world/options/2026-11-30.tar.gz"] = (body, {"sha256": _sha(body)})

    assert cli.main(["pull-books", "--dir", str(tmp_path / "books")]) == 1
    assert "manifest.json" in capsys.readouterr().out
    assert not (tmp_path / "books" / "2026-11-30").exists()


# ── the R2 adapter ───────────────────────────────────────────────────


def _r2(monkeypatch: pytest.MonkeyPatch, client: object) -> object:
    boto3 = pytest.importorskip("boto3")
    monkeypatch.setattr(boto3, "client", lambda *args, **kwargs: client)
    for key, value in FULL_ENV.items():
        monkeypatch.setenv(key, value)
    return _cli().open_store()


def test_r2_listing_reads_every_page(monkeypatch: pytest.MonkeyPatch) -> None:
    from unittest.mock import Mock

    client = Mock()
    client.get_paginator.return_value.paginate.return_value = [
        {"Contents": [{"Key": "world/options/2026-11-30.tar.gz"}]},
        {"Contents": [{"Key": "world/options/2026-11-27.tar.gz"}]},
        {},  # an empty page carries no Contents at all
    ]
    store = _r2(monkeypatch, client)

    assert store.list_keys("world/options/") == [  # type: ignore[attr-defined]
        "world/options/2026-11-27.tar.gz",
        "world/options/2026-11-30.tar.gz",
    ]
    client.get_paginator.assert_called_once_with("list_objects_v2")
    client.get_paginator.return_value.paginate.assert_called_once_with(
        Bucket="mirror-market-db", Prefix="world/options/"
    )


def test_r2_delete_names_the_bucket_and_key(monkeypatch: pytest.MonkeyPatch) -> None:
    from unittest.mock import Mock

    client = Mock()
    store = _r2(monkeypatch, client)

    store.delete("world/options/2026-11-01.tar.gz")  # type: ignore[attr-defined]

    client.delete_object.assert_called_once_with(
        Bucket="mirror-market-db", Key="world/options/2026-11-01.tar.gz"
    )


def test_the_edition_uses_the_db_seeds_r2_client_and_metadata(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    from unittest.mock import Mock

    client = Mock()
    store = _r2(monkeypatch, client)
    src = _edition(tmp_path / "out")

    _cli().push_edition(store, src)

    _, bucket, key = client.upload_file.call_args.args
    assert (bucket, key) == ("mirror-market-db", "world/edition.tar.gz")
    extra = client.upload_file.call_args.kwargs["ExtraArgs"]
    assert extra["ContentType"] == "application/gzip"
    assert len(extra["Metadata"]["sha256"]) == 64


# ── the workflows that carry the bundle ──────────────────────────────

WORKFLOWS = Path(__file__).resolve().parent.parent / ".github" / "workflows"


def _workflow(name: str) -> dict:
    import yaml

    return yaml.safe_load((WORKFLOWS / name).read_text(encoding="utf-8"))


def _steps(workflow: dict, job: str) -> list[dict]:
    return workflow["jobs"][job]["steps"]


def _index(steps: list[dict], name: str) -> int:
    names = [s.get("name") for s in steps]
    assert name in names, f"no step named {name!r}"
    return names.index(name)


@pytest.mark.parametrize(
    ("workflow", "job", "renders"),
    [("deploy-dashboard.yml", "build-deploy", "Generate static site"),
     ("refresh-prices.yml", "refresh", "Fast refresh and gate the candidate")],
)
def test_every_deploy_pulls_the_bundle_before_it_renders(workflow: str, job: str, renders: str) -> None:
    steps = _steps(_workflow(workflow), job)
    pull = _index(steps, "Pull Mirror World bundle")

    assert pull < _index(steps, renders)
    run = steps[pull]["run"]
    assert "MIRROR_WORLD_BUNDLE=" in run and "$GITHUB_ENV" in run
    assert "scripts/world_bundle.py pull --dir" in run


def test_a_world_change_rebuilds_the_site() -> None:
    # PyYAML reads the bare `on:` key as True.
    assert "world/**" in _workflow("deploy-dashboard.yml")[True]["push"]["paths"]


def test_only_the_short_deploy_job_holds_the_pages_group() -> None:
    # A push-triggered deploy-dashboard run cancels whatever is in progress
    # in `pages`; the ~40-min build must not be in that group, only the deploy.
    edition = _workflow("world-edition.yml")
    jobs = edition["jobs"]

    assert "concurrency" not in edition
    assert jobs["build"]["concurrency"] == {"group": "world-edition", "cancel-in-progress": False}
    assert jobs["deploy"]["concurrency"] == {"group": "pages", "cancel-in-progress": False}
    assert jobs["deploy"]["needs"] == "build"
    assert jobs["build"]["timeout-minutes"] == 60
    assert [c["cron"] for c in edition[True]["schedule"]] == ["30 6 * * 1-5"]


def test_the_bundle_is_in_r2_before_the_deploy_job_can_start() -> None:
    # A cancelled or failed deploy then leaves R2 ahead of the live page, never
    # behind it (the next deploy would roll the globe back a day).
    build = _steps(_workflow("world-edition.yml"), "build")
    push = _index(build, "Save the world bundle to R2")

    assert _index(build, "Generate and gate the candidate") < push
    assert _index(build, "Verify candidate promotion contract") < push < _index(build, "Upload Pages artifact")
    assert "if" not in build[push]  # default success(): a refused edition never reaches R2
    assert "scripts/world_bundle.py push --dir" in build[push]["run"]
    assert not any("deploy-pages" in str(step.get("uses", "")) for step in build)


def test_the_deploy_job_deploys_and_smokes_the_artifact_the_build_uploaded() -> None:
    edition = _workflow("world-edition.yml")
    upload = edition["jobs"]["build"]["steps"][_index(_steps(edition, "build"), "Upload Pages artifact")]
    deploy = _steps(edition, "deploy")
    names = [s.get("name") for s in deploy]

    artifact = upload["with"]["name"]
    assert deploy[_index(deploy, "Deploy to GitHub Pages")]["with"]["artifact_name"] == artifact
    assert deploy[_index(deploy, "Unpack the deployed candidate")]["with"]["name"] == artifact
    assert names.index("Unpack the deployed candidate") < names.index("Smoke the deployed public artifact")
    assert not any("world_bundle.py" in str(step.get("run", "")) for step in deploy)


def test_the_build_gets_the_previous_edition_when_there_is_one() -> None:
    steps = _steps(_workflow("world-edition.yml"), "build")
    prev = _index(steps, "Pull the previous edition")
    build = _index(steps, "Build the world edition")

    assert prev < build
    assert "pull --dir \"$WORLD_PREV\" --missing-ok" in steps[prev]["run"]
    assert "continue-on-error" not in steps[prev]  # a corrupt previous edition is a red run
    assert '--prev "$WORLD_PREV"' in steps[build]["run"]


def test_the_option_book_runs_each_evening_outside_the_pages_group() -> None:
    options = _workflow("world-options.yml")
    assert [c["cron"] for c in options[True]["schedule"]] == ["35 20-23 * * 1-5", "35 0 * * 2-6"]
    assert options["concurrency"]["group"] != "pages"
    assert "pages" not in options["permissions"]


def _pages_group(workflow: dict, job: str) -> str | None:
    concurrency = workflow["jobs"][job].get("concurrency") or workflow.get("concurrency") or {}
    return concurrency.get("group")


def test_every_job_that_deploys_pages_first_advances_the_seed_under_the_pages_group() -> None:
    # Everything published is in the seed. A fast refresh starts from
    # verified/latest.db.gz and its regression gate compares it with the live
    # manifest, so an edition published from a database the seed never got
    # leaves every later refresh that does not refetch the same layers
    # "behind": world-edition 48671449828 published currencies 2026-12-10
    # (BRL PTAX, no London-day guard), the seed held 2026-12-09, and refresh
    # runs 48689849660 and 48724892923 were refused ("currencies: observation
    # went backwards"). Under `pages`, so no other writer can publish and
    # push between this job's push and its deploy.
    found = []
    for path in sorted(WORKFLOWS.glob("*.yml")):
        workflow = _workflow(path.name)
        for job, spec in workflow["jobs"].items():
            steps = spec.get("steps", [])
            deploys = [i for i, s in enumerate(steps) if "actions/deploy-pages" in str(s.get("uses", ""))]
            if not deploys:
                continue
            found.append(path.name)
            pushes = [
                i for i, s in enumerate(steps)
                if "scripts/db_snapshot.py" in str(s.get("run", "")) and " push " in str(s.get("run", ""))
            ]
            assert pushes, f"{path.name}:{job} deploys Pages but never advances the verified seed"
            assert pushes[0] < deploys[0], f"{path.name}:{job} deploys before it advances the seed"
            assert _pages_group(workflow, job) == "pages", f"{path.name}:{job}"
    assert set(found) >= {"deploy-dashboard.yml", "refresh-prices.yml", "world-edition.yml"}


def test_the_world_edition_seed_is_the_database_its_build_gated() -> None:
    edition = _workflow("world-edition.yml")
    build, deploy = _steps(edition, "build"), _steps(edition, "deploy")

    # The build stages the gated database (and the candidate's manifest) only
    # after every gate, and hands both to the deploy job.
    stage = _index(build, "Stage the gated database for the seed")
    assert _index(build, "Verify candidate promotion contract") < stage
    assert "if" not in build[stage]
    assert "backup" in build[stage]["run"] and "manifest.json" in build[stage]["run"]
    upload = build[_index(build, "Upload the gated database")]
    assert upload["uses"].startswith("actions/upload-artifact@")
    assert _index(build, "Stage the gated database for the seed") < _index(build, "Upload the gated database")

    download = deploy[_index(deploy, "Download the gated database")]
    assert download["with"]["name"] == upload["with"]["name"]
    push = deploy[_index(deploy, "Advance the verified seed")]
    assert _index(deploy, "Download the gated database") < _index(deploy, "Advance the verified seed")
    assert _index(deploy, "Advance the verified seed") < _index(deploy, "Deploy to GitHub Pages")
    # No continue-on-error: a seed not saved means no deploy, never a live
    # edition the seed lacks (the bundle is already in R2; the next deploy carries it).
    assert "continue-on-error" not in push and "if" not in push
    for key in ("R2_ACCOUNT_ID", "R2_ACCESS_KEY_ID", "R2_SECRET_ACCESS_KEY", "R2_BUCKET"):
        assert key in push["env"]
    run = push["run"]
    assert "--db" in run and " push " in run and "--public-manifest" in run
    assert "needs.build.outputs.built_at" in run
    assert "steps.stamp.outputs.built_at" in edition["jobs"]["build"]["outputs"]["built_at"]
    stamp = _index(build, "Stamp the board refresh start")
    assert stamp < _index(build, "Refresh the board into the seed")
