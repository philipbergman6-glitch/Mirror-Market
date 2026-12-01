"""The edition runner (world/build.py, contract C1), driven through `build()` with fake exporters.

Each fake is a real script run as a real subprocess, exactly as the build runs the real ones, so
exit codes, timeouts and the files they write are the build's own observations. The fakes only
write $MW_OUT/data/<name>.json; none touches a DB or the network.
"""
from __future__ import annotations

import json
import sqlite3
import textwrap
import time
from datetime import datetime, timezone
from pathlib import Path

import pytest

from world import build as B

TODAY = datetime.now(timezone.utc).date().isoformat()

WORLD_OK = textwrap.dedent("""
    import json, os, sys
    from datetime import datetime, timezone
    from pathlib import Path
    out = Path(os.environ["MW_OUT"]) / "data"
    out.mkdir(parents=True, exist_ok=True)
    markets = {f"m{i}": {} for i in range(7)}
    markets["cbot"] = {"blocks": {"price": {"data": {"headline": {
        "home_value": 1093.5, "home_unit": "USc/bu", "as_of": "2026-11-30"}}}}}
    (out / "world.json").write_text(json.dumps({
        "generated_at": datetime.now(timezone.utc).isoformat(), "markets": markets,
        "argv": sys.argv[1:]}))
""")


def mod_ok(name: str) -> str:
    return textwrap.dedent(f"""
        import json, os, sys
        from pathlib import Path
        out = Path(os.environ["MW_OUT"]) / "data"
        (out / "{name}.json").write_text(json.dumps({{"argv": sys.argv[1:], "db": os.environ["MW_DB"]}}))
    """)


LANDED_OK = textwrap.dedent("""
    import json, os
    from datetime import date
    from pathlib import Path
    out = Path(os.environ["MW_OUT"]) / "data"
    (out / "landed.json").write_text(json.dumps({"freight": {
        "issue_date": date.today().isoformat(), "expires_on": "2099-01-01", "max_issue_age_days": 14}}))
""")


def fake_root(tmp_path: Path, world: str = WORLD_OK, briefing: str = "", **mods: str) -> Path:
    root = tmp_path / "root"
    (root / "mods").mkdir(parents=True)
    (root / "refresh").mkdir()
    (root / "export_world.py").write_text(world)
    (root / "refresh" / "archive_briefing.py").write_text(briefing)
    for name, src in mods.items():
        (root / "mods" / f"export_{name}.py").write_text(src)
    return root


@pytest.fixture
def db(tmp_path: Path) -> Path:
    p = tmp_path / "edition.db"
    sqlite3.connect(p).close()
    return p


def run(tmp_path: Path, root: Path, db: Path, **kw) -> tuple[int, dict, Path]:
    out = tmp_path / "out"
    rc = B.build(db, out, root=root, repo=tmp_path, **kw)
    return rc, json.loads((out / "edition.json").read_text()), out


def test_a_clean_run_records_every_exporter_ok_and_exits_0(tmp_path, db):
    root = fake_root(tmp_path, barge=mod_ok("barge"))
    rc, ed, out = run(tmp_path, root, db)
    assert rc == 0
    assert ed["exporters"]["world"]["state"] == "ok"
    assert ed["exporters"]["barge"]["state"] == "ok"
    assert ed["exporters"]["barge"]["reason"] is None
    assert isinstance(ed["exporters"]["barge"]["seconds"], float)
    assert ed["edition_date"] == TODAY
    assert ed["session"] == "2026-11-30"
    assert (out / "data" / "world.json").exists() and (out / "data" / "barge.json").exists()


def test_a_failing_mod_is_failed_with_its_last_line_and_the_rest_still_run(tmp_path, db):
    boom = "import sys\nprint('fetching')\nprint('upstream said 503', file=sys.stderr)\nsys.exit(4)\n"
    root = fake_root(tmp_path, barge=boom, canada=mod_ok("canada"))
    rc, ed, out = run(tmp_path, root, db)
    assert rc == 0  # world is ok: the page shows barge n/a
    assert ed["exporters"]["barge"] == {**ed["exporters"]["barge"], "state": "failed",
                                        "reason": "exit 4: upstream said 503"}
    assert ed["exporters"]["canada"]["state"] == "ok"
    assert not (out / "data" / "barge.json").exists()


def test_world_failing_exits_1_and_its_dependents_are_not_run(tmp_path, db):
    root = fake_root(tmp_path, world="import sys; sys.exit('no CBOT bars')",
                     contracts=mod_ok("contracts"), barge=mod_ok("barge"))
    rc, ed, out = run(tmp_path, root, db)
    assert rc == 1
    assert ed["exporters"]["world"]["state"] == "failed"
    assert ed["exporters"]["world"]["reason"] == "exit 1: no CBOT bars"
    assert ed["exporters"]["contracts"] == {"state": "failed", "reason": "not run: needs world, which failed",
                                            "seconds": 0.0}
    assert ed["exporters"]["briefing"]["reason"] == "not run: needs world, which failed"
    assert ed["exporters"]["barge"]["state"] == "ok"  # reads no world.json
    assert ed["edition_date"] is None and ed["session"] is None


def test_a_world_json_that_fails_its_content_checks_fails_world(tmp_path, db):
    thin = WORLD_OK.replace("range(7)", "range(3)")
    rc, ed, _ = run(tmp_path, fake_root(tmp_path, world=thin), db)
    assert rc == 1
    assert ed["exporters"]["world"]["reason"] == "world.json has fewer than 8 markets"


def test_an_exporter_past_its_timeout_is_killed_and_failed(tmp_path, db):
    root = fake_root(tmp_path, barge="import time; time.sleep(30)", canada=mod_ok("canada"))
    t0 = time.monotonic()
    rc, ed, _ = run(tmp_path, root, db, timeout=1)
    assert time.monotonic() - t0 < 15
    assert ed["exporters"]["barge"]["state"] == "failed"
    assert ed["exporters"]["barge"]["reason"] == "timed out after 1s"
    assert ed["exporters"]["canada"]["state"] == "ok"


def test_exit_0_without_writing_the_file_is_failed(tmp_path, db):
    rc, ed, _ = run(tmp_path, fake_root(tmp_path, barge="pass"), db)
    assert ed["exporters"]["barge"] == {**ed["exporters"]["barge"], "state": "failed",
                                        "reason": "exited 0 but wrote no barge.json"}


def test_nothing_is_carried_over_from_a_previous_run(tmp_path, db):
    out = tmp_path / "out"
    (out / "data").mkdir(parents=True)
    (out / "data" / "barge.json").write_text('{"old": true}')
    (out / "data" / "gone.json").write_text("{}")
    (out / "edition.json").write_text("{}")
    rc, ed, _ = run(tmp_path, fake_root(tmp_path, barge="pass"), db)
    assert ed["exporters"]["barge"]["state"] == "failed"  # the old barge.json does not count
    assert sorted(p.name for p in (out / "data").iterdir()) == ["world.json"]


def test_an_out_dir_that_is_not_a_build_dir_is_refused_untouched(tmp_path, db):
    out = tmp_path / "out"
    (out / "data").mkdir(parents=True)
    (out / "data" / "keep.json").write_text("{}")
    (out / "config.py").write_text("")
    with pytest.raises(B.BuildError, match="not a build output dir"):
        B.build(db, out, root=fake_root(tmp_path), repo=tmp_path)
    assert (out / "data" / "keep.json").exists()


def test_no_refresh_reaches_world_and_every_mod_and_books_only_options(tmp_path, db):
    books = tmp_path / "books"
    (books / "sessions" / "2026-11-27").mkdir(parents=True)
    root = fake_root(tmp_path, barge=mod_ok("barge"), options=mod_ok("options"))
    rc, _, out = run(tmp_path, root, db, no_refresh=True, books=books)
    read = lambda n: json.loads((out / "data" / f"{n}.json").read_text())  # noqa: E731
    assert read("world")["argv"] == ["--no-refresh"]
    assert read("barge")["argv"] == ["--no-refresh"]
    assert read("options")["argv"] == ["--no-refresh", "--books", str(books)]
    assert read("barge")["db"] == str(db.resolve())


def test_only_runs_the_named_exporters_and_their_dependencies(tmp_path, db):
    root = fake_root(tmp_path, chinaimport=mod_ok("chinaimport"), landed=LANDED_OK, barge=mod_ok("barge"))
    rc, ed, _ = run(tmp_path, root, db, only=["landed"])
    assert list(ed["exporters"]) == ["chinaimport", "landed"]
    assert ed["exporters"]["landed"]["state"] == "ok"
    assert rc == 1  # no world.json in this edition


def test_landed_is_failed_when_its_freight_lacks_the_age_fields(tmp_path, db):
    root = fake_root(tmp_path, chinaimport=mod_ok("chinaimport"), landed=mod_ok("landed"))
    _, ed, _ = run(tmp_path, root, db)
    assert ed["exporters"]["landed"]["reason"] == \
        "landed.json freight lacks issue_date / expires_on / max_issue_age_days"


def test_a_mod_after_a_failed_dependency_is_not_run(tmp_path, db):
    root = fake_root(tmp_path, chinaimport="import sys; sys.exit(2)", landed=LANDED_OK)
    _, ed, _ = run(tmp_path, root, db)
    assert ed["exporters"]["landed"]["reason"] == "not run: needs chinaimport, which failed"


def test_only_refuses_an_unknown_or_skipped_name(tmp_path, db):
    root = fake_root(tmp_path, intraday=mod_ok("intraday"))
    with pytest.raises(B.BuildError, match="no such exporter"):
        B.build(db, tmp_path / "out", root=root, repo=tmp_path, only=["nope"])
    with pytest.raises(B.BuildError, match="never runs it"):
        B.build(db, tmp_path / "out", root=root, repo=tmp_path, only=["intraday"])


def test_the_skipped_exporter_is_never_run_and_says_why(tmp_path, db):
    _, ed, out = run(tmp_path, fake_root(tmp_path, intraday=mod_ok("intraday")), db)
    assert "intraday" not in ed["exporters"]
    assert ed["skipped"]["intraday"]
    assert not (out / "data" / "intraday.json").exists()


def test_the_cli_exits_2_on_a_missing_db(tmp_path):
    assert B.main(["--db", str(tmp_path / "nope.db"), "--out", str(tmp_path / "out")]) == 2


def test_landed_with_an_unreadable_issue_date_is_failed_not_a_crash(tmp_path, db):
    bad = LANDED_OK.replace("date.today().isoformat()", "'last week'")
    _, ed, _ = run(tmp_path, fake_root(tmp_path, chinaimport=mod_ok("chinaimport"), landed=bad), db)
    assert ed["exporters"]["landed"]["state"] == "failed"
    assert ed["exporters"]["landed"]["reason"].startswith("landed.json freight issue_date / max_issue_age_days unreadable")
