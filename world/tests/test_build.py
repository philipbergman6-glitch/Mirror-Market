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
    (out / "landed.json").write_text(json.dumps({"freight": {"state": "ok", "reason": None,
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


def test_landed_is_failed_when_its_freight_has_no_state(tmp_path, db):
    root = fake_root(tmp_path, chinaimport=mod_ok("chinaimport"), landed=mod_ok("landed"))
    _, ed, _ = run(tmp_path, root, db)
    assert ed["exporters"]["landed"]["reason"] == "landed.json freight state is None, not ok or n/a"


def test_landed_is_failed_when_its_ok_freight_lacks_the_age_fields(tmp_path, db):
    bad = LANDED_OK.replace('"expires_on": "2099-01-01", ', "")
    _, ed, _ = run(tmp_path, fake_root(tmp_path, chinaimport=mod_ok("chinaimport"), landed=bad), db)
    assert ed["exporters"]["landed"]["reason"] == \
        "landed.json freight lacks issue_date / expires_on / max_issue_age_days"


# #742: on 4 Dec 2026 the newest World Perspectives issue (19 Nov) was 15 days old against a 14-day budget.
STALE_ISSUE = "date.fromordinal(date.today().toordinal() - 15).isoformat()"


def test_landed_with_its_freight_withheld_is_ok_and_logs_the_reason(tmp_path, db, capsys):
    withheld = LANDED_OK.replace("date.today().isoformat()", STALE_ISSUE).replace(
        '"state": "ok", "reason": None',
        '"state": "n/a", "reason": "freight withheld: 15 days old, past its 14-day budget"',
    ).replace('"2099-01-01"', "None")
    _, ed, out = run(tmp_path, fake_root(tmp_path, chinaimport=mod_ok("chinaimport"), landed=withheld), db)
    assert ed["exporters"]["landed"]["state"] == "ok", ed["exporters"]["landed"]["reason"]
    assert (out / "data" / "landed.json").exists()
    assert "freight withheld: 15 days old, past its 14-day budget" in capsys.readouterr().err


def test_landed_with_freight_withheld_but_no_reason_is_failed(tmp_path, db):
    bare = LANDED_OK.replace('"state": "ok", "reason": None', '"state": "n/a", "reason": ""')
    _, ed, _ = run(tmp_path, fake_root(tmp_path, chinaimport=mod_ok("chinaimport"), landed=bare), db)
    assert ed["exporters"]["landed"]["reason"] == "landed.json freight is n/a without a reason"


def test_landed_with_freight_past_its_budget_and_not_withheld_is_failed(tmp_path, db):
    stale = LANDED_OK.replace("date.today().isoformat()", STALE_ISSUE)
    _, ed, out = run(tmp_path, fake_root(tmp_path, chinaimport=mod_ok("chinaimport"), landed=stale), db)
    assert ed["exporters"]["landed"]["state"] == "failed"
    reason = ed["exporters"]["landed"]["reason"]
    assert "15 days old" in reason and "past its 14-day budget" in reason and "not withheld" in reason, reason
    assert not (out / "data" / "landed.json").exists()


# #742 proposal 1: with World Perspectives withheld, the Shanghai CDFI prices the routes it covers, inside
# its own 7-day budget.
def _landed_on_cdfi(cdfi_age: int) -> str:
    return textwrap.dedent(f"""
        import json, os
        from datetime import date
        from pathlib import Path
        out = Path(os.environ["MW_OUT"]) / "data"
        cdfi = date.fromordinal(date.today().toordinal() - {cdfi_age}).isoformat()
        (out / "landed.json").write_text(json.dumps({{
            "freight": {{"state": "n/a", "reason": "freight withheld: 15 days old, past its 14-day budget"}},
            "freight_fallback": {{"state": "ok", "publisher": "Shanghai Shipping Exchange, CDFI",
                                  "date": cdfi, "max_age_days": 7, "expires_on": "2099-01-01",
                                  "applied": [["us_gulf", "cn_north"]]}}}}))
    """)


def test_landed_on_the_cdfi_inside_its_budget_is_ok_and_logs_both_sources(tmp_path, db, capsys):
    root = fake_root(tmp_path, chinaimport=mod_ok("chinaimport"), landed=_landed_on_cdfi(1))
    _, ed, _ = run(tmp_path, root, db)
    assert ed["exporters"]["landed"]["state"] == "ok", ed["exporters"]["landed"]["reason"]
    err = capsys.readouterr().err
    assert "freight withheld: 15 days old" in err
    assert "landed freight: Shanghai Shipping Exchange, CDFI" in err and "prices 1 route" in err, err


def test_landed_on_a_cdfi_past_its_budget_is_failed(tmp_path, db):
    root = fake_root(tmp_path, chinaimport=mod_ok("chinaimport"), landed=_landed_on_cdfi(8))
    _, ed, _ = run(tmp_path, root, db)
    reason = ed["exporters"]["landed"]["reason"]
    assert "freight fallback" in reason and "8 days old" in reason and "past its 7-day budget" in reason, reason


def test_landed_with_its_cdfi_fallback_n_a_without_a_reason_is_failed(tmp_path, db):
    bad = _landed_on_cdfi(1).replace('"state": "ok", "publisher"', '"state": "n/a", "publisher"')
    _, ed, _ = run(tmp_path, fake_root(tmp_path, chinaimport=mod_ok("chinaimport"), landed=bad), db)
    assert ed["exporters"]["landed"]["reason"] == "landed.json freight fallback is n/a without a reason"


def test_landed_with_its_cdfi_cross_check_n_a_logs_the_reason(tmp_path, db, capsys):
    cross = LANDED_OK.replace('"max_issue_age_days": 14}', '"max_issue_age_days": 14}, "freight_checks": {"cdfi": '
                              '{"state": "n/a", "reason": "Shanghai CDFI format changed: CDFI_CD23 renamed"}}')
    _, ed, _ = run(tmp_path, fake_root(tmp_path, chinaimport=mod_ok("chinaimport"), landed=cross), db)
    assert ed["exporters"]["landed"]["state"] == "ok", ed["exporters"]["landed"]["reason"]
    assert "WARNING: landed CDFI cross-check n/a, Shanghai CDFI format changed: CDFI_CD23 renamed" in \
        capsys.readouterr().err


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
    assert ed["exporters"]["landed"]["reason"].startswith(
        "landed.json freight issue_date / max_issue_age_days unreadable")


STATEFUL = textwrap.dedent("""
    import json, os, sys
    from pathlib import Path
    prev = os.environ.get("MW_PREV")
    p = Path(prev) / "state" / "eu.json" if prev else None
    before = json.loads(p.read_text())["n"] if p and p.exists() else 0
    out = Path(os.environ["MW_OUT"])
    (out / "state").mkdir(exist_ok=True)
    (out / "state" / "eu.json").write_text(json.dumps({"n": before + 1}))
    if "FAIL" in os.environ.get("EU_MODE", ""):
        sys.exit("TAXUD down")
    (out / "data" / "eu.json").write_text(json.dumps({"prev": prev, "n": before + 1}))
""")


def prev_with(tmp_path: Path, n: int) -> Path:
    d = tmp_path / "prev"
    (d / "state").mkdir(parents=True)
    (d / "state" / "eu.json").write_text(json.dumps({"n": n}))
    (d / "data").mkdir()
    (d / "data" / "eu.json").write_text('{"shown": "old"}')  # displayed data: never read
    return d


def test_prev_reaches_the_exporters_and_their_new_state_lands_in_out_state(tmp_path, db, monkeypatch):
    monkeypatch.delenv("EU_MODE", raising=False)
    prev = prev_with(tmp_path, 4)
    _, ed, out = run(tmp_path, fake_root(tmp_path, eu=STATEFUL), db, prev=prev)
    assert ed["exporters"]["eu"]["state"] == "ok"
    assert json.loads((out / "data" / "eu.json").read_text()) == {"prev": str(prev.resolve()), "n": 5}
    assert json.loads((out / "state" / "eu.json").read_text()) == {"n": 5}


def test_without_prev_no_prior_edition_reaches_the_exporters_even_from_the_environment(tmp_path, db, monkeypatch):
    monkeypatch.setenv("MW_PREV", str(prev_with(tmp_path, 4)))
    _, _, out = run(tmp_path, fake_root(tmp_path, eu=STATEFUL), db)
    assert json.loads((out / "data" / "eu.json").read_text()) == {"prev": None, "n": 1}


def test_a_failed_exporter_keeps_its_prior_state_not_what_it_half_wrote(tmp_path, db, monkeypatch):
    monkeypatch.setenv("EU_MODE", "FAIL")
    _, ed, out = run(tmp_path, fake_root(tmp_path, eu=STATEFUL), db, prev=prev_with(tmp_path, 4))
    assert ed["exporters"]["eu"]["state"] == "failed"
    assert json.loads((out / "state" / "eu.json").read_text()) == {"n": 4}
    assert not (out / "data" / "eu.json").exists()


def test_a_failed_exporter_without_prev_leaves_no_state(tmp_path, db, monkeypatch):
    monkeypatch.setenv("EU_MODE", "FAIL")
    _, _, out = run(tmp_path, fake_root(tmp_path, eu=STATEFUL), db)
    assert not (out / "state" / "eu.json").exists()


def test_the_previous_runs_state_in_out_is_removed_first(tmp_path, db):
    out = tmp_path / "out"
    (out / "state").mkdir(parents=True)
    (out / "state" / "eu.json").write_text('{"n": 99}')
    run(tmp_path, fake_root(tmp_path), db)
    assert not (out / "state" / "eu.json").exists()


def test_prev_must_be_a_dir_outside_out(tmp_path, db):
    root = fake_root(tmp_path)
    with pytest.raises(B.BuildError, match="--prev"):
        B.build(db, tmp_path / "out", root=root, repo=tmp_path, prev=tmp_path / "missing")
    (tmp_path / "out" / "state").mkdir(parents=True)
    with pytest.raises(B.BuildError, match="inside it"):
        B.build(db, tmp_path / "out", root=root, repo=tmp_path, prev=tmp_path / "out" / "state")


# ── the cloud layer (#710): a texture beside its JSON, never one without the other ───────────────
CLOUDS_OK = textwrap.dedent("""
    import json, os
    from pathlib import Path
    out = Path(os.environ["MW_OUT"]) / "data"
    (out / "clouds.webp").write_bytes(b"RIFF....WEBP")
    (out / "clouds.json").write_text(json.dumps({"texture": "clouds.webp", "bytes": 12}))
""")
CLOUDS_HALF_THEN_FAIL = textwrap.dedent("""
    import os, sys
    from pathlib import Path
    (Path(os.environ["MW_OUT"]) / "data" / "clouds.webp").write_bytes(b"half")
    sys.exit("NASA GIBS has no imagery for 2026-12-01 yet (every pixel blank)")
""")


def test_the_cloud_texture_ships_beside_its_json(tmp_path, db):
    rc, ed, out = run(tmp_path, fake_root(tmp_path, clouds=CLOUDS_OK), db)
    assert ed["exporters"]["clouds"] == {**ed["exporters"]["clouds"], "state": "ok", "reason": None}
    assert (out / "data" / "clouds.webp").read_bytes() == b"RIFF....WEBP"


def test_a_failed_cloud_fetch_is_withheld_with_its_reason_and_no_texture_is_left(tmp_path, db):
    rc, ed, out = run(tmp_path, fake_root(tmp_path, clouds=CLOUDS_HALF_THEN_FAIL), db)
    assert rc == 0  # the globe still draws, on the cloud-free Earth
    assert ed["exporters"]["clouds"]["state"] == "failed"
    assert ed["exporters"]["clouds"]["reason"] == (
        "exit 1: NASA GIBS has no imagery for 2026-12-01 yet (every pixel blank)")
    assert not (out / "data" / "clouds.webp").exists() and not (out / "data" / "clouds.json").exists()


def test_cloud_json_without_its_texture_is_failed(tmp_path, db):
    no_tex = CLOUDS_OK.replace('(out / "clouds.webp").write_bytes(b"RIFF....WEBP")', "")
    rc, ed, out = run(tmp_path, fake_root(tmp_path, clouds=no_tex), db)
    assert ed["exporters"]["clouds"]["state"] == "failed"
    assert ed["exporters"]["clouds"]["reason"] == "exited 0 but wrote no clouds.webp"
    assert not (out / "data" / "clouds.json").exists()


def test_a_texture_whose_size_is_not_the_one_its_json_records_is_failed(tmp_path, db):
    wrong = CLOUDS_OK.replace('"bytes": 12', '"bytes": 99')
    rc, ed, out = run(tmp_path, fake_root(tmp_path, clouds=wrong), db)
    assert ed["exporters"]["clouds"]["reason"] == "clouds.webp is 12 bytes; clouds.json records 99"
    assert not (out / "data" / "clouds.webp").exists()


def test_yesterdays_texture_never_survives_into_a_run_that_fails_clouds(tmp_path, db):
    out = tmp_path / "out"
    (out / "data").mkdir(parents=True)
    (out / "data" / "clouds.webp").write_bytes(b"yesterday")
    (out / "data" / "clouds.json").write_text("{}")
    rc, ed, _ = run(tmp_path, fake_root(tmp_path, clouds="import sys; sys.exit('HTTP 503')"), db)
    assert ed["exporters"]["clouds"]["state"] == "failed"
    assert sorted(p.name for p in (out / "data").iterdir()) == ["world.json"]


def test_a_webp_from_an_exporter_that_does_not_ship_one_is_refused(tmp_path, db):
    out = tmp_path / "out"
    (out / "data").mkdir(parents=True)
    (out / "data" / "barge.webp").write_bytes(b"?")
    with pytest.raises(B.BuildError, match="not a build output dir"):
        B.build(db, out, root=fake_root(tmp_path), repo=tmp_path)


# ── parallel runs (#701 speed): independent exporters overlap; ORDER edges hold ──────────────────
def timed(name: str, sleep: float = 1.0, exit_code: int = 0) -> str:
    """A fake that records when it started and ended (wall clock) in its JSON, or exits non-zero."""
    return textwrap.dedent(f"""
        import json, os, sys, time
        from pathlib import Path
        t0 = time.time()
        time.sleep({sleep})
        if {exit_code}:
            sys.exit({exit_code})
        out = Path(os.environ["MW_OUT"]) / "data"
        (out / "{name}.json").write_text(json.dumps({{"start": t0, "end": time.time()}}))
    """)


def span(out: Path, name: str) -> tuple[float, float]:
    d = json.loads((out / "data" / f"{name}.json").read_text())
    return d["start"], d["end"]


def test_independent_exporters_run_at_the_same_time(tmp_path, db):
    root = fake_root(tmp_path, barge=timed("barge"), canada=timed("canada"))
    _, ed, out = run(tmp_path, root, db, no_refresh=True, jobs=2)
    (b0, b1), (c0, c1) = span(out, "barge"), span(out, "canada")
    assert b0 < c1 and c0 < b1  # the two intervals overlap
    assert ed["exporters"]["barge"]["state"] == ed["exporters"]["canada"]["state"] == "ok"


def test_every_order_edge_holds_when_steps_run_at_once(tmp_path, db):
    # world -> {contracts, overnight}; chinaimport -> landed -> calendar. Barge is independent.
    briefing = "import time; time.sleep(0.5)"
    root = fake_root(tmp_path, briefing=briefing, contracts=timed("contracts", 0.2),
                     chinaimport=timed("chinaimport", 0.8), landed=LANDED_OK.replace(
                         "import json, os", "import json, os, time; time.sleep(0.5)"),
                     calendar=timed("calendar", 0.2), overnight=timed("overnight", 0.2),
                     barge=timed("barge", 0.2))
    _, ed, out = run(tmp_path, root, db, no_refresh=True, jobs=8)
    assert all(v["state"] == "ok" for v in ed["exporters"].values()), ed["exporters"]
    china_end = span(out, "chinaimport")[1]
    landed_written = (out / "data" / "landed.json").stat().st_mtime
    assert china_end <= landed_written - 0.4  # landed slept 0.5 s after it started
    assert landed_written <= span(out, "calendar")[0]
    world_written = (out / "data" / "world.json").stat().st_mtime
    for mod in ("contracts", "overnight", "barge", "chinaimport"):  # every mod after world and briefing
        assert span(out, mod)[0] >= world_written + 0.4


def test_calendar_still_runs_after_landed_fails_and_only_after_it(tmp_path, db):
    root = fake_root(tmp_path, chinaimport=mod_ok("chinaimport"), landed=timed("landed", 0.5, exit_code=3),
                     calendar=timed("calendar", 0.1))
    t0 = time.time()
    _, ed, out = run(tmp_path, root, db, no_refresh=True, jobs=4)
    assert ed["exporters"]["landed"]["state"] == "failed"
    assert ed["exporters"]["calendar"]["state"] == "ok"
    assert span(out, "calendar")[0] >= t0 + 0.5


def test_edition_json_lists_exporters_in_plan_order_whatever_finished_first(tmp_path, db):
    root = fake_root(tmp_path, contracts=timed("contracts", 1.0), barge=timed("barge", 0.1),
                     canada=timed("canada", 0.1))
    _, ed, _ = run(tmp_path, root, db, no_refresh=True, jobs=4)
    assert list(ed["exporters"]) == ["world", "briefing", "contracts", "barge", "canada"]


def test_more_than_one_job_without_no_refresh_is_refused(tmp_path, db):
    root = fake_root(tmp_path)
    with pytest.raises(B.BuildError, match="needs --no-refresh"):
        B.build(db, tmp_path / "out", root=root, repo=tmp_path, jobs=2)
    with pytest.raises(B.BuildError, match="at least 1"):
        B.build(db, tmp_path / "out", root=root, repo=tmp_path, no_refresh=True, jobs=0)


def test_a_timeout_is_per_exporter_from_its_own_start(tmp_path, db):
    # One job: canada queues behind barge's 1.5 s, yet its own 2 s budget starts when it starts.
    root = fake_root(tmp_path, barge=timed("barge", 1.5), canada=timed("canada", 1.5))
    _, ed, _ = run(tmp_path, root, db, no_refresh=True, jobs=1, timeout=2)
    assert ed["exporters"]["barge"]["state"] == ed["exporters"]["canada"]["state"] == "ok"
