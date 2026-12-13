"""AL12 #652: the event-triggered census (spec #639, "Event classes").

Seam: ``scripts/ci_verify_events.py``'s ``main`` against a **fixture git repo**
(never the real ``data/history/``), a fake GitHub and stub checks: each revised
basket print triggers one check of the edition that displayed the old print,
and the record carries both prints.
"""

from __future__ import annotations

import dataclasses
import json
from datetime import datetime, timedelta, timezone
from pathlib import Path

from scripts import ci_verify_events
from tests.test_ci_verify import FakeGitHub
from tests.test_verify_record import BASE
from tests.test_verify_revisions import BARS, _bar, _git, _snapshot, repo  # noqa: F401 — the fixture repo
from verify import census, record

NOW = datetime(2026, 12, 5, 12, 0, tzinfo=timezone.utc)
PASS = dataclasses.replace(BASE, result="pass", material=False, disposition=None, explanation=None,
                           delta_native=0.0, delta_usd_mt=0.0)
GULF = "report_date,commodity,location,delivery,basis_low,basis_high,price_low,price_high\n"


def _gulf(basis: str, day: str = "2026-12-03") -> str:
    return f"{day},Soybeans,US Gulf,Dec,{basis},{basis},11.50,11.60\n"


def _check(stratum: str, *rows: record.Record, name: str = "stub") -> census.Check:
    def run(edition: Path, now: datetime, ledger_edition: str | None) -> list[record.Record]:
        assert (edition / "markets" / "cbot.html").is_file()  # the edition's own Pages artifact
        return list(rows)
    return census.Check(name=name, stratum=stratum, series="stub", page="markets/cbot.html", publisher=None,
                        source_identity="stub", source_url=None, transport=None, retry_cap=timedelta(hours=24),
                        run=run)


def _main(tmp_path: Path, repo: Path, gh: FakeGitHub, checks, now: datetime = NOW) -> int:  # noqa: F811
    history = tmp_path / "verification"
    history.mkdir(exist_ok=True)
    return ci_verify_events.main(["--repo", str(repo), "--history", str(history), "--out", str(tmp_path / "out")],
                                 gh=gh, now=now, checks=checks)


def _log(tmp_path: Path) -> dict:
    (path,) = sorted((tmp_path / "out" / "events").rglob("*.json"))
    return json.loads(path.read_text(encoding="utf-8"))


def _records(tmp_path: Path) -> list[dict]:
    return [row for path in sorted((tmp_path / "out" / "records").rglob("*.jsonl")) for row in record.read(path)]


def _commit(tmp_path: Path) -> None:
    for path in (tmp_path / "out").rglob("*"):
        if path.is_file():
            target = tmp_path / "verification" / path.relative_to(tmp_path / "out")
            target.parent.mkdir(parents=True, exist_ok=True)
            path.rename(target)


def _gulf_revision(repo: Path) -> tuple[str, str]:  # noqa: F811
    old = _snapshot(repo, "2026-12-04T08:00:00Z", gulf_bids=GULF + _gulf("85"))
    new = _snapshot(repo, "2026-12-04T20:00:00Z", gulf_bids=GULF + _gulf("90"))
    return old, new


def test_a_provider_revision_checks_the_edition_that_displayed_the_old_print(tmp_path, repo):  # noqa: F811
    old, new = _gulf_revision(repo)
    gh = FakeGitHub()
    gh.add("deploy-dashboard.yml", 7, datetime(2026, 12, 4, 7, 0, tzinfo=timezone.utc))    # before the old print
    gh.add("deploy-dashboard.yml", 8, datetime(2026, 12, 4, 8, 30, tzinfo=timezone.utc))   # displayed it
    gh.add("refresh-prices.yml", 9, datetime(2026, 12, 4, 14, 0, tzinfo=timezone.utc))     # later, same print
    gh.add("deploy-dashboard.yml", 10, datetime(2026, 12, 4, 20, 30, tzinfo=timezone.utc))  # the new print
    revised = dataclasses.replace(PASS, stratum="5", observation_date="2026-12-03")
    other_day = dataclasses.replace(PASS, stratum="5", observation_date="2026-12-02")

    assert _main(tmp_path, repo, gh, [_check("5", revised, other_day), _check("4", revised, name="other")]) == 0

    (row,) = _records(tmp_path)  # the other session's number is not this event's
    assert (row["event_class"], row["result"], row["observation_date"]) == ("provider_revision", "pass", "2026-12-03")
    assert "gulf_bids [report_date 2026-12-03, commodity Soybeans, location US Gulf, delivery Dec] basis_low 85 → 90" \
        in row["explanation"]  # both prints
    assert f"old print in snapshot {old[:8]}" in row["explanation"] and f"new in {new[:8]}" in row["explanation"]
    (event,) = _log(tmp_path)["events"]
    assert event["edition"]["run_id"] == 8 and gh.downloads == [80]
    assert list(event["checks"]) == ["stub"]  # only the checks of the table's strata
    assert (event["event_class"], event["closed"], len(event["revisions"])) == ("provider_revision", True, 2)


def test_a_pre_final_capture_is_never_a_pass(tmp_path, repo):  # noqa: F811
    _snapshot(repo, "2026-12-03T23:00:00Z", contract_bars=BARS + _bar("1112.25"))  # before 00:00 New York D+1
    _snapshot(repo, "2026-12-04T20:00:00Z", contract_bars=BARS + _bar("1113.5"))
    gh = FakeGitHub()
    gh.add("deploy-dashboard.yml", 8, datetime(2026, 12, 3, 23, 30, tzinfo=timezone.utc))
    crush = dataclasses.replace(PASS, stratum="7", observation_date="2026-12-03",
                                contract_or_window="ZSF27 / ZLF27 / ZMF27")
    other = dataclasses.replace(crush, contract_or_window="ZSH27 / ZLH27 / ZMH27")  # another contract, same session

    assert _main(tmp_path, repo, gh, [_check("7", crush, other)]) == 0

    (row,) = _records(tmp_path)
    assert (row["event_class"], row["result"], row["material"], row["disposition"]) == \
        ("pre_final_capture", "discrepancy", False, "explained")
    assert row["explanation"].startswith("pre-final capture, cause ours: never counted as a pass; ")
    assert "Close 1112.25 → 1113.5" in row["explanation"]
    (event,) = _log(tmp_path)["events"]
    assert event["unscripted"] == ["stratum 1 has no scripted check: the weekly human CME sitting (#651) grades it"]


def test_an_event_is_checked_once(tmp_path, repo):  # noqa: F811
    _gulf_revision(repo)
    gh = FakeGitHub()
    gh.add("deploy-dashboard.yml", 8, datetime(2026, 12, 4, 8, 30, tzinfo=timezone.utc))
    checks = [_check("5", dataclasses.replace(PASS, stratum="5", observation_date="2026-12-03"))]
    assert _main(tmp_path, repo, gh, checks) == 0
    _commit(tmp_path)

    assert _main(tmp_path, repo, gh, checks, now=NOW + timedelta(hours=3)) == 0
    assert list((tmp_path / "out").rglob("*.json*")) == [] and gh.downloads == [80]  # nothing due, nothing read


def test_an_event_whose_check_went_unchecked_is_red_and_retried(tmp_path, repo):  # noqa: F811
    _gulf_revision(repo)
    gh = FakeGitHub()
    gh.add("deploy-dashboard.yml", 8, datetime(2026, 12, 4, 8, 30, tzinfo=timezone.utc), expired=True)
    checks = [_check("5", dataclasses.replace(PASS, stratum="5", observation_date="2026-12-03"))]

    assert _main(tmp_path, repo, gh, checks) == 1
    (row,) = _records(tmp_path)
    assert (row["result"], row["event_class"]) == ("not checked", "provider_revision")
    assert "edition unavailable" in row["explanation"] and "basis_low 85 → 90" in row["explanation"]
    assert row["cause"] == "edition unavailable"
    assert _log(tmp_path)["events"][0]["closed"] is False
    _commit(tmp_path)
    assert _main(tmp_path, repo, gh, checks, now=NOW + timedelta(hours=3)) == 1  # still due


def test_an_event_whose_source_was_down_is_retried_and_warned_but_not_red(tmp_path, repo, capsys):  # noqa: F811
    # #807: the publisher's outage is warned and retried, never red; the dead-check relay escalates a streak.
    _gulf_revision(repo)
    gh = FakeGitHub()
    gh.add("deploy-dashboard.yml", 8, datetime(2026, 12, 4, 8, 30, tzinfo=timezone.utc))
    down = dataclasses.replace(PASS, stratum="5", observation_date="2026-12-03", result="not checked",
                               material=None, explanation="source down: HTTP Error 503", cause="source down")
    assert _main(tmp_path, repo, gh, [_check("5", down)]) == 0
    (row,) = _records(tmp_path)
    assert (row["result"], row["cause"]) == ("not checked", "source down")
    assert _log(tmp_path)["events"][0]["closed"] is False
    err = capsys.readouterr().err
    assert "::warning title=Event census: source outage::" in err and "::error" not in err


def test_an_event_unchecked_for_a_cause_of_ours_is_red(tmp_path, repo):  # noqa: F811
    _gulf_revision(repo)
    gh = FakeGitHub()
    gh.add("deploy-dashboard.yml", 8, datetime(2026, 12, 4, 8, 30, tzinfo=timezone.utc))
    unread = dataclasses.replace(PASS, stratum="5", observation_date="2026-12-03", result="not checked",
                                 material=None, explanation="page could not be read: no basis block",
                                 cause="page unreadable")
    assert _main(tmp_path, repo, gh, [_check("5", unread)]) == 1


def test_a_revision_no_edition_displayed_is_logged_and_writes_no_record(tmp_path, repo):  # noqa: F811
    _gulf_revision(repo)
    gh = FakeGitHub()
    gh.add("deploy-dashboard.yml", 10, datetime(2026, 12, 4, 20, 30, tzinfo=timezone.utc))  # only the new print
    assert _main(tmp_path, repo, gh, [_check("5", PASS)]) == 0
    assert _records(tmp_path) == []
    (event,) = _log(tmp_path)["events"]
    assert event["note"] == "no edition was published between the two snapshots: nothing displayed the old print"
    assert event["closed"] is True


def test_an_edition_that_shows_another_session_writes_no_record(tmp_path, repo):  # noqa: F811
    _gulf_revision(repo)
    gh = FakeGitHub()
    gh.add("deploy-dashboard.yml", 8, datetime(2026, 12, 4, 8, 30, tzinfo=timezone.utc))
    assert _main(tmp_path, repo, gh, [_check("5", dataclasses.replace(PASS, stratum="5",
                                                                     observation_date="2026-12-02"))]) == 0
    assert _records(tmp_path) == []
    assert _log(tmp_path)["events"][0]["checks"]["stub"]["skipped"] == \
        "the edition displays no stub number dated 2026-12-03; earlier editions were not searched"


def test_no_revision_is_a_green_no_op_that_writes_nothing(tmp_path, repo):  # noqa: F811
    _snapshot(repo, "2026-12-04T08:00:00Z", gulf_bids=GULF + _gulf("85"))
    _snapshot(repo, "2026-12-04T20:00:00Z", gulf_bids=GULF + _gulf("85") + _gulf("70", day="2026-12-04"))
    assert _main(tmp_path, repo, FakeGitHub(), [_check("5", PASS)]) == 0
    assert not (tmp_path / "out").exists()


def test_a_clone_too_shallow_for_the_lookback_is_refused(tmp_path, repo, capsys):  # noqa: F811
    _gulf_revision(repo)
    _snapshot(repo, "2026-12-05T08:00:00Z", gulf_bids=GULF + _gulf("91"))
    shallow = tmp_path / "shallow"
    _git(tmp_path, "clone", "-q", "--depth", "1", f"file://{repo}", str(shallow))
    assert _main(tmp_path, shallow, FakeGitHub(), [_check("5", PASS)]) == 2
    assert "the clone is shallow from 2026-12-05T08:00:00Z" in capsys.readouterr().err


def test_the_edition_is_found_past_a_commit_that_wrote_another_history_file(tmp_path, repo):  # noqa: F811
    """The deploy commits its layer-run record after it publishes: that commit is not the old print's."""
    _snapshot(repo, "2026-12-04T08:02:00Z", gulf_bids=GULF + _gulf("85"))
    _snapshot(repo, "2026-12-04T08:05:00Z", layer_runs="run,layer\n1,gulf\n")
    _snapshot(repo, "2026-12-04T20:00:00Z", gulf_bids=GULF + _gulf("90"))
    gh = FakeGitHub()
    gh.add("deploy-dashboard.yml", 8, datetime(2026, 12, 4, 8, 4, tzinfo=timezone.utc))  # between the two commits
    checks = [_check("5", dataclasses.replace(PASS, stratum="5", observation_date="2026-12-03"))]
    assert _main(tmp_path, repo, gh, checks) == 0
    assert _log(tmp_path)["events"][0]["edition"]["run_id"] == 8 and len(_records(tmp_path)) == 1


def test_two_sessions_revised_in_one_snapshot_pair_are_two_events_with_their_own_records(tmp_path, repo):  # noqa: F811
    _snapshot(repo, "2026-12-04T08:00:00Z", gulf_bids=GULF + _gulf("85") + _gulf("70", day="2026-12-02"))
    _snapshot(repo, "2026-12-04T20:00:00Z", gulf_bids=GULF + _gulf("90") + _gulf("75", day="2026-12-02"))
    gh = FakeGitHub()
    gh.add("deploy-dashboard.yml", 8, datetime(2026, 12, 4, 8, 30, tzinfo=timezone.utc))
    rows = [dataclasses.replace(PASS, stratum="5", observation_date=day) for day in ("2026-12-03", "2026-12-02")]
    assert _main(tmp_path, repo, gh, [_check("5", *rows)]) == 0
    assert sorted(r["observation_date"] for r in _records(tmp_path)) == ["2026-12-02", "2026-12-03"]
    assert len(list((tmp_path / "out" / "records").rglob("*.jsonl"))) == 2


def test_an_event_whose_source_is_not_yet_published_stays_open_without_going_red(tmp_path, repo):  # noqa: F811
    _gulf_revision(repo)
    gh = FakeGitHub()
    gh.add("deploy-dashboard.yml", 8, datetime(2026, 12, 4, 8, 30, tzinfo=timezone.utc))
    waiting = dataclasses.replace(PASS, stratum="5", observation_date="2026-12-03", result="not yet published",
                                  material=None, explanation="the report is not out")
    assert _main(tmp_path, repo, gh, [_check("5", waiting)]) == 0
    assert _log(tmp_path)["events"][0]["closed"] is False
