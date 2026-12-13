"""AL15 #771: the dead-check relay (``scripts/ci_dead_check.py``).

A number of a verification check ``not checked`` on 3 of its last 5 sessions
escalates to a rolling ``ci-dead-check`` issue (owner 2026-12-13, #807: a pass
between outages no longer resets it). The streak is read from ``verification/``
alone (run logs + records, laid out as ``scripts/ci_verify.py`` writes them);
the fake GitHub client records what the relay would have done.
"""

from __future__ import annotations

import json
import subprocess
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from typing import Any

import pytest

from scripts import ci_dead_check as relay

CEPEA = ("3", "CEPEA/ESALQ Paranaguá")
CEPEA_CHECK_LEVEL = ("3", "CEPEA/ESALQ Paraná + Paranaguá")
FX = ("6", "CNY/USD")
_RUN_IDS = iter(range(48_000_000_000, 49_000_000_000))


def _session(i: int) -> date:
    return date(2026, 12, 7) + timedelta(days=i)  # Monday 7 Dec onward; dates, not weekdays


def _record(stratum: str, series: str, result: str, why: str | None = None) -> dict[str, Any]:
    explanation = why or (None if result == "pass" else f"{result}: fixture")
    return {"stratum": stratum, "series": series, "result": result, "explanation": explanation}


def edition(root: Path, day: date, checks: dict[str, Any], *, hour: int = 12, run_id: int | None = None,
            verified_hours_later: float = 1.0, unavailable: str | None = None) -> int:
    """One verify run log of one edition, and its records files, as ci_verify writes them.

    ``checks`` maps a check name to a list of (stratum, series, result) tuples,
    to ``("crashed", reason)``, or to ``("skipped", reason)``.
    """
    run_id = run_id or next(_RUN_IDS)
    published = datetime(day.year, day.month, day.day, hour, tzinfo=timezone.utc)
    verified = published + timedelta(hours=verified_hours_later)
    stamp = f"{verified:%Y%m%dT%H%M%S%fZ}"
    entries: dict[str, Any] = {}
    for name, spec in checks.items():
        if isinstance(spec, tuple) and spec[0] == "skipped":
            entries[name] = {"records": None, "results": [], "crashed": None, "skipped": spec[1]}
            continue
        crashed = None
        if isinstance(spec, tuple) and spec[0] == "crashed":
            crashed, spec = spec[1], [(*CEPEA_CHECK_LEVEL, "not checked")]
        records = [_record(*row) for row in spec]
        path = f"records/{verified:%Y-%m-%d}/{stamp}-{name}-run{run_id}.jsonl"
        (root / path).parent.mkdir(parents=True, exist_ok=True)
        (root / path).write_text("".join(json.dumps(r) + "\n" for r in records), encoding="utf-8")
        entries[name] = {"records": path, "results": [r["result"] for r in records],
                         "crashed": crashed, "skipped": None}
    log = {
        "verified_at": f"{verified:%Y-%m-%dT%H:%M:%SZ}", "task": "census", "ledger_edition": None,
        "edition": {"workflow": "refresh-prices.yml", "run_id": run_id, "published_at": f"{published:%Y-%m-%dT%H:%M:%SZ}"},
        "unavailable": unavailable, "checks": entries,
    }
    log_path = root / "runs" / f"{verified:%Y-%m-%d}" / f"{stamp}-run{run_id}.json"
    log_path.parent.mkdir(parents=True, exist_ok=True)
    log_path.write_text(json.dumps(log), encoding="utf-8")
    return run_id


def sessions(root: Path, results: list[str | None], key: tuple[str, str] = CEPEA, check: str = "cepea") -> None:
    """One edition per session; ``None`` is a session with no edition."""
    for i, result in enumerate(results):
        if result is not None:
            edition(root, _session(i), {check: [(*key, result)]})


def streaks(root: Path) -> dict[tuple[str, str, str], relay.Streak]:
    return relay.dead_checks(relay.read_verification([root]))


# --- the streak ----------------------------------------------------------------
def test_three_not_checked_sessions_in_the_window_make_a_dead_check(tmp_path):
    sessions(tmp_path, ["pass", "not checked", "not checked"])
    assert streaks(tmp_path) == {}
    edition(tmp_path, _session(3), {"cepea": [(*CEPEA, "not checked", "CEPEA answered 503")]})
    dead = streaks(tmp_path)
    assert list(dead) == [("cepea", *CEPEA)]
    streak = dead[("cepea", *CEPEA)]
    assert (streak.sessions, streak.first_session, streak.last_session) == (3, _session(1), _session(3))
    assert streak.reason == "CEPEA answered 503" and streak.window == 4  # the record holds 4 sessions


def test_a_pass_between_outages_no_longer_hides_a_dead_source(tmp_path):
    # #811/#819: CEPEA 403'd our verifier for 5 days while a cached copy passed
    # on some sessions; "3 consecutive" reset on every pass and never fired.
    sessions(tmp_path, ["not checked", "pass", "not checked", "not checked"])
    streak = streaks(tmp_path)[("cepea", *CEPEA)]
    assert (streak.sessions, streak.window, streak.first_session, streak.last_session) == (
        3, 4, _session(0), _session(3))
    sessions(tmp_path / "b", ["not checked", "pass", "not checked", "pass", "not checked"])
    assert streaks(tmp_path / "b")[("cepea", *CEPEA)].sessions == 3


def test_only_the_last_five_sessions_count(tmp_path):
    sessions(tmp_path, ["not checked", "not checked", "pass", "pass", "pass", "not checked", "not checked"])
    assert streaks(tmp_path) == {}  # 2 of the last 5; the older two fell out of the window
    edition(tmp_path, _session(7), {"cepea": [(*CEPEA, "not checked")]})
    streak = streaks(tmp_path)[("cepea", *CEPEA)]
    assert (streak.sessions, streak.window, streak.first_session) == (3, 5, _session(5))


def test_a_session_is_not_checked_when_any_of_its_editions_is(tmp_path):
    sessions(tmp_path, ["not checked", "not checked"])
    early = edition(tmp_path, _session(2), {"cepea": [(*CEPEA, "not checked", "HTTP 403")]}, hour=6)
    edition(tmp_path, _session(2), {"cepea": [(*CEPEA, "pass")]}, hour=20)
    streak = streaks(tmp_path)[("cepea", *CEPEA)]
    assert streak.sessions == 3 and streak.reason == "HTTP 403"
    # Within one edition the newest retry still decides: the early edition's retry passes.
    edition(tmp_path, _session(2), {"cepea": [(*CEPEA, "pass")]}, hour=6, run_id=early, verified_hours_later=3)
    assert streaks(tmp_path) == {}


def test_not_yet_published_never_counts_neither_extending_nor_breaking(tmp_path):
    # #771: "`not yet published` inside its retry cap is not `not checked` and
    # never counts" — neutral, like a session with no edition.
    sessions(tmp_path, ["not checked", "not yet published", "not checked", "not yet published"])
    assert streaks(tmp_path) == {}  # 2 not-checked sessions
    sessions(tmp_path, [None, None, None, None, "not checked"])
    streak = streaks(tmp_path)[("cepea", *CEPEA)]
    assert (streak.sessions, streak.first_session, streak.last_session) == (3, _session(0), _session(4))
    sessions(tmp_path / "b", ["not yet published"] * 5)
    assert streaks(tmp_path / "b") == {}
    # Nor does it take a place in the window: the 5 sessions counted here are 0, 1, 4, 5 and 6.
    sessions(tmp_path / "c", ["not checked", "pass", "not yet published", "not yet published", "not checked",
                              "pass", "not checked"])
    assert streaks(tmp_path / "c")[("cepea", *CEPEA)].window == 5


@pytest.mark.parametrize("result", ["pass", "discrepancy", "metadata fail", "unverifiable", "nothing to verify",
                                    "recomputed; legs not yet verified"])
def test_every_other_result_is_a_checked_session(tmp_path, result):
    sessions(tmp_path, ["not checked", "not checked", result, result, result, "not checked"])
    assert streaks(tmp_path) == {}  # 2 of the last 5


def test_a_session_with_no_edition_is_neutral(tmp_path):
    sessions(tmp_path, ["pass", "not checked", None, "not checked", None, None, "not checked"])
    streak = streaks(tmp_path)[("cepea", *CEPEA)]
    assert (streak.sessions, streak.first_session, streak.last_session) == (3, _session(1), _session(6))


def test_a_session_whose_editions_all_skipped_the_check_is_neutral(tmp_path):
    sessions(tmp_path, ["not checked", "not checked"])
    edition(tmp_path, _session(2), {"cepea": ("skipped", "the edition predates the check")})
    assert streaks(tmp_path) == {}
    sessions(tmp_path, [None, None, None, "not checked"])
    assert streaks(tmp_path)[("cepea", *CEPEA)].sessions == 3


def test_a_crash_leaves_every_number_of_the_check_unchecked(tmp_path):
    paranagua, parana = CEPEA, ("3", "CEPEA/ESALQ Paraná")
    edition(tmp_path, _session(0), {"cepea": [(*paranagua, "not checked"), (*parana, "pass")]})
    edition(tmp_path, _session(1), {"cepea": ("crashed", "KeyError: 'Paranaguá'")})
    edition(tmp_path, _session(2), {"cepea": [(*paranagua, "not checked"), (*parana, "pass")]})
    dead = streaks(tmp_path)
    assert list(dead) == [("cepea", *paranagua)] and dead[("cepea", *paranagua)].window == 3
    edition(tmp_path, _session(3), {"cepea": ("crashed", "KeyError: 'Paranaguá'")})
    assert list(streaks(tmp_path)) == [("cepea", *paranagua)]  # Paraná: 2 of 4
    edition(tmp_path, _session(4), {"cepea": ("crashed", "KeyError: 'Paranaguá'")})
    dead = streaks(tmp_path)
    # Every number the check ever wrote is unchecked by a crash, the crash's own check-level key too.
    assert sorted(dead) == sorted([("cepea", *paranagua), ("cepea", *parana), ("cepea", *CEPEA_CHECK_LEVEL)])
    assert dead[("cepea", *parana)].reason == "verifier crashed: KeyError: 'Paranaguá'"
    # Recovery: three passing sessions push the crashes below 3 of the last 5; the
    # check-level series, not written again, counts as checked.
    for i in (5, 6):
        edition(tmp_path, _session(i), {"cepea": [(*paranagua, "pass"), (*parana, "pass")]})
    assert ("cepea", *paranagua) in streaks(tmp_path)
    edition(tmp_path, _session(7), {"cepea": [(*paranagua, "pass"), (*parana, "pass")]})
    assert streaks(tmp_path) == {}


def test_an_unreadable_edition_leaves_every_number_unchecked(tmp_path):
    sessions(tmp_path, ["not checked", "not checked"], key=FX, check="fx-cny")
    edition(tmp_path, _session(2), {"fx-cny": [("6", "CNY/USD + X", "not checked")]},
            unavailable="the Pages artifact expired")
    streak = streaks(tmp_path)[("fx-cny", *FX)]
    assert streak.sessions == 3 and streak.reason == "edition unavailable: the Pages artifact expired"


def test_two_checks_streak_apart(tmp_path):
    sessions(tmp_path, ["not checked"] * 3)
    sessions(tmp_path, ["pass"] * 3, key=FX, check="fx-cny")
    assert list(streaks(tmp_path)) == [("cepea", *CEPEA)]


def test_files_from_several_roots_are_read_together(tmp_path):
    sessions(tmp_path / "committed", ["not checked", "not checked"])
    edition(tmp_path / "new", _session(2), {"cepea": [(*CEPEA, "not checked")]})
    outcomes = relay.read_verification([tmp_path / "committed", tmp_path / "new"])
    assert list(relay.dead_checks(outcomes)) == [("cepea", *CEPEA)]


def test_a_records_file_a_run_log_names_but_is_missing_is_refused(tmp_path):
    sessions(tmp_path, ["not checked"])
    next((tmp_path / "records").rglob("*.jsonl")).unlink()
    with pytest.raises(relay.VerificationUnreadable, match="missing"):
        streaks(tmp_path)


def test_an_unknown_result_is_refused(tmp_path):
    sessions(tmp_path, ["dead"])
    with pytest.raises(relay.VerificationUnreadable, match="'dead' is not one of"):
        streaks(tmp_path)


# --- the relay -------------------------------------------------------------------
class FakeGitHub:
    def __init__(self, open_issue: int | None = None) -> None:
        self.issue = open_issue
        self.calls: list[tuple[str, ...]] = []

    def open_issue(self) -> int | None:
        return self.issue

    def create(self, title: str, label: str, body: str) -> None:
        self.calls.append(("create", title, label, body))
        self.issue = 900

    def comment(self, number: int, body: str) -> None:
        self.calls.append(("comment", str(number), body))

    def close(self, number: int, body: str) -> None:
        self.calls.append(("close", str(number), body))
        self.issue = None


def run(tmp_path: Path, gh: FakeGitHub, *extra: str) -> int:
    return relay.main(["--history", str(tmp_path / "committed"), "--new", str(tmp_path / "new"), *extra], gh=gh)


def test_it_opens_the_issue_at_the_third_not_checked_session_in_the_window(tmp_path):
    sessions(tmp_path / "committed", ["pass", "not checked", "not checked"])
    gh = FakeGitHub()
    assert run(tmp_path, gh) == 0 and gh.calls == []  # 2 sessions: not dead yet
    edition(tmp_path / "new", _session(3), {"cepea": [(*CEPEA, "not checked", "CEPEA answered 503")]})
    assert run(tmp_path, gh) == 0
    [(verb, title, label, body)] = gh.calls
    assert (verb, title, label) == ("create", relay.DEAD_TITLE, "ci-dead-check")
    assert "`cepea` · stratum 3 · CEPEA/ESALQ Paranaguá" in body
    assert "not checked on 3 of the 4 sessions on record (2026-12-08 → 2026-12-10)" in body
    assert "CEPEA answered 503" in body


def test_it_comments_only_on_a_state_change(tmp_path):
    sessions(tmp_path / "committed", ["not checked"] * 3)
    gh = FakeGitHub(open_issue=812)
    edition(tmp_path / "new", _session(3), {"cepea": [(*CEPEA, "not checked")]})
    assert run(tmp_path, gh) == 0 and gh.calls == []  # still dead, a session longer: no message
    sessions(tmp_path / "new", [None, None, None, None, "not checked", "not checked", "not checked"],
             key=FX, check="fx-cny")
    sessions(tmp_path / "committed", [None, None, None, "pass"], key=FX, check="fx-cny")
    assert run(tmp_path, gh) == 0
    [(verb, number, body)] = gh.calls
    assert (verb, number) == ("comment", "812")
    assert body.index("**Now dead**") < body.index("`fx-cny`") < body.index("**Still dead:**") < body.index("`cepea`")


def test_it_comments_when_one_dead_check_recovers_and_another_stays_dead(tmp_path):
    sessions(tmp_path / "committed", ["not checked"] * 3 + ["pass"] * 2)
    sessions(tmp_path / "committed", ["not checked"] * 3, key=FX, check="fx-cny")
    edition(tmp_path / "new", _session(5), {"cepea": [(*CEPEA, "pass")], "fx-cny": [(*FX, "not checked")]})
    gh = FakeGitHub(open_issue=812)
    assert run(tmp_path, gh) == 0
    [(verb, _number, body)] = gh.calls
    assert verb == "comment"
    assert ("`cepea` · stratum 3 · CEPEA/ESALQ Paranaguá is not checked on fewer than 3 of its last 5 sessions "
            "again (it was 3, 2026-12-07 → 2026-12-09)") in body
    assert "**Still dead:**" in body and "`fx-cny`" in body


def test_it_closes_the_issue_when_nothing_is_dead(tmp_path):
    sessions(tmp_path / "committed", ["not checked"] * 3 + ["pass"] * 2)
    edition(tmp_path / "new", _session(5), {"cepea": [(*CEPEA, "pass")]})
    gh = FakeGitHub(open_issue=812)
    assert run(tmp_path, gh) == 0
    [(verb, number, body)] = gh.calls
    assert (verb, number) == ("close", "812") and "**Recovered:**" in body


def test_nothing_dead_and_no_issue_is_a_quiet_no_op(tmp_path):
    sessions(tmp_path / "committed", ["not checked", "pass"])
    gh = FakeGitHub()
    assert run(tmp_path, gh) == 0 and gh.calls == []


def test_a_run_that_wrote_nothing_still_opens_an_issue_nobody_opened(tmp_path):
    # The relay that should have opened it failed last time: the issue follows the state.
    sessions(tmp_path / "committed", ["not checked"] * 3)
    gh = FakeGitHub()
    assert run(tmp_path, gh) == 0  # --new does not exist: the census had nothing due
    assert [c[0] for c in gh.calls] == ["create"]


def test_a_relay_that_cannot_decide_says_so_and_exits_1(tmp_path, capsys):
    sessions(tmp_path / "committed", ["not checked"])
    next((tmp_path / "committed" / "records").rglob("*.jsonl")).unlink()
    gh = FakeGitHub()
    assert run(tmp_path, gh) == 1 and gh.calls == []
    out = capsys.readouterr().out
    error = [line for line in out.splitlines() if line.startswith("::error")]
    assert len(error) == 1 and error[0].startswith("::error title=Dead-check relay could not decide::")
    assert "missing" in error[0]


def test_a_failing_github_call_is_said_not_swallowed(tmp_path, capsys):
    sessions(tmp_path / "committed", ["not checked"] * 3)

    class Broken(FakeGitHub):
        def open_issue(self) -> int | None:
            raise subprocess.CalledProcessError(1, ["gh"], stderr="HTTP 502")

    assert run(tmp_path, Broken()) == 1
    assert "HTTP 502" in capsys.readouterr().out


def test_a_dry_run_prints_every_open_streak_and_touches_nothing(tmp_path, capsys):
    sessions(tmp_path / "committed", ["not checked"] * 3)
    sessions(tmp_path / "committed", ["pass", "not checked"], key=FX, check="fx-cny")

    class Untouchable(FakeGitHub):
        def open_issue(self) -> int | None:
            raise AssertionError("a dry run never calls GitHub")

    assert run(tmp_path, Untouchable(), "--dry-run") == 0
    out = capsys.readouterr().out
    assert "DEAD  `cepea` · stratum 3 · CEPEA/ESALQ Paranaguá: not checked on 3 of 3 sessions" in out
    assert "open  `fx-cny` · stratum 6 · CNY/USD: not checked on 1 of 2 sessions" in out


def test_a_series_with_one_record_not_checked_among_several_is_not_checked(tmp_path):
    # fx-zar writes one record per displayed contract under one series: one of
    # them unchecked leaves that series unchecked, whatever order the file holds.
    for i in range(3):
        edition(tmp_path, _session(i), {"fx-zar": [("6", "ZAR/USD", "not checked", "ECB down"), ("6", "ZAR/USD", "pass")]})
    streak = streaks(tmp_path)[("fx-zar", "6", "ZAR/USD")]
    assert streak.sessions == 3 and streak.reason == "ECB down"


def test_a_threshold_below_one_is_refused(tmp_path):
    with pytest.raises(ValueError, match="threshold"):
        relay.dead_checks([], threshold=0)


def test_the_relay_reads_what_ci_verify_writes(tmp_path):
    # The format contract: three sessions of an unreadable edition, written by
    # ci_verify's own execute(), are a dead check for every check it logged.
    from scripts import ci_verify
    from verify import census

    checks = tuple(census.by_name(["fx-cny"]))
    for i in range(3):
        published = datetime(2026, 12, 7 + i, 6, tzinfo=timezone.utc)
        ed = ci_verify.Edition("refresh-prices.yml", 48_100_000_000 + i, 1, None, published, None,
                               "the Pages artifact expired")
        ci_verify.execute(ci_verify.Task(ed, "census", checks), gh=None,  # type: ignore[arg-type]
                          out=tmp_path, now=published + timedelta(hours=1), verify_run=None)
    [(key, streak)] = streaks(tmp_path).items()
    assert key[0] == "fx-cny" and streak.sessions == 3
    assert streak.reason == "edition unavailable: the Pages artifact expired"
