"""Tests for the reconciliation alarm relay (scripts/ci_reconcile_alert.py).

Owner decision on #239 (2026-11-25): a v1-vs-trusted divergence opens or
comments on one rolling ``ci-reconcile-divergence`` issue, only on a state
change, and never turns the Update Dashboard run red. The gh CLI is stubbed;
these tests pin the decision logic from the reports and exit codes.
"""

from __future__ import annotations

import json
from pathlib import Path

import pytest

import config
from scripts import ci_reconcile_alert as relay


@pytest.fixture
def gh(monkeypatch):
    """Capture gh calls; ``state`` controls the open issue and its thread.

    ``state["prior_runs"]`` is the earlier main runs of the workflow, newest
    first, as ``(run_id, artifact)``: ``artifact`` is the pilot → state dict
    the relay recorded that run, ``{}`` for an artifact without a record
    (a run before #668), or ``None`` for a run with no artifact at all.
    """
    calls: list[tuple[str, ...]] = []
    state: dict = {"open_issue": None, "body": "", "comments": [], "prior_runs": []}

    def fake_gh(*args: str) -> str:
        calls.append(args)
        if args[:2] == ("issue", "list"):
            number = state["open_issue"]
            return json.dumps([{"number": number}] if number else [])
        if args[:2] == ("issue", "view"):
            return json.dumps({"body": state["body"], "comments": [{"body": c} for c in state["comments"]]})
        if args[:2] == ("run", "list"):
            return json.dumps([{"databaseId": int(run_id)} for run_id, _ in state["prior_runs"]])
        artifacts = dict(state["prior_runs"])
        if args[0] == "api" and "/artifacts" in args[1]:
            run_id = args[1].split("/runs/")[1].split("/")[0]
            present = artifacts[run_id] is not None
            return json.dumps({"artifacts": [{"name": relay.ARTIFACT_NAME, "expired": False}] if present else []})
        if args[:2] == ("run", "download"):
            record = artifacts[args[2]]
            target = Path(args[args.index("--dir") + 1])
            target.mkdir(parents=True, exist_ok=True)
            if record:
                (target / relay.OUTCOME_FILE).write_text(json.dumps({"run_id": args[2], "pilots": record}))
            return ""
        return ""

    monkeypatch.setattr(relay, "_gh", fake_gh)
    return calls, state


def _write(tmp_path, name: str, payload: dict) -> None:
    (tmp_path / name).write_text(json.dumps(payload), encoding="utf-8")


def _reconciliation(reconciled: bool) -> dict:
    return {
        "reconciled": reconciled,
        "matched_rows": 3 if reconciled else 2,
        "missing_in_trusted": [] if reconciled else [{"symbol": "ZMZ26"}],
        "missing_in_legacy": [],
        "field_differences": [],
    }


def reports(tmp_path, *, cbot_meal_ok=True, fx_diverged=(), magyp_status="reconciled"):
    _write(tmp_path, "magyp_fob.json", {
        "status": magyp_status, "resolved_day": "2026-11-24",
        **({"reconciliation": _reconciliation(magyp_status != "diverged")} if magyp_status != "no_circular" else {}),
    })
    _write(tmp_path, "cbot_benchmarks.json", {
        "status": "reconciled" if cbot_meal_ok else "diverged",
        "rejected_by_rule": {} if cbot_meal_ok else {"ohlc.complete": 1},
        "commodities": [
            {"commodity": "Soybeans", "reconciliation": _reconciliation(True)},
            {"commodity": "Soybean Meal", "reconciliation": _reconciliation(cbot_meal_ok)},
        ],
    })
    _write(tmp_path, "fx.json", {
        "status": "diverged" if fx_diverged else "reconciled",
        "session": "2026-11-24",
        "diverged_pairs": list(fx_diverged),
        "not_compared": [{"pair": "CNY/USD", "dataset_key": "fx-cny-usd",
                          "reason": "not compared: v1 source differs"}],
        "pairs": [],
    })


def run(tmp_path, *, magyp="0", cbot="0", fx="0", outcomes: dict | None = None) -> int:
    argv = [
        "--report-dir", str(tmp_path),
        "--exit", f"magyp={magyp}", "--exit", f"cbot={cbot}", "--exit", f"fx={fx}",
    ]
    for pilot, outcome in (outcomes or {}).items():
        argv += ["--outcome", f"{pilot}={outcome}"]
    return relay.main(argv)


def _commands(calls):
    return [call[:2] for call in calls]


def _body(calls, command):
    call = next(c for c in calls if c[:2] == command)
    flag = "--body" if "--body" in call else "--comment"
    return call[call.index(flag) + 1]


def test_a_divergence_opens_the_rolling_issue_naming_the_leg(tmp_path, gh) -> None:
    calls, _ = gh
    reports(tmp_path, cbot_meal_ok=False)

    assert run(tmp_path, cbot="1") == 0

    commands = _commands(calls)
    assert commands.index(("label", "create")) < commands.index(("issue", "create"))
    body = _body(calls, ("issue", "create"))
    assert "Soybean Meal" in body
    assert "ohlc.complete" in body
    assert "cbot:Soybean Meal" in relay.parse_state(body)


def test_an_unchanged_divergence_does_not_comment_again(tmp_path, gh) -> None:
    calls, state = gh
    state["open_issue"] = 7
    state["body"] = relay.marker({"cbot:Soybean Meal"})
    reports(tmp_path, cbot_meal_ok=False)

    run(tmp_path, cbot="1")

    assert ("issue", "comment") not in _commands(calls)
    assert ("issue", "create") not in _commands(calls)


def test_a_new_leg_diverging_comments_once_with_the_newest_state(tmp_path, gh) -> None:
    calls, state = gh
    state["open_issue"] = 7
    state["body"] = relay.marker({"cbot:Soybean Meal"})
    reports(tmp_path, cbot_meal_ok=False, fx_diverged=("ZAR/USD",))

    run(tmp_path, cbot="1", fx="1")

    body = _body(calls, ("issue", "comment"))
    assert "**Now alarming:**" in body and "`fx:ZAR/USD`" in body
    assert relay.parse_state(body) == {"cbot:Soybean Meal", "fx:ZAR/USD"}


def test_the_newest_marker_in_the_thread_is_the_state(tmp_path, gh) -> None:
    calls, state = gh
    state["open_issue"] = 7
    state["body"] = relay.marker({"cbot:Soybean Meal"})
    state["comments"] = [relay.marker({"cbot:Soybean Meal", "fx:ZAR/USD"})]
    reports(tmp_path, cbot_meal_ok=False, fx_diverged=("ZAR/USD",))

    run(tmp_path, cbot="1", fx="1")

    assert ("issue", "comment") not in _commands(calls)


def test_recovery_closes_the_issue(tmp_path, gh) -> None:
    calls, state = gh
    state["open_issue"] = 7
    state["body"] = relay.marker({"cbot:Soybean Meal"})
    reports(tmp_path)

    run(tmp_path)

    body = _body(calls, ("issue", "close"))
    assert "**Recovered:**" in body and "`cbot:Soybean Meal`" in body
    assert relay.parse_state(body) == set()


def test_all_reconciled_and_no_issue_does_nothing(tmp_path, gh) -> None:
    calls, _ = gh
    reports(tmp_path)

    run(tmp_path)

    assert _commands(calls) == [("issue", "list")]


def test_cny_is_listed_as_not_compared_and_never_opens_the_issue(tmp_path, gh) -> None:
    calls, state = gh
    state["open_issue"] = 7
    state["body"] = relay.marker({"fx:ZAR/USD"})
    reports(tmp_path)  # reconcile_fx graded CNY out; status reconciled

    run(tmp_path)

    body = _body(calls, ("issue", "close"))
    assert "CNY/USD — not compared: v1 source differs" in body


def test_an_unavailable_upstream_neither_opens_nor_clears_the_alarm(tmp_path, gh) -> None:
    calls, state = gh
    reports(tmp_path)
    (tmp_path / "magyp_fob.json").unlink()

    run(tmp_path, magyp="2")
    assert ("issue", "create") not in _commands(calls)

    # With a MAGyP divergence open, an unreadable MAGyP day is not a recovery.
    calls.clear()
    state["open_issue"] = 7
    state["body"] = relay.marker({"magyp:FOB"})
    run(tmp_path, magyp="2")

    assert ("issue", "close") not in _commands(calls)
    assert ("issue", "comment") not in _commands(calls)


def test_a_weekend_with_nothing_to_compare_carries_the_open_divergence(tmp_path, gh) -> None:
    calls, state = gh
    state["open_issue"] = 7
    state["body"] = relay.marker({"magyp:FOB"})
    reports(tmp_path, magyp_status="no_circular")

    run(tmp_path)

    assert ("issue", "close") not in _commands(calls)


def test_a_crashed_reconciler_alarms_rather_than_reading_as_a_divergence_or_a_pass(tmp_path, gh) -> None:
    calls, _ = gh
    reports(tmp_path)
    (tmp_path / "fx.json").unlink()  # a traceback exits 1 before the report is written

    run(tmp_path, fx="1")

    body = _body(calls, ("issue", "create"))
    assert "`fx:errored`" in body
    assert "crashed" in body


def test_a_step_that_did_not_run_is_said_so(tmp_path, gh) -> None:
    calls, _ = gh
    reports(tmp_path)

    run(tmp_path, cbot="")

    assert _commands(calls) == [("issue", "list")]
    assert relay.classify("cbot", "", tmp_path).state == "not_run"


def test_an_unknown_pilot_is_refused(tmp_path, gh) -> None:
    with pytest.raises(SystemExit):
        relay.main(["--report-dir", str(tmp_path), "--exit", "matif=0"])


def test_the_relay_reads_the_report_reconcile_fx_actually_writes(tmp_path, gh, monkeypatch) -> None:
    """Shape agreement across the seam: a real FX report, not a hand-built one."""
    from datetime import date

    from scripts.reconcile_fx import reconcile_once, write_report
    from tests.test_reconcile_fx import AFTER_FX_CLOSE, _shift_close, sessions

    calls, _ = gh
    reports(tmp_path)
    _shift_close(monkeypatch, "ZAR/USD")
    fx_run = reconcile_once(download=sessions([date(2026, 8, 12)]), now=AFTER_FX_CLOSE)
    write_report(fx_run, tmp_path / "fx.json")

    run(tmp_path, fx=str(fx_run.exit_code))

    body = _body(calls, ("issue", "create"))
    assert relay.parse_state(body) == {"fx:ZAR/USD"}
    assert "session 2026-08-12" in body and "1 field differences" in body
    assert "CNY/USD — not compared: v1 source differs" in body


def test_the_workflow_wires_the_alarm_without_gating_or_reddening_the_publish() -> None:
    """#239: alarm by issue, never a red run; reconcile still needs a green check (Q3)."""
    import yaml

    workflow = yaml.safe_load((relay.PROJECT_ROOT / ".github/workflows/deploy-dashboard.yml").read_text())
    jobs = workflow["jobs"]
    job = jobs["reconcile-trusted"]

    assert job["continue-on-error"] is True
    assert job["needs"] == ["resolve", "check"]  # Q3: still gated on a green check, of the resolved commit
    assert "reconcile-trusted" not in str(jobs["build-deploy"].get("needs"))

    steps = {step.get("id") or step.get("name"): step for step in job["steps"]}
    for step_id in ("reconcile_magyp", "reconcile_cbot", "reconcile_fx"):
        assert steps[step_id]["continue-on-error"] is True
        assert 'echo "code=$code" >> "$GITHUB_OUTPUT"' in steps[step_id]["run"]
    relay_step = steps["Relay reconciliation divergences"]
    assert relay_step["continue-on-error"] is True
    assert "scripts/ci_reconcile_alert.py" in relay_step["run"]
    for pilot, step_id in (("magyp", "reconcile_magyp"), ("cbot", "reconcile_cbot"), ("fx", "reconcile_fx")):
        assert f"{pilot}=${{{{ steps.{step_id}.outputs.code }}}}" in relay_step["run"]
    assert workflow["permissions"]["issues"] == "write"


def test_an_errored_reconciler_is_not_called_recovered_by_an_unavailable_day(tmp_path, gh) -> None:
    """Not re-checking is not recovering — for a crash as much as a divergence."""
    calls, state = gh
    state["open_issue"] = 7
    state["body"] = relay.marker({"fx:errored"})
    reports(tmp_path)
    (tmp_path / "fx.json").unlink()

    run(tmp_path, fx="2")

    assert ("issue", "close") not in _commands(calls)
    assert ("issue", "comment") not in _commands(calls)


def test_a_reconciler_that_runs_again_clears_its_errored_key_but_keeps_divergences(tmp_path, gh) -> None:
    calls, state = gh
    state["open_issue"] = 7
    state["body"] = relay.marker({"magyp:errored", "magyp:FOB"})
    reports(tmp_path, magyp_status="no_circular")  # ran cleanly, nothing to compare

    run(tmp_path)

    body = _body(calls, ("issue", "comment"))
    assert relay.parse_state(body) == {"magyp:FOB"}
    assert "`magyp:errored` cleared" in body


# ---------------------------------------------------------------------------
# #668: a blind detector alarms — timed-out steps and unavailable streaks
# ---------------------------------------------------------------------------


def test_a_step_killed_by_its_timeout_is_unavailable_not_skipped(tmp_path) -> None:
    """A step that started but never recorded its code was killed (timeout-minutes):
    the upstream did not answer in time, which is `unavailable`, not `not_run`."""
    for outcome in ("failure", "cancelled"):
        result = relay.classify("magyp", "", tmp_path, outcome=outcome)
        assert result.state == "unavailable", outcome
        assert "timed out" in result.detail
    assert relay.classify("magyp", "", tmp_path, outcome="skipped").state == "not_run"
    assert relay.classify("magyp", "", tmp_path).state == "not_run"


def test_a_step_that_succeeded_without_recording_its_code_is_errored(tmp_path) -> None:
    assert relay.classify("magyp", "", tmp_path, outcome="success").state == "errored"


def _streaks(this_run: dict, prior: list, cap: int = 3) -> dict:
    return relay.unavailable_streaks(this_run, iter(prior), cap=cap)


def test_an_unavailable_streak_counts_this_run_and_the_consecutive_unavailable_runs_before_it() -> None:
    this_run = {"magyp": "unavailable", "cbot": "reconciled", "fx": "reconciled"}
    prior = [{"magyp": "unavailable"}, {"magyp": "reconciled"}, {"magyp": "unavailable"}]

    assert _streaks(this_run, prior, cap=10) == {"magyp": 2}


def test_a_graded_or_crashed_run_ends_the_streak_but_a_run_without_evidence_does_not() -> None:
    """`not_run` and a run with no record (job skipped, relay off-main, artifact
    expired) say nothing about the upstream: they neither extend nor break it."""
    this_run = {"magyp": "unavailable"}
    prior = [None, {"magyp": "not_run"}, {"magyp": "unavailable"}, {}, {"magyp": "nothing_to_compare"},
             {"magyp": "unavailable"}]
    assert _streaks(this_run, prior, cap=10) == {"magyp": 2}

    for ender in ("reconciled", "diverged", "errored", "nothing_to_compare"):
        assert _streaks(this_run, [{"magyp": ender}, {"magyp": "unavailable"}], cap=10) == {"magyp": 1}


def test_the_streak_walk_stops_reading_history_once_the_threshold_is_met() -> None:
    read: list[int] = []

    def prior():
        for index in range(50):
            read.append(index)
            yield {"magyp": "unavailable", "fx": "unavailable"}

    streaks = relay.unavailable_streaks({"magyp": "unavailable", "fx": "unavailable"}, prior(), cap=3)

    assert streaks == {"magyp": 3, "fx": 3}
    assert read == [0, 1]


def test_no_pilot_unavailable_reads_no_history() -> None:
    def prior():
        raise AssertionError("history read on a run with nothing unavailable")
        yield  # pragma: no cover

    assert relay.unavailable_streaks({"magyp": "reconciled"}, prior(), cap=3) == {}


N = config.RECONCILE_UNAVAILABLE_ALARM_RUNS


def _magyp_unavailable(tmp_path) -> None:
    reports(tmp_path)
    (tmp_path / "magyp_fob.json").unlink()  # exit 2 writes no report


def _prior(states: list[str | None]) -> list[tuple[str, dict | None]]:
    """Earlier runs, newest first. Each entry is that run's MAGyP state; ``""``
    is an artifact without a record (before #668), ``None`` no artifact at all."""
    runs: list[tuple[str, dict | None]] = []
    for index, magyp in enumerate(states):
        record = None if magyp is None else ({"magyp": magyp, "cbot": "reconciled", "fx": "reconciled"}
                                             if magyp else {})
        runs.append((str(900 - index), record))
    return runs


def test_the_threshold_is_a_streak_not_a_single_run() -> None:
    assert N >= 2, "N = 1 would alarm on every isolated outage (5 seen in 193 runs, all cleared next run)"


def test_n_consecutive_unavailable_runs_open_the_issue_naming_the_blind_pilot(tmp_path, gh) -> None:
    calls, state = gh
    _magyp_unavailable(tmp_path)
    state["prior_runs"] = _prior(["unavailable"] * (N - 1) + ["reconciled"])

    run(tmp_path, magyp="2")

    body = _body(calls, ("issue", "create"))
    assert relay.parse_state(body) == {"magyp:unavailable"}
    assert f"unavailable {N} runs in a row" in body


def test_one_run_short_of_the_threshold_does_not_alarm(tmp_path, gh) -> None:
    calls, state = gh
    _magyp_unavailable(tmp_path)
    state["prior_runs"] = _prior(["unavailable"] * (N - 2) + ["reconciled", "unavailable", "unavailable"])

    run(tmp_path, magyp="2")

    assert ("issue", "create") not in _commands(calls)


def test_a_timed_out_step_counts_toward_the_streak(tmp_path, gh) -> None:
    calls, state = gh
    _magyp_unavailable(tmp_path)
    state["prior_runs"] = _prior(["unavailable"] * (N - 1))

    run(tmp_path, magyp="", outcomes={"magyp": "failure"})

    body = _body(calls, ("issue", "create"))
    assert relay.parse_state(body) == {"magyp:unavailable"}
    assert "timed out" in body


def test_runs_that_left_no_record_neither_extend_nor_break_the_streak(tmp_path, gh) -> None:
    calls, state = gh
    _magyp_unavailable(tmp_path)
    # No artifact (job skipped by `needs: check`), an artifact from before #668,
    # a run whose MAGyP step never ran — then the real streak.
    state["prior_runs"] = _prior([None, "", "not_run", *["unavailable"] * (N - 1)])

    run(tmp_path, magyp="2")

    assert relay.parse_state(_body(calls, ("issue", "create"))) == {"magyp:unavailable"}


def test_the_current_run_is_not_read_as_its_own_history(tmp_path, gh, monkeypatch) -> None:
    calls, state = gh
    _magyp_unavailable(tmp_path)
    prior = _prior(["unavailable"] * (N - 1))
    monkeypatch.setenv("GITHUB_RUN_ID", prior[0][0])
    state["prior_runs"] = prior  # the listing includes this run; only N - 2 are earlier

    run(tmp_path, magyp="2")

    assert ("issue", "create") not in _commands(calls)
    assert ("run", "download", prior[0][0]) not in [c[:3] for c in calls]


def test_a_still_blind_pilot_does_not_comment_again(tmp_path, gh) -> None:
    calls, state = gh
    _magyp_unavailable(tmp_path)
    state["open_issue"] = 7
    state["body"] = relay.marker({"magyp:unavailable"})
    state["prior_runs"] = _prior(["unavailable"] * N)

    run(tmp_path, magyp="2")

    assert ("issue", "comment") not in _commands(calls)
    assert ("issue", "close") not in _commands(calls)


def test_the_blind_alarm_clears_when_the_pilot_answers_again(tmp_path, gh) -> None:
    calls, state = gh
    reports(tmp_path)
    state["open_issue"] = 7
    state["body"] = relay.marker({"magyp:unavailable"})

    run(tmp_path)

    body = _body(calls, ("issue", "close"))
    assert relay.parse_state(body) == set()
    assert "`magyp:unavailable` cleared" in body
    assert ("run", "list") not in _commands(calls), "nothing unavailable: no history read"


def test_the_relay_records_this_runs_outcome_for_the_next_run(tmp_path, gh) -> None:
    _magyp_unavailable(tmp_path)

    run(tmp_path, magyp="2", cbot="")

    record = relay.read_outcome(tmp_path / relay.OUTCOME_FILE)
    assert record == {"magyp": "unavailable", "cbot": "not_run", "fx": "reconciled"}


def test_a_malformed_outcome_record_is_refused(tmp_path) -> None:
    path = tmp_path / relay.OUTCOME_FILE
    path.write_text(json.dumps({"pilots": {"magyp": "fine"}}))
    with pytest.raises(ValueError, match="fine"):
        relay.read_outcome(path)
    path.write_text("not json")
    with pytest.raises(ValueError):
        relay.read_outcome(path)
    assert relay.read_outcome(tmp_path / "absent.json") is None


def test_a_failed_streak_lookback_still_raises_this_runs_divergence(tmp_path, gh, monkeypatch) -> None:
    """Review of #696: the lookback must not swallow a divergence in the same run.

    MAGyP is blind (exit 2), so the relay reads earlier runs, and that read
    fails. The CBOT divergence must still open the issue. The body says the
    streak is this run's only, and the relay exits 1 so the step is marked
    failed, not silently green.
    """
    calls, _ = gh
    reports(tmp_path, cbot_meal_ok=False)

    def broken(*_args, **_kwargs):
        raise relay.subprocess.CalledProcessError(1, ["gh", "run", "list"], stderr="HTTP 502")
        yield  # pragma: no cover

    monkeypatch.setattr(relay, "prior_outcomes", broken)

    assert run(tmp_path, cbot="1", magyp="2") == 1
    assert ("issue", "create") in _commands(calls)
    body = _body(calls, ("issue", "create"))
    assert "cbot:" in body
    assert "streak lookback failed" in body
    # One unavailable run is a lower bound, below N: no blind alarm is invented.
    assert "magyp:unavailable" not in (relay.parse_state(body) or set())


def test_a_failed_lookback_carries_a_standing_blind_alarm(tmp_path, gh, monkeypatch) -> None:
    calls, state = gh
    reports(tmp_path)
    state["open_issue"] = 7
    state["body"] = relay.marker({"magyp:unavailable"})

    def broken(*_args, **_kwargs):
        raise relay.subprocess.CalledProcessError(1, ["gh", "run", "list"])
        yield  # pragma: no cover

    monkeypatch.setattr(relay, "prior_outcomes", broken)

    assert run(tmp_path, magyp="2") == 1
    assert ("issue", "close") not in _commands(calls)
