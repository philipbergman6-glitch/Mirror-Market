"""Refresh Prices slot routing, the two backstops, and the board slot's timing.

The owner's decision on #622 (2026-11-25, Option A): a cron-job.org dispatch
fires the CBOT board at 01:00 America/New_York Tue-Sat against a twelve-hour
objective, and the 10:30 UTC dce dispatch is the backstop when no board
dispatch delivered that day. These tests replace reading bash in YAML.
"""

from __future__ import annotations

from datetime import date, datetime, time, timedelta, timezone
from pathlib import Path
from zoneinfo import ZoneInfo

import pytest
import yaml

from scripts import refresh_slot as rs
from scripts.refresh_slot import SlotError, plan

UTC = timezone.utc
NY = ZoneInfo("America/New_York")
ROOT = Path(__file__).resolve().parents[1]
WORKFLOW = ROOT / ".github" / "workflows" / "refresh-prices.yml"

# Wednesday 2026-11-25 (EST: New York = UTC-5).
WED_1030 = datetime(2026, 11, 25, 10, 30, tzinfo=UTC)
MON_1030 = datetime(2026, 11, 23, 10, 30, tzinfo=UTC)


class Lookup:
    """A stub of the gh lookup that records what it was asked.

    ``delivered`` titles had a run pass its own gate; ``fired`` maps a title
    to runs that exist but did not (in progress, cancelled, red on its gate).
    """

    def __init__(self, delivered: set[str] = frozenset(),  # type: ignore[assignment]
                 fired: dict[str, tuple[str, ...]] | None = None):
        self.delivered = delivered
        self.fired = fired or {}
        self.calls: list[tuple[str, datetime]] = []

    def __call__(self, title: str, since: datetime) -> rs.DispatchRecord:
        self.calls.append((title, since))
        if title in self.delivered:
            return rs.DispatchRecord(delivered=True, runs=("1 success",))
        return rs.DispatchRecord(delivered=False, runs=self.fired.get(title, ()))


def _dispatch(*, layers: str = "", slot: str = "", now: datetime = WED_1030, lookup=None):
    return plan(event="workflow_dispatch", schedule="", layers_input=layers,
                slot_input=slot, now=now, delivered=lookup or Lookup())


def _scheduled(schedule: str, *, now: datetime = WED_1030, lookup=None):
    return plan(event="schedule", schedule=schedule, layers_input="", slot_input="",
                now=now, delivered=lookup or Lookup())


# ---------------------------------------------------------------------------
# Slot routing
# ---------------------------------------------------------------------------


def test_the_board_slot_fetches_the_board_and_its_named_bars_and_gates_the_board():
    """The named-contract closes the Gulf basis strikes on arrive with the
    board they belong to (#795); the latency gate stays the board's own."""
    p = _dispatch(slot="board", now=datetime(2026, 11, 25, 6, 1, tzinfo=UTC))
    assert p.layers == "prices,forward_curve,contract_bars"
    assert p.gate == "prices,forward_curve"
    assert not (p.skip or p.dce_backstop or p.board_backstop or p.late_start_ok)


def test_the_board_slot_layers_are_the_latency_vocabularys_board():
    from latency.domain import CBOT_BOARD_LAYERS, LAYER_LATENCY_BY_KEY, LatencyClass

    assert rs.BOARD_LAYERS == CBOT_BOARD_LAYERS
    assert (*CBOT_BOARD_LAYERS, "contract_bars") == rs.BOARD_FETCH_LAYERS
    for layer in CBOT_BOARD_LAYERS:
        assert LAYER_LATENCY_BY_KEY[layer].latency_class is LatencyClass.BOARD_PRICE


@pytest.mark.parametrize("slot,layers", [("board", "prices"), ("boards", ""), ("dce", "")])
def test_an_unroutable_dispatch_fails_rather_than_guessing(slot, layers):
    with pytest.raises(SlotError):
        _dispatch(slot=slot, layers=layers)


def test_a_manual_layer_list_is_fetched_and_gated_as_asked():
    p = _dispatch(layers="currencies")
    assert (p.layers, p.gate, p.board_backstop) == ("currencies", "currencies", False)


def test_an_empty_manual_dispatch_fetches_the_default_set_and_gates_nothing():
    p = _dispatch()
    assert (p.layers, p.gate) == ("", "")


def test_the_evening_slot_gates_nothing_and_the_catchup_gates_fx():
    assert _scheduled(rs.SCHEDULE_EVENING).gate == ""
    catchup = _scheduled(rs.SCHEDULE_CATCHUP)
    assert (catchup.gate, catchup.late_start_ok) == ("currencies", True)


def test_an_unknown_schedule_or_event_fails():
    with pytest.raises(SlotError):
        _scheduled("15 3 * * 1-5")
    with pytest.raises(SlotError):
        plan(event="push", schedule="", layers_input="", slot_input="",
             now=WED_1030, delivered=Lookup())


# ---------------------------------------------------------------------------
# The DCE backstop (08:00 cron), unchanged in intent
# ---------------------------------------------------------------------------


def test_the_dce_backstop_stands_down_when_dce_was_delivered_today():
    lookup = Lookup({rs.DCE_DISPATCH_TITLE})
    p = _scheduled(rs.SCHEDULE_DCE_BACKSTOP, now=datetime(2026, 11, 25, 14, 0, tzinfo=UTC),
                   lookup=lookup)
    assert p.skip is True and p.dce_backstop is False
    assert lookup.calls == [(rs.DCE_DISPATCH_TITLE, datetime(2026, 11, 25, tzinfo=UTC))]


@pytest.mark.parametrize(
    "started,slot_day",
    [
        # Real starts of the `0 8` cron (#809): GitHub ran it 15-17 h late.
        (datetime(2026, 12, 12, 1, 22, 41, tzinfo=UTC), date(2026, 12, 11)),  # Sat, for Fri
        (datetime(2026, 12, 11, 1, 24, 17, tzinfo=UTC), date(2026, 12, 10)),  # Thu, for Wed
        (datetime(2026, 12, 9, 23, 19, 35, tzinfo=UTC), date(2026, 12, 9)),   # same day
        # On time.
        (datetime(2026, 12, 9, 8, 0, 4, tzinfo=UTC), date(2026, 12, 9)),
        # A Monday start before 08:00 can only stand in for Friday's slot.
        (datetime(2026, 12, 14, 0, 30, tzinfo=UTC), date(2026, 12, 11)),
    ],
)
def test_the_dce_backstop_looks_up_the_day_of_the_slot_it_stands_in_for(started, slot_day):
    """Not the UTC day it happened to start on: a start past midnight
    looked at the next day, found no dce dispatch yet, and went red."""
    lookup = Lookup({rs.DCE_DISPATCH_TITLE})
    p = _scheduled(rs.SCHEDULE_DCE_BACKSTOP, now=started, lookup=lookup)
    assert p.skip is True and p.dce_backstop is False
    assert lookup.calls == [(rs.DCE_DISPATCH_TITLE, datetime.combine(slot_day, time(0), tzinfo=UTC))]


def test_the_dce_backstop_fetches_dce_when_nothing_delivered():
    p = _scheduled(rs.SCHEDULE_DCE_BACKSTOP, now=datetime(2026, 11, 25, 14, 0, tzinfo=UTC))
    assert (p.layers, p.gate, p.skip, p.dce_backstop) == ("dce", "dce", False, True)


def test_the_dce_backstop_blames_the_outside_scheduler_only_when_no_dispatch_ran():
    started = datetime(2026, 11, 25, 14, 0, tzinfo=UTC)
    p = _scheduled(rs.SCHEDULE_DCE_BACKSTOP, now=started)
    assert p.backstop_error.startswith("title=DCE trigger did not fire::")
    assert "cron-job.org" in p.backstop_error
    assert "2026-11-25" in p.backstop_error and "14:00 UTC" in p.backstop_error


def test_the_dce_backstop_names_the_run_when_the_dispatch_fired_but_did_not_deliver():
    """12-09: cron-job.org fired at 10:30:53; that run was cancelled. The
    backstop rightly fetched dce at 23:19, but told the owner to check the
    cron-job.org job, which had fired."""
    lookup = Lookup(fired={rs.DCE_DISPATCH_TITLE: ("48281895070 cancelled",)})
    p = _scheduled(rs.SCHEDULE_DCE_BACKSTOP,
                   now=datetime(2026, 12, 9, 23, 19, 35, tzinfo=UTC), lookup=lookup)
    assert (p.skip, p.dce_backstop) == (False, True)
    assert p.backstop_error.startswith("title=DCE dispatch did not deliver::")
    assert "check the cron-job.org job" not in p.backstop_error
    assert "48281895070 cancelled" in p.backstop_error
    assert "did not fire" not in p.backstop_error


def test_an_on_time_backstop_does_not_blame_a_trigger_that_was_not_yet_due():
    """GitHub ran the 08:00 cron on time: the 10:30 dispatch is not due yet."""
    p = _scheduled(rs.SCHEDULE_DCE_BACKSTOP, now=datetime(2026, 12, 9, 8, 0, 4, tzinfo=UTC))
    assert (p.skip, p.dce_backstop) == (False, True)
    assert p.backstop_error.startswith("title=DCE trigger not yet due::")
    assert "check the cron-job.org job" not in p.backstop_error


def test_only_a_backstop_that_fetches_carries_an_error():
    lookup = Lookup({rs.DCE_DISPATCH_TITLE})
    assert _scheduled(rs.SCHEDULE_DCE_BACKSTOP, lookup=lookup).backstop_error == ""
    assert _dispatch(layers="dce").backstop_error == ""


# ---------------------------------------------------------------------------
# The board backstop (10:30 UTC dce dispatch)
# ---------------------------------------------------------------------------


def test_the_dce_dispatch_backstops_the_board_when_no_board_run_delivered():
    lookup = Lookup()
    p = _dispatch(layers="dce", lookup=lookup)
    assert p.layers == "dce,prices,forward_curve,contract_bars"
    assert p.gate == "dce"                      # the own gate stays dce's
    assert p.board_backstop is True
    assert p.board_gate == "prices,forward_curve"
    # Looked up since 00:00 New York of the same day (05:00 UTC in EST).
    assert lookup.calls == [(rs.BOARD_DISPATCH_TITLE, datetime(2026, 11, 25, 5, 0, tzinfo=UTC))]


def test_the_board_backstop_stands_down_when_the_board_was_delivered():
    p = _dispatch(layers="dce", lookup=Lookup({rs.BOARD_DISPATCH_TITLE}))
    assert (p.layers, p.gate, p.board_backstop) == ("dce", "dce", False)


def test_the_board_backstop_stands_down_on_a_day_no_board_dispatch_is_due():
    """Monday New York: Friday's session was carried by Saturday's 01:00 run."""
    lookup = Lookup()
    p = _dispatch(layers="dce", now=MON_1030, lookup=lookup)
    assert (p.layers, p.board_backstop) == ("dce", False)
    assert lookup.calls == []


def test_the_board_backstop_waits_out_the_grace_after_the_fire_time():
    """A manual dce dispatch at 06:30 UTC (01:30 EST) must not race the board run."""
    lookup = Lookup()
    p = _dispatch(layers="dce", now=datetime(2026, 11, 25, 6, 30, tzinfo=UTC), lookup=lookup)
    assert p.board_backstop is False and lookup.calls == []
    later = _dispatch(layers="dce", now=datetime(2026, 11, 25, 7, 0, tzinfo=UTC))
    assert later.board_backstop is True


@pytest.mark.parametrize(
    "now_utc,due_utc",
    [
        (datetime(2026, 7, 15, 10, 30, tzinfo=UTC), datetime(2026, 7, 15, 5, 0, tzinfo=UTC)),   # EDT
        (datetime(2026, 12, 15, 10, 30, tzinfo=UTC), datetime(2026, 12, 15, 6, 0, tzinfo=UTC)),  # EST
    ],
)
def test_the_board_is_due_at_01_00_new_york_in_both_seasons(now_utc, due_utc):
    assert rs.board_due_at(now_utc) == due_utc


def test_the_board_is_due_tuesday_to_saturday_new_york():
    due = {d: rs.board_due_at(datetime.combine(d, time(12), tzinfo=UTC)) is not None
           for d in (date(2026, 11, 22) + timedelta(days=n) for n in range(7))}
    # Sun 22 .. Sat 28
    assert [due[d] for d in sorted(due)] == [False, False, True, True, True, True, True]


# ---------------------------------------------------------------------------
# "Delivered" reads the own gate step, not the run's conclusion
# ---------------------------------------------------------------------------


def _run(run_id, title, conclusion, status="completed"):
    return {"databaseId": run_id, "displayTitle": title, "status": status,
            "conclusion": conclusion}


def _jobs(gate_conclusion, board_conclusion="failure"):
    return [
        {"name": "slot", "steps": [{"name": "Select layers for this slot", "conclusion": "success"}]},
        {"name": "refresh", "steps": [
            {"name": "Deploy to GitHub Pages", "conclusion": "success"},
            {"name": rs.OWN_GATE_STEP, "conclusion": gate_conclusion},
            {"name": "Gate the board backstop", "conclusion": board_conclusion},
        ]},
    ]


def test_a_green_run_delivered_without_reading_its_jobs():
    def jobs_of(_):
        raise AssertionError("jobs must not be read for a green run")

    assert rs.delivered_from_runs([_run(1, rs.DCE_DISPATCH_TITLE, "success")],
                                  rs.DCE_DISPATCH_TITLE, jobs_of)


def test_a_dce_run_red_only_on_the_board_backstop_still_delivered_dce():
    """Else the 08:00 backstop would refetch dce late and re-stamp it."""
    assert rs.delivered_from_runs([_run(1, rs.DCE_DISPATCH_TITLE, "failure")],
                                  rs.DCE_DISPATCH_TITLE, lambda _: _jobs("success"))


def test_a_run_red_on_its_own_gate_did_not_deliver():
    assert not rs.delivered_from_runs([_run(1, rs.DCE_DISPATCH_TITLE, "failure")],
                                      rs.DCE_DISPATCH_TITLE, lambda _: _jobs("failure", "skipped"))


def test_other_titles_and_unfinished_or_cancelled_runs_never_count():
    runs = [_run(1, rs.BOARD_DISPATCH_TITLE, "success"),
            _run(2, rs.DCE_DISPATCH_TITLE, None, status="in_progress"),
            _run(3, rs.DCE_DISPATCH_TITLE, "cancelled")]
    assert not rs.delivered_from_runs(runs, rs.DCE_DISPATCH_TITLE, lambda _: _jobs("success"))


def test_the_record_names_every_run_of_the_title_even_one_that_did_not_deliver():
    runs = [_run(48281895070, rs.DCE_DISPATCH_TITLE, "cancelled"),
            _run(2, rs.DCE_DISPATCH_TITLE, None, status="in_progress"),
            _run(3, rs.BOARD_DISPATCH_TITLE, "success")]
    record = rs.record_from_runs(runs, rs.DCE_DISPATCH_TITLE, lambda _: _jobs("success"))
    assert record == rs.DispatchRecord(
        delivered=False, runs=("48281895070 cancelled", "2 in_progress"))
    assert record.fired


def test_a_delivered_record_without_a_run_is_refused():
    with pytest.raises(SlotError):
        rs.DispatchRecord(delivered=True)


def test_a_failed_gh_lookup_fails_the_slot(monkeypatch):
    import subprocess

    def boom(*a, **k):
        raise subprocess.CalledProcessError(1, "gh")

    monkeypatch.setattr(rs.subprocess, "run", boom)
    with pytest.raises(subprocess.CalledProcessError):
        rs.gh_delivered(rs.BOARD_DISPATCH_TITLE, WED_1030)


def test_main_writes_every_output_the_workflow_reads(tmp_path, monkeypatch):
    monkeypatch.setattr(rs, "gh_delivered",
                        lambda title, since: rs.DispatchRecord(delivered=False))
    out = tmp_path / "out"
    assert rs.main(["--event", "workflow_dispatch", "--slot", "board",
                    "--github-output", str(out)]) == 0
    written = dict(line.split("=", 1) for line in out.read_text().splitlines())
    jobs = yaml.safe_load(WORKFLOW.read_text())["jobs"]
    # Only the outputs routed by this script; build_sha comes from its own
    # step (#686, tests/test_refresh_builds_main_tip.py).
    declared = {k for k, v in jobs["slot"]["outputs"].items() if "steps.slot." in v}
    assert declared and set(jobs["slot"]["outputs"]) - declared == {"build_sha"}
    assert set(written) == declared
    assert written["layers"] == "prices,forward_curve,contract_bars"


def test_main_reports_an_unroutable_run_as_an_error():
    assert rs.main(["--event", "workflow_dispatch", "--slot", "nope"]) == 1


# ---------------------------------------------------------------------------
# The workflow agrees with the script
# ---------------------------------------------------------------------------


def _workflow():
    return yaml.safe_load(WORKFLOW.read_text())


def test_the_workflow_crons_are_exactly_the_routed_schedules():
    doc = _workflow()
    on = doc.get("on", doc.get(True))
    crons = {c["cron"] for c in on["schedule"]}
    assert crons == {rs.SCHEDULE_DCE_BACKSTOP, rs.SCHEDULE_EVENING, rs.SCHEDULE_CATCHUP}
    assert {"layers", "slot"} <= set(on["workflow_dispatch"]["inputs"])


def test_the_parsed_backstop_slot_is_the_cron_the_workflow_schedules():
    slot = rs.DCE_BACKSTOP_SLOT_UTC
    days = sorted(rs.DCE_BACKSTOP_WEEKDAYS)
    # Cron numbers weekdays 0 = Sunday; Python's weekday() 0 = Monday.
    cron_days = f"{days[0] + 1}-{days[-1] + 1}"
    assert days == list(range(days[0], days[-1] + 1))
    assert rs.SCHEDULE_DCE_BACKSTOP == f"{slot.minute} {slot.hour} * * {cron_days}"


def test_the_dce_backstop_goes_red_with_the_routed_cause_not_a_fixed_blame():
    """#809: the fixed text told the owner to check cron-job.org on days it
    had fired. The cause comes from the slot, through env."""
    refresh = _workflow()["jobs"][rs.REFRESH_JOB]
    gate = next(s for s in refresh["steps"] if s.get("name") == rs.OWN_GATE_STEP)
    assert gate["env"]["BACKSTOP_ERROR"] == "${{ needs.slot.outputs.backstop_error }}"
    assert '"::error ${BACKSTOP_ERROR}"' in gate["run"]
    assert "cron-job.org" not in gate["run"]
    assert "outputs.backstop_error" not in gate["run"]  # never interpolated into bash


def test_the_step_and_job_names_the_lookup_reads_exist():
    refresh = _workflow()["jobs"][rs.REFRESH_JOB]
    names = [step.get("name") for step in refresh["steps"]]
    assert rs.OWN_GATE_STEP in names
    gate_at = names.index(rs.OWN_GATE_STEP)
    board_at = names.index("Gate the board backstop")
    # The board backstop step comes after the own gate, so the own gate's
    # success is decided before the board half can fail the run.
    assert board_at == gate_at + 1 == len(names) - 1


def test_the_run_name_titles_a_board_dispatch_as_the_lookup_expects():
    run_name = _workflow()["run-name"]
    assert "inputs.slot" in run_name
    assert rs.BOARD_DISPATCH_TITLE == "Refresh Prices (board)"


# ---------------------------------------------------------------------------
# The objective and the fire time, checked against each other
# ---------------------------------------------------------------------------


def _settlement(day: date) -> datetime:
    from latency.domain import LAYER_LATENCY_BY_KEY

    instant = LAYER_LATENCY_BY_KEY["prices"].clock.instant(day)
    assert instant is not None
    return instant


def test_an_on_time_board_fetch_meets_the_objective_every_day_of_the_year():
    """01:00 New York + 10 minutes of dispatch and fetch, for Mon-Fri sessions
    of 2026 in both seasons, is inside twelve hours; and the slot is after
    the bar is final (the settlement guard's own rule)."""
    from fetchers._settlement import EXCHANGE_SESSION
    from latency.domain import BOARD_ACQUISITION_TARGET

    day = date(2026, 1, 1)
    while day.year == 2026:
        if day.weekday() < 5:
            fire = datetime.combine(day + timedelta(days=1), rs.BOARD_FIRE_LOCAL, tzinfo=NY)
            assert rs.board_due_at(fire + timedelta(minutes=1)) == fire.astimezone(UTC)
            assert EXCHANGE_SESSION.last_settled_session(fire) == day, day
            acquisition = fire + timedelta(minutes=10) - _settlement(day)
            assert acquisition < BOARD_ACQUISITION_TARGET, (day, acquisition)
        day += timedelta(days=1)


def test_the_backstop_landing_breaches_the_objective():
    """10:30 UTC + 15 minutes is ~15-16h after the settlement: a miss."""
    from latency.domain import BOARD_ACQUISITION_TARGET

    for day in (date(2026, 7, 14), date(2026, 12, 15)):
        landing = datetime.combine(day + timedelta(days=1), time(10, 45), tzinfo=UTC)
        assert landing - _settlement(day) > BOARD_ACQUISITION_TARGET


# ---------------------------------------------------------------------------
# The owner-run wizards create the job the routing expects
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("wizard", ["setup_cbot_board_trigger.sh", "check_cbot_board_trigger.sh"])
def test_the_wizard_schedules_the_fire_time_the_slot_expects(wizard):
    import json
    import re

    text = (ROOT / "scripts" / wizard).read_text()

    def var(name):
        match = re.search(rf"^{name}=(.+?)(?:\s+#.*)?$", text, re.M)
        assert match, f"{wizard} has no {name}"
        return match.group(1).strip().strip("'\"")

    assert var("JOB_TZ") == rs.BOARD_TIMEZONE
    assert (int(var("FIRE_HOUR")), int(var("FIRE_MIN"))) == (
        rs.BOARD_FIRE_LOCAL.hour, rs.BOARD_FIRE_LOCAL.minute)
    # cron-job.org numbers weekdays 0 = Sunday; Python's weekday() 0 = Monday.
    cron_job_days = {int(d) for d in var("FIRE_WDAYS").split(",")}
    assert {(d - 1) % 7 for d in cron_job_days} == rs.BOARD_FIRE_WEEKDAYS
    body = json.loads(var("DISPATCH_BODY"))
    assert body == {"ref": "main", "inputs": {"slot": rs.BOARD_SLOT}}
    assert var("WORKFLOW") == rs.WORKFLOW


@pytest.mark.parametrize("wizard", ["setup_cbot_board_trigger.sh", "check_cbot_board_trigger.sh"])
def test_the_preflight_never_pipes_a_stream_into_grep_q(wizard):
    """Under ``set -o pipefail``, ``base64 --decode | grep -q`` fails with
    SIGPIPE (141) when grep exits on its first match before base64 has
    finished writing. The preflight then reported "main has no 'slot' input"
    on a main that had it (owner's Mac, 2026-11-26). Decode first, then match."""
    import re

    text = (ROOT / "scripts" / wizard).read_text()
    assert "set -euo pipefail" in text
    body = re.search(r"^main_has_board_slot\(\) \{\n(.*?)^\}", text, re.M | re.S)
    assert body, f"{wizard} has no main_has_board_slot"
    assert not re.search(r"\|\s*grep -q", body.group(1)), body.group(1)
    assert "<<<" in body.group(1)
