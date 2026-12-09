"""The Opportunities page: what it builds, and what it must never carry.

The privacy tests at the bottom are the important ones. They render the real
template through the real builder against a workflow full of distinctive
strings, and grep the resulting HTML for every one — because the guarantee this
page makes is not "the template has an `if`", it is "the private data is not in
the context".
"""

from __future__ import annotations

from datetime import timedelta
from pathlib import Path

import pytest
import yaml
from jinja2 import Environment, FileSystemLoader
from opportunity_fixtures import (
    TODAY,
    seed_currency,
    seed_freshness,
    seed_weekly_flow,
)

import config
from analysis.opportunities import engine as engine_mod
from analysis.opportunities.domain import AUDIENCE_PRIVATE, AUDIENCE_PUBLIC, Ladder
from app.opportunities_page import SECTION_SPECS, build_view

TEMPLATE_DIR = Path(__file__).resolve().parent.parent / "app" / "templates"

#: Distinctive enough that a substring match cannot be a coincidence, and
#: shaped like the things a trader would actually type.
SENTINELS = {
    "owner": "ZZOWNER-Jan-Kowalski",
    "note": "ZZNOTE-they-only-want-Sep-and-will-pay-4-over",
    "next_action": "ZZACTION-call-back-Thursday-before-noon",
    "counterparty": "ZZPARTY-Acme-Crushing-Private-Limited",
    "feedback": "ZZFEEDBACK-they-are-already-covered-until-December",
    "audit": "ZZAUDIT-moved-to-negotiating-after-the-call",
}


@pytest.fixture
def board_db(tmp_db):
    """A database with enough in it that at least one rule fires."""
    seed_weekly_flow(tmp_db, last_week=TODAY - timedelta(days=2))
    seed_currency(tmp_db, pair="BRL/USD", last_date=TODAY - timedelta(days=1))
    seed_freshness(tmp_db, "crush_inspections")
    seed_freshness(tmp_db, "currencies")
    return tmp_db


def render(view: dict) -> str:
    env = Environment(loader=FileSystemLoader(str(TEMPLATE_DIR)), autoescape=True)
    return env.get_template("opportunities.html.j2").render(
        opportunities=view,
        root="",
        market_nav=[],
        current_page="opportunities",
        current_market=None,
        day_line="TUESDAY 18 AUGUST 2026",
        generated_at="2026-08-18 12:00 UTC",
        generated_at_iso="2026-08-18T12:00:00+00:00",
        production_layers=[],
    )


def workflow_dir(tmp_path, opportunity_id: str) -> str:
    (tmp_path / "desk.yml").write_text(yaml.safe_dump([{
        "opportunity_id": opportunity_id,
        "status": "negotiating",
        "owner": SENTINELS["owner"],
        "counterparty": SENTINELS["counterparty"],
        "next_action": SENTINELS["next_action"],
        "notes": [SENTINELS["note"]],
        "feedback": [{
            "kind": "contacted_no_interest",
            "recorded_on": "2026-08-17",
            "reason": SENTINELS["feedback"],
            "by": SENTINELS["owner"],
        }],
        "audit": [{"on": "2026-08-17", "by": SENTINELS["owner"], "what": SENTINELS["audit"]}],
    }]), encoding="utf-8")
    return str(tmp_path)


# ---------------------------------------------------------------------------
# Shape
# ---------------------------------------------------------------------------
def test_the_public_page_builds_and_renders(board_db):
    view = build_view(board_db, today=TODAY, archive=False)
    assert view["audience"] == AUDIENCE_PUBLIC
    assert view["is_private"] is False
    html = render(view)
    assert "<title>Mirror Market — Opportunities</title>" in html
    assert "PRIVATE EDITION" not in html


def test_public_and_private_have_different_section_sets():
    public_ids = [sid for sid, _, _, audiences in SECTION_SPECS if AUDIENCE_PUBLIC in audiences]
    private_ids = [sid for sid, _, _, audiences in SECTION_SPECS if AUDIENCE_PRIVATE in audiences]
    assert "workflow" not in public_ids
    assert "feedback" not in public_ids
    assert set(public_ids) < set(private_ids)


def test_sections_are_numbered_from_one_without_gaps(board_db):
    for audience in (AUDIENCE_PUBLIC, AUDIENCE_PRIVATE):
        view = build_view(board_db, today=TODAY, audience=audience, archive=False)
        numbers = [section["no"] for section in view["sections"]]
        assert numbers == [f"{n:02d}" for n in range(1, len(numbers) + 1)]


def test_every_empty_section_names_its_reason(tmp_db):
    """An empty database is the honest worst case, and must still explain itself."""
    view = build_view(tmp_db, today=TODAY, archive=False)
    for section in view["sections"]:
        if section["state"] != "ok":
            assert section["reason"].strip()
    board = next(s for s in view["sections"] if s["id"] == "board")
    assert board["state"] == "empty"
    assert "every rule ran and none of them fired" in board["reason"]
    render(view)  # must still render


def test_an_empty_board_says_when_a_rule_crashed(tmp_db, monkeypatch):
    from analysis.opportunities import signals as signals_mod

    def boom(conn, *, today):
        raise RuntimeError("upstream is on fire")

    monkeypatch.setattr(
        signals_mod, "DETECTORS", (("destination_flow_shift", boom, False),)
    )
    view = build_view(tmp_db, today=TODAY, archive=False)
    board = next(s for s in view["sections"] if s["id"] == "board")
    assert "did not run" in board["reason"]
    assert "our failure, not a quiet market" in board["reason"]


# ---------------------------------------------------------------------------
# Filters
# ---------------------------------------------------------------------------
def test_every_filter_option_matches_at_least_one_row(board_db):
    view = build_view(board_db, today=TODAY, archive=False)
    board = next(s for s in view["sections"] if s["id"] == "board")
    assert board["state"] == "ok"
    rows = board["data"]["rows"]
    for facet, options in board["data"]["facets"].items():
        key = {
            "origin": "origin_iso", "destination": "destination_iso"
        }.get(facet, facet)
        for option in options:
            matching = [row for row in rows if row.get(key) == option["value"]]
            assert matching, f"{facet}={option['value']} matches nothing"
            assert len(matching) == option["count"]


def test_the_required_filters_are_all_offered(board_db):
    view = build_view(board_db, today=TODAY, archive=False)
    board = next(s for s in view["sections"] if s["id"] == "board")
    assert {"product", "origin", "destination", "role", "confidence", "status"} <= set(
        board["data"]["facets"]
    )


def test_filter_chips_reach_the_html(board_db):
    html = render(build_view(board_db, today=TODAY, archive=False))
    assert 'data-facet="product"' in html
    assert "data-opp" in html
    assert 'id="filter-clear"' in html


# ---------------------------------------------------------------------------
# Content the requirements name explicitly
# ---------------------------------------------------------------------------
def test_each_row_carries_why_now_evidence_blockers_and_a_next_action(board_db):
    view = build_view(board_db, today=TODAY, archive=False)
    rows = next(s for s in view["sections"] if s["id"] == "board")["data"]["rows"]
    for row in rows:
        assert row["why_now"].strip()
        assert row["evidence"]
        assert row["suggested_next_action"].strip()
        assert "score" in row and row["score"]["components"]


def test_the_detail_view_carries_lineage_and_sensitivity(board_db):
    view = build_view(board_db, today=TODAY, archive=False)
    cards = next(s for s in view["sections"] if s["id"] == "detail")["data"]["cards"]
    assert cards
    for card in cards:
        assert card["lineage"]
        for item in card["lineage"]:
            assert item["layer"] and item["table"] and item["observed_on"]
            assert item["budget_days"] > 0
        assert card["sensitivity"]["swings"]
        assert "no probability" in card["sensitivity"]["no_probability_note"].lower()


def test_the_ladder_section_states_all_five_rungs(board_db):
    view = build_view(board_db, today=TODAY, archive=False)
    ladder = next(s for s in view["sections"] if s["id"] == "ladder")["data"]
    assert [rung["key"] for rung in ladder["rungs"]] == [rung.value for rung in Ladder]
    reachable = {rung["key"] for rung in ladder["rungs"] if rung["detector_reachable"]}
    assert reachable == {"market_signal", "lead", "actionable"}


def test_the_method_section_publishes_every_formula(board_db):
    view = build_view(board_db, today=TODAY, archive=False)
    method = next(s for s in view["sections"] if s["id"] == "method")["data"]
    assert {entry["key"] for entry in method["formulas"]} == {
        "economic", "evidence", "freshness", "counterparty", "feasibility"
    }
    assert sum(entry["weight"] for entry in method["weights"]) == pytest.approx(1.0)
    assert method["privacy"]["public_statuses"] == ["detected", "expired"]


def test_rule_coverage_lists_every_configured_rule(board_db):
    view = build_view(board_db, today=TODAY, archive=False)
    coverage = next(s for s in view["sections"] if s["id"] == "coverage")["data"]
    assert {rule["rule_id"] for rule in coverage["rules"]} == set(config.OPPORTUNITY_RULES)
    for rule in coverage["rules"]:
        assert rule["question"]


# ---------------------------------------------------------------------------
# The privacy boundary
# ---------------------------------------------------------------------------
def _first_id(conn) -> str:
    result = engine_mod.run(conn, today=TODAY, archive=False)
    assert result.private, "the fixture must produce at least one opportunity"
    return result.private[0].opportunity.opportunity_id


def test_private_notes_cannot_reach_the_public_html(board_db, tmp_path):
    directory = workflow_dir(tmp_path, _first_id(board_db))
    result = engine_mod.run(board_db, today=TODAY, workflow_dir=directory, archive=False)

    public_html = render(build_view(
        board_db, today=TODAY, audience=AUDIENCE_PUBLIC, result=result
    ))
    for label, sentinel in SENTINELS.items():
        assert sentinel not in public_html, f"{label} leaked into the public page"
    # And the row itself is gone, not merely stripped: a worked lane is private.
    worked = result.private[0].opportunity.opportunity_id
    assert worked not in public_html


def test_the_private_html_does_carry_them(board_db, tmp_path):
    directory = workflow_dir(tmp_path, _first_id(board_db))
    result = engine_mod.run(board_db, today=TODAY, workflow_dir=directory, archive=False)
    private_html = render(build_view(
        board_db, today=TODAY, audience=AUDIENCE_PRIVATE, result=result
    ))
    assert "PRIVATE EDITION" in private_html
    for label, sentinel in SENTINELS.items():
        assert sentinel in private_html, f"{label} is missing from the private page"


def test_the_public_view_data_contains_no_workflow_key_anywhere(board_db, tmp_path):
    directory = workflow_dir(tmp_path, _first_id(board_db))
    result = engine_mod.run(board_db, today=TODAY, workflow_dir=directory, archive=False)
    view = build_view(board_db, today=TODAY, audience=AUDIENCE_PUBLIC, result=result)
    blob = repr(view)
    for sentinel in SENTINELS.values():
        assert sentinel not in blob
    assert "'workflow'" not in blob


def test_a_touched_opportunity_is_absent_from_the_public_set(board_db, tmp_path):
    worked = _first_id(board_db)
    directory = workflow_dir(tmp_path, worked)
    result = engine_mod.run(board_db, today=TODAY, workflow_dir=directory, archive=False)
    assert worked in {item.opportunity.opportunity_id for item in result.private}
    assert worked not in {item.opportunity.opportunity_id for item in result.public}


def test_the_orchestrator_writes_two_files_and_only_one_of_them_is_public(
    board_db, tmp_path, monkeypatch
):
    """End to end through the real renderer: what lands in docs/, and what does not."""
    from dataclasses import dataclass
    from datetime import datetime, timezone

    import scripts.generate_site as generate_site

    working = tmp_path / "wf"
    working.mkdir()
    monkeypatch.setattr(
        config, "OPPORTUNITY_WORKFLOW_DIR", workflow_dir(working, _first_id(board_db))
    )
    private_dir = tmp_path / "workspace"
    monkeypatch.setattr(config, "OPPORTUNITY_PRIVATE_OUTPUT_DIR", str(private_dir))

    @dataclass
    class Ctx:
        conn: object

    output_dir = tmp_path / "docs"
    path = generate_site._render_opportunities(
        output_dir, [], ctx=Ctx(conn=board_db),
        now=datetime(2026, 8, 18, 12, tzinfo=timezone.utc),
    )

    public_html = Path(path).read_text(encoding="utf-8")
    private_html = (private_dir / "opportunities.html").read_text(encoding="utf-8")
    assert path.parent == output_dir
    for sentinel in SENTINELS.values():
        assert sentinel not in public_html
        assert sentinel in private_html


def test_the_private_edition_is_written_outside_docs():
    assert "docs" not in Path(config.OPPORTUNITY_PRIVATE_OUTPUT_DIR).parts


def test_the_promotion_contract_carries_the_public_page_only():
    from trust.site_promotion import expected_site_paths

    paths = expected_site_paths()
    assert "opportunities.html" in paths
    assert not any("workspace" in path for path in paths)


def test_an_unknown_audience_is_refused(board_db):
    with pytest.raises(ValueError, match="unknown audience"):
        build_view(board_db, today=TODAY, audience="partner", archive=False)


# ---------------------------------------------------------------------------
# Market signals vs leads (#672)
# ---------------------------------------------------------------------------
def test_a_board_crush_renders_as_a_signal_below_every_lead_with_its_missing_fact(
    board_db, monkeypatch
):
    from opportunity_fixtures import board_crush_result, stub_crush_stack

    stub_crush_stack(monkeypatch, {"cbot": board_crush_result("cbot")})
    view = build_view(board_db, today=TODAY, archive=False)
    board = next(s for s in view["sections"] if s["id"] == "board")
    rows = board["data"]["rows"]
    crush = [row for row in rows if row["rule_id"] == "crush_margin"]
    assert len(crush) == 1, [row["rule_id"] for row in rows]
    crush_row = crush[0]

    assert crush_row["ladder"] == Ladder.MARKET_SIGNAL.value
    assert crush_row["destination"] is None and crush_row["origin"] is None
    assert crush_row["signal_gap"].startswith("no physical destination")
    assert crush_row["score"]["composite"] is None
    assert crush_row["economics"]["per_mt"] == 68.30
    # Rung order: no signal sits above any lead or actionable row.
    rungs = [row["ladder"] for row in rows]
    first_signal = rungs.index(Ladder.MARKET_SIGNAL.value)
    assert Ladder.LEAD.value not in rungs[first_signal:]
    assert Ladder.ACTIONABLE.value not in rungs[first_signal:]

    html = render(view)
    from markupsafe import escape

    assert html.count(str(escape(crush_row["signal_gap"]))) >= 2, "board card and detail card"
    assert "composite withheld" in html
    # The venue never prints as a place this cargo goes.
    assert ">CBOT</span></div>" not in html
    # The number keeps its venue and contracts.
    assert "ZSF27" in html


def test_every_market_signal_row_names_its_missing_fact(board_db, monkeypatch):
    from opportunity_fixtures import board_crush_result, stub_crush_stack

    stub_crush_stack(monkeypatch, {"cbot": board_crush_result("cbot")})
    view = build_view(board_db, today=TODAY, archive=False)
    rows = next(s for s in view["sections"] if s["id"] == "board")["data"]["rows"]
    signals = [row for row in rows if row["ladder"] == Ladder.MARKET_SIGNAL.value]
    assert signals
    assert all(row["signal_gap"] for row in signals)
    assert all(row["signal_gap"] is None for row in rows if row not in signals)


# ---------------------------------------------------------------------------
# A desk-promoted signal is scored on its promoted rung (#682)
# ---------------------------------------------------------------------------
def _desk(tmp_path, opportunity_id: str, status: str) -> str:
    directory = tmp_path / f"desk-{status}"
    directory.mkdir()
    (directory / "desk.yml").write_text(yaml.safe_dump([{
        "opportunity_id": opportunity_id, "status": status,
    }]), encoding="utf-8")
    return str(directory)


def _crush_signal_id(board_db, monkeypatch) -> str:
    from opportunity_fixtures import board_crush_result, stub_crush_stack

    stub_crush_stack(monkeypatch, {"cbot": board_crush_result("cbot")})
    result = engine_mod.run(board_db, today=TODAY, archive=False)
    crush = [i.opportunity for i in result.private if i.opportunity.rule_id == "crush_margin"]
    assert len(crush) == 1 and crush[0].ladder is Ladder.MARKET_SIGNAL
    return crush[0].opportunity_id


def _card(html: str, opportunity_id: str) -> str:
    """The one board card (``<article class="opp …">``) carrying this id."""
    import re

    cards = re.findall(r'<article class="opp .*?</article>', html, flags=re.DOTALL)
    found = [card for card in cards if opportunity_id in card]
    assert len(found) == 1
    return found[0]


def test_a_contacted_signal_is_scored_as_the_proposed_trade_it_became(
    board_db, monkeypatch, tmp_path
):
    """The score card was built before the desk record raised the rung, so a
    proposed trade still printed "n/a · composite withheld: a market signal …"
    and the signal's "what would make it a lead" line."""
    from markupsafe import escape

    from analysis.opportunities.scoring import SIGNAL_COMPOSITE_WITHHELD

    crush_id = _crush_signal_id(board_db, monkeypatch)
    result = engine_mod.run(
        board_db, today=TODAY, workflow_dir=_desk(tmp_path, crush_id, "contacted"),
        archive=False,
    )
    item = next(i for i in result.private if i.opportunity.opportunity_id == crush_id)
    assert item.opportunity.ladder is Ladder.PROPOSED_TRADE
    assert item.score.withheld_reason == ""
    assert item.score.published_composite is not None
    assert item.opportunity.signal_gap == ""

    view = build_view(board_db, today=TODAY, audience=AUDIENCE_PRIVATE, result=result)
    row = next(
        r for r in next(s for s in view["sections"] if s["id"] == "board")["data"]["rows"]
        if r["opportunity_id"] == crush_id
    )
    assert row["score"]["composite"] is not None
    assert row["signal_gap"] is None
    card = _card(render(view), crush_id)
    assert "composite withheld" not in card
    assert str(escape(SIGNAL_COMPOSITE_WITHHELD)) not in card
    assert '<div class="miss"' not in card, "the signal-gap line"
    # Its next action was the detector's signal-only one ("Not a lead until it
    # names a place ..."). With no desk next_action it says so, not nothing.
    action = item.opportunity.suggested_next_action
    assert "Not a lead until" not in action
    assert "no next_action recorded" in action
    assert "contacted" in action
    assert "Not a lead until" not in card


def test_a_desk_next_action_on_a_promoted_signal_is_kept(board_db, monkeypatch, tmp_path):
    crush_id = _crush_signal_id(board_db, monkeypatch)
    directory = tmp_path / "desk-with-action"
    directory.mkdir()
    (directory / "desk.yml").write_text(yaml.safe_dump([{
        "opportunity_id": crush_id, "status": "contacted",
        "next_action": "ZZ-call the crusher back",
    }]), encoding="utf-8")
    result = engine_mod.run(board_db, today=TODAY, workflow_dir=str(directory), archive=False)
    item = next(i for i in result.private if i.opportunity.opportunity_id == crush_id)
    assert item.opportunity.suggested_next_action == "ZZ-call the crusher back"


def test_a_signal_the_desk_is_only_reviewing_stays_a_withheld_signal(
    board_db, monkeypatch, tmp_path
):
    """No promotion, no change: the withheld composite keeps its reason and its gap."""
    from markupsafe import escape

    from analysis.opportunities.scoring import SIGNAL_COMPOSITE_WITHHELD

    crush_id = _crush_signal_id(board_db, monkeypatch)
    result = engine_mod.run(
        board_db, today=TODAY, workflow_dir=_desk(tmp_path, crush_id, "reviewing"),
        archive=False,
    )
    item = next(i for i in result.private if i.opportunity.opportunity_id == crush_id)
    assert item.opportunity.ladder is Ladder.MARKET_SIGNAL
    assert item.score.withheld_reason == SIGNAL_COMPOSITE_WITHHELD
    assert item.opportunity.signal_gap.startswith("no physical destination")
    card = _card(render(build_view(
        board_db, today=TODAY, audience=AUDIENCE_PRIVATE, result=result
    )), crush_id)
    assert "composite withheld" in card
    assert str(escape(SIGNAL_COMPOSITE_WITHHELD)) in card
    assert '<div class="miss"' in card, "the signal-gap line"


# ---------------------------------------------------------------------------
# The headline's top score (#682)
# ---------------------------------------------------------------------------
def test_a_withheld_top_score_carries_its_reason(tmp_db, monkeypatch):
    """When the top row is a market signal its composite is withheld, so
    ``top_score`` is None -- and None must not read as "no board"."""
    from opportunity_fixtures import board_crush_result, stub_crush_stack

    from analysis.opportunities.scoring import SIGNAL_COMPOSITE_WITHHELD

    stub_crush_stack(monkeypatch, {"cbot": board_crush_result("cbot")})
    view = build_view(tmp_db, today=TODAY, archive=False)
    headline = view["headline"]
    assert headline["top_id"] is not None
    assert headline["top_score"] is None
    assert headline["top_score_withheld_reason"] == SIGNAL_COMPOSITE_WITHHELD
    assert "Engine v" in render(view)


def test_a_printed_top_score_has_no_withheld_reason(board_db):
    view = build_view(board_db, today=TODAY, archive=False)
    headline = view["headline"]
    rows = next(s for s in view["sections"] if s["id"] == "board")["data"]["rows"]
    assert rows and rows[0]["ladder"] != Ladder.MARKET_SIGNAL.value
    assert isinstance(headline["top_score"], float)
    assert headline["top_score_withheld_reason"] is None


def test_an_empty_board_has_no_top_score_and_says_so(tmp_db):
    headline = build_view(tmp_db, today=TODAY, archive=False)["headline"]
    assert headline["top_id"] is None
    assert headline["top_score"] is None
    assert headline["top_score_withheld_reason"] is None
    assert headline["lead_sentence"] == "nothing on the board"


# ---------------------------------------------------------------------------
# The wanted side (#697)
# ---------------------------------------------------------------------------
def test_a_stronger_currency_row_is_labelled_and_scored_on_the_buyer_side(tmp_db):
    """The label and the counterparty score read the detection's own side, not
    the rule's name: a stronger real wants a buyer, so it says "find a buyer"
    and its Brazilian sellers do not score for it."""
    seed_currency(tmp_db, pair="BRL/USD", start=0.18, end=0.20,
                  last_date=TODAY - timedelta(days=1))
    seed_freshness(tmp_db, "currencies")
    view = build_view(tmp_db, today=TODAY, archive=False)
    board = next(s for s in view["sections"] if s["id"] == "board")
    fx = [row for row in board["data"]["rows"] if row["rule_id"] == "currency_shift"]
    assert len(fx) == 1, [row["rule_id"] for row in board["data"]["rows"]]
    row = fx[0]
    assert row["role"] == row["role_wanted"] == "buyer"
    assert row["role_label"] == "find a buyer"
    assert row["sellers"] and not row["buyers"], "real players base must name a BR seller"
    counterparty = next(c for c in row["score"]["components"] if c["key"] == "counterparty")
    assert counterparty["value"] == 0.0
    assert counterparty["note"].startswith("no buyer candidate"), counterparty["note"]
    assert "find a buyer" in _card(render(view), row["opportunity_id"])


def test_an_archived_detection_today_could_not_recheck_is_not_called_stopped(board_db, monkeypatch):
    """#775: the archive saw rows this database lacks; "stopped detecting" would be a guess."""
    from bs4 import BeautifulSoup

    from analysis.opportunities import registry as registry_mod

    def row(opportunity_id: str, reason: str | None) -> dict:
        return {
            "identity": opportunity_id, "opportunity_id": opportunity_id, "rule_id": "landed_advantage",
            "rule_label": "Landed advantage", "product": "beans", "origin": None, "destination": None,
            "last_detected_on": "2026-08-17", "first_detected_on": "2026-08-10", "last_composite": None,
            "withheld_reason": reason,
        }

    reason = ("not re-checked: its gulf_bids evidence was observed 2026-08-17, "
              "and this database's gulf_bids rows end 2026-08-16")
    monkeypatch.setattr(registry_mod, "expired_from_archive", lambda conn, **_: [
        row("OPP-GONE", None), row("OPP-BEHIND", reason)])

    soup = BeautifulSoup(render(build_view(board_db, today=TODAY, archive=False)), "html.parser")
    subs = {sub.get_text(): sub for sub in soup.select(".sub")}

    stopped = subs["Stopped detecting"].find_next_siblings("div", class_="kv")
    assert "OPP-GONE" in stopped[0].get_text() and "OPP-BEHIND" not in stopped[0].get_text()
    behind = subs["Not re-checked"].find_next_sibling("div", class_="kv").get_text(" ", strip=True)
    assert "OPP-BEHIND" in behind and reason in behind
