"""Candidate assembly, and every reason a candidate is held back.

Requirement 9 in full: the rules must not produce an actionable opportunity from
stale, incomparable, policy-blocked or incomplete inputs. Each of those is a
separate test, because each fails in a different place.
"""

from __future__ import annotations

from datetime import date, timedelta

from opportunity_fixtures import (
    PLAYER_ENTRIES,
    TODAY,
    make_detection,
    make_evidence,
    make_signal,
    soft_blocker,
)

from analysis.opportunities.domain import BlockerCode, Ladder, PartyRole
from analysis.opportunities.rules import (
    assess_blockers,
    build_candidate,
    build_candidates,
    counterparties_for,
    ladder_for,
)
from analysis.opportunities.signals import country_port


def codes(blockers) -> set[str]:
    return {blocker.code.value for blocker in blockers}


# ---------------------------------------------------------------------------
# The happy path — what an actionable opportunity actually needs
# ---------------------------------------------------------------------------
def test_a_clean_lane_reaches_actionable():
    opportunity = build_candidate(
        make_detection(), today=TODAY, entries=PLAYER_ENTRIES
    )
    assert opportunity.ladder is Ladder.ACTIONABLE
    assert not opportunity.has_hard_blocker
    assert opportunity.sellers
    assert opportunity.suggested_next_action.startswith("Sound out the seller side")
    assert "Fixture US Originator" in opportunity.suggested_next_action


def test_counterparties_come_only_from_the_knowledge_base():
    sellers, buyers, _ = counterparties_for(make_detection(), entries=PLAYER_ENTRIES)
    names = {party.name for party in sellers} | {party.name for party in buyers}
    assert names <= {entry["name"] for entry in PLAYER_ENTRIES}
    assert all(party.role in (PartyRole.SELLER, PartyRole.BUYER) for party in sellers + buyers)


def test_lane_evidence_travels_with_the_name():
    sellers, _, _ = counterparties_for(make_detection(), entries=PLAYER_ENTRIES)
    us = next(party for party in sellers if party.country == "US")
    assert us.lane_evidenced is True
    assert us.last_verified == date(2026, 8, 1)


# ---------------------------------------------------------------------------
# Suppression: stale evidence
# ---------------------------------------------------------------------------
def test_stale_evidence_is_a_hard_blocker_and_caps_the_rung():
    stale = make_signal(
        evidence=(make_evidence(observed_on=TODAY - timedelta(days=30), max_age_days=7),),
        observed_on=TODAY - timedelta(days=30),
    )
    opportunity = build_candidate(
        make_detection(signal=stale), today=TODAY, entries=PLAYER_ENTRIES
    )
    assert BlockerCode.EVIDENCE_STALE.value in codes(opportunity.blockers)
    assert opportunity.ladder is Ladder.LEAD
    assert "is graded on" in opportunity.blockers[0].message


def test_evidence_inside_its_own_weekly_budget_is_not_stale():
    weekly = make_signal(
        evidence=(make_evidence(observed_on=TODAY - timedelta(days=10), max_age_days=21),),
        observed_on=TODAY - timedelta(days=10),
    )
    opportunity = build_candidate(
        make_detection(signal=weekly), today=TODAY, entries=PLAYER_ENTRIES
    )
    assert BlockerCode.EVIDENCE_STALE.value not in codes(opportunity.blockers)


# ---------------------------------------------------------------------------
# Suppression: policy
# ---------------------------------------------------------------------------
def test_a_policy_blocked_market_can_never_be_actionable():
    """India: the mandi bean prints far over CBOT and no trade closes it."""
    india = country_port("IN", "India")
    opportunity = build_candidate(
        make_detection(destination=india), today=TODAY, entries=PLAYER_ENTRIES
    )
    assert BlockerCode.POLICY_BARRIER.value in codes(opportunity.blockers)
    assert opportunity.ladder is Ladder.LEAD
    policy = next(b for b in opportunity.blockers if b.code is BlockerCode.POLICY_BARRIER)
    # The caveat is the registry's own sentence, not a second copy of it here.
    assert "GM soybean imports" in policy.message
    assert "policy changes" in policy.remedy


def test_the_policy_caveat_is_read_from_the_market_registry():
    import config

    india = config.MARKETS["india"]["basis"]
    opportunity = build_candidate(
        make_detection(destination=country_port("IN", "India")),
        today=TODAY, entries=PLAYER_ENTRIES,
    )
    policy = next(b for b in opportunity.blockers if b.code is BlockerCode.POLICY_BARRIER)
    assert india["caveat"] in policy.message


# ---------------------------------------------------------------------------
# Suppression: incomplete inputs
# ---------------------------------------------------------------------------
def test_missing_freight_is_a_hard_blocker_naming_the_command_that_fixes_it():
    opportunity = build_candidate(
        make_detection(missing=("ocean_freight",)), today=TODAY, entries=PLAYER_ENTRIES
    )
    assert BlockerCode.FREIGHT_UNKNOWN.value in codes(opportunity.blockers)
    assert opportunity.ladder is Ladder.LEAD
    freight = next(b for b in opportunity.blockers if b.code is BlockerCode.FREIGHT_UNKNOWN)
    assert "enter_assumption" in freight.remedy


def test_an_unpriced_quality_differential_is_soft_not_hard():
    """Grade is money, but a differential can be priced in the negotiation."""
    opportunity = build_candidate(
        make_detection(missing=("quality_adjustment",)), today=TODAY, entries=PLAYER_ENTRIES
    )
    assert BlockerCode.QUALITY_UNPRICED.value in codes(opportunity.blockers)
    assert opportunity.ladder is Ladder.ACTIONABLE


def test_no_priced_edge_cannot_be_actionable():
    opportunity = build_candidate(
        make_detection(without_economics=True), today=TODAY, entries=PLAYER_ENTRIES
    )
    assert opportunity.economics is None
    assert opportunity.ladder is Ladder.LEAD
    assert any("dislocation, not a priced spread" in m for m in opportunity.missing_information)


# ---------------------------------------------------------------------------
# Suppression: incomparable / incomplete lane
# ---------------------------------------------------------------------------
def test_a_lane_with_no_window_is_capped_at_lead():
    opportunity = build_candidate(
        make_detection(without_window=True), today=TODAY, entries=PLAYER_ENTRIES
    )
    assert BlockerCode.WINDOW_INCOMPATIBLE.value in codes(opportunity.blockers)
    assert opportunity.ladder is Ladder.LEAD


def test_a_windowless_margin_is_not_blocked_for_having_no_window():
    """A crush margin is not a parcel. Demanding a shipment period there would
    block every candidate from a rule that never described one."""
    opportunity = build_candidate(
        make_detection(
            rule_id="crush_margin", origin=None, without_window=True,
            role_wanted=PartyRole.BUYER
        ),
        today=TODAY, entries=PLAYER_ENTRIES,
    )
    assert BlockerCode.WINDOW_INCOMPATIBLE.value not in codes(opportunity.blockers)
    # Still a lead: one end of the lane is unnamed.
    assert opportunity.ladder is Ladder.LEAD


def test_a_one_ended_lane_is_a_lead_not_an_opportunity():
    opportunity = build_candidate(
        make_detection(destination=None, without_window=True), today=TODAY, entries=PLAYER_ENTRIES
    )
    assert opportunity.ladder is Ladder.LEAD


def test_no_counterparty_means_it_is_only_a_market_signal():
    opportunity = build_candidate(
        make_detection(
            origin=country_port("ZZ", "Nowhere", role="origin"),
            destination=country_port("YY", "Elsewhere"),
        ),
        today=TODAY, entries=PLAYER_ENTRIES,
    )
    assert opportunity.ladder is Ladder.MARKET_SIGNAL
    assert BlockerCode.NO_COUNTERPARTY.value in codes(opportunity.blockers)
    assert "will not invent" in next(
        b.remedy for b in opportunity.blockers if b.code is BlockerCode.NO_COUNTERPARTY
    )


# ---------------------------------------------------------------------------
# Our own outage, named as ours
# ---------------------------------------------------------------------------
def test_our_own_ingest_failure_is_stated_as_ours(tmp_db):
    tmp_db.execute(
        "INSERT INTO data_freshness (layer_name, last_success, status) VALUES (?, ?, ?)",
        ("gulf_bids", "2026-08-01", "failed"),
    )
    tmp_db.commit()
    opportunity = build_candidate(
        make_detection(), today=TODAY, conn=tmp_db, entries=PLAYER_ENTRIES
    )
    outage = next(b for b in opportunity.blockers if b.code is BlockerCode.INGEST_OUTAGE)
    assert "our outage, not the market's" in outage.message
    assert opportunity.ladder is Ladder.LEAD


def _hold_gulf_bids(conn, report_date: str) -> None:
    """The bids the last success stored; a success over none is withheld (#756)."""
    conn.execute(
        "INSERT INTO gulf_bids (report_date, commodity, location, delivery) "
        "VALUES (?, 'Soybeans', 'Gulf', 'Dec')",
        (report_date,),
    )


def test_a_failed_rerun_after_a_same_session_success_is_not_our_outage(tmp_db):
    """#632 (owner option B on #518): the usable rows a success stored on this
    session are still there, so a later failed re-run blocks nothing. The
    failure stays a status mark and a manifest ``failed_runs`` count."""
    tmp_db.execute(
        "INSERT INTO data_freshness (layer_name, last_success, last_attempt, status) "
        "VALUES (?, ?, ?, ?)",
        ("gulf_bids", "2026-11-19 11:04:00", "2026-11-19 12:50:00", "failed"),
    )
    _hold_gulf_bids(tmp_db, "2026-11-19")
    tmp_db.commit()
    opportunity = build_candidate(
        make_detection(), today=TODAY, conn=tmp_db, entries=PLAYER_ENTRIES
    )
    assert BlockerCode.INGEST_OUTAGE.value not in codes(opportunity.blockers)


def test_a_session_with_nothing_usable_since_the_last_success_still_blocks(tmp_db):
    # Last success served the 11-17 session; every run on 11-18 failed.
    tmp_db.execute(
        "INSERT INTO data_freshness (layer_name, last_success, last_attempt, status) "
        "VALUES (?, ?, ?, ?)",
        ("gulf_bids", "2026-11-18 11:04:00", "2026-11-19 12:50:00", "failed"),
    )
    _hold_gulf_bids(tmp_db, "2026-11-18")
    tmp_db.commit()
    opportunity = build_candidate(
        make_detection(), today=TODAY, conn=tmp_db, entries=PLAYER_ENTRIES
    )
    outage = next(b for b in opportunity.blockers if b.code is BlockerCode.INGEST_OUTAGE)
    assert "last good run 2026-11-18" in outage.message


def test_a_healthy_layer_raises_no_outage_blocker(tmp_db):
    tmp_db.execute(
        "INSERT INTO data_freshness (layer_name, last_success, status) VALUES (?, ?, ?)",
        ("gulf_bids", "2026-08-18", "success"),
    )
    tmp_db.commit()
    opportunity = build_candidate(
        make_detection(), today=TODAY, conn=tmp_db, entries=PLAYER_ENTRIES
    )
    assert BlockerCode.INGEST_OUTAGE.value not in codes(opportunity.blockers)


# ---------------------------------------------------------------------------
# Liquidity
# ---------------------------------------------------------------------------
def test_administered_numbers_are_flagged_as_untraded():
    signal = make_signal(evidence=(make_evidence(quote_kind="administered"),))
    opportunity = build_candidate(
        make_detection(signal=signal), today=TODAY, entries=PLAYER_ENTRIES
    )
    liquidity = next(
        b for b in opportunity.blockers if b.code is BlockerCode.LIQUIDITY_UNPROVEN
    )
    assert "traded on" in liquidity.message
    # Soft: an administered value is precisely known, it is simply not a print.
    assert liquidity.is_hard is False


# ---------------------------------------------------------------------------
# Blocker hygiene
# ---------------------------------------------------------------------------
def test_blockers_are_deduplicated_and_stably_ordered():
    detection = make_detection(
        blockers=(soft_blocker(), soft_blocker()), missing=("ocean_freight",)
    )
    first = assess_blockers(detection, today=TODAY, has_counterparty=True)
    second = assess_blockers(detection, today=TODAY, has_counterparty=True)
    assert [b.code for b in first] == [b.code for b in second]
    assert len(first) == len({(b.code, b.message) for b in first})


def test_ladder_for_is_the_whole_decision():
    detection = make_detection()
    assert ladder_for(detection, (), has_counterparty=False) is Ladder.MARKET_SIGNAL
    assert ladder_for(detection, (), has_counterparty=True) is Ladder.ACTIONABLE
    from opportunity_fixtures import hard_blocker

    assert ladder_for(detection, (hard_blocker(),), has_counterparty=True) is Ladder.LEAD


# ---------------------------------------------------------------------------
# Isolation
# ---------------------------------------------------------------------------
def test_one_unbuildable_candidate_does_not_empty_the_board():
    broken = make_detection()
    object.__setattr__(broken, "product", None)  # forces an error inside assembly
    good = make_detection(rule_id="crush_margin")
    out = build_candidates([broken, good], today=TODAY, entries=PLAYER_ENTRIES)
    assert [item.rule_id for item in out] == ["crush_margin"]


def test_known_identities_keep_their_original_id_and_birthday():
    detection = make_detection()
    fresh = build_candidate(detection, today=TODAY, entries=PLAYER_ENTRIES)

    def lookup(identity: str):
        assert identity == fresh.identity
        return "OPP-20260101-abcdef", date(2026, 1, 1)

    later = build_candidates(
        [detection], today=TODAY, entries=PLAYER_ENTRIES, lookup=lookup
    )[0]
    assert later.opportunity_id == "OPP-20260101-abcdef"
    assert later.first_detected_on == date(2026, 1, 1)
    assert later.detected_on == TODAY
    assert later.identity == fresh.identity


# ---------------------------------------------------------------------------
# No lane at all: a market signal, by one shared rule (#672)
# ---------------------------------------------------------------------------
NO_LANE = "no physical destination: name a crusher or import port that earns it"

GLOBAL_HOUSE = {
    "name": "Fixture Global House",
    "country": "GLOBAL",
    "roles": ["originator", "exporter"],
    "products": ["beans"],
    "confidence": "observed",
    "as_of": "2026-08-01",
    "tier": 1,
    "citations": [{"url": "https://example.invalid/global", "accessed": "2026-08-01"}],
}


def test_a_detection_with_no_lane_is_a_market_signal_even_with_a_counterparty():
    """A globally-scoped seller is on every lane's sell side — including no lane.
    Having somebody to call is not a lane; the rung must not be a lead."""
    detection = make_detection(
        origin=None, destination=None, without_window=True, lane_absent_reason=NO_LANE
    )
    opportunity = build_candidate(
        detection, today=TODAY, entries=[*PLAYER_ENTRIES, GLOBAL_HOUSE]
    )
    assert opportunity.sellers, "fixture must carry a counterparty on the wanted side"
    assert opportunity.ladder is Ladder.MARKET_SIGNAL
    assert opportunity.signal_gap == NO_LANE
    assert NO_LANE in opportunity.suggested_next_action


def test_a_lane_less_rule_is_not_special_cased_by_rule_id():
    """The rule is on the lane, not on which detector fired (invariant 5's spirit)."""
    for rule_id in ("crush_margin", "currency_shift", "landed_advantage"):
        opportunity = build_candidate(
            make_detection(
                rule_id=rule_id, origin=None, destination=None, without_window=True,
                lane_absent_reason=NO_LANE,
            ),
            today=TODAY, entries=[*PLAYER_ENTRIES, GLOBAL_HOUSE],
        )
        assert opportunity.ladder is Ladder.MARKET_SIGNAL, rule_id


def test_a_no_counterparty_signal_names_the_missing_party():
    opportunity = build_candidate(
        make_detection(
            origin=country_port("ZZ", "Nowhere", role="origin"),
            destination=country_port("YY", "Elsewhere"),
        ),
        today=TODAY, entries=PLAYER_ENTRIES,
    )
    assert opportunity.ladder is Ladder.MARKET_SIGNAL
    assert opportunity.signal_gap.startswith("no seller candidate for Nowhere")
    assert "data/reference/players/" in opportunity.signal_gap


def test_an_origin_only_signal_wanting_a_buyer_names_the_missing_destination():
    """The FX case (#682): a stronger real wants a buyer, and a buyer is found
    where the beans land. "no buyer candidate for Brazil" pointed the reader at
    the origin, which is the one end this detection already names."""
    opportunity = build_candidate(
        make_detection(
            rule_id="currency_shift",
            origin=country_port("BR", "Brazil", role="origin"),
            destination=None,
            role_wanted=PartyRole.BUYER,
            without_window=True,
        ),
        today=TODAY, entries=PLAYER_ENTRIES,
    )
    assert opportunity.ladder is Ladder.MARKET_SIGNAL
    gap = opportunity.signal_gap
    assert gap.startswith("no buyer candidate: it names no destination"), gap
    assert "for Brazil" not in gap
    assert "beans from Brazil" in gap
    assert "data/reference/players/" in gap


def test_a_destination_only_signal_wanting_a_seller_names_the_missing_origin():
    """The mirror case: a seller is found where the beans load."""
    opportunity = build_candidate(
        make_detection(
            origin=None,
            destination=country_port("YY", "Elsewhere"),
            role_wanted=PartyRole.SELLER,
            without_window=True,
        ),
        today=TODAY, entries=PLAYER_ENTRIES,
    )
    assert opportunity.ladder is Ladder.MARKET_SIGNAL
    gap = opportunity.signal_gap
    assert gap.startswith("no seller candidate: it names no origin"), gap
    assert "beans into Elsewhere" in gap


def test_a_detection_wanting_neither_a_buyer_nor_a_seller_is_refused():
    """Every rule reads "not a buyer" as "a seller" (#682); a facility would
    have been labelled, counted and gap-texted as a seller."""
    import pytest

    with pytest.raises(ValueError, match="role_wanted"):
        make_detection(role_wanted=PartyRole.FACILITY)


def test_a_lead_carries_no_signal_gap():
    opportunity = build_candidate(
        make_detection(destination=None, without_window=True), today=TODAY, entries=PLAYER_ENTRIES
    )
    assert opportunity.ladder is Ladder.LEAD
    assert opportunity.signal_gap == ""


def test_a_lane_less_detection_must_say_what_is_missing():
    import pytest

    with pytest.raises(ValueError, match="lane_absent_reason"):
        make_detection(origin=None, destination=None)


def test_two_lane_less_crushes_in_different_markets_are_two_opportunities(monkeypatch):
    """With no lane, rule+product+window alone would key CBOT's and Dalian's board
    crush identically, and collapse_exact_duplicates would drop one of them."""
    from opportunity_fixtures import board_crush_result, stub_crush_stack

    from analysis.opportunities import registry as registry_mod
    from analysis.opportunities import signals as signals_mod

    stub_crush_stack(monkeypatch, {
        "cbot": board_crush_result("cbot"),
        "dalian": board_crush_result("dalian"),
    })
    detections = signals_mod.crush_margin_detections(None, today=TODAY, assumptions={})
    assert {d.context["market"] for d in detections} == {"cbot", "dalian"}
    candidates = build_candidates(detections, today=TODAY, entries=PLAYER_ENTRIES)
    kept = registry_mod.collapse_exact_duplicates(candidates)
    assert len(kept) == 2
    assert len({item.identity for item in kept}) == 2


def test_a_lane_keeps_its_identity_unchanged():
    """Scoping a lane-less identity must not re-mint every existing lane's id."""
    opportunity = build_candidate(make_detection(), today=TODAY, entries=PLAYER_ENTRIES)
    assert opportunity.identity == "landed_advantage|beans|country:us|country:cn|2026-09-01"
