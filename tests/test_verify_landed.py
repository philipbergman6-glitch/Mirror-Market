"""Stratum 8: one landed origin→destination row, recomputed against the public assumption stack (AL9 #648, #784).

Seam: ``verify.landed.check`` over a built edition.

``origins_edition.html`` is sections 01 and 03 of the origins page published
2026-12-08 10:13 UTC: the assumption stack is short of every route's inputs, so
the page is fail-closed and displays no landed total in any window. That is
``nothing to verify``, which is neither a pass nor unverifiable (spec #639).

``origins_costed_edition.html`` is sections 01, 03 and 08 as the product
renders them from the invented assumption set ``tests/fixtures/
assumptions_complete``: every route is costed in all seven windows. Expected
values are worked by hand from the stack the page prints, e.g. Argentina:
452.00 + 46.50 → × 1.0012 → × 1.03 → × 1.09 → + 6.00 → × (1 + 0.065 × 45/365)
→ − 1.00 = 569.876 USD/MT against a displayed 569.88.
"""

from __future__ import annotations

from datetime import datetime, timezone
from pathlib import Path

import pytest

from verify import landed, record

FIXTURES = Path(__file__).parent / "fixtures" / "verify"
PAGE = FIXTURES / "origins_edition.html"
COSTED = FIXTURES / "origins_costed_edition.html"
NOW = datetime(2026, 12, 8, 12, 0, tzinfo=timezone.utc)
COSTED_NOW = datetime(2026, 8, 18, 22, 0, tzinfo=timezone.utc)
FIRST_WINDOW = "2026-08-18"
ARGENTINA = "Argentina official FOB (up-river)"
US_GULF = "US Gulf CIF (NOLA barge)"


def _edition(tmp_path: Path, source: Path, *swaps: tuple[str, str], count: int = 1) -> Path:
    html = source.read_text(encoding="utf-8")
    for old, new in swaps:
        assert old in html, old
        html = html.replace(old, new, count)
    edition = tmp_path / "edition"
    edition.mkdir(exist_ok=True)
    (edition / "origins.html").write_text(html, encoding="utf-8")
    return edition


def _check(tmp_path: Path, *swaps: tuple[str, str]) -> record.Record:
    (got,) = landed.check(_edition(tmp_path, PAGE, *swaps), now=NOW)
    return got


def _costed(tmp_path: Path, *swaps: tuple[str, str], count: int = 1) -> list[record.Record]:
    return landed.check(_edition(tmp_path, COSTED, *swaps, count=count), now=COSTED_NOW)


def _route(rows: list[record.Record], label: str, window: str = FIRST_WINDOW) -> record.Record:
    (row,) = [r for r in rows if r.contract_or_window and r.contract_or_window.startswith(label)
              and r.contract_or_window.endswith(f"window {window}")]
    return row


# --- fail-closed ------------------------------------------------------------------

def test_a_fail_closed_origins_page_has_nothing_to_verify(tmp_path):
    got = _check(tmp_path)
    assert got.result == "nothing to verify"
    assert got.stratum == "8" and got.kind == "recompute" and got.page == "origins.html"
    assert got.material is None and got.displayed_value is None and got.delta_usd_mt is None
    # The reason is the page's own: every landed cell and waterfall total reads "not computed".
    assert "21 landed cells" in got.explanation and "21 waterfall totals" in got.explanation
    assert "No origin can be costed to the berth" in got.explanation
    record.write([got], tmp_path / "out", "landed")


def test_a_total_shown_without_the_assumption_stack_is_not_checked(tmp_path):
    # The published page carries no section 08 in this fixture: nothing to recompute against.
    got = _check(tmp_path, (
        '<span class="lbl">Landed — not computed</span>\n<span class="amt muted">n/a</span>',
        '<span class="lbl">Landed cn_north, duty paid</span>\n<span class="amt">$612.40</span>',
    ))
    assert got.result == "not checked"
    assert "section-inputs" in got.explanation
    assert got.cause == "page unreadable"  # #807: the landed stack is our page, never a source's


def test_a_page_without_the_landed_sections_is_not_checked(tmp_path):
    got = _check(tmp_path, ('id="section-waterfall"', 'id="section-elsewhere"'))
    assert got.result == "not checked" and "section-waterfall" in got.explanation
    assert got.cause == "page unreadable"


def test_a_blank_landed_cell_is_unreadable_never_counted_as_n_a(tmp_path):
    got = _check(tmp_path, ('<td class="num strong"><span class="muted">n/a</span></td>',
                            '<td class="num strong"></td>'))
    assert got.result == "not checked"


def test_a_waterfall_with_no_totals_is_unreadable_never_nothing_to_verify(tmp_path):
    html = PAGE.read_text(encoding="utf-8").replace("wf-row total", "wf-row")
    edition = tmp_path / "edition"
    edition.mkdir()
    (edition / "origins.html").write_text(html, encoding="utf-8")
    (got,) = landed.check(edition, now=NOW)
    assert got.result == "not checked" and "0 total rows" in got.explanation


# --- a displayed route that sums ----------------------------------------------------

def test_every_displayed_total_is_recomputed_and_reads_legs_not_yet_verified(tmp_path):
    rows = _costed(tmp_path)
    # Three costed routes in each of the seven windows the page carries, hidden or not.
    assert len(rows) == 21
    assert {r.result for r in rows} == {record.RECOMPUTED}
    got = _route(rows, ARGENTINA)
    assert got.displayed_value == "569.88" and got.displayed_unit == "USD/MT"
    assert got.source_value == pytest.approx(569.876008, abs=1e-6)
    assert got.delta_usd_mt == pytest.approx(0.003992, abs=1e-6)
    assert got.material is False and got.threshold == 0.5
    assert got.observation_date == "2026-08-17" and got.fx_date is None
    assert got.contract_or_window == (f"{ARGENTINA} → North China (Qingdao / Rizhao / Dalian range), "
                                      f"window {FIRST_WINDOW}")
    # Propagated rounding: the origin print's half cent through every proportional rung, plus the total's.
    assert got.tolerance.startswith("±0.0107 USD/MT")
    assert "fixture.ocean_freight.ar_up_river" in got.conversion
    # Which legs are unverified, by name: the origin leg and every entered rung.
    assert "origin price $452.00" in got.explanation and "7 rungs" in got.explanation
    record.write(rows, tmp_path / "out", "landed")


def test_a_converted_origin_leg_states_its_fx_date(tmp_path):
    got = _route(_costed(tmp_path), "Brazil Paranaguá port bid (on truck)")
    assert got.fx_date == "2026-08-17" and got.result == record.RECOMPUTED


# --- one rung off -------------------------------------------------------------------

def test_a_stack_value_off_its_waterfall_is_a_material_discrepancy_naming_the_rung(tmp_path):
    # Section 08 prints Argentina's freight at 47.5; the waterfall still adds 46.50 on every window.
    rows = _costed(tmp_path, ("46.5 usd_per_mt", "47.5 usd_per_mt"))
    got = _route(rows, ARGENTINA)
    assert got.result == "discrepancy" and got.material is True and got.disposition == "unexplained"
    # 1.00 of freight carried through insurance, duty, VAT and financing: −1.129 USD/MT.
    assert got.delta_usd_mt == pytest.approx(569.88 - 571.009061, abs=1e-5)
    assert "Ocean freight" in got.explanation
    assert _route(rows, US_GULF).result == record.RECOMPUTED  # other routes are untouched


def test_a_displayed_rung_off_its_total_is_a_discrepancy_on_that_rung(tmp_path):
    # One window's Argentina freight rung reads 47.50 while its total still sums 46.50.
    got = _route(_costed(tmp_path, ("<span class=\"amt\">$46.50</span>", "<span class=\"amt\">$47.50</span>")),
                 ARGENTINA)
    assert got.result == "discrepancy" and got.material is True
    assert "Ocean freight" in got.explanation and "47.50" in got.explanation


def test_a_total_off_by_cents_is_an_immaterial_discrepancy(tmp_path):
    got = _route(_costed(tmp_path, ('<span class="amt">$569.88</span>', '<span class="amt">$569.91</span>')),
                 ARGENTINA)
    assert got.result == "discrepancy" and got.material is False
    assert got.delta_usd_mt == pytest.approx(0.033992, abs=1e-6)


# --- missing rung ---------------------------------------------------------------------

def _drop_rung(label: str) -> tuple[str, str]:
    """Delete the first waterfall row with this label (the first window's US Gulf route)."""
    html = COSTED.read_text(encoding="utf-8")
    start = html.index(f'<span class="lbl">{label}</span>')
    row_start = html.rindex('<div class="wf-row">', 0, start)
    row_end = html.index("</div>", html.index('class="wf-basis"', start)) + len("</div>")
    return html[row_start:row_end], ""


def test_a_duty_paid_total_missing_a_stack_rung_is_a_metadata_fail(tmp_path):
    got = _route(_costed(tmp_path, _drop_rung("Import VAT")), US_GULF)
    assert got.result == "metadata fail" and got.material is True
    assert "missing rung" in got.explanation and "Import VAT" in got.explanation


def test_a_rung_whose_assumption_section_08_does_not_list_is_not_checked(tmp_path):
    rows = _costed(tmp_path, ("(fixture.elevation.us_gulf)", "(fixture.elevation.unlisted)"))
    got = _route(rows, US_GULF)
    assert got.result == "not checked" and got.source_value is None
    assert "fixture.elevation.unlisted" in got.explanation and "section 08" in got.explanation
    assert got.cause == "page unreadable"


def test_an_edition_without_the_origins_page_is_not_checked_on_the_page(tmp_path):
    edition = tmp_path / "edition"
    edition.mkdir()
    (got,) = landed.check(edition, now=NOW)
    assert (got.result, got.cause) == ("not checked", "page unreadable")


def test_a_rung_citing_another_components_assumption_is_a_metadata_fail(tmp_path):
    got = _route(_costed(tmp_path, ("(fixture.ocean_freight.us_gulf)", "(fixture.destination_port_costs.cn_north)")),
                 US_GULF)
    assert got.result == "metadata fail" and "destination_port_costs" in got.explanation


def test_an_assumption_expired_before_the_edition_is_a_metadata_fail(tmp_path):
    # Assumption vintage: section 08 lists the CN duty as expiring before the page was built.
    got = _route(_costed(tmp_path, ('<td class="num">2027-12-31</td>', '<td class="num">2026-08-01</td>')),
                 "Brazil Paranaguá port bid (on truck)")
    assert got.result == "metadata fail" and "expire" in got.explanation


# --- section 01 against section 03 -------------------------------------------------

def test_a_decision_cell_off_its_waterfall_total_is_a_metadata_fail(tmp_path):
    got = _route(_costed(tmp_path, ('<td class="num strong">$569.9</td>', '<td class="num strong">$559.9</td>')),
                 ARGENTINA)
    assert got.result == "metadata fail" and "section 01" in got.explanation and "$559.9" in got.explanation


def test_a_decision_cell_with_no_waterfall_total_is_not_checked(tmp_path):
    rows = _costed(tmp_path, ('<span class="lbl">Landed North China (Qingdao / Rizhao / Dalian range), duty paid</span>\n'
                              '<span class="amt">$569.88</span>',
                              '<span class="lbl">Landed — not computed</span>\n<span class="amt muted">n/a</span>'))
    loud = [r for r in rows if r.result == "not checked"]
    assert len(loud) == 1 and "$569.9" in loud[0].explanation
    assert loud[0].cause == "page unreadable"


# --- the locator -----------------------------------------------------------------------

def test_a_listed_block_with_a_total_that_lost_its_locator_is_not_checked(tmp_path):
    (got,) = _costed(tmp_path, (' data-verify-figure="landed-total"', ""))
    assert got.result == "not checked" and "locator" in got.explanation
    assert got.cause == "page unreadable"


def test_the_verifiers_own_stack_matches_the_products(tmp_path):
    """Tripwire: the verifier keeps its own rung order, labels and day count (invariant 7)."""
    import config
    from analysis.origins import landed_cost
    from analysis.origins.domain import AD_VALOREM_COMPONENTS, COMPONENT_ORDER, RATE_TIME_COMPONENTS

    assert [c for c, _ in landed.RUNGS] == [c.value for c in COMPONENT_ORDER]
    assert dict(landed.RUNGS) == {c.value: landed_cost.COMPONENT_LABELS[c] for c in COMPONENT_ORDER}
    assert tuple(config.LANDED_STACK) == landed.LANDED_STACK
    assert landed.DAYS_PER_YEAR == landed_cost.DAYS_PER_YEAR
    assert {bridge: tuple(rungs) for bridge, rungs in config.INCOTERM_BRIDGE_TO_FOB_VESSEL.items()} == {
        tuple(term.split()): rungs for term, rungs in landed.BRIDGES.items()}
    from analysis.origins import assumptions as product_assumptions

    assert (landed.UNIT_FLAT, landed.UNIT_FRACTION, landed.UNIT_RATE) == (
        product_assumptions.UNIT_USD_MT, product_assumptions.UNIT_FRACTION, product_assumptions.UNIT_RATE_PER_ANNUM)
    assert frozenset(c.value for c in AD_VALOREM_COMPONENTS) == landed.FRACTION_RUNGS
    assert frozenset(c.value for c in RATE_TIME_COMPONENTS) & {c for c, _ in landed.RUNGS} == landed.RATE_TIME_RUNGS


def test_a_page_with_no_origin_quote_at_all_has_nothing_to_verify(tmp_path):
    # A quiet ingest: every window says so in section 01 and section 03 costs no route.
    reason = "No origin quote could be read for this window at all."
    windows = ("2026-12-09", "2027-01-01")
    decision = "".join(f'<div class="win-scope" data-window="{w}"><div class="verdict blocked">'
                       f'<div class="verdict-blocked-text">{reason}</div></div></div>' for w in windows)
    waterfall = "".join(f'<div class="win-scope" data-window="{w}"><div class="caption">Method v1.0.0</div></div>'
                        for w in windows)
    html = ('<html><head><meta content="2026-12-09T06:00:00+00:00" name="mirror-market-generated-at"/>'
            '<meta content="origins/landed" name="mirror-market-verify-blocks"/></head><body>'
            f'<section class="block" id="section-decision">{decision}</section>'
            f'<section class="block" data-verify-stratum="8" id="section-waterfall">{waterfall}</section></body></html>')
    edition = tmp_path / "edition"
    edition.mkdir()
    (edition / "origins.html").write_text(html, encoding="utf-8")
    (got,) = landed.check(edition, now=NOW)
    assert got.result == "nothing to verify" and reason in got.explanation


def test_a_window_with_no_row_and_no_reason_is_unreadable(tmp_path):
    html = ('<html><head><meta content="2026-12-09T06:00:00+00:00" name="mirror-market-generated-at"/></head><body>'
            '<section class="block" id="section-decision"><div class="win-scope" data-window="2026-12-09"></div></section>'
            '<section class="block" id="section-waterfall"><div class="win-scope" data-window="2026-12-09"></div>'
            '</section></body></html>')
    edition = tmp_path / "edition"
    edition.mkdir()
    (edition / "origins.html").write_text(html, encoding="utf-8")
    (got,) = landed.check(edition, now=NOW)
    assert got.result == "not checked" and "no decision row" in got.explanation


# --- review fixes: hard fails, bridge, route, window, vintage ------------------------------

def test_a_rate_rung_with_no_day_count_is_unreadable_never_zero_financing(tmp_path):
    got = _route(_costed(tmp_path, ("0.065 rate_per_annum × 45d", "0.065 rate_per_annum")), ARGENTINA)
    assert got.result == "not checked" and "day count" in got.explanation
    assert got.cause == "page unreadable"


def test_a_stack_table_whose_headers_drift_is_unreadable_never_an_empty_stack(tmp_path):
    (got,) = _costed(tmp_path, ("<th>Expires</th>", "<th>Lapses</th>"))
    assert got.result == "not checked" and "section 08" in got.explanation


def test_an_unparseable_decision_cell_leaves_the_route_not_checked(tmp_path):
    got = _route(_costed(tmp_path, ('<td class="num strong">$569.9</td>', '<td class="num strong">about 570</td>')),
                 ARGENTINA)
    assert got.result == "not checked" and "about 570" in got.explanation
    assert got.cause == "page unreadable"


# The origins page's own empty state (app/templates/origins.html.j2), as a section renders it with no data.
EMPTY = ('<div class="empty-state state-empty">\n    <span class="es-label">no data</span>\n'
         '    the landed ingest returned nothing\n  </div>')


def _emptied(html: str, section_id: str) -> str:
    """The page with ``section_id`` rendering only its head and its own empty state."""
    start = html.index(f'id="{section_id}">') + len(f'id="{section_id}">')
    head_end = html.index("</div>", html.index('<div class="block-head">', start)) + len("</div>")
    return html[:head_end] + EMPTY + html[html.index("</section>", head_end):]


def test_a_withheld_section_01_is_said_in_the_record(tmp_path):
    rows = _costed(tmp_path, ('<section class="block" id="section-decision">',
                              f'<section class="block" id="section-decision">{EMPTY}'))
    got = _route(rows, ARGENTINA)
    assert got.result == record.RECOMPUTED and "section 01 is withheld" in got.explanation


def test_sections_showing_only_their_own_empty_state_are_nothing_to_verify_with_label_and_reason(tmp_path):
    # #792: no landed number is shown; the record quotes the page's own label and reason.
    html = _emptied(_emptied(PAGE.read_text(encoding="utf-8"), "section-decision"), "section-waterfall")
    edition = tmp_path / "edition"
    edition.mkdir()
    (edition / "origins.html").write_text(html, encoding="utf-8")
    (got,) = landed.check(edition, now=NOW)
    assert got.result == "nothing to verify"
    assert ("section-waterfall shows its own empty state, labelled 'no data': the landed ingest returned nothing"
            in got.explanation)


def test_a_waterfall_with_its_empty_state_and_a_landed_total_is_refused(tmp_path):
    # #792 (as #793): an empty state beside a number says two things at once; never pick one.
    (got, *_) = _costed(tmp_path, ('<section class="block" data-verify-stratum="8" id="section-waterfall">',
                                   f'<section class="block" data-verify-stratum="8" id="section-waterfall">{EMPTY}'))
    assert got.result == "not checked" and "empty state" in got.explanation


def test_a_barge_route_missing_its_elevation_bridge_is_a_metadata_fail(tmp_path):
    got = _route(_costed(tmp_path, _drop_rung("Elevation (barge → vessel)")), US_GULF)
    assert got.result == "metadata fail" and "CIF barge" in got.explanation and "Elevation" in got.explanation


def test_a_rung_scoped_to_another_origin_is_a_metadata_fail(tmp_path):
    # Argentina's freight rung cites the US Gulf freight entry (route us_gulf → cn_north).
    got = _route(_costed(tmp_path, ("(fixture.ocean_freight.ar_up_river)", "(fixture.ocean_freight.us_gulf)")),
                 ARGENTINA)
    assert got.result == "metadata fail" and "us_gulf" in got.explanation and "ar_up_river" in got.explanation


def test_an_assumption_window_ended_before_the_requested_window_is_a_metadata_fail(tmp_path):
    # The CN import duty entry, scoped to January 2026 only: no 2026 shipment window from August on overlaps it.
    got = _route(_costed(tmp_path, ("<td>any</td>", "<td>2026-01-01..2026-01-31</td>")), ARGENTINA)
    assert got.result == "metadata fail" and "2026-01-31" in got.explanation


def test_an_assumption_entered_after_the_edition_is_a_metadata_fail(tmp_path):
    got = _route(_costed(tmp_path, ("entered by fixture on 2026-08-01", "entered by fixture on 2026-09-01")), US_GULF)
    assert got.result == "metadata fail" and "entered 2026-09-01" in got.explanation
