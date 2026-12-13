"""AL9 #648: stratum 7 — the board crush and the DCE crush recomputed from their displayed legs (spec #639).

Seam: ``verify.crush.check`` over a built edition and the records directories
the leg checks wrote. The pages are the real fixtures the leg checks use
(``cbot_edition.html``: AL7 #646; ``dalian_dce_edition.html``: AL4 #643), and
the leg records are written by those real checks off their saved sources, so
the crush reads exactly what the census would hand it.

On those fixtures the DCE crush's three legs each pass stratum 2, so the crush
is verified; the CBOT crush's bean leg passes 1b (AMS 3147), but its oil and
meal legs have no scripted record (stratum 1 is a weekly human read), so it
reads "recomputed; legs not yet verified".
"""

from __future__ import annotations

from datetime import datetime, timezone
from pathlib import Path

from verify import ams, crush, dce, dce_closes, record, tolerances

FIXTURES = Path(__file__).parent / "fixtures" / "verify"
CBOT_PAGE = FIXTURES / "cbot_edition.html"
DALIAN_PAGE = FIXTURES / "dalian_dce_edition.html"
NOW = datetime(2026, 12, 8, 12, 0, tzinfo=timezone.utc)
LATER = datetime(2026, 12, 8, 12, 5, tzinfo=timezone.utc)


def _edition(tmp_path: Path, *, cbot=None, dalian=None) -> Path:
    edition = tmp_path / "edition"
    (edition / "markets").mkdir(parents=True, exist_ok=True)
    for source, name, edit in ((CBOT_PAGE, "cbot.html", cbot), (DALIAN_PAGE, "dalian.html", dalian)):
        html = source.read_text(encoding="utf-8")
        if edit is not None:
            for old, new in edit:
                assert old in html, old
                html = html.replace(old, new)
        (edition / "markets" / name).write_text(html, encoding="utf-8")
    return edition


def _leg_records(edition: Path, out: Path) -> Path:
    """What the census writes before the crush runs: the dce and ams-zs checks' records."""
    zs = ams.check_zs(edition, document=(FIXTURES / "ams_3147_2026-12-07.pdf").read_bytes(), url="saved copy",
                      tolerances_path=tolerances.DEFAULT_PATH, now=NOW)
    record.write(zs, out / "2026-12-08", "20261208T120000Z-ams-zs")
    dce_records = dce_closes.check(
        edition, dce_closes.DEFAULT_PAGE, source=dce.SavedDce(FIXTURES / "dce"),
        ecb_document=(FIXTURES / "ecb_eurofxref_2026-11-30_12-07.xml").read_bytes(), ecb_url="saved copy",
        tolerances_path=tolerances.DEFAULT_PATH, now=NOW)
    record.write(dce_records, out / "2026-12-08", "20261208T120000Z-dce")
    return out


def _check(edition: Path, records: tuple[Path, ...]) -> dict[str, record.Record]:
    out = crush.check(edition, records=records, tolerances_path=tolerances.DEFAULT_PATH, now=LATER)
    by_series = {r.series: r for r in out}
    assert len(by_series) == len(out)
    return by_series


def test_a_crush_whose_recompute_passes_and_every_leg_verified_is_a_pass(tmp_path):
    edition = _edition(tmp_path)
    got = _check(edition, (_leg_records(edition, tmp_path / "records"),))[crush.DCE.series]
    assert got.result == "pass", got.explanation
    assert got.stratum == "7" and got.kind == "recompute" and got.tier == "3"
    assert got.displayed_value == "+3.0" and got.displayed_unit == "USD/MT"
    assert got.observation_date == "2026-12-08" and got.fx_date == "2026-12-07"
    assert got.contract_or_window == "B2705 / Y2705 / M2705"
    # 1,240.7 × 11/60 + 435.4 × 44/60 − 543.7 = 3.055 (worked by hand)
    assert got.source_value == 3.055
    assert got.delta_usd_mt == -0.055
    assert got.material is False


def test_a_recompute_pass_with_an_unverified_leg_is_never_verified(tmp_path):
    edition = _edition(tmp_path)
    got = _check(edition, (_leg_records(edition, tmp_path / "records"),))[crush.CBOT.series]
    assert got.result == record.RECOMPUTED == "recomputed; legs not yet verified"
    assert got.material is False and got.disposition is None
    # 1,264.8 × 11/60 + 389.6 × 44/60 − 461.0 = 231.88 + 285.7067 − 461.0 = 56.5867 (worked by hand); shown +56.5
    assert abs(got.source_value - 56.586667) < 1e-6
    assert got.contract_or_window == "ZSF27 / ZLF27 / ZMF27" and got.fx_date is None
    # The bean leg's own 1b record passed; oil and meal have none (stratum 1 is a human read).
    assert "bean ZSF27: stratum 1b pass" in got.explanation
    assert "oil ZLF27: no record of its own" in got.explanation
    assert "meal ZMF27: no record of its own" in got.explanation


def _sitting(edition: Path, out: Path, typed: dict[str, float], session: str | None = None) -> None:
    """A human stratum-1 sitting on the same edition (AL11 #651), its records committed beside the census's."""
    from verify import cme_sitting

    sitting = cme_sitting.prepare((edition / "markets" / "cbot.html").read_bytes(), session=session)
    rows = cme_sitting.grade(sitting, typed, initials="PB", now=datetime(2026, 12, 8, 17, 0, tzinfo=timezone.utc))
    record.write(rows, out / "2026-12-08", f"20261208T170000Z-cme-sitting-{sitting.session}")


def test_a_human_sitting_that_passed_every_leg_verifies_the_board_crush(tmp_path):
    edition = _edition(tmp_path)
    records = _leg_records(edition, tmp_path / "records")
    _sitting(edition, records, {"ZSF27": 1254.75, "ZLF27": 57.37, "ZMF27": 353.4})
    got = _check(edition, (records,))[crush.CBOT.series]
    assert got.result == "pass", got.explanation
    assert "oil ZLF27: stratum 1 pass" in got.explanation and "meal ZMF27: stratum 1 pass" in got.explanation


def test_the_cash_panels_board_close_of_a_leg_contract_is_not_that_leg(tmp_path):
    """ZLF27 and ZMF27 also show in the AMS 3511 cash panel, on 2026-12-03: a sitting on that session
    files them as cash-panel board closes, never as the crush's legs of 2026-12-07."""
    edition = _edition(tmp_path)
    records = _leg_records(edition, tmp_path / "records")
    _sitting(edition, records, {"ZLZ26": 59.77, "ZLF27": 59.95, "ZMZ26": 358.0, "ZMF27": 352.9},
             session="2026-12-03")
    got = _check(edition, (records,))[crush.CBOT.series]
    assert got.result == record.RECOMPUTED  # no metadata fail from another session's record
    assert "oil ZLF27: no record of its own" in got.explanation


def test_a_leg_record_that_is_not_a_pass_leaves_the_crush_unverified(tmp_path):
    edition = _edition(tmp_path)
    records = _leg_records(edition, tmp_path / "records")
    rows = [r for p in records.rglob("*-dce.jsonl") for r in record.read(p)]
    # A later run of the same edition finds the meal leg not yet published: the newest stands.
    later = [record.Record(**{**r, "result": "not yet published", "material": None,
                              "explanation": "DCE's last published trade date is 2026-12-07",
                              "verified_at": "2026-12-08T12:01:00Z"})
             for r in rows if r["series"] == "DCE crush meal leg"]
    record.write(later, records / "2026-12-08", "20261208T120100Z-dce")
    got = _check(edition, (records,))[crush.DCE.series]
    assert got.result == record.RECOMPUTED
    assert "meal M2705: stratum 2 not yet published" in got.explanation


def test_leg_records_from_any_root_count_for_the_same_edition_only(tmp_path):
    edition = _edition(tmp_path)
    committed = _leg_records(edition, tmp_path / "committed")
    # The same records under another edition's page hash are not this edition's legs.
    other = _edition(tmp_path / "other", dalian=[("2026-12-08T08:45:10", "2026-12-08T08:45:11")])
    _leg_records(other, tmp_path / "other-records")
    assert _check(edition, (tmp_path / "this-run", committed))[crush.DCE.series].result == "pass"
    assert _check(edition, (tmp_path / "other-records",))[crush.DCE.series].result == record.RECOMPUTED


def test_a_margin_dated_off_its_legs_session_is_a_metadata_fail(tmp_path):
    # The caption says every leg printed 2026-12-07; the margin claims 2026-12-08.
    edition = _edition(tmp_path, cbot=[("products</div>\n<div class=\"caption\">as of 2026-12-07", "products</div>\n<div class=\"caption\">as of 2026-12-08")])
    got = _check(edition, (_leg_records(edition, tmp_path / "records"),))[crush.CBOT.series]
    assert got.result == "metadata fail" and got.material is True and got.disposition == "unexplained"
    assert "wrong session" in got.explanation and "invariant 8" in got.explanation


def test_a_leg_record_dated_off_the_crush_session_is_a_metadata_fail(tmp_path):
    edition = _edition(tmp_path)
    records = _leg_records(edition, tmp_path / "records")
    rows = [r for p in records.rglob("*-dce.jsonl") for r in record.read(p)]
    stale = [record.Record(**{**r, "observation_date": "2026-12-07", "verified_at": "2026-12-08T12:01:00Z"})
             for r in rows if r["series"] == "DCE crush oil leg"]
    record.write(stale, records / "2026-12-08", "20261208T120100Z-dce")
    got = _check(edition, (records,))[crush.DCE.series]
    assert got.result == "metadata fail"
    assert "oil Y2705: its own stratum-2 record dates it 2026-12-07, the crush says 2026-12-08" in got.explanation


def test_a_leg_whose_own_record_is_a_metadata_fail_makes_the_crush_a_metadata_fail(tmp_path):
    # Owner 2026-12-08: a metadata mismatch is material at any delta, so a crush struck
    # on a leg whose own record failed its metadata is itself a metadata fail.
    edition = _edition(tmp_path)
    records = _leg_records(edition, tmp_path / "records")
    rows = [r for p in records.rglob("*-dce.jsonl") for r in record.read(p)]
    failed = [record.Record(**{**r, "result": "metadata fail", "material": True, "disposition": "unexplained",
                               "explanation": "wrong contract: the exchange lists Y2705 under another session",
                               "verified_at": "2026-12-08T12:01:00Z"})
              for r in rows if r["series"] == "DCE crush oil leg"]
    record.write(failed, records / "2026-12-08", "20261208T120100Z-dce")
    got = _check(edition, (records,))[crush.DCE.series]
    assert got.result == "metadata fail" and got.material is True
    assert "oil Y2705: its own stratum-2 record is a metadata fail (wrong contract" in got.explanation


def test_a_leg_month_that_contradicts_its_contract_is_a_metadata_fail(tmp_path):
    edition = _edition(tmp_path, dalian=[("May-27 · delayed close", "Jan-27 · delayed close")])
    got = _check(edition, (tmp_path / "none",))[crush.DCE.series]
    assert got.result == "metadata fail"
    assert "B2705 is May 2027, but the leg prints Jan-27" in got.explanation


def test_a_period_label_that_names_another_month_is_a_metadata_fail(tmp_path):
    edition = _edition(tmp_path, cbot=[("Jan 2027 beans / Jan 2027 products", "Jan 2027 beans / Mar 2027 products")])
    got = _check(edition, (tmp_path / "none",))[crush.CBOT.series]
    assert got.result == "metadata fail"
    assert "the oil leg is ZLF27 (Jan 2027)" in got.explanation


def test_a_displayed_yield_off_the_board_crush_definition_is_a_metadata_fail(tmp_path):
    edition = _edition(tmp_path, cbot=[("yield 0.733 MT/MT", "yield 0.785 MT/MT")])
    got = _check(edition, (tmp_path / "none",))[crush.CBOT.series]
    assert got.result == "metadata fail" and "wrong yield: the meal leg shows 0.785" in got.explanation


def test_tolerance_is_the_propagated_display_rounding_with_the_3dp_yield_term(tmp_path):
    edition = _edition(tmp_path)
    got = _check(edition, (tmp_path / "none",))[crush.DCE.series]
    # 0.0005 × (1,240.7 + 435.4) = 0.83805; 0.05 × (1 + 11/60 + 44/60) = 0.095833; margin 0.05
    assert got.tolerance.startswith("±0.9839 USD/MT")
    assert "0.8380" in got.tolerance and "0.0958" in got.tolerance
    assert got.threshold == 0.5


def test_a_margin_outside_the_propagated_rounding_is_a_discrepancy(tmp_path):
    # +3.0 → +4.5: 1.445 off the recompute, past the 0.98 tolerance and the 0.5 threshold.
    edition = _edition(tmp_path, dalian=[('<span class="up">+3.0</span>', '<span class="up">+4.5</span>')])
    got = _check(edition, (_leg_records(edition, tmp_path / "records"),))[crush.DCE.series]
    assert got.result == "discrepancy" and got.material is True and got.disposition == "unexplained"
    assert got.delta_usd_mt == 1.445


def test_a_withheld_crush_has_nothing_to_verify(tmp_path):
    edition = _edition(tmp_path)
    page_path = edition / "markets" / "dalian.html"
    html = page_path.read_text(encoding="utf-8")
    start = html.index('<div class="grid grid-4">', html.index('id="block-crush"'))
    end = html.index("</section>", start)
    page_path.write_text(html[:start] + '<div class="empty-state state-empty"><span class="es-label">no data</span>'
                         "no month all three legs list traded on the session</div>" + html[end:], encoding="utf-8")
    got = _check(edition, (tmp_path / "none",))[crush.DCE.series]
    assert got.result == "nothing to verify" and "no month all three legs list" in got.explanation


def test_a_missing_page_is_not_checked_with_the_reason(tmp_path):
    edition = _edition(tmp_path)
    (edition / "markets" / "cbot.html").unlink()
    got = _check(edition, (tmp_path / "none",))[crush.CBOT.series]
    assert got.result == "not checked" and "markets/cbot.html" in got.explanation
    assert got.cause == "page unreadable"  # #807: our edition, never the source's


def test_an_unreadable_crush_block_is_not_checked_on_the_page(tmp_path):
    edition = _edition(tmp_path)
    page_path = edition / "markets" / "cbot.html"
    page_path.write_text(page_path.read_text(encoding="utf-8").replace('id="block-crush"', 'id="block-x"'),
                         encoding="utf-8")
    got = _check(edition, (tmp_path / "none",))[crush.CBOT.series]
    assert (got.result, got.cause) == ("not checked", "page unreadable")


def test_records_validate_and_write(tmp_path):
    edition = _edition(tmp_path)
    out = crush.check(edition, records=(_leg_records(edition, tmp_path / "records"),),
                      tolerances_path=tolerances.DEFAULT_PATH, now=LATER)
    rows = record.read(record.write(out, tmp_path / "out", "crush"))
    assert [r["result"] for r in rows] == [record.RECOMPUTED, "pass"]
    assert all(r["publisher"] is None and r["source_url"] is None for r in rows)


def test_the_verifier_yields_are_the_products_board_crush_yields():
    """Tripwire (invariant 7): the verifier's own 11/60 and 44/60 against the product's constants."""
    from analysis.spreads import CRUSH_MEAL_YIELD_MT, CRUSH_OIL_YIELD_MT

    assert abs(crush.YIELDS["oil"] - CRUSH_OIL_YIELD_MT) < 2e-6 * CRUSH_OIL_YIELD_MT
    assert abs(crush.YIELDS["meal"] - CRUSH_MEAL_YIELD_MT) < 2e-6 * CRUSH_MEAL_YIELD_MT


# -- the census -------------------------------------------------------------------

def test_the_census_runs_the_crush_after_the_leg_checks_it_reads():
    from verify import census

    names = [check.name for check in census.CHECKS]
    assert names.index("crush") > max(names.index("dce"), names.index("ams-zs"))
    (check,) = census.by_name(["crush"])
    assert check.reads == ("cbot/crush", "dalian/crush") and check.reads_records and check.stratum == "7"


def test_the_census_hands_the_crush_this_runs_records_and_the_committed_ones(tmp_path):
    from verify import census

    edition = _edition(tmp_path)
    manifest = '<meta name="mirror-market-verify-blocks" content="cbot/basis cbot/crush">'
    page_path = edition / "markets" / "cbot.html"
    html = page_path.read_text(encoding="utf-8")
    assert manifest in html
    page_path.write_text(html.replace(manifest, manifest.replace("cbot/crush", "cbot/crush dalian/crush")),
                         encoding="utf-8")
    committed = _leg_records(edition, tmp_path / "committed")
    (outcome,) = census.run(edition, out=tmp_path / "out", now=LATER, label="run9",
                            checks=census.by_name(["crush"]), records=(committed,))
    assert outcome.skipped is None and outcome.crashed is None
    assert outcome.results == (record.RECOMPUTED, "pass")
    assert census.failed([outcome]) is False


def test_a_recomputed_crush_is_retried_like_a_pending_leg():
    import scripts.ci_verify as ci_verify

    assert record.RECOMPUTED in ci_verify.RETRY_RESULTS


def test_a_leg_record_that_dates_nothing_cannot_verify_its_leg(tmp_path):
    edition = _edition(tmp_path)
    records = _leg_records(edition, tmp_path / "records")
    rows = [r for p in records.rglob("*-dce.jsonl") for r in record.read(p)]
    undated = [record.Record(**{**r, "observation_date": None, "verified_at": "2026-12-08T12:01:00Z"})
               for r in rows if r["series"] == "DCE crush bean leg"]
    record.write(undated, records / "2026-12-08", "20261208T120100Z-dce")
    got = _check(edition, (records,))[crush.DCE.series]
    assert got.result == record.RECOMPUTED and "its record states no session" in got.explanation


def test_an_empty_state_inside_the_block_does_not_withhold_the_crush(tmp_path):
    # A nested empty state (the cash panel's, say) is not the block's own: the crush is still graded.
    edition = _edition(tmp_path, dalian=[("Sina Finance via AKShare.", 'Sina Finance via AKShare.<div class="cash-leg">'
                                                                       '<div class="empty-state">no cash</div></div>')])
    got = _check(edition, (tmp_path / "none",))[crush.DCE.series]
    assert got.result == record.RECOMPUTED and "inside the propagated rounding" in got.explanation
