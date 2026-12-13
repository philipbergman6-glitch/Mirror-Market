"""AL4 #643: stratum 2 — Dalian closes vs DCE's own 日行情 (dayQuotes), spec #639.

Seam: ``verify.dce_closes.check`` with the DCE source injected. The fixtures are
real: ``tests/fixtures/verify/dce/`` holds DCE's dayQuotes answers for 2026-12-06
to 08, read headless through DCE's anti-bot check, and
``dalian_dce_edition.html`` is blocks 01, 03 and 05 of the edition published
2026-12-08 08:45 UTC. Every displayed DCE number on it matched DCE exactly.
Its located-block manifest (#778) is added, as an edition built with the
crush locator carries it; that edition predates the locator, so the page
body's ``data-verify-leg`` on the crush legs is added the same way.

Owner rule 2026-12-01 overrides the ticket's "withheld" box: the record
commits DCE's value with its attribution, like every other record.
"""

from __future__ import annotations

import json
import shutil
from datetime import date, datetime, timezone
from pathlib import Path

import pytest

from verify import browser, census, dce, dce_closes, ecb, page, record, tolerances

FIXTURES = Path(__file__).parent / "fixtures" / "verify"
DCE_DIR = FIXTURES / "dce"
PAGE = FIXTURES / "dalian_dce_edition.html"
ECB_XML = FIXTURES / "ecb_eurofxref_2026-11-30_12-07.xml"
NOW = datetime(2026, 12, 8, 12, 0, tzinfo=timezone.utc)

BLOCK_01 = ["DCE Soybean No.2", "DCE Soybean Oil", "DCE Soybean Meal", "DCE Soybean No.1"]
CRUSH = ["DCE crush bean leg", "DCE crush oil leg", "DCE crush meal leg"]


def _edition(tmp_path: Path, edit=None) -> Path:
    edition = tmp_path / "edition"
    (edition / "markets").mkdir(parents=True, exist_ok=True)
    html = PAGE.read_text(encoding="utf-8")
    if edit is not None:
        html = edit(html)
    (edition / "markets" / "dalian.html").write_text(html, encoding="utf-8")
    return edition


def _check(tmp_path: Path, *, edit=None, source=None, ecb_document: bytes | None = None, now: datetime = NOW):
    return dce_closes.check(
        _edition(tmp_path, edit), dce_closes.DEFAULT_PAGE,
        source=source if source is not None else dce.SavedDce(DCE_DIR),
        ecb_document=ecb_document if ecb_document is not None else ECB_XML.read_bytes(),
        ecb_url="saved copy", tolerances_path=tolerances.DEFAULT_PATH, now=now,
    )


def _by_series(records: list[record.Record]) -> dict[str, record.Record]:
    return {r.series: r for r in records}


def _saved_copy(tmp_path: Path, edit_rows=None, max_trade_date: str | None = None) -> Path:
    """A copy of the saved DCE answers, optionally edited (one row's close, the last trade date)."""
    copy = tmp_path / "dce"
    shutil.copytree(DCE_DIR, copy)
    if edit_rows is not None:
        name, contract, field, value = edit_rows
        doc = json.loads((copy / name).read_text(encoding="utf-8"))
        for row in doc["data"]:
            if row["contractId"] == contract:
                row[field] = value
        (copy / name).write_text(json.dumps(doc, ensure_ascii=False), encoding="utf-8")
    if max_trade_date is not None:
        doc = json.loads((copy / "maxTradeDate.json").read_text(encoding="utf-8"))
        doc["data"]["tradeDate"] = max_trade_date
        (copy / "maxTradeDate.json").write_text(json.dumps(doc), encoding="utf-8")
    return copy


# -- the DCE document --------------------------------------------------------

def test_a_day_quotes_answer_parses_to_its_contracts_without_the_total_row():
    quotes = dce.parse_day_quotes((DCE_DIR / "dce_dayquotes_b_20261207.json").read_bytes(), "b", date(2026, 12, 7))
    contracts = [q.contract for q in quotes.quotes]
    assert contracts[:3] == ["b2612", "b2701", "b2702"]
    assert all(c.startswith("b") for c in contracts)  # 总计 (total) row dropped
    b2701 = quotes.by_contract["b2701"]
    assert (b2701.close, b2701.settlement, b2701.open_interest) == (3879.0, 3883.0, 120255)
    assert quotes.most_held.contract == "b2701"


def test_a_day_without_a_session_has_no_contracts():
    quotes = dce.parse_day_quotes((DCE_DIR / "dce_dayquotes_b_20261206.json").read_bytes(), "b", date(2026, 12, 6))
    assert quotes.quotes == ()


@pytest.mark.parametrize("body", [
    b'{"success":false,"code":400,"msg":"\xe4\xba\xa4\xe6\x98\x93\xe7\xb1\xbb\xe5\x9e\x8b\xe4\xb8\x8d\xe8\x83\xbd\xe4\xb8\xba\xe7\xa9\xba","data":null}',
    b"<html>412</html>",
    b'{"success":true,"code":200,"data":[{"variety":"x","contractId":"m2701","close":"1"}]}',
])
def test_an_answer_that_is_not_a_day_quotes_document_is_refused(body):
    with pytest.raises(dce.DceDocumentError):
        dce.parse_day_quotes(body, "b", date(2026, 12, 7))


def test_the_last_trade_date_parses():
    assert dce.parse_max_trade_date((DCE_DIR / "maxTradeDate.json").read_bytes()) == date(2026, 12, 8)


# -- the page ------------------------------------------------------------------

def test_the_page_reader_takes_each_leg_from_visible_text():
    reading = page.read_dce_legs(PAGE.read_text(encoding="utf-8"))
    assert reading.site_edition == "2026-12-08T08:45:10.291623+00:00"
    assert [leg.series for leg in reading.legs] == BLOCK_01 + CRUSH
    no2 = reading.legs[0]
    assert (no2.block, no2.contract, no2.observation_date) == ("price", None, "2026-12-07")
    assert (no2.figure.text, no2.figure.unit, no2.usd_mt) == ("3,879.00", "CNY/MT", 581.9)
    oil = reading.legs[1]
    assert oil.fx_date == "2026-12-07"  # "struck at FX 2026-12-07 (1d prior)"
    bean = reading.legs[4]
    assert (bean.block, bean.contract) == ("crush", "B2705")
    assert (bean.figure.text, bean.figure.unit) == ("543.7", "USD/MT")
    assert (bean.observation_date, bean.fx_date) == ("2026-12-08", "2026-12-07")


# -- grading -------------------------------------------------------------------

def test_every_displayed_dce_number_on_the_saved_edition_passes(tmp_path):
    records = _check(tmp_path)
    assert [r.series for r in records] == BLOCK_01 + CRUSH
    assert {r.result for r in records} == {"pass"}
    rows = _by_series(records)
    # Block 01 names no contract: the month is inferred from DCE's own closes.
    assert rows["DCE Soybean No.2"].contract_or_window == "b2701 (inferred)"
    assert rows["DCE Soybean Oil"].contract_or_window == "y2705 (inferred)"
    assert rows["DCE Soybean Meal"].contract_or_window == "m2701 (inferred)"
    assert rows["DCE Soybean No.1"].contract_or_window == "a2701 (inferred)"
    # The crush legs name their contracts (B29): graded by that month.
    assert [rows[s].contract_or_window for s in CRUSH] == ["B2705", "Y2705", "M2705"]
    for r in records:
        assert (r.stratum, r.tier, r.kind, r.publisher) == ("2", "1", "exact", "dce")
        assert r.transport == "independent document"
        assert "publication time not stated" in r.source_vintage
        assert r.material is False and r.delta_native is not None
        assert r.page == "markets/dalian.html" and len(r.page_sha256) == 64


def test_the_inferred_month_is_a_stated_weakness_never_a_month_pass(tmp_path):
    rows = _by_series(_check(tmp_path))
    for series in BLOCK_01:
        assert rows[series].contract_or_window.endswith("(inferred)")
        assert "month check is not passed" in rows[series].explanation
    # m2701 matched, but DCE's most-held meal contract that day was m2705: said, not hidden.
    assert "m2705" in rows["DCE Soybean Meal"].explanation


def test_the_source_value_is_committed_with_its_attribution(tmp_path):
    # Owner rule 2026-12-01: no withholding; the ticket's withheld box is overridden.
    rows = _by_series(_check(tmp_path))
    no2 = record.committed(rows["DCE Soybean No.2"])
    assert no2["source_value"] == 3879.0 and no2["source_unit"] == "CNY/MT"
    assert no2["displayed_value"] == "3,879.00" and no2["delta_native"] == 0.0
    assert rows["DCE crush oil leg"].source_value == 8270.0


def test_tolerance_is_zero_plus_display_rounding_and_oil_grid_is_noted(tmp_path):
    rows = _by_series(_check(tmp_path))
    assert rows["DCE Soybean No.2"].tolerance.startswith("±0.005 CNY/MT")
    assert "2 CNY/MT grid" in rows["DCE Soybean Oil"].tolerance
    assert "2 CNY/MT grid" not in rows["DCE Soybean Meal"].tolerance
    assert rows["DCE Soybean Oil"].threshold == 1.5
    assert rows["DCE crush oil leg"].threshold == 1.5
    assert {rows[s].threshold for s in BLOCK_01 + CRUSH if "oil" not in s.lower()} == {0.5}
    assert rows["DCE Soybean No.2"].tolerance_version == tolerances.load().stamp


def test_a_crush_leg_is_converted_at_the_ecb_cross_of_its_fx_date(tmp_path):
    bean = _by_series(_check(tmp_path))["DCE crush bean leg"]
    assert (bean.displayed_value, bean.displayed_unit, bean.source_unit) == ("543.7", "USD/MT", "CNY/MT")
    assert (bean.observation_date, bean.fx_date) == ("2026-12-08", "2026-12-07")
    assert "ECB" in bean.conversion and "2026-12-07" in bean.conversion
    # 3624 CNY x (1.0865 / 7.2423) = 543.678 USD/MT; displayed 543.7.
    assert bean.delta_usd_mt == pytest.approx(543.7 - 3624 * 1.0865 / 7.2423, abs=1e-4)
    assert bean.tolerance.startswith("±0.05 USD/MT")


def test_an_immaterial_miss_is_a_discrepancy_under_the_oil_threshold(tmp_path):
    # 8,272 vs y2705 8270: outside 0 + display rounding; 2 CNY x ~0.15 = 0.30 USD/MT < 1.5.
    records = _check(tmp_path, edit=lambda h: h.replace("8,270.00 CNY/MT", "8,272.00 CNY/MT"))
    oil = _by_series(records)["DCE Soybean Oil"]
    assert oil.result == "discrepancy" and oil.material is False and oil.disposition == "unexplained"
    assert oil.delta_native == 2.0
    assert oil.contract_or_window == "y2705 (inferred)"


def test_a_material_miss_names_the_contract_it_was_graded_against(tmp_path):
    # 3,170 matches no meal close on 12-08: graded against the nearest close (m2701 3157), and said so.
    records = _check(tmp_path, edit=lambda h: h.replace("3,157.00 CNY/MT", "3,170.00 CNY/MT"))
    meal = _by_series(records)["DCE Soybean Meal"]
    assert meal.result == "discrepancy" and meal.material is True
    assert meal.contract_or_window == "m2701 (inferred)"  # the nearest close, 3157
    assert meal.delta_native == 13.0
    assert "no m contract closed at 3170" in meal.explanation


def test_a_print_that_equals_the_settlement_says_so(tmp_path):
    # b2701 settled (结算价) 3883 on 12-07; the page must show closes.
    records = _check(tmp_path, edit=lambda h: h.replace("3,879.00 CNY/MT", "3,883.00 CNY/MT"))
    no2 = _by_series(records)["DCE Soybean No.2"]
    assert no2.result == "discrepancy"
    assert "settlement" in no2.explanation and "b2701" in no2.explanation


def test_two_contracts_at_the_displayed_close_are_both_named(tmp_path):
    copy = _saved_copy(tmp_path, edit_rows=("dce_dayquotes_b_20261207.json", "b2702", "close", "3879"))
    no2 = _by_series(_check(tmp_path, source=dce.SavedDce(copy)))["DCE Soybean No.2"]
    assert no2.result == "pass"
    assert no2.contract_or_window == "b2701 or b2702 (inferred)"


def test_a_matched_contract_that_did_not_trade_says_its_close_is_carried(tmp_path):
    copy = _saved_copy(tmp_path, edit_rows=("dce_dayquotes_b_20261207.json", "b2701", "volumn", 0))
    no2 = _by_series(_check(tmp_path, source=dce.SavedDce(copy)))["DCE Soybean No.2"]
    assert no2.result == "pass"
    assert "b2701 did not trade" in no2.explanation and "carried price" in no2.explanation


def test_a_traded_match_carries_no_untraded_note(tmp_path):
    no2 = _by_series(_check(tmp_path))["DCE Soybean No.2"]
    assert "did not trade" not in no2.explanation


def test_a_crush_leg_off_by_a_display_unit_is_an_immaterial_discrepancy(tmp_path):
    records = _check(tmp_path, edit=lambda h: h.replace("$543.7", "$544.0"))
    bean = _by_series(records)["DCE crush bean leg"]
    assert bean.result == "discrepancy" and bean.material is False
    assert bean.contract_or_window == "B2705"


def test_a_crush_contract_dce_does_not_list_is_a_metadata_fail(tmp_path):
    records = _check(tmp_path, edit=lambda h: h.replace("bean — B2705", "bean — B2713"))
    bean = _by_series(records)["DCE crush bean leg"]
    assert bean.result == "metadata fail" and bean.material is True
    assert "b2713" in bean.explanation


def test_a_date_dce_held_no_session_is_a_metadata_fail(tmp_path):
    def shift(html: str) -> str:
        head, tail = html.split('data-verify-leg="DCE Soybean No.2"', 1)
        return head + 'data-verify-leg="DCE Soybean No.2"' + tail.replace("as of 2026-12-07", "as of 2026-12-06", 1)

    no2 = _by_series(_check(tmp_path, edit=shift))["DCE Soybean No.2"]
    assert no2.result == "metadata fail" and no2.material is True
    assert "no session" in no2.explanation


def test_a_date_after_dce_last_trade_date_is_not_yet_published(tmp_path):
    copy = _saved_copy(tmp_path, max_trade_date="20261207")
    rows = _by_series(_check(tmp_path, source=dce.SavedDce(copy)))
    assert rows["DCE Soybean Oil"].result == "not yet published"
    assert rows["DCE crush bean leg"].result == "not yet published"
    assert rows["DCE Soybean No.2"].result == "pass"  # 12-07 is out


# #796: DCE closes at 15:00 Beijing (07:00 UTC) and posts the session's quotes the
# same day; a date still missing a day after its close is overdue, never pending forever.

def test_a_date_still_unpublished_just_before_its_due_time_is_not_yet_published(tmp_path):
    copy = _saved_copy(tmp_path, max_trade_date="20261207")
    just_before = datetime(2026, 12, 9, 6, 59, tzinfo=timezone.utc)  # 12-08 15:00 Beijing + 24 h = 12-09 07:00 UTC
    oil = _by_series(_check(tmp_path, source=dce.SavedDce(copy), now=just_before))["DCE Soybean Oil"]
    assert oil.result == "not yet published"
    assert "due by 2026-12-09T07:00Z" in oil.explanation


def test_a_date_still_unpublished_past_its_due_time_is_not_checked_with_the_due_time(tmp_path):
    copy = _saved_copy(tmp_path, max_trade_date="20261207")
    due = datetime(2026, 12, 9, 7, 0, tzinfo=timezone.utc)
    rows = _by_series(_check(tmp_path, source=dce.SavedDce(copy), now=due))
    for series in ("DCE Soybean Oil", "DCE crush bean leg"):
        assert rows[series].result == "not checked"
        assert rows[series].explanation.startswith("source stale: DCE's last published trade date is 2026-12-07")
        assert "2026-12-08, the date the page shows, was due by 2026-12-09T07:00Z" in rows[series].explanation
        assert rows[series].cause == "source stale"  # #807
    assert rows["DCE Soybean No.2"].result == "pass"  # 12-07 is published: graded as before


def test_a_holiday_between_dce_last_date_and_the_shown_date_does_not_make_it_overdue(tmp_path):
    # Golden Week 2026 closed DCE 1-7 Oct (DCE notice 2025-12-17): its last trade date
    # before is 30 Sep. The first session after, 8 Oct, is due a day after its own
    # close, however many closed days lie between, so no DCE calendar is needed.
    copy = _saved_copy(tmp_path, max_trade_date="20260930")

    def after_golden_week(html: str) -> str:
        return html.replace("as of 2026-12-07", "as of 2026-10-08").replace("as of 2026-12-08", "as of 2026-10-08")

    pending = _by_series(_check(tmp_path, edit=after_golden_week, source=dce.SavedDce(copy),
                                now=datetime(2026, 10, 8, 12, 0, tzinfo=timezone.utc)))
    assert {r.result for r in pending.values()} == {"not yet published"}
    late = _by_series(_check(tmp_path, edit=after_golden_week, source=dce.SavedDce(copy),
                             now=datetime(2026, 10, 9, 7, 0, tzinfo=timezone.utc)))
    assert {r.result for r in late.values()} == {"not checked"}


class _Down:
    def max_trade_date(self) -> date:
        raise dce.SourceUnavailable("DCE's anti-bot check refused the headless browser (HTTP 400)")

    def day_quotes(self, variety: str, day: date) -> dce.DayQuotes:
        raise AssertionError("never reached")


def test_a_source_that_cannot_be_reached_is_not_checked_with_the_reason(tmp_path):
    records = _check(tmp_path, source=_Down())
    assert [r.series for r in records] == BLOCK_01 + CRUSH
    assert {r.result for r in records} == {"not checked"}
    assert all("anti-bot" in r.explanation for r in records)
    assert {r.cause for r in records} == {"source down"}  # #807: the publisher's outage, typed
    assert all(r.source_value is None and r.delta_native is None for r in records)
    rows = _by_series(records)
    assert rows["DCE Soybean Meal"].source_url == dce.report_url("m")  # each leg points at its own variety
    assert rows["DCE crush oil leg"].source_url == dce.report_url("y")
    assert all(r.source_vintage == "publication time not stated" for r in records)


def test_a_missing_explicit_chrome_is_refused_with_its_path(tmp_path, monkeypatch):
    monkeypatch.setenv("VERIFY_CHROME", str(tmp_path / "no-such-chrome"))
    with pytest.raises(browser.BrowserUnavailable, match="no-such-chrome"):
        browser.chrome_binary()


def test_no_browser_is_not_checked_not_a_crash(tmp_path):
    # conftest's _no_browser refuses to start Chrome, as a runner without one would.
    records = _check(tmp_path, source=dce.LiveDce())
    assert {r.result for r in records} == {"not checked"}
    assert all("no headless browser" in r.explanation for r in records)
    # The verifier's own missing Chrome is its setup, never filed as DCE being down.
    assert all(r.explanation.startswith("verifier setup") for r in records)
    assert {r.cause for r in records} == {"verifier cannot grade"}  # #807: ours, red


class _FlakyPage:
    """``LiveDce._open_page`` stand-in: refuses the first ``refusals`` browsers, then opens."""

    def __init__(self, refusals: int, error: type[dce.SourceUnavailable] = dce.SourceUnavailable) -> None:
        self.refusals, self.error, self.calls = refusals, error, 0

    def __call__(self, live: dce.LiveDce):
        self.calls += 1
        if self.calls <= self.refusals:
            raise self.error(f"refused #{self.calls}")
        return "page"


def test_a_browser_held_at_the_challenge_gets_one_fresh_retry(monkeypatch):
    # Probe run 48030724307: the runner's first browser timed out at the challenge, a fresh one passed.
    flaky = _FlakyPage(refusals=1)
    monkeypatch.setattr(dce.LiveDce, "_open_page", lambda live: flaky(live))
    assert dce.LiveDce()._page() == "page" and flaky.calls == 2


def test_two_refused_browsers_are_source_down_with_both_reasons(monkeypatch):
    flaky = _FlakyPage(refusals=2)
    monkeypatch.setattr(dce.LiveDce, "_open_page", lambda live: flaky(live))
    with pytest.raises(dce.SourceUnavailable, match="refused #1; refused #2"):
        dce.LiveDce()._page()


def test_no_browser_is_not_retried(monkeypatch):
    flaky = _FlakyPage(refusals=5, error=dce.NoBrowser)
    monkeypatch.setattr(dce.LiveDce, "_open_page", lambda live: flaky(live))
    with pytest.raises(dce.NoBrowser):
        dce.LiveDce()._page()
    assert flaky.calls == 1


def test_an_unreadable_ecb_document_leaves_crush_legs_not_checked_but_grades_block_01(tmp_path):
    rows = _by_series(_check(tmp_path, ecb_document=b"<not-ecb/>"))
    assert {rows[s].result for s in BLOCK_01} == {"pass"}
    assert {rows[s].result for s in CRUSH} == {"not checked"}
    assert all("ECB" in rows[s].explanation for s in CRUSH)
    assert {rows[s].cause for s in CRUSH} == {"source unreadable"}
    assert {rows[s].cause for s in BLOCK_01} == {None}  # a graded number has no cause


def test_a_withheld_crush_block_has_nothing_to_verify(tmp_path):
    def withhold(html: str) -> str:
        start = html.index('<section class="block" id="block-crush"')
        end = html.index("</section>", start) + len("</section>")
        empty = ('<section class="block" id="block-crush" data-verify-stratum="7"><div class="block-head">'
                 '<h2>Crush margin</h2></div><div class="empty-state state-stale"><span class="es-label">no data'
                 "</span>legs not on one session</div></section>")
        return html[:start] + empty + html[end:]

    records = _check(tmp_path, edit=withhold)
    assert [r.series for r in records] == BLOCK_01 + ["DCE crush"]
    crush = records[-1]
    assert crush.result == "nothing to verify" and "legs not on one session" in crush.explanation


@pytest.mark.parametrize("block", ["price", "crush"])
def test_an_empty_state_nested_inside_a_block_does_not_withhold_it(tmp_path, block):
    # #785: only the block's own empty state (a direct child, blocks/_block.html.j2)
    # withholds it; one in a cash sub-panel or a leg's row leaves its legs graded.
    def nest(html: str) -> str:
        start = html.index(f'<section class="block" id="block-{block}"')
        end = html.index("</section>", start)
        cash = '<div class="cash-leg"><div class="empty-state">no cash</div></div>'
        return html[:end] + cash + html[end:]

    records = _check(tmp_path, edit=nest)
    assert [r.series for r in records] == BLOCK_01 + CRUSH
    assert {r.result for r in records} == {"pass"}


def test_a_rendered_crush_without_locators_is_not_checked(tmp_path):
    records = _check(tmp_path, edit=lambda h: h.replace('data-verify-leg="bean"', ""))
    assert records[-1].result == "not checked"
    assert "locator" in records[-1].explanation
    assert records[-1].cause == "page unreadable"


def test_records_write_and_validate(tmp_path):
    path = record.write(_check(tmp_path), tmp_path / "out", "dce")
    rows = record.read(path)
    assert len(rows) == 7 and rows[0]["publisher"] == "dce"


# -- the census ------------------------------------------------------------------

def test_the_census_registers_the_dce_check_with_a_next_morning_cap():
    (check,) = census.by_name(["dce"])
    assert (check.stratum, check.page, check.publisher) == ("2", "markets/dalian.html", "dce")
    assert check.transport == "independent document"
    assert check.retry_cap.total_seconds() == 24 * 3600
    # Its start (#778): the first edition built with the crush locator, as well as block 01's.
    assert check.reads == ("dalian/price", "dalian/crush")


def test_the_census_runs_the_dce_check_on_an_edition(tmp_path, monkeypatch):
    monkeypatch.setattr(dce_closes, "live_source", lambda: dce.SavedDce(DCE_DIR))
    monkeypatch.setattr(ecb, "fetch", lambda url=ecb.HIST_90D_URL: ECB_XML.read_bytes())
    (outcome,) = census.run(_edition(tmp_path), out=tmp_path / "records", now=NOW, label="t",
                            checks=census.by_name(["dce"]))
    assert outcome.crashed is None
    assert outcome.results == ("pass",) * 7
    assert outcome.path.name.endswith("-dce-t.jsonl")
    assert census.failed([outcome]) is False


def _manifest(listed: str | None):
    """Edit the fixture's located-block manifest: ``None`` removes it, as on an edition before #778."""
    def edit(html: str) -> str:
        start = html.index('<meta name="mirror-market-verify-blocks"')
        end = html.index(">", start) + 2
        tag = "" if listed is None else f'<meta name="mirror-market-verify-blocks" content="{listed}">\n'
        return html[:start] + tag + html[end:]
    return edit


@pytest.mark.parametrize("listed", [None, "dalian/currency dalian/price brazil/price"])
def test_an_edition_built_before_the_crush_locator_skips_the_dce_check(tmp_path, listed):
    # A page built before #777's crush locator would read as an unlocated crush (not checked, red);
    # the census skips it instead, writes nothing and stays green.
    (outcome,) = census.run(_edition(tmp_path, _manifest(listed)), out=tmp_path / "records", now=NOW,
                            label="t", checks=census.by_name(["dce"]))
    assert outcome.path is None and outcome.results == () and outcome.skipped is not None
    assert "dalian/crush" in outcome.skipped
    assert census.failed([outcome]) is False
    assert not (tmp_path / "records").exists()


# Owner 2026-12-13 (#807): DCE or the ECB answered, legibly, with no figure for
# the date or contract the page shows: our wrong date reads the same, so red.
def test_a_contract_dce_printed_no_close_for_has_no_figure(tmp_path):
    copy = _saved_copy(tmp_path, edit_rows=("dce_dayquotes_b_20261208.json", "b2705", "close", ""))
    bean = _by_series(_check(tmp_path, source=dce.SavedDce(copy)))["DCE crush bean leg"]
    assert bean.result == "not checked" and "no close for b2705" in bean.explanation
    assert bean.cause == "source has no figure"


def test_a_day_dce_printed_no_close_for_any_contract_has_no_figure(tmp_path):
    copy = _saved_copy(tmp_path)
    doc = json.loads((copy / "dce_dayquotes_b_20261207.json").read_text(encoding="utf-8"))
    for row in doc["data"]:
        row["close"] = ""
    (copy / "dce_dayquotes_b_20261207.json").write_text(json.dumps(doc, ensure_ascii=False), encoding="utf-8")
    no2 = _by_series(_check(tmp_path, source=dce.SavedDce(copy)))["DCE Soybean No.2"]
    assert no2.result == "not checked" and "no close for any contract" in no2.explanation
    assert no2.cause == "source has no figure"


def test_an_fx_date_the_ecb_fixed_no_cny_for_has_no_figure(tmp_path):
    lines = ECB_XML.read_text(encoding="utf-8").splitlines(keepends=True)
    document = "".join(line for line in lines if not line.startswith('<Cube time="2026-12-07">')).encode()
    rows = _by_series(_check(tmp_path, ecb_document=document))
    assert {rows[s].result for s in CRUSH} == {"not checked"}
    assert {rows[s].cause for s in CRUSH} == {"source has no figure"}
