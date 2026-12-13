"""AL11 #651: stratum 1, the weekly human CME sitting (spec #639).

Seam: ``verify.cme_sitting`` — a built CBOT edition and the values a person
typed off the CME Daily Bulletin (Final) in, records out; and its CLI. The
fixture page is the 2026-12-08 08:45 UTC CBOT edition (blocks 04 and 03 with
the AL7 locators): crush legs and the Gulf board leg on session 2026-12-07,
the AMS 3511 cash panel's board closes on 2026-12-03.

The typed values are worked by hand from the verifier's published unit
definitions, independently of the code: ZSF27 1254.75 ¢/bu x 36.74371 bu/MT
/ 100 = 461.04 USD/MT (shown $461.0); ZLF27 57.37 ¢/lb x 2,204.62262 lb/MT /
100 = 1,264.79 (shown $1,264.8); ZMF27 353.4 USD/st / 0.90718474 = 389.56
(shown $389.6). One tick: 0.25 ¢/bu = 0.0919 USD/MT, 0.01 ¢/lb = 0.2205,
0.1 USD/st = 0.1102: each more than the 0.05 USD/MT a 1 dp display hides.
"""

from __future__ import annotations

import json
from datetime import datetime, timezone
from pathlib import Path

import pytest

from verify import cme_sitting, record, tolerances

VERIFY = Path(__file__).parent / "fixtures" / "verify"
PAGE = (VERIFY / "cbot_edition.html").read_text(encoding="utf-8")
# Tue 2026-12-08 is T+1 of the Mon 2026-12-07 session; the Final is out after 10:00 CT (16:00 UTC).
NOW = datetime(2026, 12, 8, 17, 0, tzinfo=timezone.utc)
SETTLED = {"ZSF27": "1254.75", "ZLF27": "57.37", "ZMF27": "353.4"}


def _page(*swaps: tuple[str, str]) -> bytes:
    html = PAGE
    for old, new in swaps:
        assert old in html, old
        html = html.replace(old, new)
    return html.encode("utf-8")


def _answers(values: dict[str, str]):
    """An ``ask`` that answers each prompt by the contract it names, and records what was asked."""
    asked: list[str] = []

    def ask(prompt: str) -> str:
        contract = prompt.split()[0]
        asked.append(contract)
        return values[contract]

    ask.asked = asked  # type: ignore[attr-defined]
    return ask


def _sit(values: dict[str, str], *, raw: bytes | None = None, now: datetime = NOW,
         session: str | None = None) -> list[record.Record]:
    return cme_sitting.sit(raw if raw is not None else _page(), ask=_answers(values), initials="PB", now=now,
                           session=session, tolerances_path=tolerances.DEFAULT_PATH)


def _by(records: list[record.Record]) -> dict[tuple[str, str | None], record.Record]:
    out = {(r.series, r.contract_or_window): r for r in records}
    assert len(out) == len(records)
    return out


# ---------------------------------------------------------------------------
# Grading: 0 ticks plus display and conversion rounding, never widened
# ---------------------------------------------------------------------------
def test_typed_values_equal_to_the_displayed_closes_pass():
    records = _sit(SETTLED)
    by = _by(records)
    assert set(by) == {
        ("CBOT crush bean leg", "ZSF27"), ("CBOT crush oil leg", "ZLF27"), ("CBOT crush meal leg", "ZMF27"),
        ("CBOT basis board leg", "ZSF27"),
    }
    for r in records:
        assert (r.result, r.material, r.disposition) == ("pass", False, None), r
        assert (r.stratum, r.tier, r.kind, r.event_class) == ("1", "1", "exact", "ordinary")
        assert r.verifier == "human (PB)" and r.publisher == "cme_bulletin"
        assert r.observation_date == "2026-12-07" and r.page == "markets/cbot.html"
        assert r.displayed_unit == "USD/MT" and r.transport == "independent document"
        assert r.source_url is None  # read by a person in a browser: the verifier names no CME address
        assert "publication time unknown" in r.source_vintage
    bean = by[("CBOT crush bean leg", "ZSF27")]
    assert (bean.displayed_value, bean.source_value, bean.source_unit) == ("$461.0", 1254.75, "¢/bu")
    assert bean.delta_usd_mt == pytest.approx(461.0 - 461.0417, abs=1e-3)
    assert bean.delta_native == pytest.approx((461.0 - 461.0417) / 0.091859, abs=1e-3)  # ticks
    assert by[("CBOT crush oil leg", "ZLF27")].source_unit == "¢/lb"
    assert by[("CBOT crush meal leg", "ZMF27")].source_unit == "USD/st"
    assert all(r.threshold == {"bean": 0.5, "oil": 1.5, "meal": 0.5}[r.series.split()[2] if "crush" in r.series
                                                                       else "bean"] for r in records)


def test_one_contract_is_asked_once_and_grades_every_close_that_shows_it():
    ask = _answers(SETTLED)
    cme_sitting.sit(_page(), ask=ask, initials="PB", now=NOW, session=None, tolerances_path=tolerances.DEFAULT_PATH)
    assert ask.asked == ["ZSF27", "ZLF27", "ZMF27"]  # type: ignore[attr-defined]


def test_a_one_tick_difference_is_a_listed_discrepancy_graded_against_the_thresholds():
    records = _sit({"ZSF27": "1255.00", "ZLF27": "57.38", "ZMF27": "353.5"})
    for r in records:
        assert (r.result, r.material, r.disposition) == ("discrepancy", False, "unexplained"), r
        assert "within the economic threshold" in r.explanation
    by = _by(records)
    # Worked by hand: 1255.00 ¢/bu = 461.1336, 57.38 ¢/lb = 1265.0125, 353.5 USD/st = 389.6670 USD/MT.
    for key, delta_usd, tick_usd in ((("CBOT crush bean leg", "ZSF27"), 461.0 - 461.1336, 0.091859),
                                     (("CBOT crush oil leg", "ZLF27"), 1264.8 - 1265.0125, 0.220462),
                                     (("CBOT crush meal leg", "ZMF27"), 389.6 - 389.6670, 0.110231)):
        assert by[key].delta_usd_mt == pytest.approx(delta_usd, abs=2e-4)
        assert by[key].delta_native == pytest.approx(delta_usd / tick_usd, abs=2e-3)  # in ticks


def test_a_difference_above_the_oil_threshold_is_material():
    oil = _by(_sit({**SETTLED, "ZLF27": "57.50"}))[("CBOT crush oil leg", "ZLF27")]
    assert (oil.result, oil.material, oil.disposition) == ("discrepancy", True, "unexplained")
    assert oil.delta_usd_mt == pytest.approx(1264.8 - 1267.6580, abs=1e-3)
    assert "above the economic threshold" in oil.explanation


def test_the_tolerance_is_zero_ticks_plus_display_and_conversion_rounding_and_is_stamped():
    bean = _by(_sit(SETTLED))[("CBOT crush bean leg", "ZSF27")]
    assert bean.tolerance.startswith("±0.55")  # 0.05 USD/MT of display = 0.544 ticks, + 0.0009 USD/MT residue
    assert "0 ticks" in bean.tolerance and "display and conversion rounding" in bean.tolerance
    assert bean.tolerance_version == tolerances.load().stamp


@pytest.mark.parametrize("typed, value", [("1254'6", 1254.75), ("1254'0", 1254.0), ("1,254.50", 1254.5)])
def test_soybeans_take_the_bulletins_eighths_or_decimal_cents(typed, value):
    bean = _by(_sit({**SETTLED, "ZSF27": typed}))[("CBOT crush bean leg", "ZSF27")]
    assert bean.source_value == value


def test_an_off_tick_or_unreadable_value_is_asked_again_never_rounded():
    answers = iter(["1254.8", "1254'3", "abc", "", "1254.75", "57.37", "353.4"])
    prompts: list[str] = []

    def ask(prompt: str) -> str:
        prompts.append(prompt)
        return next(answers)

    records = cme_sitting.sit(_page(), ask=ask, initials="PB", now=NOW, session=None,
                              tolerances_path=tolerances.DEFAULT_PATH)
    assert [p.split()[0] for p in prompts] == ["ZSF27"] * 5 + ["ZLF27", "ZMF27"]
    assert all(r.result == "pass" for r in records)


def test_a_skipped_contract_is_not_checked_with_its_reason():
    records = _sit({**SETTLED, "ZMF27": "skip bulletin page would not load"})
    meal = _by(records)[("CBOT crush meal leg", "ZMF27")]
    assert (meal.result, meal.source_value, meal.delta_usd_mt) == ("not checked", None, None)
    assert meal.explanation == "not read at the sitting: bulletin page would not load"
    assert meal.cause == "human step not run"  # #807: a person's skip, never the source's outage


# ---------------------------------------------------------------------------
# Pre-final captures (#627)
# ---------------------------------------------------------------------------
def test_an_edition_built_before_the_627_merge_is_a_pre_final_capture_never_a_pass():
    raw = _page(("2026-12-08T08:45:10.291623+00:00", "2026-11-26T11:49:01+00:00"))
    records = _sit(SETTLED, raw=raw)
    assert records
    for r in records:
        assert r.event_class == "pre_final_capture"
        assert (r.result, r.material, r.disposition) == ("discrepancy", False, "explained"), r
        assert "pre-final capture, cause ours" in r.explanation and "#627" in r.explanation


def test_an_edition_built_at_the_627_merge_grades_ordinarily():
    raw = _page(("2026-12-08T08:45:10.291623+00:00", "2026-11-26T11:49:02+00:00"))
    assert {r.event_class for r in _sit(SETTLED, raw=raw)} == {"ordinary"}


def test_a_pre_final_capture_off_by_more_than_the_threshold_is_material_and_explained():
    raw = _page(("2026-12-08T08:45:10.291623+00:00", "2026-11-20T19:30:00+00:00"))
    oil = _by(_sit({**SETTLED, "ZLF27": "57.50"}, raw=raw))[("CBOT crush oil leg", "ZLF27")]
    assert (oil.result, oil.material, oil.disposition, oil.event_class) == (
        "discrepancy", True, "explained", "pre_final_capture")


# ---------------------------------------------------------------------------
# One session per sitting, and only after its Final
# ---------------------------------------------------------------------------
def test_the_sitting_reads_the_newest_session_and_names_the_others_without_a_record():
    sitting = cme_sitting.prepare(_page(), session=None)
    assert sitting.session == "2026-12-07"
    assert sitting.contracts == ("ZSF27", "ZLF27", "ZMF27")
    assert {c.session for c in sitting.elsewhere} == {"2026-12-03"}
    assert {c.contract for c in sitting.elsewhere} == {"ZLZ26", "ZLF27", "ZMZ26", "ZMF27"}


def test_a_sitting_on_the_cash_panels_session_grades_its_board_closes_once_each():
    later = datetime(2026, 12, 4, 17, 0, tzinfo=timezone.utc)
    records = _sit({"ZLZ26": "59.77", "ZLF27": "59.95", "ZMZ26": "358.0", "ZMF27": "352.9"},
                   session="2026-12-03", now=later)
    assert {(r.series, r.contract_or_window) for r in records} == {
        ("CBOT cash panel board close", c) for c in ("ZLZ26", "ZLF27", "ZMZ26", "ZMF27")}
    assert all(r.observation_date == "2026-12-03" for r in records)


def test_a_session_the_page_does_not_show_is_refused():
    with pytest.raises(cme_sitting.SetupError, match="shows no named close for session 2026-12-05"):
        cme_sitting.prepare(_page(), session="2026-12-05")


def test_no_sitting_before_the_final_bulletin_is_out():
    # 2026-12-08 15:59 UTC is 09:59 CT on T+1: the Final is not out until 10:00 CT.
    with pytest.raises(cme_sitting.SetupError, match="Final"):
        _sit(SETTLED, now=datetime(2026, 12, 8, 15, 59, tzinfo=timezone.utc))


def test_a_friday_session_is_final_on_monday():
    assert cme_sitting.final_after("2026-12-04") == datetime(2026, 12, 7, 16, 0, tzinfo=timezone.utc)


# ---------------------------------------------------------------------------
# Reading the page
# ---------------------------------------------------------------------------
def test_a_withheld_basis_block_asks_nothing_for_it():
    start = PAGE.index('<section class="block" data-verify-stratum="5" id="block-basis">')
    end = PAGE.index("</section>", start) + len("</section>")
    withheld = ('<section id="block-basis" data-verify-stratum="5"><div class="empty-state"><span class="es-label">no data</span>none</div>'
                "</section>")
    records = _sit(SETTLED, raw=_page((PAGE[start:end], withheld)))
    assert ("CBOT basis board leg", "ZSF27") not in _by(records)
    assert all(r.result == "pass" for r in records)


def test_an_unreadable_block_is_not_checked_with_the_reason():
    raw = _page(("all observed 2026-12-07", "observed sometime"))
    records = _sit(SETTLED, raw=raw)
    unread = [r for r in records if r.result == "not checked"]
    assert [r.series for r in unread] == ["CBOT crush legs"]
    assert "page could not be read" in unread[0].explanation
    assert unread[0].cause == "page unreadable"


def test_the_page_states_no_edition_so_nothing_is_graded():
    raw = _page(('name="mirror-market-generated-at"', 'name="x"'))
    with pytest.raises(cme_sitting.SetupError, match="edition"):
        cme_sitting.prepare(raw, session=None)


# ---------------------------------------------------------------------------
# The CLI: one command, a prompt per contract, the grade table
# ---------------------------------------------------------------------------
def _edition(tmp_path: Path, raw: bytes | None = None) -> Path:
    edition = tmp_path / "edition"
    (edition / "markets").mkdir(parents=True)
    (edition / "markets" / "cbot.html").write_bytes(raw if raw is not None else _page())
    return edition


def test_the_cli_writes_one_record_file_and_prints_every_delta(tmp_path, capsys):
    out = tmp_path / "records"
    code = cme_sitting.main(["--initials", "PB", "--edition", str(_edition(tmp_path)), "--out", str(out)],
                            now=NOW, ask=_answers({**SETTLED, "ZLF27": "57.38"}))
    assert code == 0
    (path,) = list(out.rglob("*.jsonl"))
    assert path.parent.name == "2026-12-08" and path.name.endswith("-cme-sitting.jsonl")
    rows = record.read(path)
    assert len(rows) == 4 and {row["verifier"] for row in rows} == {"human (PB)"}
    printed = capsys.readouterr().out
    for row in rows:
        assert row["contract_or_window"] in printed
    assert "discrepancy" in printed and f"{rows[1]['delta_usd_mt']:+.4f}" in printed
    assert "reviewed PR" in printed


def test_the_dry_run_lists_the_contracts_it_would_ask_for_and_writes_nothing(tmp_path, capsys):
    out = tmp_path / "records"

    def never(prompt: str) -> str:
        raise AssertionError("a dry run asks nothing")

    code = cme_sitting.main(["--dry-run", "--edition", str(_edition(tmp_path)), "--out", str(out)],
                            now=NOW, ask=never)
    assert code == 0 and not out.exists()
    printed = capsys.readouterr().out
    for contract in ("ZSF27", "ZLF27", "ZMF27"):
        assert contract in printed
    assert "2026-12-07" in printed and "not in this sitting" in printed and "2026-12-03" in printed


def test_an_interrupted_sitting_writes_nothing(tmp_path):
    out = tmp_path / "records"

    def eof(prompt: str) -> str:
        raise EOFError

    code = cme_sitting.main(["--initials", "PB", "--edition", str(_edition(tmp_path)), "--out", str(out)],
                            now=NOW, ask=eof)
    assert code == 2 and not out.exists()


def test_initials_are_required_to_sit(tmp_path):
    with pytest.raises(SystemExit):
        cme_sitting.main(["--edition", str(_edition(tmp_path))], now=NOW, ask=_answers(SETTLED))


def test_the_cli_reads_the_published_page_by_default(tmp_path):
    seen: list[str] = []

    def fetch(url: str) -> bytes:
        seen.append(url)
        return _page()

    code = cme_sitting.main(["--dry-run"], now=NOW, ask=_answers(SETTLED), fetch=fetch)
    assert code == 0 and seen == [cme_sitting.DEFAULT_PAGE_URL]
    assert seen[0].startswith("https://philipbergman6-glitch.github.io/")


def test_the_records_validate_and_round_trip(tmp_path):
    path = record.write(_sit(SETTLED), tmp_path, "x")
    assert all(json.loads(line)["stratum"] == "1" for line in path.read_text().splitlines())


def test_a_stratum_one_record_must_be_a_persons():
    from dataclasses import replace

    one = _sit(SETTLED)[0]
    with pytest.raises(record.RecordError, match="human"):
        record.committed(replace(one, verifier="verify/ams.py@0123456789abcdef"))


def test_a_board_cell_the_aid_cannot_read_is_not_checked_never_dropped():
    raw = _page(("ZMZ26 $394.6", "ZMZ26 394.6 USD/MT"))
    sitting = cme_sitting.prepare(raw, session=None)
    assert [series for series, _ in sitting.unread] == ["CBOT cash panel board close"]
    assert "ZMZ26 394.6 USD/MT" in sitting.unread[0][1]


def test_a_basis_block_with_numbers_but_no_board_leg_locator_is_not_checked():
    raw = _page(('data-verify-figure="board-leg"', 'data-x="board-leg"'))
    sitting = cme_sitting.prepare(raw, session=None)
    assert [series for series, _ in sitting.unread] == ["CBOT basis board leg"]


def test_a_page_with_no_named_close_names_no_bulletin_session():
    start = PAGE.index('<section class="block" data-verify-stratum="7" id="block-crush">')
    end = PAGE.index("</section>", start) + len("</section>")
    basis = PAGE.index('<section class="block" data-verify-stratum="5" id="block-basis">')
    basis_end = PAGE.index("</section>", basis) + len("</section>")
    raw = _page((PAGE[start:end], '<section id="block-crush" data-verify-stratum="7"></section>'),
                (PAGE[basis:basis_end], '<section id="block-basis" data-verify-stratum="5">'
                                        '<div class="empty-state"><span class="es-label">no data</span>none</div></section>'))
    (only,) = _sit({}, raw=raw)
    assert only.result == "nothing to verify"
    assert "None" not in only.source_identity and only.source_vintage is None
