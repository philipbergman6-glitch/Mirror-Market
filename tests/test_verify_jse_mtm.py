"""AL10 #650: stratum 10, the displayed SAFEX soybean JSE MTM vs the JSE's dated MTM file.

Re-scoped by the owner on 2026-12-08: since #706 the South Africa price block
shows the JSE's own mark-to-market (Layer 18b), so the stratum grades that
number against the JSE's dated archive file ``AGR<MMDD>.xls`` for the
displayed session, never against Grain SA's last-traded table.

Seam: ``verify.jse_mtm.main`` over a saved edition, with the JSE archive
(``verify.jse_mtm.fetch``) and the ECB document (``verify.ecb.fetch``) as the
network boundary. The saved documents are the JSE's own files as served on
2026-12-08. Expected values read off them by hand, section ``SOYA BEANS
FUTURE``, column MTM (open interest in brackets):

* AGR1207.xls, header "DOMESTIC FUTURES PRICES 07-Dec-2026": Dec-2026 9354
  (989), Jan-2027 9439 (46), Mar-2027 9387 (5505), May-2027 9073 (2029),
  Jul-2027 9200 (62), Sep-2027 9251 (22). Headline = Mar-2027.
* AGR1204.xls, header "... 04-Dec-2026": Mar-2027 9460 (5728).
* No file for 2026-12-06 (a Sunday): the archive answers its "Downloadable
  Files" HTML page with HTTP 200.

ECB 2026-12-07: USD 1.0865, ZAR 18.9007 per EUR, so 1 ZAR = 0.0574846 USD.
"""

from __future__ import annotations

from datetime import date, datetime, timezone
from pathlib import Path

import pytest

from verify import ecb, jse_mtm, record

FIXTURES = Path(__file__).parent / "fixtures" / "verify"
AGR1207 = FIXTURES / "jse_mtm_AGR1207_2026-12-07.xls"
AGR1204 = FIXTURES / "jse_mtm_AGR1204_2026-12-04.xls"
NO_FILE = FIXTURES / "jse_mtm_archive_no_file.html"
ECB_XML = FIXTURES / "ecb_eurofxref_2026-12-01_07.xml"
# Tuesday 2026-12-08 12:00 UTC: the 12-07 file is out, the 12-08 one is not due.
NOW = datetime(2026, 12, 8, 12, 0, 0, tzinfo=timezone.utc)
USD_PER_ZAR = 1.0865 / 18.9007


def _url(day: date) -> str:
    return jse_mtm.archive_url(day)


@pytest.fixture
def served(monkeypatch):
    """Serve the saved JSE files (any other day: the archive's no-file page) and the ECB XML."""
    asked: list[str] = []
    documents: dict[str, Path] = {
        _url(date(2026, 12, 7)): AGR1207,
        _url(date(2026, 12, 4)): AGR1204,
    }

    def fetch(url: str) -> bytes:
        asked.append(url)
        return documents.get(url, NO_FILE).read_bytes()

    monkeypatch.setattr(jse_mtm, "fetch", fetch)
    monkeypatch.setattr(ecb, "fetch", lambda url=ecb.HIST_90D_URL: ECB_XML.read_bytes())
    return documents, asked


def _edition(tmp_path: Path, *replacements: tuple[str, str]) -> Path:
    edition = tmp_path / "edition"
    (edition / "markets").mkdir(parents=True, exist_ok=True)
    html = (FIXTURES / "south_africa_edition.html").read_text(encoding="utf-8")
    for old, new in replacements:
        assert old in html, old
        html = html.replace(old, new, 1)
    (edition / "markets" / "south_africa.html").write_text(html, encoding="utf-8")
    return edition


def _run(tmp_path: Path, edition: Path, *, now: datetime = NOW) -> tuple[int, list[dict]]:
    out = tmp_path / "records"
    code = jse_mtm.main(["--edition", str(edition), "--out", str(out)], now=now)
    rows = [row for path in sorted(out.rglob("*.jsonl")) for row in record.read(path)]
    return code, rows


# ---------------------------------------------------------------------------
# Pass
# ---------------------------------------------------------------------------
def test_the_displayed_headline_mtm_matching_the_dated_file_passes_with_every_field_stated(tmp_path, served):
    code, rows = _run(tmp_path, _edition(tmp_path))
    assert code == 0
    (row,) = rows  # the sunflower card is not stratum 10: no record
    assert row["result"] == "pass" and row["material"] is False and row["disposition"] is None
    assert (row["stratum"], row["series"], row["page"]) == ("10", "SAFEX soybean (JSE MTM)", "markets/south_africa.html")
    assert (row["displayed_value"], row["displayed_unit"]) == ("9,387.00", "ZAR/MT")
    assert row["observation_date"] == "2026-12-07"
    assert row["contract_or_window"].startswith("MAR27")
    assert row["source_value"] == 9387.0 and row["source_unit"] == "ZAR/MT"
    assert row["delta_native"] == 0 and row["delta_usd_mt"] == 0
    assert row["source_url"] == _url(date(2026, 12, 7))
    assert "AGR1207.xls" in row["source_url"]
    assert row["transport"] == "independent document"
    assert row["publisher"] == "jse_mtm"
    assert (row["tier"], row["kind"], row["threshold"]) == ("1", "exact", 0.5)
    assert row["fx_date"] == "2026-12-07"
    assert row["site_edition"] == "2026-12-08T03:12:40+00:00"
    assert "settlement" not in " ".join(str(v) for v in row.values()).lower()


# ---------------------------------------------------------------------------
# Identity: contract (the headline month), date, label
# ---------------------------------------------------------------------------
def test_a_card_showing_another_month_than_the_headline_is_a_contract_mismatch_metadata_fail(tmp_path, served):
    # DEC26's own 12-07 MTM, under DEC26: the value is right for its month, but
    # MAR27 (open interest 5505) is the session's headline, not DEC26 (989).
    code, rows = _run(tmp_path, _edition(tmp_path, ("contract MAR27", "contract DEC26"),
                                         ("9,387.00 ZAR/MT", "9,354.00 ZAR/MT")))
    assert code == 0
    (row,) = rows
    assert row["result"] == "metadata fail" and row["material"] is True and row["disposition"] == "unexplained"
    assert row["explanation"].startswith("contract mismatch")
    assert "MAR27 (open interest 5505, MTM 9387)" in row["explanation"]
    assert "DEC26 (open interest 989, MTM 9354)" in row["explanation"]
    assert row["contract_or_window"].startswith("DEC26")
    assert row["source_value"] == 9387.0 and row["delta_native"] == -33.0


def test_a_card_naming_no_contract_is_a_metadata_fail(tmp_path, served):
    _, rows = _run(tmp_path, _edition(tmp_path, ('<div class="mc-delta muted">contract MAR27</div>', "")))
    (row,) = rows
    assert row["result"] == "metadata fail" and row["explanation"].startswith("contract not identified")
    assert row["contract_or_window"] == "none displayed"


def test_a_value_matching_another_months_mark_is_a_wrong_contract_metadata_fail(tmp_path, served):
    _, rows = _run(tmp_path, _edition(tmp_path, ("9,387.00 ZAR/MT", "9,073.00 ZAR/MT")))
    (row,) = rows
    assert row["result"] == "metadata fail" and row["explanation"].startswith("wrong contract")
    assert "MAY27 MTM 9073" in row["explanation"]


def test_the_previous_sessions_mark_re_stamped_with_the_session_date_is_a_wrong_date_metadata_fail(tmp_path, served):
    # 9,460 is MAR27's 12-04 MTM; the page dates it 12-07, whose MTM is 9,387.
    _, rows = _run(tmp_path, _edition(tmp_path, ("9,387.00 ZAR/MT", "9,460.00 ZAR/MT")))
    (row,) = rows
    assert row["result"] == "metadata fail" and row["material"] is True
    assert row["explanation"].startswith("wrong date")
    assert "2026-12-04 MTM (9460)" in row["explanation"] and "re-stamped 2026-12-07" in row["explanation"]
    assert row["source_value"] == 9387.0 and row["delta_native"] == 73.0


def test_a_carried_forward_mark_re_stamped_with_todays_date_is_a_metadata_fail_once_the_file_is_overdue(
    tmp_path, served,
):
    # The page dates the 12-07 mark 2026-12-08; the JSE posted no 12-08 file.
    # Overdue at 17:00 Johannesburg (15:00 UTC) on 12-08 plus 24 h = 12-09 15:00 UTC.
    edition = _edition(tmp_path, ("as of 2026-12-07", "as of 2026-12-08"))
    _, rows = _run(tmp_path, edition, now=datetime(2026, 12, 9, 15, 1, tzinfo=timezone.utc))
    (row,) = rows
    assert row["result"] == "metadata fail" and row["material"] is True
    assert row["explanation"].startswith("wrong date: the JSE posted no file for 2026-12-08")
    assert "2026-12-07 MTM of MAR27 (9387)" in row["explanation"]
    assert row["source_url"] == _url(date(2026, 12, 7)) and row["source_value"] == 9387.0
    assert row["delta_native"] == 0


def test_a_session_file_not_yet_due_is_not_yet_published(tmp_path, served):
    edition = _edition(tmp_path, ("as of 2026-12-07", "as of 2026-12-08"))
    code, rows = _run(tmp_path, edition, now=datetime(2026, 12, 9, 14, 59, tzinfo=timezone.utc))
    (row,) = rows
    assert code == 0
    assert row["result"] == "not yet published"
    assert "overdue at 2026-12-09T15:00Z" in row["explanation"]


def test_an_overdue_file_that_never_came_is_flagged_stale_never_pending_forever(tmp_path, served):
    edition = _edition(tmp_path, ("as of 2026-12-07", "as of 2026-12-08"), ("9,387.00 ZAR/MT", "9,999.00 ZAR/MT"))
    code, rows = _run(tmp_path, edition, now=datetime(2026, 12, 20, 9, 0, tzinfo=timezone.utc))
    (row,) = rows
    assert code == 1
    assert row["result"] == "not checked" and row["explanation"].startswith("source stale, or no session")
    assert row["cause"] == "source stale"  # #807


def test_a_block_not_labelled_jse_mtm_is_a_label_metadata_fail(tmp_path, served):
    # The Grain SA fallback (Layer 18) would render "board · last traded": not the number this stratum verifies.
    _, rows = _run(tmp_path, _edition(tmp_path, ("board · JSE MTM", "board · last traded")))
    (row,) = rows
    assert row["result"] == "metadata fail" and row["explanation"].startswith("label")
    assert "'board · last traded'" in row["explanation"]


def test_a_block_calling_the_mark_a_settlement_is_a_label_metadata_fail(tmp_path, served):
    _, rows = _run(tmp_path, _edition(tmp_path, ("board · JSE MTM", "board · JSE MTM settlement")))
    (row,) = rows
    assert row["result"] == "metadata fail" and row["explanation"].startswith("label")


# ---------------------------------------------------------------------------
# Grading: exact, materiality sized by the verifier's own ECB ZAR cross
# ---------------------------------------------------------------------------
def test_one_rand_off_is_an_immaterial_discrepancy(tmp_path, served):
    _, rows = _run(tmp_path, _edition(tmp_path, ("9,387.00 ZAR/MT", "9,388.00 ZAR/MT")))
    (row,) = rows
    assert row["result"] == "discrepancy" and row["material"] is False and row["disposition"] == "unexplained"
    assert row["delta_native"] == 1.0
    assert row["delta_usd_mt"] == pytest.approx(USD_PER_ZAR, abs=1e-4)
    assert "within the economic threshold" in row["explanation"]


def test_ten_rand_off_is_material_above_half_a_dollar(tmp_path, served):
    _, rows = _run(tmp_path, _edition(tmp_path, ("9,387.00 ZAR/MT", "9,397.00 ZAR/MT")))
    (row,) = rows
    # 10 ZAR × 0.0574846 USD/ZAR = 0.575 USD/MT > 0.5.
    assert row["result"] == "discrepancy" and row["material"] is True
    assert row["delta_usd_mt"] == pytest.approx(0.5748, abs=1e-4)
    assert "above the economic threshold" in row["explanation"]


def test_a_hundredth_of_a_rand_is_outside_the_display_rounding(tmp_path, served):
    _, rows = _run(tmp_path, _edition(tmp_path, ("9,387.00 ZAR/MT", "9,387.01 ZAR/MT")))
    assert rows[0]["result"] == "discrepancy"


def test_without_an_ecb_rate_a_pass_stands_and_a_discrepancy_is_not_checked(tmp_path, served, monkeypatch):
    def down(url=ecb.HIST_90D_URL):
        raise ecb.SourceUnavailable("ECB down")

    monkeypatch.setattr(ecb, "fetch", down)
    _, (row,) = _run(tmp_path, _edition(tmp_path))
    assert row["result"] == "pass" and row["delta_usd_mt"] is None and "not struck" in row["conversion"]
    code, rows = _run(tmp_path / "b", _edition(tmp_path / "b", ("9,387.00 ZAR/MT", "9,397.00 ZAR/MT")))
    assert code == 1 and rows[0]["result"] == "not checked" and "ECB down" in rows[0]["explanation"]
    assert rows[0]["cause"] == "source down"  # #807: the ECB, the cross's publisher, was down


# ---------------------------------------------------------------------------
# The source: down, mis-dated, unreadable
# ---------------------------------------------------------------------------
def test_a_source_down_is_not_checked(tmp_path, served, monkeypatch):
    def down(url: str) -> bytes:
        raise jse_mtm.SourceUnavailable(f"{url}: timed out")

    monkeypatch.setattr(jse_mtm, "fetch", down)
    code, (row,) = _run(tmp_path, _edition(tmp_path))
    assert code == 1 and row["result"] == "not checked" and row["explanation"].startswith("source down")
    assert row["cause"] == "source down"  # #807


def test_an_archive_file_naming_another_session_is_not_checked(tmp_path, served):
    # 33 archive files carry another day's header (LAYERS.md 18b): never graded as the displayed day.
    documents, _ = served
    documents[_url(date(2026, 12, 7))] = AGR1204
    code, (row,) = _run(tmp_path, _edition(tmp_path))
    assert code == 1 and row["result"] == "not checked"
    assert "names session 2026-12-04" in row["explanation"]
    assert row["cause"] == "source unreadable"  # #807


def test_an_answer_that_is_neither_a_file_nor_the_no_file_page_is_not_checked(tmp_path, served):
    documents, _ = served
    documents[_url(date(2026, 12, 7))] = FIXTURES / "ecb_eurofxref_2026-12-01_07.xml"
    _, (row,) = _run(tmp_path, _edition(tmp_path))
    assert row["result"] == "not checked" and row["explanation"].startswith("source unreadable")
    assert row["cause"] == "source unreadable"  # #807


def test_the_parser_reads_the_domestic_section_never_the_cbot_referenced_contracts():
    parsed = jse_mtm.parse(AGR1207.read_bytes())
    assert isinstance(parsed, jse_mtm.MtmFile)
    assert parsed.session == date(2026, 12, 7) and parsed.section == "SOYA BEANS FUTURE"
    assert {code: m.mtm for code, m in parsed.months.items()} == {
        "DEC26": 9354.0, "JAN27": 9439.0, "MAR27": 9387.0, "MAY27": 9073.0, "JUL27": 9200.0, "SEP27": 9251.0,
    }
    assert parsed.headline is not None and parsed.headline.code == "MAR27" and parsed.headline.open_interest == 5505
    assert isinstance(jse_mtm.parse(NO_FILE.read_bytes()), jse_mtm.NoFile)


# ---------------------------------------------------------------------------
# The page
# ---------------------------------------------------------------------------
def test_an_unreadable_soybean_card_is_not_checked_with_its_reason(tmp_path, served):
    _, (row,) = _run(tmp_path, _edition(tmp_path, ("as of 2026-12-07", "as of 2026-12-07 as of 2026-12-04")))
    assert row["result"] == "not checked" and "2 'as of' dates" in row["explanation"]
    assert row["cause"] == "page unreadable"  # #807


def test_a_contract_roll_on_the_session_is_stated_in_the_event_class(tmp_path, served):
    caption = '<div class="caption">session move withheld: contract rolled DEC26 → MAR27 on 2026-12-07 — no like-for-like change</div>'
    _, (row,) = _run(tmp_path, _edition(tmp_path, ('<div class="caption">as of 2026-12-07</div>',
                                                   caption + '<div class="caption">as of 2026-12-07</div>')))
    assert row["result"] == "pass" and row["event_class"] == "contract_roll"


@pytest.mark.network
def test_live_archive_file_parses():  # pragma: no cover — opt-in, RUN_NETWORK_TESTS=1
    parsed = jse_mtm.parse(jse_mtm.fetch(jse_mtm.archive_url(date(2026, 12, 7))))
    assert isinstance(parsed, jse_mtm.MtmFile) and parsed.months["MAR27"].mtm == 9387.0


def test_a_card_calling_the_mark_a_settlement_is_a_label_metadata_fail(tmp_path, served):
    _, (row,) = _run(tmp_path, _edition(tmp_path, ("contract MAR27", "contract MAR27 · settlement")))
    assert row["result"] == "metadata fail" and "calls the JSE's mark a settlement" in row["explanation"]


def test_a_re_stamped_mark_under_a_rolled_headline_names_both_the_contract_and_the_date(tmp_path, served):
    # The card shows MAY27 (not the headline) at 9,127: MAY27's 12-04 mark, not its 12-07 one (9,073).
    edition = _edition(tmp_path, ("contract MAR27", "contract MAY27"), ("9,387.00 ZAR/MT", "9,127.00 ZAR/MT"))
    _, (row,) = _run(tmp_path, edition)
    assert row["result"] == "metadata fail" and row["explanation"].startswith("contract mismatch")
    assert "the 2026-12-04 MTM of MAY27, a carried-forward mark re-stamped 2026-12-07" in row["explanation"]


def test_a_file_that_states_no_open_interest_has_no_figure(tmp_path, served, monkeypatch):
    # Owner 2026-12-13 (#807): the JSE answered, legibly, with no headline month
    # to grade the displayed one against: ours to look at, so red.
    monkeypatch.setattr(jse_mtm, "_open_interest", lambda cell, where: None)
    code, (row,) = _run(tmp_path, _edition(tmp_path))
    assert row["result"] == "not checked" and "states no open interest" in row["explanation"]
    assert row["cause"] == "source has no figure"
    assert code == 1
