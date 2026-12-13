"""AL6 #645: stratum 4, the MAGyP official FOB legs vs MAGyP's DINEM circular.

Seam: ``verify.magyp.main`` (and ``check``) over a saved edition, with the
DINEM documents as the network boundary (``verify.dinem.fetch``). The saved
documents are DINEM's own pages as served on 2026-12-08: the index of the
nine newest circulars, circular 2115 of 07/12/2026 and circular 2114 of
04/12/2026. The expected values are read off those documents by hand:
circular 2115 prints soybeans granel 485 for Dic/2026–Abr/2027 and 439 for
May–Nov/2027, the bagged line 505, soybean oil granel 1147 (Dic–Ene), meal
pellets 394 (Dic–Ene), crude sunflower oil granel 1307 (Dic/2026);
circular 2114 prints soybeans granel 488 for Dic/2026–Abr/2027.
"""

from __future__ import annotations

import re
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pytest

from verify import dinem, magyp, record

FIXTURES = Path(__file__).parent / "fixtures" / "verify"
INDEX = FIXTURES / "dinem_index_2026-12-07.html"
C2115 = FIXTURES / "dinem_circular_2115_2026-12-07.html"
C2114 = FIXTURES / "dinem_circular_2114_2026-12-04.html"
SHELL = FIXTURES / "dinem_circular_unposted_shell.html"
NOW = datetime(2026, 12, 8, 12, 0, 0, tzinfo=timezone.utc)

SAVED = {
    dinem.INDEX_URL: INDEX,
    dinem.circular_url("20261207", 2115, 227, 1): C2115,
    dinem.circular_url("20261204", 2114, 226, 1): C2114,
}


@pytest.fixture
def served(monkeypatch):
    """Serve the saved DINEM documents; record every URL asked for."""
    asked: list[str] = []
    documents = dict(SAVED)

    def fetch(url: str) -> bytes:
        asked.append(url)
        if url not in documents:
            raise dinem.SourceUnavailable(f"no saved copy of {url}")
        return documents[url].read_bytes()

    monkeypatch.setattr(dinem, "fetch", fetch)
    return documents, asked


def _edition(tmp_path: Path, *replacements: tuple[str, str]) -> Path:
    edition = tmp_path / "edition"
    (edition / "markets").mkdir(parents=True, exist_ok=True)
    html = (FIXTURES / "argentina_edition.html").read_text(encoding="utf-8")
    for old, new in replacements:
        assert old in html, old
        html = html.replace(old, new, 1)
    (edition / "markets" / "argentina.html").write_text(html, encoding="utf-8")
    return edition


def _run(tmp_path: Path, edition: Path, *, now: datetime = NOW) -> tuple[int, list[dict]]:
    out = tmp_path / "records"
    code = magyp.main(["--edition", str(edition), "--out", str(out)], now=now)
    rows = [row for path in sorted(out.rglob("*.jsonl")) for row in record.read(path)]
    return code, rows


def _by_series(rows: list[dict]) -> dict[str, dict]:
    return {row["series"]: row for row in rows}


# ---------------------------------------------------------------------------
# Pass
# ---------------------------------------------------------------------------
def test_each_displayed_leg_matching_its_circular_row_passes_with_every_field_stated(tmp_path, served):
    code, rows = _run(tmp_path, _edition(tmp_path))
    assert code == 0
    assert sorted(_by_series(rows)) == [
        "Argentina FOB · Soybean Meal", "Argentina FOB · Soybean Oil",
        "Argentina FOB · Soybeans", "Argentina FOB · Sunflower Oil",
    ]
    assert {row["result"] for row in rows} == {"pass"}
    bean = _by_series(rows)["Argentina FOB · Soybeans"]
    assert (bean["stratum"], bean["tier"], bean["kind"], bean["publisher"]) == ("4", "1", "exact", "magyp")
    assert bean["displayed_value"] == "485.0" and bean["displayed_unit"] == "USD/MT"
    assert bean["observation_date"] == "2026-12-07"
    assert bean["contract_or_window"] == "band 2026-12..2027-04 (Dec loading), as displayed"
    assert bean["fx_date"] is None  # a USD print: no FX leg
    assert bean["source_value"] == 485.0 and bean["source_unit"] == "USD/MT"
    assert bean["delta_native"] == 0 and bean["delta_usd_mt"] == 0
    assert bean["threshold"] == 0.5 and bean["material"] is False and bean["disposition"] is None
    assert bean["transport"] == "independent document"
    assert bean["source_url"] == dinem.circular_url("20261207", 2115, 227, 1)
    assert "circular 2115 of 2026-12-07" in bean["source_vintage"]
    assert "12019000" in bean["source_identity"] and "A granel" in bean["source_identity"]
    assert bean["site_edition"] == "2026-12-08T03:12:40+00:00" and len(bean["page_sha256"]) == 64
    assert re.fullmatch(r"verify/magyp\.py@[0-9a-f]{40}(\+dirty)?", bean["verifier"])
    assert bean["verified_at"] == "2026-12-08T12:00:00Z"
    assert bean["event_class"] == "ordinary"
    # Oil legs read the oil threshold (owner 2026-11-26 on #663).
    assert _by_series(rows)["Argentina FOB · Sunflower Oil"]["threshold"] == 1.5
    assert _by_series(rows)["Argentina FOB · Sunflower Oil"]["contract_or_window"] == (
        "band 2026-12 (Dec loading), as displayed")


# ---------------------------------------------------------------------------
# Discrepancies: whole dollars, so every non-zero delta is a discrepancy;
# it is material only above the leg's threshold in tolerances.json (owner
# 2026-11-26, #663): 0.5 USD/MT on beans and meal, 1.5 on the oil legs.
# ---------------------------------------------------------------------------
@pytest.mark.parametrize("old, new, series, material", [
    ("485.0<small", "486.0<small", "Argentina FOB · Soybeans", True),
    ("394.0<small", "395.0<small", "Argentina FOB · Soybean Meal", True),
    ("1,147.0<small", "1,148.0<small", "Argentina FOB · Soybean Oil", False),
    ("1,307.0<small", "1,308.0<small", "Argentina FOB · Sunflower Oil", False),
    ("1,147.0<small", "1,149.0<small", "Argentina FOB · Soybean Oil", True),
])
def test_every_non_zero_delta_is_a_discrepancy_material_only_above_the_leg_threshold(
        tmp_path, served, old, new, series, material):
    _, rows = _run(tmp_path, _edition(tmp_path, (old, new)))
    leg = _by_series(rows)[series]
    assert leg["result"] == "discrepancy"
    assert leg["material"] is material



def test_a_one_dollar_delta_on_beans_is_a_material_discrepancy(tmp_path, served):
    code, rows = _run(tmp_path, _edition(tmp_path, ('485.0<small', '486.0<small')))
    assert code == 0  # a discrepancy is a graded result, never a crash
    bean = _by_series(rows)["Argentina FOB · Soybeans"]
    assert bean["result"] == "discrepancy"
    assert bean["source_value"] == 485.0
    assert bean["delta_native"] == 1 and bean["delta_usd_mt"] == 1
    assert bean["material"] is True  # 1 > 0.5 USD/MT on beans
    assert bean["disposition"] == "unexplained"
    assert "above the economic threshold" in bean["explanation"]
    assert "not a wrong date" in bean["explanation"]  # the other three legs match circular 2115
    assert {row["result"] for s, row in _by_series(rows).items() if s != "Argentina FOB · Soybeans"} == {"pass"}


def test_a_one_dollar_delta_on_an_oil_leg_is_a_discrepancy_inside_the_oil_threshold(tmp_path, served):
    _, rows = _run(tmp_path, _edition(tmp_path, ('1,147.0<small', '1,148.0<small')))
    oil = _by_series(rows)["Argentina FOB · Soybean Oil"]
    assert oil["result"] == "discrepancy"
    assert oil["material"] is False and oil["threshold"] == 1.5
    assert oil["disposition"] == "unexplained"


# ---------------------------------------------------------------------------
# Identity: window or band, product position code, date
# ---------------------------------------------------------------------------
def test_a_displayed_band_the_circular_does_not_print_is_a_window_mismatch(tmp_path, served):
    edition = _edition(tmp_path, ("Dec loading (band Dec 2026–Apr 2027)", "Dec loading (band Dec 2026–Jan 2027)"))
    _, rows = _run(tmp_path, edition)
    bean = _by_series(rows)["Argentina FOB · Soybeans"]
    assert bean["result"] == "metadata fail" and bean["material"] is True
    assert bean["contract_or_window"] == "band 2026-12..2027-01 (Dec loading), as displayed"
    assert bean["explanation"].startswith("window mismatch: circular 2115 of 2026-12-07 does not print")
    assert "matches NCM 12019000 'Habas de soja, Los Demás, A granel con hasta un 15 % embolsado' " \
           "2026-12..2027-04 at 485" in bean["explanation"]
    assert bean["source_value"] is None and bean["delta_native"] is None  # no row to compare: a blank, not a zero


def test_a_value_that_belongs_to_another_band_of_the_same_position_is_a_wrong_window(tmp_path, served):
    edition = _edition(tmp_path, ("Dec loading (band Dec 2026–Apr 2027)", "May loading (band May–Nov 2027)"))
    _, rows = _run(tmp_path, edition)
    bean = _by_series(rows)["Argentina FOB · Soybeans"]
    assert bean["result"] == "metadata fail" and bean["material"] is True
    assert bean["source_value"] == 439.0 and bean["delta_native"] == 46
    assert bean["explanation"].startswith("wrong window:")


def test_a_value_that_belongs_to_the_bagged_line_is_a_wrong_position_code(tmp_path, served):
    _, rows = _run(tmp_path, _edition(tmp_path, ('485.0<small', '505.0<small')))
    bean = _by_series(rows)["Argentina FOB · Soybeans"]
    assert bean["result"] == "metadata fail"
    assert bean["explanation"].startswith("wrong product position code:")
    assert "Más del 15 % embolsado" in bean["explanation"]


def test_a_card_with_no_window_is_a_metadata_fail(tmp_path, served):
    edition = _edition(tmp_path, ('<div class="mc-delta muted">Dec loading (band Dec 2026–Apr 2027) · nearest of 2 '
                                  'printed</div>', ""))
    _, rows = _run(tmp_path, edition)
    bean = _by_series(rows)["Argentina FOB · Soybeans"]
    assert bean["result"] == "metadata fail" and bean["contract_or_window"] == "none displayed"
    assert bean["explanation"].startswith("window not identified: the card states no shipment window")


def test_values_of_the_previous_circular_under_this_date_are_a_wrong_date(tmp_path, served):
    edition = _edition(tmp_path, ('485.0<small', '488.0<small'), ('1,147.0<small', '1,177.0<small'),
                       ('394.0<small', '391.0<small'), ('1,307.0<small', '1,318.0<small'))
    _, rows = _run(tmp_path, edition)
    assert {row["result"] for row in rows} == {"metadata fail"}
    bean = _by_series(rows)["Argentina FOB · Soybeans"]
    assert bean["explanation"].startswith("wrong date:")
    assert "matches the same position and band on circular 2114 of 2026-12-04" in bean["explanation"]


def test_a_session_band_change_or_roll_is_tagged_as_a_window_change_event(tmp_path, served):
    edition = _edition(tmp_path, ('<div class="caption">21-obs move withheld: loading month rolled Nov → Dec — no '
                                  'like-for-like change</div>',
                                  '<div class="caption">session move withheld: loading month rolled Nov → Dec — no '
                                  'like-for-like change</div>'))
    _, rows = _run(tmp_path, edition)
    assert _by_series(rows)["Argentina FOB · Soybeans"]["event_class"] == "window_change"
    assert _by_series(rows)["Argentina FOB · Soybean Oil"]["event_class"] == "ordinary"


# ---------------------------------------------------------------------------
# Availability: republication lag is never a discrepancy
# ---------------------------------------------------------------------------
def _dated(tmp_path: Path, day: str) -> Path:
    html_edits = [("as of 2026-12-07", f"as of {day}")] * 4
    return _edition(tmp_path, *html_edits)


def test_a_circular_dinem_has_not_posted_yet_is_not_yet_published(tmp_path, served):
    code, rows = _run(tmp_path, _dated(tmp_path, "2026-12-08"))
    assert code == 0  # not a failure: the census retries it until its 72 h cap
    assert {row["result"] for row in rows} == {"not yet published"}
    bean = _by_series(rows)["Argentina FOB · Soybeans"]
    assert bean["explanation"].startswith("DINEM's index ends at circular 2115 of 2026-12-07")
    assert bean["material"] is None and bean["disposition"] is None and bean["source_value"] is None


def test_a_date_between_consecutive_circulars_is_a_wrong_date(tmp_path, served):
    # Circular 2114 is 2026-12-04 and 2115 is 2026-12-07: consecutive numbers, so none is dated the 5th.
    _, rows = _run(tmp_path, _dated(tmp_path, "2026-12-05"))
    assert {row["result"] for row in rows} == {"metadata fail"}
    assert all(row["material"] is True and row["disposition"] == "unexplained" for row in rows)
    assert rows[0]["explanation"].startswith("wrong date: MAGyP published circular 2114 on 2026-12-04 and 2115")


def test_a_date_inside_a_numbering_gap_is_not_yet_published_never_a_discrepancy(tmp_path, served):
    # The same index with 04/12 numbered 2113: a circular number is missing, so one may yet be posted.
    documents, _ = served
    gapped = tmp_path / "index_gap.html"
    gapped.write_bytes(INDEX.read_bytes().replace(b'"04/12/2026","2114"', b'"04/12/2026","2113"'))
    documents[dinem.INDEX_URL] = gapped
    _, rows = _run(tmp_path, _dated(tmp_path, "2026-12-05"))
    assert {row["result"] for row in rows} == {"not yet published"}
    assert "the numbering leaves room for an unlisted circular" in rows[0]["explanation"]


def test_a_date_older_than_the_index_is_not_checked(tmp_path, served):
    code, rows = _run(tmp_path, _dated(tmp_path, "2026-11-20"))
    assert code == 1
    assert {row["result"] for row in rows} == {"not checked"}
    assert "2026-11-25..2026-12-07, not 2026-11-20" in rows[0]["explanation"]
    assert {row["cause"] for row in rows} == {"source has no figure"}  # #807: DINEM answered, without that date


def test_a_listed_circular_served_as_the_empty_shell_is_not_yet_published(tmp_path, served):
    # DINEM's page for a circular not posted echoes the number and date asked for and prints no rows.
    shell = tmp_path / "shell.html"
    shell.write_bytes(SHELL.read_bytes().replace(b"2026/12/08", b"2026/12/07").replace(b"2116", b"2115"))
    documents, _ = served
    documents[dinem.circular_url("20261207", 2115, 227, 1)] = shell
    code, rows = _run(tmp_path, _edition(tmp_path))
    assert code == 0  # the census retries it until its 72 h cap
    assert {row["result"] for row in rows} == {"not yet published"}
    assert "no rows" in rows[0]["explanation"] and "never a discrepancy" in rows[0]["explanation"]


# #796: MAGyP's circular for a date posts after ~15:05 UTC that day (its JSON
# service); DINEM's HTML may lag it, for up to spec #639's 72 h. Past that, the
# circular is overdue: "not checked", never pending forever.
DUE_2026_12_08 = datetime(2026, 12, 11, 15, 5, tzinfo=timezone.utc)


def test_an_unposted_circular_just_before_its_due_time_is_not_yet_published(tmp_path, served):
    code, rows = _run(tmp_path, _dated(tmp_path, "2026-12-08"), now=DUE_2026_12_08 - timedelta(minutes=1))
    assert code == 0
    assert {row["result"] for row in rows} == {"not yet published"}
    assert "due by 2026-12-11T15:05Z" in rows[0]["explanation"]


def test_an_unposted_circular_past_its_due_time_is_not_checked_with_the_due_time(tmp_path, served):
    code, rows = _run(tmp_path, _dated(tmp_path, "2026-12-08"), now=DUE_2026_12_08)
    assert code == 1
    assert {row["result"] for row in rows} == {"not checked"}
    bean = _by_series(rows)["Argentina FOB · Soybeans"]
    assert bean["explanation"].startswith("source stale: the circular dated 2026-12-08 was due by 2026-12-11T15:05Z")
    assert "DINEM's index ends at circular 2115 of 2026-12-07" in bean["explanation"]
    assert {row["cause"] for row in rows} == {"source stale"}  # #807


def test_a_numbering_gap_past_its_due_time_is_not_checked(tmp_path, served):
    documents, _ = served
    gapped = tmp_path / "index_gap.html"
    gapped.write_bytes(INDEX.read_bytes().replace(b'"04/12/2026","2114"', b'"04/12/2026","2113"'))
    documents[dinem.INDEX_URL] = gapped
    _, rows = _run(tmp_path, _dated(tmp_path, "2026-12-05"), now=datetime(2026, 12, 8, 15, 5, tzinfo=timezone.utc))
    assert {row["result"] for row in rows} == {"not checked"}
    assert "due by 2026-12-08T15:05Z" in rows[0]["explanation"]
    assert {row["cause"] for row in rows} == {"source stale"}  # #807


def test_a_listed_circular_still_an_empty_shell_past_its_due_time_is_not_checked(tmp_path, served):
    shell = tmp_path / "shell.html"
    shell.write_bytes(SHELL.read_bytes().replace(b"2026/12/08", b"2026/12/07").replace(b"2116", b"2115"))
    documents, _ = served
    documents[dinem.circular_url("20261207", 2115, 227, 1)] = shell
    _, rows = _run(tmp_path, _edition(tmp_path), now=datetime(2026, 12, 10, 15, 5, tzinfo=timezone.utc))
    assert {row["result"] for row in rows} == {"not checked"}
    assert "due by 2026-12-10T15:05Z" in rows[0]["explanation"] and "no rows" in rows[0]["explanation"]
    assert {row["cause"] for row in rows} == {"source stale"}  # #807


def test_an_unreachable_dinem_is_not_checked_with_the_reason(tmp_path, monkeypatch):
    def down(url: str) -> bytes:
        raise dinem.SourceUnavailable("DINEM page could not be fetched: timed out")

    monkeypatch.setattr(dinem, "fetch", down)
    code, rows = _run(tmp_path, _edition(tmp_path))
    assert code == 1
    assert len(rows) == 4 and {row["result"] for row in rows} == {"not checked"}
    assert all(row["explanation"].startswith("source down:") for row in rows)
    assert {row["cause"] for row in rows} == {"source down"}  # #807


def test_a_circular_answered_with_another_number_is_source_unreadable(tmp_path, served):
    documents, _ = served
    documents[dinem.circular_url("20261207", 2115, 227, 1)] = C2114  # circular 2114 of 2026-12-04
    _, rows = _run(tmp_path, _edition(tmp_path))
    assert {row["result"] for row in rows} == {"not checked"}
    assert all("not 2115 of 2026-12-07" in row["explanation"] for row in rows)
    assert {row["cause"] for row in rows} == {"source unreadable"}  # #807


def test_two_circulars_on_the_shown_date_are_a_verifier_that_cannot_grade(tmp_path, served):
    documents, _ = served
    doubled = tmp_path / "index_doubled.html"
    doubled.write_bytes(INDEX.read_bytes().replace(b'"04/12/2026","2114"', b'"07/12/2026","2114"'))
    documents[dinem.INDEX_URL] = doubled
    _, rows = _run(tmp_path, _edition(tmp_path))
    assert {row["result"] for row in rows} == {"not checked"}
    assert all("ambiguous" in row["explanation"] for row in rows)
    assert {row["cause"] for row in rows} == {"verifier cannot grade"}  # #807: ambiguity, owner 2026-12-13


def test_an_unreadable_leg_card_is_page_unreadable(tmp_path, served):
    edition = _edition(tmp_path, ('<div class="mc-label">Soybean Meal</div>',
                                  '<div class="mc-label">Soybean Meal</div><div class="mc-label">again</div>'))
    _, rows = _run(tmp_path, edition)
    unread = [row for row in rows if row["result"] == "not checked"]
    assert unread and all("could not be read" in row["explanation"] for row in unread)
    assert {row["cause"] for row in unread} == {"page unreadable"}  # #807


def test_a_leg_the_verifier_has_no_position_for_is_not_checked(tmp_path, served):
    edition = _edition(tmp_path, ('<div class="mc-label">Soybean Meal</div>', '<div class="mc-label">Soybean Hulls</div>'))
    _, rows = _run(tmp_path, edition)
    assert _by_series(rows)["Argentina FOB · Soybean Hulls"]["result"] == "not checked"
    assert _by_series(rows)["Argentina FOB · Soybean Hulls"]["cause"] == "verifier cannot grade"  # #807


def test_an_edition_without_the_page_is_a_usage_error(tmp_path, served):
    (tmp_path / "edition").mkdir()
    assert magyp.main(["--edition", str(tmp_path / "edition"), "--out", str(tmp_path / "out")], now=NOW) == 2
    assert not (tmp_path / "out").exists()


# Owner 2026-12-13 (#807): a circular with no line for the position has no
# figure (red); one that names it ambiguously is a verifier that cannot grade.
_BEAN = b'["12019000","Habas de soja, Los Dem\xc3\xa1s, A granel con hasta un 15 % embolsado","485","Dic/2026","Abr/2027"]'


def _edited_2115(tmp_path: Path, served, old: bytes, new: bytes) -> None:
    documents, _ = served
    edited = tmp_path / "c2115_edited.html"
    text = C2115.read_bytes()
    assert old in text
    edited.write_bytes(text.replace(old, new))
    documents[dinem.circular_url("20261207", 2115, 227, 1)] = edited


def _beans(rows: list[dict]) -> list[dict]:
    return [row for row in rows if row["result"] == "not checked" and "12019000" in row["explanation"]]


def test_a_circular_with_no_line_for_the_position_has_no_figure(tmp_path, served):
    _edited_2115(tmp_path, served, b"A granel con hasta un 15 % embolsado", b"Granel sin especificar")
    _, rows = _run(tmp_path, _edition(tmp_path))
    (beans,) = _beans(rows)
    assert "cannot be named" in beans["explanation"] and beans["cause"] == "source has no figure"


def test_a_circular_naming_the_position_twice_cannot_be_graded(tmp_path, served):
    _edited_2115(tmp_path, served, _BEAN, _BEAN.replace(b"Los Dem\xc3\xa1s", b"Otras") + b"," + _BEAN)
    _, rows = _run(tmp_path, _edition(tmp_path))
    (beans,) = _beans(rows)
    assert "cannot be named" in beans["explanation"] and beans["cause"] == "verifier cannot grade"


def test_a_circular_printing_the_displayed_band_twice_cannot_be_graded(tmp_path, served):
    _edited_2115(tmp_path, served, _BEAN, _BEAN + b"," + _BEAN.replace(b'"485"', b'"486"'))
    _, rows = _run(tmp_path, _edition(tmp_path))
    (beans,) = _beans(rows)
    assert "twice" in beans["explanation"] and beans["cause"] == "verifier cannot grade"
