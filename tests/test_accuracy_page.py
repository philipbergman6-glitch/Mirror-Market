"""AL2 #641: the public accuracy ledger page, rendered from committed records.

The seam (spec #639, Testing Decisions): *given these committed records, the
built site renders this ledger*. Records are written by the real AL1 verifier
CLI from its own saved fixtures (tests/fixtures/verify), so the page is held to
what the verifier actually commits, not to a hand-typed copy of its schema.
The clock is always injected.
"""

from __future__ import annotations

import json
from datetime import datetime, timezone
from pathlib import Path

from bs4 import BeautifulSoup

from scripts import generate_site
from verify import agrural, cepea, fx_cny

FIXTURES = Path(__file__).parent / "fixtures" / "verify"
ECB_XML = FIXTURES / "ecb_eurofxref_2026-11-10_25.xml"
CHECKED = datetime(2026, 11, 25, 20, 0, 0, tzinfo=timezone.utc)
SOON_AFTER = datetime(2026, 11, 26, 9, 0, 0, tzinfo=timezone.utc)


def _edition(tmp_path: Path, usd_per_cny: str, cny_per_usd: str, as_of: str = "2026-11-24") -> Path:
    edition = tmp_path / f"edition-{usd_per_cny}-{cny_per_usd}-{as_of}"
    (edition / "markets").mkdir(parents=True, exist_ok=True)
    html = (FIXTURES / "dalian_edition.html").read_text(encoding="utf-8")
    html = html.replace("@USD_PER_CNY@", usd_per_cny).replace("@CNY_PER_USD@", cny_per_usd).replace("@FX_AS_OF@", as_of)
    (edition / "markets" / "dalian.html").write_text(html, encoding="utf-8")
    return edition


def _verify(tmp_path: Path, records: Path, usd_per_cny: str, cny_per_usd: str, *,
            now: datetime = CHECKED, as_of: str = "2026-11-24", extra: tuple[str, ...] = ()) -> None:
    """Run the AL1 CLI: one pass, one new JSONL file under ``records``."""
    edition = _edition(tmp_path, usd_per_cny, cny_per_usd, as_of)
    argv = ["--edition", str(edition), "--out", str(records), *extra]
    if "--ecb-url" not in extra:
        argv += ["--ecb-xml", str(ECB_XML)]
    fx_cny.main(argv, now=now)


def _render(tmp_path: Path, records: Path, now: datetime) -> BeautifulSoup:
    out = tmp_path / "docs"
    path = generate_site._render_accuracy(out, [], now=now, records_dir=records)
    assert path == out / "accuracy.html"
    return BeautifulSoup(path.read_text(encoding="utf-8"), "html.parser")


def _text(node) -> str:
    return " ".join(node.get_text(" ").split())


# ---------------------------------------------------------------------------
# Before any pass
# ---------------------------------------------------------------------------
def test_before_any_pass_the_summary_is_the_block_empty_state(tmp_path):
    records = tmp_path / "records"
    records.mkdir()
    (records / "README.md").write_text("not a record", encoding="utf-8")
    page = _render(tmp_path, records, SOON_AFTER)

    summary = page.select_one("#summary")
    empty = summary.select_one(".empty-state")
    assert empty is not None
    assert "No verification pass has run yet." in _text(empty)
    # Every basket stratum is listed, and none of them reads as a pass.
    rows = page.select("#strata tbody tr[data-stratum]")
    assert len(rows) == 12
    for row in rows:
        assert row.select_one(".vpill").get_text(strip=True) == "not checked"
    assert page.select(".acc .vpill-pass") == []  # the How to read key shows every pill


# ---------------------------------------------------------------------------
# AL1's CNY records alone
# ---------------------------------------------------------------------------
KNOWN = frozenset({"markets/dalian.html"})


def _render_known(tmp_path: Path, records: Path, now: datetime) -> BeautifulSoup:
    out = tmp_path / "docs"
    path = generate_site._render_accuracy(out, [], now=now, records_dir=records, known_pages=KNOWN)
    return BeautifulSoup(path.read_text(encoding="utf-8"), "html.parser")


def test_the_page_builds_from_al1_cny_records_alone(tmp_path):
    records = tmp_path / "records"
    _verify(tmp_path, records, "0.1500", "6.66")  # both rates match the ECB cross: two passes
    page = _render_known(tmp_path, records, SOON_AFTER)

    summary = page.select_one("#summary")
    assert summary.select_one(".empty-state") is None
    assert "Last pass 25 Nov 2026 20:00 UTC" in _text(summary)
    assert summary.select_one("[data-unexplained-material]")["data-unexplained-material"] == "0"
    tally = {s.select_one(".vpill").get_text(strip=True): s.select_one(".num").get_text(strip=True)
             for s in summary.select(".acc-tally > span")}
    assert tally["pass"] == "2" and tally["unexplained"] == "0" and tally["not checked"] == "0"
    assert "2026-11-24T19:24:28+00:00" in _text(summary)  # the site edition it checked

    fx = page.select_one('#strata tr[data-stratum="6"]')
    assert fx.select_one(".vpill").get_text(strip=True) == "pass"
    row = _text(fx)
    assert "Tier 1 · exact" in row and "Source: ECB · derived cross" in row
    assert "2 pass · 0 immaterial" in row
    # One session (2026-11-24) graded, no failure: 1 - 0.05^(1/1) = 95 %.
    assert fx.select_one("[data-bound]").get_text(strip=True) == "0 failures in 1 session, so under 95.0 % at 95 %"
    # Every other stratum has no record, and none reads as a pass.
    for other in page.select("#strata tbody tr[data-stratum]"):
        if other["data-stratum"] != "6":
            assert other.select_one(".vpill").get_text(strip=True) == "not checked"
            # Stratum 1 is the weekly human CME sitting (AL11 #651): no record means nobody sat.
            reason = "not checked (human step not run)" if other["data-stratum"] == "1" else "no record committed yet"
            assert reason in _text(other)

    samples = page.select("#samples details tbody tr")
    assert len(samples) == 2
    first = _text(samples[0])
    assert "Source: ECB · derived cross" in first
    assert "publication time unknown" in first  # the ECB states no publication time
    assert samples[0].select_one('a[href="markets/dalian.html"]') is not None
    assert "v3 sha256:" in first
    assert page.select_one("#discrepancies .empty-state") is not None


def test_a_material_discrepancy_is_listed_with_both_facts(tmp_path):
    records = tmp_path / "records"
    _verify(tmp_path, records, "0.1510", "6.66")  # 3.62 USD/MT on No.2: material, unexplained
    page = _render_known(tmp_path, records, SOON_AFTER)

    assert page.select_one("[data-unexplained-material]")["data-unexplained-material"] == "1"
    fx = page.select_one('#strata tr[data-stratum="6"]')
    assert fx.select_one(".vpill").get_text(strip=True) == "unexplained"
    assert "1 material unexplained" in _text(fx)
    assert fx.select_one("[data-bound]").get_text(strip=True) == "1 failure in 1 session, so under 100.0 % at 95 %"
    (row,) = page.select("#discrepancies tbody tr")
    assert row.select_one(".vpill-unexplained").get_text(strip=True) == "unexplained"
    text = _text(row)
    assert "material" in text and "+3.62 USD/MT" in text
    assert "0.1510 USD per CNY" in text  # what the reader saw
    assert "0.15004859" in text  # the ECB's value, shown with its attribution


def test_a_source_that_was_down_reads_not_checked_with_its_reason(tmp_path):
    records = tmp_path / "records"
    missing = (tmp_path / "nowhere.xml").as_uri()
    _verify(tmp_path, records, "0.1500", "6.66", extra=("--ecb-url", missing))
    page = _render_known(tmp_path, records, SOON_AFTER)
    fx = page.select_one('#strata tr[data-stratum="6"]')
    assert fx.select_one(".vpill").get_text(strip=True) == "not checked"
    assert "source down" in _text(fx)
    assert fx.select_one("[data-bound]").get_text(strip=True) == "no graded session in 13 weeks: no bound"
    assert page.select("#strata .vpill-pass, #samples .vpill-pass") == []  # the tally's "pass 0" aside


# ---------------------------------------------------------------------------
# Staleness, with an injected clock
# ---------------------------------------------------------------------------
def test_inside_two_cadences_the_regime_is_current(tmp_path):
    records = tmp_path / "records"
    _verify(tmp_path, records, "0.1500", "6.66")
    # 14 days after the pass, to the second: 2 x the 7-day cadence, not past it.
    page = _render_known(tmp_path, records, datetime(2026, 12, 9, 20, 0, 0, tzinfo=timezone.utc))
    assert page.select_one("[data-regime-lapsed]") is None
    assert "Last pass 25 Nov 2026 20:00 UTC (14 days ago)" in _text(page.select_one("#summary"))


def test_past_two_cadences_the_regime_reads_lapsed_and_keeps_its_results(tmp_path):
    records = tmp_path / "records"
    _verify(tmp_path, records, "0.1500", "6.66")
    page = _render_known(tmp_path, records, datetime(2026, 12, 11, 9, 0, 0, tzinfo=timezone.utc))
    badge = page.select_one("#summary [data-regime-lapsed]")
    assert badge is not None and "badge-warning" in badge["class"]
    assert _text(page.select_one("[data-lapsed-text]")) == (
        "Regime lapsed: last pass 25 Nov 2026, 16 days ago. "
        "The results below describe that pass, not today's edition."
    )
    # Old results are never hidden.
    assert page.select_one('#strata tr[data-stratum="6"] .vpill').get_text(strip=True) == "pass"
    assert len(page.select("#samples details tbody tr")) == 2


def test_results_older_than_thirteen_weeks_leave_the_bound(tmp_path):
    records = tmp_path / "records"
    _verify(tmp_path, records, "0.1500", "6.66")
    # Session 2026-11-24; 91 days later it is outside the rolling 13 weeks.
    page = _render_known(tmp_path, records, datetime(2027, 2, 23, 12, tzinfo=timezone.utc))
    fx = page.select_one('#strata tr[data-stratum="6"]')
    assert fx.select_one("[data-bound]").get_text(strip=True) == "no graded session in 13 weeks: no bound"
    assert "0 pass" in _text(fx)


def test_a_graded_record_with_no_observation_date_withholds_the_bound(tmp_path):
    # Its session is unknown: the bound is withheld, never placed on the day the check ran.
    records = tmp_path / "records"
    _verify(tmp_path, records, "0.1500", "6.66")
    _rewrite(records, observation_date=None)
    page = _render_known(tmp_path, records, SOON_AFTER)
    fx = page.select_one('#strata tr[data-stratum="6"]')
    assert fx.select_one("[data-bound]").get_text(strip=True) == (
        "bound withheld: 2 graded records carry no observation date, so the session is unknown")


def test_window_and_confidence_on_the_page_follow_config(tmp_path, monkeypatch):
    import config

    monkeypatch.setattr(config, "ACCURACY_BOUND_WINDOW_DAYS", 28)
    monkeypatch.setattr(config, "ACCURACY_BOUND_CONFIDENCE", 0.9)
    records = tmp_path / "records"
    _verify(tmp_path, records, "0.1500", "6.66")
    page = _render_known(tmp_path, records, SOON_AFTER)
    text = _text(page)
    assert "13 weeks" not in text and "95 %" not in text
    assert "counts over 4 weeks from" in text
    assert "one-sided 90 % Clopper-Pearson upper bound over graded sessions in the last 4 weeks" in text
    assert "1 − 0.1 1/n" in text
    # One passing session at 90 %: 1 - 0.1^(1/1) = 90.0 %.
    assert page.select_one('#strata tr[data-stratum="6"] [data-bound]').get_text(strip=True) == (
        "0 failures in 1 session, so under 90.0 % at 90 %")


# ---------------------------------------------------------------------------
# Edition identity
# ---------------------------------------------------------------------------
def _passes(page: BeautifulSoup) -> dict[str, str]:
    return {row["data-pass"]: row.select_one(".acc-sha").get_text(strip=True)
            for row in page.select("#editions tbody tr")}


def test_each_pass_is_citable_and_a_later_pass_never_rewrites_one(tmp_path):
    records = tmp_path / "records"
    _verify(tmp_path, records, "0.1500", "6.66")
    first = _render_known(tmp_path, records, SOON_AFTER)
    assert first.select_one("[data-latest-pass]")["data-latest-pass"] == "P-2026-11-25-1"
    # The page never invents a ledger edition: none is stamped yet, and it says so.
    assert first.select_one("[data-ledger-edition]") is None
    assert "none stamped yet" in _text(first.select_one(".mast-meta") or first)
    before = _passes(first)
    assert list(before) == ["P-2026-11-25-1"]
    assert first.select_one("[data-records-sha256]")["data-records-sha256"] == before["P-2026-11-25-1"]

    _verify(tmp_path, records, "0.1510", "6.66", now=datetime(2026, 11, 25, 21, 0, tzinfo=timezone.utc))
    _verify(tmp_path, records, "0.1500", "6.66", now=datetime(2026, 11, 26, 8, 0, tzinfo=timezone.utc))
    later = _render_known(tmp_path, records, SOON_AFTER.replace(hour=10))
    after = _passes(later)
    assert list(after) == ["P-2026-11-26-1", "P-2026-11-25-2", "P-2026-11-25-1"]
    assert after["P-2026-11-25-1"] == before["P-2026-11-25-1"]  # kept, never overwritten
    assert len(set(after.values())) == 3
    assert later.select_one("[data-latest-pass]")["data-latest-pass"] == "P-2026-11-26-1"
    # The newest pass passed again, but the earlier discrepancy stays listed.
    assert later.select_one("[data-unexplained-material]")["data-unexplained-material"] == "0"
    assert len(later.select("#discrepancies tbody tr")) == 1


def test_the_census_weekly_stamp_is_the_ledger_edition_and_never_renumbers_a_pass(tmp_path):
    """AL3 #642 stamps L-<day>-1 on the week's first census. Passes earlier that
    day keep the ids they were already shown under: the namespaces differ."""
    records = tmp_path / "records"
    _verify(tmp_path, records, "0.1500", "6.66")  # 20:00, unstamped
    early = _passes(_render_known(tmp_path, records, SOON_AFTER))
    _verify(tmp_path, records, "0.1500", "6.66", now=datetime(2026, 11, 25, 22, tzinfo=timezone.utc),
            extra=("--ledger-edition", "L-2026-11-25-1"))
    page = _render_known(tmp_path, records, SOON_AFTER)
    passes = _passes(page)
    assert list(passes) == ["P-2026-11-25-2", "P-2026-11-25-1"]
    assert passes["P-2026-11-25-1"] == early["P-2026-11-25-1"]
    assert page.select_one("[data-ledger-edition]")["data-ledger-edition"] == "L-2026-11-25-1"
    stamped = page.select_one('#editions tr[data-edition="L-2026-11-25-1"]')
    assert stamped["data-pass"] == "P-2026-11-25-2"


def test_one_pass_over_several_site_editions_reports_the_newest_as_current(tmp_path):
    """A census that catches up checks several published editions in one pass
    (main's first run: 6 editions, 12 records); "now" is the newest of them."""
    records = tmp_path / "records"
    _verify(tmp_path, records, "0.1500", "6.66")
    _rewrite(records, site_edition="2026-11-24T19:24:28+00:00")
    (path,) = records.rglob("*.jsonl")
    lines = path.read_text(encoding="utf-8").splitlines()
    newer = [line.replace("2026-11-24T19:24:28+00:00", "2026-11-25T06:00:00+00:00") for line in lines]
    path.write_text("\n".join(lines + newer) + "\n", encoding="utf-8")
    page = _render_known(tmp_path, records, SOON_AFTER)
    assert page.select_one("[data-unexplained-material]") is not None
    assert "among the 2 numbers most recently checked" in _text(page.select_one("#summary"))
    assert "generated 2026-11-25T06:00:00+00:00;" in _text(page.select_one("#summary"))
    assert "4 pass" in _text(page.select_one('#strata tr[data-stratum="6"]'))  # counts keep every record


def test_the_records_hash_is_reproducible_from_the_stated_recipe(tmp_path):
    import hashlib

    records = tmp_path / "records"
    _verify(tmp_path, records, "0.1500", "6.66")
    rows = [json.loads(line) for path in sorted(records.rglob("*.jsonl"))
            for line in path.read_text(encoding="utf-8").splitlines() if line.strip()]
    lines = sorted((r["verified_at"], json.dumps(r, sort_keys=True, ensure_ascii=False, separators=(",", ":")))
                   for r in rows)
    expected = hashlib.sha256("".join(line + "\n" for _, line in lines).encode("utf-8")).hexdigest()
    page = _render_known(tmp_path, records, SOON_AFTER)
    assert page.select_one("[data-records-sha256]")["data-records-sha256"] == expected


# ---------------------------------------------------------------------------
# What the page may and may not say
# ---------------------------------------------------------------------------
def _rewrite(records: Path, **fields) -> None:
    for path in records.rglob("*.jsonl"):
        rows = [json.loads(line) for line in path.read_text(encoding="utf-8").splitlines() if line.strip()]
        path.write_text("".join(json.dumps(r | fields) + "\n" for r in rows), encoding="utf-8")


def test_nothing_on_the_page_calls_a_number_a_settlement(tmp_path):
    from pricing.policy import scan

    records = tmp_path / "records"
    _verify(tmp_path, records, "0.1510", "6.66")
    # A record whose words would claim a settlement: the page withholds the
    # wording rather than print it, so the promotion contract's language scan
    # (which would block the deploy) never sees it.
    _rewrite(records, explanation="matches the exchange settlement price to the tick",
             source_identity="Closing Settlement Prices table")
    html = (generate_site._render_accuracy(tmp_path / "docs", [], now=SOON_AFTER, records_dir=records,
                                           known_pages=KNOWN)).read_text(encoding="utf-8")
    assert scan(html, surface="accuracy.html") == ()
    page = BeautifulSoup(html, "html.parser")
    assert "wording withheld" in _text(page.select_one("#discrepancies"))
    for empty in (tmp_path / "empty",):
        empty.mkdir()
        clean = generate_site._render_accuracy(tmp_path / "docs2", [], now=SOON_AFTER, records_dir=empty)
        assert scan(clean.read_text(encoding="utf-8"), surface="accuracy.html") == ()


def test_where_a_record_states_no_vintage_the_page_says_publication_time_unknown(tmp_path):
    records = tmp_path / "records"
    _verify(tmp_path, records, "0.1500", "6.66")
    _rewrite(records, source_vintage=None)
    page = _render_known(tmp_path, records, SOON_AFTER)
    for row in page.select("#samples tbody tr"):
        assert "publication time unknown" in _text(row)


def test_every_value_is_shown_with_its_verifying_publishers_attribution(tmp_path):
    """Owner rule 2026-12-01 (licensing never gates data) supersedes the spec's
    withheld-value caption: the records commit every value, so the page shows
    every value, attributed, for every publisher the spec once listed as
    restricted (CME, DCE, CFETS, SARB, FBIL, the JSE for SAFEX)."""
    from verify import publishers

    records = tmp_path / "records"
    _verify(tmp_path, records, "0.1500", "6.66")
    for publisher in ("cme_bulletin", "dce", "cfets", "sarb", "fbil", "jse_mtm"):
        _rewrite(records, publisher=publisher)
        page = _render_known(tmp_path, records, SOON_AFTER)
        text = _text(page.select_one("#samples"))
        assert "0.15004859" in text and "0.1500 USD per CNY" in text
        assert publishers.attribution(publisher) in text
        assert "withheld" not in text.lower()


def test_nothing_to_verify_is_words_never_a_pill(tmp_path):
    records = tmp_path / "records"
    _verify(tmp_path, records, "0.1500", "6.66")
    _rewrite(records, result="nothing to verify", material=None, disposition=None, delta_native=None,
             delta_usd_mt=None, explanation="no landed row is displayed (fail-closed)")
    page = _render_known(tmp_path, records, SOON_AFTER)
    fx = page.select_one('#strata tr[data-stratum="6"]')
    assert fx.select_one(".vpill") is None
    assert "nothing to verify" in _text(fx) and "fail-closed" in _text(fx)


# ---------------------------------------------------------------------------
# Unreadable records: the page refuses, labelled and loud, and the site deploys
# ---------------------------------------------------------------------------
def test_a_malformed_record_renders_the_refused_state_and_says_so_in_the_build_log(tmp_path, capsys, caplog):
    """Owner 2026-12-08: a record the ledger cannot read shows "ledger refused:
    <reason>" on accuracy.html; the build log goes loud; the rest deploys."""
    import pytest

    from app.accuracy_ledger import LedgerRecordError, build_ledger, load_records

    records = tmp_path / "records"
    _verify(tmp_path, records, "0.1500", "6.66")
    _rewrite(records, result="looks fine")
    # The reader underneath still hard-fails: nothing is built on the bad record.
    with pytest.raises(LedgerRecordError, match="result 'looks fine'"):
        build_ledger(load_records(records), now=SOON_AFTER)

    with caplog.at_level("ERROR"):
        page = _render_known(tmp_path, records, SOON_AFTER)
    assert page.select_one("[data-ledger-state]")["data-ledger-state"] == "refused"
    refused = page.select_one("#summary [data-ledger-refused]")
    assert refused is not None
    assert _text(refused).startswith("refused ledger refused:") and "result 'looks fine'" in _text(refused)
    # No result is shown from records the page could not read.
    for section in ("#strata", "#discrepancies", "#samples", "#tolerance-changes"):
        assert page.select_one(section) is None
    assert page.select_one("[data-ledger-edition]") is None
    # Loud: an error in the build log and a GitHub Actions annotation.
    assert any("ACCURACY LEDGER REFUSED" in r.getMessage() for r in caplog.records)
    assert "::error title=Accuracy ledger refused::ledger refused:" in capsys.readouterr().out
    # The headline's section 12 line says the same, in words.
    from app.accuracy_ledger import headline_pointer

    line = headline_pointer(records, now=SOON_AFTER)
    assert line["text"].startswith("Accuracy ledger: ledger refused:") and "looks fine" in line["text"]


def test_a_missing_records_directory_is_refused_too_never_an_empty_ledger(tmp_path):
    page = _render_known(tmp_path, tmp_path / "no-such-dir", SOON_AFTER)
    assert page.select_one("[data-ledger-state]")["data-ledger-state"] == "refused"
    assert "is not a directory" in _text(page.select_one("[data-ledger-refused]"))
    assert "No verification pass has run yet." not in _text(page.select_one("#summary"))


def test_the_basket_list_is_the_verifiers_tolerance_file(tmp_path):
    from app.accuracy_ledger import BASKET_V1
    from verify import tolerances

    tol = tolerances.load()
    assert [key for key, _, _ in BASKET_V1] == list(tolerances.BASKET_V1_STRATA)
    for key, name, _who in BASKET_V1:
        assert tol.stratum(key)["name"] == name


def test_a_pass_that_names_two_ledger_editions_refuses_the_page(tmp_path):
    import pytest

    from app.accuracy_ledger import LedgerRecordError, build_ledger, load_records

    records = tmp_path / "records"
    _verify(tmp_path, records, "0.1500", "6.66", extra=("--ledger-edition", "L-2026-11-25-1"))
    (path,) = records.rglob("*.jsonl")
    first, second = path.read_text(encoding="utf-8").splitlines()
    path.write_text(first + "\n" + second.replace("L-2026-11-25-1", "L-2026-11-25-2") + "\n", encoding="utf-8")
    with pytest.raises(LedgerRecordError, match="mixes ledger editions"):
        build_ledger(load_records(records), now=SOON_AFTER)
    assert "mixes ledger editions" in _text(_render_known(tmp_path, records, SOON_AFTER).select_one(
        "[data-ledger-refused]"))


# ---------------------------------------------------------------------------
# AL5 #644: stratum 3 (CEPEA) and 3u (AgRural) records
# ---------------------------------------------------------------------------
def _verify_stratum_3(tmp_path: Path, records: Path) -> None:
    """The stratum 3 and 3u CLIs over a saved Brazil edition and CEPEA's saved series XLS."""
    edition = tmp_path / "edition-brazil"
    (edition / "markets").mkdir(parents=True)
    html = (FIXTURES / "brazil_edition.html").read_text(encoding="utf-8")
    for token, value in (("@PR_LABEL@", "CEPEA/ESALQ Paraná indicator"), ("@PR_BRL@", "2,651.00"),
                         ("@PR_USD@", "467.5"), ("@PR_AS_OF@", "2026-12-07"),
                         ("@PG_LABEL@", "CEPEA/ESALQ Paranaguá indicator"), ("@PG_BRL@", "2,749.50"),
                         ("@PG_USD@", "484.9"), ("@PG_AS_OF@", "2026-12-07")):
        html = html.replace(token, value)
    (edition / "markets" / "brazil.html").write_text(html, encoding="utf-8")
    (edition / "origins.html").write_text(
        '<html><head><meta name="mirror-market-generated-at" content="2026-12-08T08:45:10+00:00"></head></html>',
        encoding="utf-8")
    when = datetime(2026, 12, 8, 12, 0, tzinfo=timezone.utc)
    cepea.main(["--edition", str(edition), "--out", str(records),
                "--parana-xls", str(FIXTURES / "cepea_soja_parana_2026-11-26_12-07.xls"),
                "--paranagua-xls", str(FIXTURES / "cepea_soja_paranagua_2026-11-26_12-07.xls")], now=when)
    agrural.main(["--edition", str(edition), "--out", str(records)], now=when)


def test_cepea_passes_and_the_agrural_row_reads_unverifiable_never_a_tier(tmp_path):
    records = tmp_path / "records"
    _verify_stratum_3(tmp_path, records)
    page = _render(tmp_path, records, datetime(2026, 12, 8, 13, 0, tzinfo=timezone.utc))

    cepea_row = page.select_one('#strata tr[data-stratum="3"]')
    assert cepea_row.select_one(".vpill").get_text(strip=True) == "pass"
    assert "Tier 1 · exact" in _text(cepea_row) and "CEPEA (CC BY-NC 4.0)" in _text(cepea_row)

    agrural_row = page.select_one('#strata tr[data-stratum="3u"]')
    assert agrural_row.select_one(".vpill").get_text(strip=True) == "unverifiable"
    text = _text(agrural_row)
    assert "no publisher of record; a port delivered bid, not FOB (B21 #483)" in text
    assert "1 unverifiable" in text  # counted on its own row, apart from any pass
    # "Tier" names a kind of check (1 publisher, 2 second provider, 3
    # recompute); an unverifiable number had none.
    assert "Tier unverifiable" not in _text(page)


# ---------------------------------------------------------------------------
# AL9 #648: a crush recomputed with a leg unverified reads as words, never a pass
# ---------------------------------------------------------------------------
def test_a_crush_recomputed_with_an_unverified_leg_reads_its_words_never_a_pass_pill(tmp_path):
    from tests.test_verify_crush import _edition as crush_edition
    from tests.test_verify_crush import _leg_records
    from verify import crush, record, tolerances

    edition = crush_edition(tmp_path)
    legs = _leg_records(edition, tmp_path / "legs")
    rows = crush.check(edition, records=(legs,), tolerances_path=tolerances.DEFAULT_PATH,
                       now=datetime(2026, 12, 8, 12, 5, tzinfo=timezone.utc))
    records = tmp_path / "records"
    record.write(rows, records / "2026-12-08", "20261208T120500Z-crush")
    page = _render(tmp_path, records, datetime(2026, 12, 8, 13, 0, tzinfo=timezone.utc))

    row = page.select_one('#strata tr[data-stratum="7"]')
    # The DCE crush verified (pass pill); the CBOT crush did not, and says so in words beside it.
    assert [p["data-vpill"] for p in row.select(".vpill")] == ["pass"]
    assert "recomputed; legs not yet verified" in _text(row)
    assert "1 recomputed; legs not yet verified" in _text(row)
    cbot = [tr for tr in page.select("#samples tr") if "CBOT board crush margin" in _text(tr)]
    assert len(cbot) == 1 and cbot[0].select_one(".vpill") is None
    assert "recomputed; legs not yet verified" in _text(cbot[0])
    tally = _text(page.select_one(".acc-tally"))
    assert "pass 1" in tally and "recomputed; legs not yet verified 1" in tally


# ---------------------------------------------------------------------------
# AL11 #651: stratum 1 is a weekly human sitting; a week without one reads so
# ---------------------------------------------------------------------------
_SAT = datetime(2026, 12, 8, 17, 0, tzinfo=timezone.utc)
_SETTLED = {"ZSF27": "1254.75", "ZLF27": "57.37", "ZMF27": "353.4"}


def _sit(tmp_path: Path, records: Path, now: datetime = _SAT) -> None:
    from tests.test_verify_cme_sitting import _answers
    from tests.test_verify_cme_sitting import _edition as cbot_edition
    from verify import cme_sitting

    code = cme_sitting.main(["--initials", "PB", "--edition", str(cbot_edition(tmp_path)), "--out", str(records)],
                            now=now, ask=_answers(_SETTLED))
    assert code == 0


def _stratum_one(page: BeautifulSoup):
    return page.select_one('#strata tr[data-stratum="1"]')


def test_a_sitting_inside_the_week_reads_pass_on_stratum_one(tmp_path):
    records = tmp_path / "records"
    _sit(tmp_path, records)
    row = _stratum_one(_render(tmp_path, records, datetime(2026, 12, 15, 16, 59, tzinfo=timezone.utc)))
    assert row.select_one(".vpill").get_text(strip=True) == "pass"
    assert "human step not run" not in _text(row)
    assert "CME Group daily settlement bulletin" in _text(row)


def test_a_week_with_no_sitting_reads_not_checked_human_step_not_run(tmp_path):
    records = tmp_path / "records"
    _sit(tmp_path, records)
    # One cadence (7 days) after the sitting, with no newer one: that week had no sitting.
    page = _render(tmp_path, records, datetime(2026, 12, 15, 17, 1, tzinfo=timezone.utc))
    row = _stratum_one(page)
    assert row.select_one(".vpill").get_text(strip=True) == "not checked"
    assert "not checked (human step not run): no CME sitting since 8 Dec 2026 17:00 UTC (7 days ago)" in _text(row)
    assert "4 pass" in _text(row)  # the last sitting's results stay counted, never hidden


def test_before_any_sitting_stratum_one_reads_human_step_not_run_never_back_filled_from_ams(tmp_path):
    from tests.test_verify_ams import _edition as ams_edition
    from tests.test_verify_ams import _zs
    from verify import record

    records = tmp_path / "records"
    # AMS 3147's ZS futures price verified the bean leg (stratum 1b): stratum 1 still reads not checked.
    record.write(_zs(ams_edition(tmp_path)), records / "2026-12-08", "20261208T120000Z-ams-zs")
    page = _render(tmp_path, records, datetime(2026, 12, 8, 13, 0, tzinfo=timezone.utc))
    row = _stratum_one(page)
    assert row.select_one(".vpill").get_text(strip=True) == "not checked"
    assert "not checked (human step not run)" in _text(row)
    assert page.select_one('#strata tr[data-stratum="1b"] .vpill').get_text(strip=True) == "pass"


def test_a_sitting_that_read_nothing_is_not_a_sitting(tmp_path):
    from tests.test_verify_cme_sitting import _answers
    from tests.test_verify_cme_sitting import _edition as cbot_edition
    from verify import cme_sitting

    records = tmp_path / "records"
    _sit(tmp_path, records)
    skipped = {contract: "skip no time" for contract in _SETTLED}
    later = datetime(2026, 12, 15, 17, 0, tzinfo=timezone.utc)
    cme_sitting.main(["--initials", "PB", "--edition", str(cbot_edition(tmp_path / "again")), "--out", str(records)],
                     now=later, ask=_answers(skipped))
    row = _stratum_one(_render(tmp_path, records, datetime(2026, 12, 15, 18, 0, tzinfo=timezone.utc)))
    assert row.select_one(".vpill").get_text(strip=True) == "not checked"
    assert "human step not run): no CME sitting since 8 Dec 2026 17:00 UTC" in _text(row)


# ---------------------------------------------------------------------------
# AL12 #652: per-event-class counts on each stratum row
# ---------------------------------------------------------------------------
def test_a_stratum_row_counts_its_events_in_plain_words(tmp_path):
    records = tmp_path / "records"
    _verify(tmp_path, records, "0.1410", "7.09")
    (path,) = records.rglob("*.jsonl")
    lines = path.read_text(encoding="utf-8").splitlines()
    assert len(lines) == 2
    path.write_text(json.dumps(json.loads(lines[0]) | {"event_class": "fx_boundary"}) + "\n" + lines[1] + "\n",
                    encoding="utf-8")
    page = _render(tmp_path, records, SOON_AFTER)
    cell = page.select_one('#strata tr[data-stratum="6"] [data-event-classes]')
    assert _text(cell) == "events: 1 FX boundary"  # the ordinary record is not an event
    assert page.select_one('#strata tr[data-stratum="1"] [data-event-classes]') is None

    _rewrite(records, event_class="contract_roll")
    page = _render(tmp_path, records, SOON_AFTER)
    assert _text(page.select_one('#strata tr[data-stratum="6"] [data-event-classes]')) == "events: 2 contract rolls"


def test_a_stratum_with_only_ordinary_records_shows_no_events_line(tmp_path):
    records = tmp_path / "records"
    _verify(tmp_path, records, "0.1410", "7.09")
    page = _render(tmp_path, records, SOON_AFTER)
    assert " pass · " in _text(page.select_one('#strata tr[data-stratum="6"]'))  # the counts still render
    assert page.select('[data-event-classes]') == []


def test_records_committed_before_causes_existed_are_still_read(tmp_path):
    """#807 added ``cause``; a record committed before it carries no such key and still reads."""
    from app.accuracy_ledger import load_records

    records = tmp_path / "records"
    _verify(tmp_path, records, "0.1500", "6.66")
    for path in records.rglob("*.jsonl"):
        rows = [json.loads(line) for line in path.read_text(encoding="utf-8").splitlines() if line.strip()]
        path.write_text("".join(json.dumps({k: v for k, v in r.items() if k != "cause"}) + "\n" for r in rows),
                        encoding="utf-8")
    rows = load_records(records)
    assert rows and all("cause" not in row for row in rows)


def test_a_record_with_an_unknown_field_is_still_refused(tmp_path):
    import pytest

    from app.accuracy_ledger import LedgerRecordError, load_records

    records = tmp_path / "records"
    _verify(tmp_path, records, "0.1500", "6.66")
    _rewrite(records, reason_class="source down")
    with pytest.raises(LedgerRecordError, match="unknown \\['reason_class'\\]"):
        load_records(records)
