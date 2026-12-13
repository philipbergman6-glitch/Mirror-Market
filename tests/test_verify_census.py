"""AL3 #642: the census — every registered check over one built edition.

Seam: ``verify.census.run`` (and its CLI). Given an edition directory, it runs
each check and writes one records file per check. A check that crashes, or an
edition with no page to read, still leaves ``not checked`` records with the
reason (spec #639: "a crash is never mistaken for a pass"), and the census
reports the failure so the workflow can go red. A number not checked because its
source was down or unreadable is the publisher's outage, not ours: recorded with
its typed cause, warned, never red (#807).
"""

from __future__ import annotations

import re
import subprocess
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pytest

from verify import agrural, census, cepea, dinem, ecb, record

FIXTURES = Path(__file__).parent / "fixtures" / "verify"
ECB_XML = FIXTURES / "ecb_eurofxref_2026-11-10_25.xml"
NOW = datetime(2026, 11, 25, 20, 0, 0, tzinfo=timezone.utc)
REPO = Path(__file__).resolve().parents[1]
# The fx-cny cases below run that one check; the whole registry has its own test.
FX = census.by_name(["fx-cny"])


def _edition(tmp_path: Path, usd_per_cny: str = "0.1500", cny_per_usd: str = "6.66") -> Path:
    edition = tmp_path / "edition"
    (edition / "markets").mkdir(parents=True)
    html = (FIXTURES / "dalian_edition.html").read_text(encoding="utf-8")
    html = (html.replace("@USD_PER_CNY@", usd_per_cny).replace("@CNY_PER_USD@", cny_per_usd)
            .replace("@FX_AS_OF@", "2026-11-24"))
    (edition / "markets" / "dalian.html").write_text(html, encoding="utf-8")
    return edition


@pytest.fixture
def saved_ecb(monkeypatch):
    """The ECB document is the network boundary: serve the saved copy."""
    monkeypatch.setattr(ecb, "fetch", lambda url=ecb.HIST_90D_URL: ECB_XML.read_bytes())


def _rows(outcome: census.Outcome) -> list[dict]:
    return record.read(outcome.path)


def test_the_registry_holds_the_cny_and_magyp_checks_with_their_retry_caps():
    assert "fx-cny" in [check.name for check in census.CHECKS]
    (fx,) = FX
    assert (fx.stratum, fx.series, fx.page, fx.publisher) == ("6", "CNY/USD", "markets/dalian.html", "ecb")
    assert fx.retry_cap == timedelta(hours=24)
    # MAGyP's HTML circular lags its JSON by 40 h or more: retried to 72 h (spec #639).
    (ar,) = census.by_name(["magyp"])
    assert (ar.stratum, ar.page, ar.publisher) == ("4", "markets/argentina.html", "magyp")
    assert ar.retry_cap == timedelta(hours=72)


def test_a_census_grades_every_registered_check_and_files_records_per_check(tmp_path, saved_ecb):
    outcomes = census.run(_edition(tmp_path), checks=FX, out=tmp_path / "records", now=NOW, label="run42")
    assert [o.check for o in outcomes] == ["fx-cny"]
    (fx,) = outcomes
    assert fx.crashed is None
    assert fx.path.parent == tmp_path / "records" / "2026-11-25"
    assert fx.path.name == "20261125T200000000000Z-fx-cny-run42.jsonl"
    assert [row["result"] for row in _rows(fx)] == ["pass", "pass"]
    assert fx.results == ("pass", "pass")
    assert census.failed(outcomes) is False


def test_the_weekly_ledger_edition_is_stamped_on_every_record(tmp_path, saved_ecb):
    (fx,) = census.run(_edition(tmp_path), checks=FX, out=tmp_path / "records", now=NOW, label="run42",
                       ledger_edition="L-2026-11-25-1")
    assert {row["ledger_edition"] for row in _rows(fx)} == {"L-2026-11-25-1"}


def _ecb_down(monkeypatch):
    def down(url=ecb.HIST_90D_URL):
        raise ecb.SourceUnavailable("ECB document could not be fetched: timed out")

    monkeypatch.setattr(ecb, "fetch", down)


def test_an_unreachable_source_is_not_checked_warned_and_does_not_fail_the_census(tmp_path, monkeypatch):
    _ecb_down(monkeypatch)
    (fx,) = census.run(_edition(tmp_path), checks=FX, out=tmp_path / "records", now=NOW, label="run42")
    rows = _rows(fx)
    assert {row["result"] for row in rows} == {"not checked"}
    assert {row["cause"] for row in rows} == {"source down"}
    assert fx.unchecked == ("source down",) * len(rows)
    # #807: the publisher's outage is warned, never red; the dead-check relay escalates a streak.
    assert census.failed([fx]) is False
    assert census.source_outages([fx]) == {"fx-cny": {"source down": len(rows)}}


def test_a_source_outage_beside_one_of_our_failures_still_fails_the_census(tmp_path, monkeypatch):
    _ecb_down(monkeypatch)
    (down,) = census.run(_edition(tmp_path), checks=FX, out=tmp_path / "records", now=NOW, label="run42")
    crashing = census.Check(**{**FX[0].__dict__, "name": "fx-cny", "run": _crashing})
    (crashed,) = census.run(_edition(tmp_path / "b"), checks=(crashing,), out=tmp_path / "records", now=NOW,
                            label="run43")
    assert census.failed([down, crashed]) is True
    assert census.source_outages([down, crashed]) == {"fx-cny": {"source down": len(down.results)}}


def _crashing(edition: Path, now: datetime, ledger_edition: str | None) -> list[record.Record]:
    raise ZeroDivisionError("a bug in the check")


def test_a_crashing_check_still_leaves_a_not_checked_record_with_the_reason(tmp_path):
    crashing = census.Check(**{**FX[0].__dict__, "name": "fx-cny", "run": _crashing})
    (fx,) = census.run(_edition(tmp_path), checks=(crashing,), out=tmp_path / "records", now=NOW, label="run42")
    assert fx.crashed is not None and "ZeroDivisionError: a bug in the check" in fx.crashed
    (row,) = _rows(fx)
    assert row["result"] == "not checked"
    assert row["explanation"].startswith("verifier crashed: ZeroDivisionError: a bug in the check")
    # Identity still comes from what is known without the check: the registry and the page.
    assert (row["stratum"], row["series"], row["page"], row["publisher"]) == ("6", "CNY/USD", "markets/dalian.html", "ecb")
    assert row["site_edition"] == "2026-11-24T19:24:28+00:00"
    assert len(row["page_sha256"]) == 64
    assert row["tier"] == "1" and row["kind"] == "exact"  # read from the tolerance file, not invented
    assert row["verifier"].startswith("verify/census.py@")
    assert row["verified_at"] == "2026-11-25T20:00:00Z"
    assert row["source_value"] is None and row["delta_native"] is None  # a blank is never a zero
    assert row["cause"] == "verifier crashed"
    assert census.failed([fx]) is True


def test_an_edition_without_the_page_is_not_checked_not_a_crash_of_the_run(tmp_path, saved_ecb):
    edition = tmp_path / "edition"
    edition.mkdir()
    (fx,) = census.run(edition, checks=FX, out=tmp_path / "records", now=NOW, label="run42")
    (row,) = _rows(fx)
    assert row["result"] == "not checked"
    assert "markets/dalian.html" in row["explanation"]
    assert row["site_edition"] is None and row["page_sha256"] is None
    assert row["cause"] in record.CAUSES and row["cause"] not in record.SOURCE_CAUSES
    assert census.failed([fx]) is True


def test_an_unavailable_edition_writes_not_checked_for_every_check(tmp_path):
    outcomes = census.unavailable(
        "the Pages artifact of run 123 expired before its census",
        out=tmp_path / "records", now=NOW, label="run123", checks=FX,
    )
    (fx,) = outcomes
    (row,) = _rows(fx)
    assert row["result"] == "not checked"
    assert row["explanation"] == "edition unavailable: the Pages artifact of run 123 expired before its census"
    assert row["cause"] == "edition unavailable"
    assert row["site_edition"] is None and row["page_sha256"] is None
    assert census.failed(outcomes) is True


def test_a_not_yet_published_source_does_not_fail_the_census(tmp_path, monkeypatch):
    # The page shows 2026-11-24; a document ending on the 21st, read before the
    # 24th's fix was due, is "not yet published": the retry decides, not a red run.
    early = datetime(2026, 11, 24, 10, 0, tzinfo=timezone.utc)
    lines = ECB_XML.read_text(encoding="utf-8").splitlines(keepends=True)
    trimmed = "".join(
        line for line in lines
        if not (m := re.match(r'<Cube time="(\d{4}-\d{2}-\d{2})">', line)) or m.group(1) <= "2026-11-23"
    )
    monkeypatch.setattr(ecb, "fetch", lambda url=ecb.HIST_90D_URL: trimmed.encode("utf-8"))
    (fx,) = census.run(_edition(tmp_path), checks=FX, out=tmp_path / "records", now=early, label="run42")
    assert set(fx.results) == {"not yet published"}
    assert census.failed([fx]) is False


def test_a_stale_source_fails_the_census(tmp_path, monkeypatch):
    # Owner 2026-12-13 (#807): a document ending before a fix that was due is
    # ambiguous with a wrong date on our page, so it is red, never a warning.
    lines = ECB_XML.read_text(encoding="utf-8").splitlines(keepends=True)
    trimmed = "".join(
        line for line in lines
        if not (m := re.match(r'<Cube time="(\d{4}-\d{2}-\d{2})">', line)) or m.group(1) <= "2026-11-20"
    )
    monkeypatch.setattr(ecb, "fetch", lambda url=ecb.HIST_90D_URL: trimmed.encode("utf-8"))
    (fx,) = census.run(_edition(tmp_path), checks=FX, out=tmp_path / "records", now=NOW, label="run42")
    assert set(fx.unchecked) == {"source stale"}
    assert census.failed([fx]) is True
    assert census.source_outages([fx]) == {}


def test_cli_exit_codes(tmp_path):
    edition = tmp_path / "edition"
    edition.mkdir()
    out = tmp_path / "records"
    done = subprocess.run(
        [sys.executable, "-m", "verify", "census", "--edition", str(edition), "--out", str(out),
         "--check", "fx-cny"],
        capture_output=True, text=True, cwd=REPO,
    )
    assert done.returncode == 1, done.stderr  # not checked: the page is missing
    assert "not checked" in done.stdout
    assert len(list(out.rglob("*.jsonl"))) == 1

    unknown = subprocess.run(
        [sys.executable, "-m", "verify", "census", "--edition", str(edition), "--check", "nope"],
        capture_output=True, text=True, cwd=REPO,
    )
    assert unknown.returncode == 2


def test_the_cli_exits_green_and_warns_when_only_a_source_was_down(tmp_path, monkeypatch, capsys):
    _ecb_down(monkeypatch)
    code = census.main(["--edition", str(_edition(tmp_path)), "--out", str(tmp_path / "records"),
                        "--check", "fx-cny"], now=NOW)
    assert code == 0
    assert "source down" in capsys.readouterr().out


# ---------------------------------------------------------------------------
# AL5 #644: stratum 3 (CEPEA) and 3u (AgRural) run on every edition
# ---------------------------------------------------------------------------
CEPEA_XLS = {
    cepea.PARANA.url: FIXTURES / "cepea_soja_parana_2026-11-26_12-07.xls",
    cepea.PARANAGUA.url: FIXTURES / "cepea_soja_paranagua_2026-11-26_12-07.xls",
}


def _brazil_edition(tmp_path: Path) -> Path:
    edition = tmp_path / "edition"
    (edition / "markets").mkdir(parents=True, exist_ok=True)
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
    return edition


def test_the_registry_runs_cepea_and_carries_agrural_on_every_edition():
    checks = {check.name: check for check in census.CHECKS}
    assert (checks["cepea"].stratum, checks["cepea"].page, checks["cepea"].publisher) == (
        "3", "markets/brazil.html", "cepea")
    assert (checks["agrural"].stratum, checks["agrural"].page, checks["agrural"].publisher) == (
        "3u", "origins.html", None)


def test_a_census_grades_both_cepea_indicators_and_writes_agrural_unverifiable(tmp_path, monkeypatch):
    monkeypatch.setattr(cepea, "fetch", lambda url: CEPEA_XLS[url].read_bytes())
    later = datetime(2026, 12, 8, 12, 0, tzinfo=timezone.utc)
    outcomes = census.run(_brazil_edition(tmp_path), checks=census.by_name(["cepea", "agrural"]),
                          out=tmp_path / "records", now=later, label="run7")
    by_check = {o.check: o for o in outcomes}
    assert by_check["cepea"].results == ("pass", "pass")
    (row,) = _rows(by_check["agrural"])
    assert row["result"] == "unverifiable" and row["explanation"] == agrural.REASON
    # Unverifiable is a stated result, never a red census and never a pass.
    assert census.failed(outcomes) is False


def test_a_crashed_agrural_check_still_writes_a_valid_not_checked_record(tmp_path):
    # Its tolerance block's kind is "unverifiable", which is not a record kind:
    # the fallback record must not itself be refused.
    (check,) = census.by_name(["agrural"])
    crashing = census.Check(**{**check.__dict__, "run": _crashing})
    (outcome,) = census.run(_brazil_edition(tmp_path), checks=(crashing,), out=tmp_path / "records",
                            now=NOW, label="run7")
    (row,) = _rows(outcome)
    assert row["result"] == "not checked" and row["kind"] is None and row["publisher"] is None


# ---------------------------------------------------------------------------
# A check's start (#778): an edition built before a check existed is skipped,
# not graded and never red. The edition says what it was built with: every
# page lists its located blocks in <meta name="mirror-market-verify-blocks">,
# and a check that reads a block the edition does not list predates it.
# ---------------------------------------------------------------------------
def _rewrite_brazil(edition: Path, old: str, new: str) -> None:
    path = edition / "markets" / "brazil.html"
    html = path.read_text(encoding="utf-8")
    assert old in html
    path.write_text(html.replace(old, new), encoding="utf-8")


MANIFEST = '<meta name="mirror-market-verify-blocks" content="brazil/currency brazil/price dalian/currency">'


def test_an_edition_built_before_the_manifest_skips_the_check_writes_nothing_and_stays_green(tmp_path):
    edition = _brazil_edition(tmp_path)
    _rewrite_brazil(edition, MANIFEST, "")
    (outcome,) = census.run(edition, checks=census.by_name(["cepea"]), out=tmp_path / "records", now=NOW,
                            label="run7")
    assert outcome.skipped is not None and "built before" in outcome.skipped
    assert outcome.path is None and outcome.results == () and outcome.crashed is None
    assert not (tmp_path / "records").exists()
    assert census.failed([outcome]) is False


def test_an_edition_whose_build_did_not_locate_the_block_skips_the_check_and_names_the_block(tmp_path):
    edition = _brazil_edition(tmp_path)
    _rewrite_brazil(edition, MANIFEST, MANIFEST.replace(" brazil/price", ""))
    (outcome,) = census.run(edition, checks=census.by_name(["cepea"]), out=tmp_path / "records", now=NOW,
                            label="run7")
    assert outcome.skipped is not None and "brazil/price" in outcome.skipped
    assert census.failed([outcome]) is False


def test_an_edition_that_lists_the_block_is_graded_even_when_its_locators_are_gone(tmp_path):
    # A product regression is red, never a skip: the edition says it located
    # the block, so a page that does not is not checked.
    edition = _brazil_edition(tmp_path)
    _rewrite_brazil(edition, 'data-verify-stratum="3"', "")
    (outcome,) = census.run(edition, checks=census.by_name(["cepea"]), out=tmp_path / "records", now=NOW,
                            label="run7")
    assert outcome.skipped is None and set(outcome.results) == {"not checked"}
    assert census.failed([outcome]) is True


def test_an_edition_without_the_checks_page_is_not_checked_never_skipped(tmp_path):
    edition = _brazil_edition(tmp_path)
    (edition / "markets" / "brazil.html").unlink()
    (outcome,) = census.run(edition, checks=census.by_name(["cepea"]), out=tmp_path / "records", now=NOW,
                            label="run7")
    assert outcome.skipped is None and outcome.results == ("not checked",)
    assert census.failed([outcome]) is True


def test_a_check_that_reads_no_located_block_runs_on_every_edition(tmp_path):
    edition = _brazil_edition(tmp_path)
    _rewrite_brazil(edition, MANIFEST, "")
    (outcome,) = census.run(edition, checks=census.by_name(["agrural"]), out=tmp_path / "records", now=NOW,
                            label="run7")
    assert outcome.skipped is None and outcome.results == ("unverifiable",)


def test_every_new_check_names_the_located_blocks_it_reads_and_the_product_locates_them():
    import config  # the test may read the product; the verifier never does (invariant 7)

    located = {f"{slug}/{block}" for slug, block in config.VERIFY_LOCATED_BLOCKS}
    # fx-cny predates the manifest (it ran on editions that carry none, so a
    # start would abandon their pending retries); agrural reads no number;
    # Every other check must say which located blocks it reads, or an edition
    # built before it would be graded and go red (#778). landed reads the
    # origins page's own located block since #784.
    for check in census.CHECKS:
        if check.name in {"fx-cny", "agrural"}:
            assert check.reads == ()
        else:
            assert check.reads, f"{check.name} names no located block, so it has no start"
        assert set(check.reads) <= located, f"{check.name} reads blocks the product does not locate"
        assert set(check.registered_with) <= located, f"{check.name} starts on blocks the product does not locate"


def test_the_cli_says_a_check_was_skipped_and_exits_green(tmp_path, capsys):
    edition = _brazil_edition(tmp_path)
    _rewrite_brazil(edition, MANIFEST, "")
    status = census.main(["--edition", str(edition), "--check", "cepea", "--out", str(tmp_path / "records")],
                         now=NOW)
    assert status == 0
    assert "cepea: skipped" in capsys.readouterr().out


# ---------------------------------------------------------------------------
# AL6 #645: stratum 4 (MAGyP), its 72 h cap and its start
# ---------------------------------------------------------------------------
def test_the_census_grades_the_magyp_legs_on_an_argentina_edition(tmp_path, monkeypatch):
    # Stratum 4 (AL6 #645): DINEM's saved index and circular 2115 are the network boundary.
    saved = {
        dinem.INDEX_URL: FIXTURES / "dinem_index_2026-12-07.html",
        dinem.circular_url("20261207", 2115, 227, 1): FIXTURES / "dinem_circular_2115_2026-12-07.html",
    }
    monkeypatch.setattr(dinem, "fetch", lambda url: saved[url].read_bytes())
    edition = tmp_path / "edition"
    (edition / "markets").mkdir(parents=True)
    (edition / "markets" / "argentina.html").write_bytes((FIXTURES / "argentina_edition.html").read_bytes())
    (ar,) = census.run(edition, checks=census.by_name(["magyp"]), out=tmp_path / "records",
                       now=datetime(2026, 12, 8, 12, 0, tzinfo=timezone.utc), label="run42")
    assert ar.crashed is None
    assert ar.path.name == "20261208T120000000000Z-magyp-run42.jsonl"
    assert ar.results == ("pass", "pass", "pass", "pass")
    assert census.failed([ar]) is False


def test_an_argentina_edition_built_before_magyp_skips_it_and_stays_green(tmp_path):
    # #778's start, for stratum 4: an edition whose manifest lists no
    # argentina/price was built before the leg cards were located.
    edition = tmp_path / "edition"
    (edition / "markets").mkdir(parents=True)
    html = (FIXTURES / "argentina_edition.html").read_text(encoding="utf-8")
    assert "argentina/price " in html
    (edition / "markets" / "argentina.html").write_text(html.replace("argentina/price ", ""), encoding="utf-8")
    (outcome,) = census.run(edition, checks=census.by_name(["magyp"]), out=tmp_path / "records", now=NOW,
                            label="run42")
    assert outcome.skipped is not None and "argentina/price" in outcome.skipped
    assert outcome.path is None and census.failed([outcome]) is False


def test_a_magyp_edition_without_its_page_is_not_checked_with_the_stratum_identity(tmp_path):
    edition = tmp_path / "edition"
    edition.mkdir()
    (ar,) = census.run(edition, checks=census.by_name(["magyp"]), out=tmp_path / "records", now=NOW, label="run42")
    (row,) = _rows(ar)
    assert row["result"] == "not checked" and "markets/argentina.html" in row["explanation"]
    assert (row["stratum"], row["series"], row["publisher"]) == ("4", "Argentina FOB", "magyp")
    assert row["tier"] == "1" and row["kind"] == "exact"


# ---------------------------------------------------------------------------
# AL10 #650: stratum 10 (the JSE MTM), its 48 h cap and its start
# ---------------------------------------------------------------------------
def _south_africa(tmp_path: Path, html: str | None = None) -> Path:
    edition = tmp_path / "edition"
    (edition / "markets").mkdir(parents=True)
    page = html if html is not None else (FIXTURES / "south_africa_edition.html").read_text(encoding="utf-8")
    (edition / "markets" / "south_africa.html").write_text(page, encoding="utf-8")
    return edition


def test_the_registry_holds_the_jse_mtm_check_reading_the_south_africa_price_block():
    (sa,) = census.by_name(["jse-mtm"])
    assert (sa.stratum, sa.series, sa.page, sa.publisher) == (
        "10", "SAFEX soybean (JSE MTM)", "markets/south_africa.html", "jse_mtm")
    assert sa.reads == ("south_africa/price",)
    assert sa.retry_cap == timedelta(hours=48)


def test_the_census_grades_the_soybean_card_on_a_south_africa_edition(tmp_path, monkeypatch):
    from datetime import date

    from verify import jse_mtm

    saved = {jse_mtm.archive_url(date(2026, 12, 7)): FIXTURES / "jse_mtm_AGR1207_2026-12-07.xls"}
    monkeypatch.setattr(jse_mtm, "fetch", lambda url: saved[url].read_bytes())
    monkeypatch.setattr(ecb, "fetch",
                        lambda url=ecb.HIST_90D_URL: (FIXTURES / "ecb_eurofxref_2026-12-01_07.xml").read_bytes())
    (sa,) = census.run(_south_africa(tmp_path), checks=census.by_name(["jse-mtm"]), out=tmp_path / "records",
                       now=datetime(2026, 12, 8, 12, 0, tzinfo=timezone.utc), label="run42")
    assert sa.crashed is None and sa.results == ("pass",)
    assert sa.path is not None and sa.path.name == "20261208T120000000000Z-jse-mtm-run42.jsonl"


def test_a_south_africa_edition_built_before_the_check_skips_it_and_stays_green(tmp_path):
    html = (FIXTURES / "south_africa_edition.html").read_text(encoding="utf-8")
    assert " south_africa/price" in html
    edition = _south_africa(tmp_path, html.replace(" south_africa/price", ""))
    (outcome,) = census.run(edition, checks=census.by_name(["jse-mtm"]), out=tmp_path / "records", now=NOW,
                            label="run42")
    assert outcome.skipped is not None and "south_africa/price" in outcome.skipped
    assert outcome.path is None and census.failed([outcome]) is False


def test_a_jse_mtm_edition_without_its_page_is_not_checked_with_the_stratum_identity(tmp_path):
    edition = tmp_path / "edition"
    edition.mkdir()
    (sa,) = census.run(edition, checks=census.by_name(["jse-mtm"]), out=tmp_path / "records", now=NOW,
                       label="run42")
    (row,) = _rows(sa)
    assert row["result"] == "not checked" and "markets/south_africa.html" in row["explanation"]
    assert (row["stratum"], row["series"], row["publisher"]) == ("10", "SAFEX soybean (JSE MTM)", "jse_mtm")
    assert row["tier"] == "1" and row["kind"] == "exact"


# ---------------------------------------------------------------------------
# #784: stratum 8 starts with the first edition that locates origins/landed
# ---------------------------------------------------------------------------
def _origins_edition(tmp_path: Path, fixture: str) -> Path:
    edition = tmp_path / fixture.removesuffix(".html")
    edition.mkdir()
    (edition / "origins.html").write_bytes((FIXTURES / fixture).read_bytes())
    return edition


def test_landed_is_skipped_on_an_edition_built_before_the_landed_block_was_located(tmp_path):
    # The 2026-12-08 publication carries no manifest: built before #784, so no record and green.
    (outcome,) = census.run(_origins_edition(tmp_path, "origins_edition.html"), checks=census.by_name(["landed"]),
                            out=tmp_path / "records", now=NOW, label="t")
    assert outcome.path is None and outcome.results == () and "origins/landed" in outcome.skipped
    assert census.failed([outcome]) is False


def test_landed_grades_every_displayed_total_on_an_edition_that_locates_it(tmp_path):
    (outcome,) = census.run(_origins_edition(tmp_path, "origins_costed_edition.html"),
                            checks=census.by_name(["landed"]), out=tmp_path / "records",
                            now=datetime(2026, 8, 18, 22, 0, tzinfo=timezone.utc), label="t")
    assert outcome.skipped is None and outcome.crashed is None
    assert set(outcome.results) == {record.RECOMPUTED} and len(outcome.results) == 21
    # Recomputed with legs not yet verified is a stated result, never red and never a pass.
    assert census.failed([outcome]) is False
