"""AL3 #642: the census — every registered check over one built edition.

Seam: ``verify.census.run`` (and its CLI). Given an edition directory, it runs
each check and writes one records file per check. A check that crashes, or an
edition with no page to read, still leaves ``not checked`` records with the
reason (spec #639: "a crash is never mistaken for a pass"), and the census
reports the failure so the workflow can go red.
"""

from __future__ import annotations

import re
import subprocess
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pytest

from verify import ams_pdf, census, ecb, record

FIXTURES = Path(__file__).parent / "fixtures" / "verify"
ECB_XML = FIXTURES / "ecb_eurofxref_2026-11-10_25.xml"
NOW = datetime(2026, 11, 25, 20, 0, 0, tzinfo=timezone.utc)
REPO = Path(__file__).resolve().parents[1]


def _edition(tmp_path: Path, usd_per_cny: str = "0.1500", cny_per_usd: str = "6.66") -> Path:
    edition = tmp_path / "edition"
    (edition / "markets").mkdir(parents=True)
    html = (FIXTURES / "dalian_edition.html").read_text(encoding="utf-8")
    html = (html.replace("@USD_PER_CNY@", usd_per_cny).replace("@CNY_PER_USD@", cny_per_usd)
            .replace("@FX_AS_OF@", "2026-11-24"))
    (edition / "markets" / "dalian.html").write_text(html, encoding="utf-8")
    # AL7 #646: the CBOT page the AMS checks read, and the AMS issues it shows.
    (edition / "markets" / "cbot.html").write_text((FIXTURES / "cbot_edition.html").read_text(encoding="utf-8"),
                                                   encoding="utf-8")
    return edition


@pytest.fixture(autouse=True)
def saved_ams(monkeypatch):
    """AMS is the census's other network boundary (AL7 #646): serve the saved issues."""
    saved = {ams_pdf.URL_3147: FIXTURES / "ams_3147_2026-12-07.pdf",
             ams_pdf.URL_3511: FIXTURES / "ams_3511_2026-11-30_12-04.pdf"}
    monkeypatch.setattr(ams_pdf, "fetch", lambda url: saved[url].read_bytes())


def _named(outcomes: list[census.Outcome], name: str) -> census.Outcome:
    (outcome,) = [o for o in outcomes if o.check == name]
    return outcome


@pytest.fixture
def saved_ecb(monkeypatch):
    """The ECB document is the network boundary: serve the saved copy."""
    monkeypatch.setattr(ecb, "fetch", lambda url=ecb.HIST_90D_URL: ECB_XML.read_bytes())


def _rows(outcome: census.Outcome) -> list[dict]:
    return record.read(outcome.path)


def test_the_registry_holds_the_cny_check_with_its_retry_cap():
    names = [check.name for check in census.CHECKS]
    assert names[0] == "fx-cny" and len(set(names)) == len(names)
    fx = census.CHECKS[0]
    assert (fx.stratum, fx.series, fx.page, fx.publisher) == ("6", "CNY/USD", "markets/dalian.html", "ecb")
    assert fx.retry_cap == timedelta(hours=24)


def test_a_census_grades_every_registered_check_and_files_records_per_check(tmp_path, saved_ecb):
    outcomes = census.run(_edition(tmp_path), out=tmp_path / "records", now=NOW, label="run42")
    assert [o.check for o in outcomes] == [check.name for check in census.CHECKS]
    fx = _named(outcomes, "fx-cny")
    assert fx.crashed is None
    assert fx.path.parent == tmp_path / "records" / "2026-11-25"
    assert fx.path.name == "20261125T200000000000Z-fx-cny-run42.jsonl"
    assert [row["result"] for row in _rows(fx)] == ["pass", "pass"]
    assert fx.results == ("pass", "pass")
    for other in outcomes:
        assert other.crashed is None and other.path.name == f"20261125T200000000000Z-{other.check}-run42.jsonl"
        assert set(other.results) == {"pass"}, other
    assert census.failed(outcomes) is False


def test_the_weekly_ledger_edition_is_stamped_on_every_record(tmp_path, saved_ecb):
    outcomes = census.run(_edition(tmp_path), out=tmp_path / "records", now=NOW, label="run42",
                          ledger_edition="L-2026-11-25-1")
    assert {row["ledger_edition"] for o in outcomes for row in _rows(o)} == {"L-2026-11-25-1"}


def test_an_unreachable_source_is_not_checked_and_fails_the_census(tmp_path, monkeypatch):
    def down(url=ecb.HIST_90D_URL):
        raise ecb.SourceUnavailable("ECB document could not be fetched: timed out")

    monkeypatch.setattr(ecb, "fetch", down)
    fx = _named(census.run(_edition(tmp_path), out=tmp_path / "records", now=NOW, label="run42"), "fx-cny")
    rows = _rows(fx)
    assert {row["result"] for row in rows} == {"not checked"}
    assert all("source down" in row["explanation"] for row in rows)
    assert census.failed([fx]) is True


def _crashing(edition: Path, now: datetime, ledger_edition: str | None) -> list[record.Record]:
    raise ZeroDivisionError("a bug in the check")


def test_a_crashing_check_still_leaves_a_not_checked_record_with_the_reason(tmp_path):
    crashing = census.Check(**{**census.CHECKS[0].__dict__, "name": "fx-cny", "run": _crashing})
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
    assert census.failed([fx]) is True


def test_an_edition_without_the_page_is_not_checked_not_a_crash_of_the_run(tmp_path, saved_ecb):
    edition = tmp_path / "edition"
    edition.mkdir()
    outcomes = census.run(edition, out=tmp_path / "records", now=NOW, label="run42")
    for check, outcome in zip(census.CHECKS, outcomes, strict=True):
        (row,) = _rows(outcome)
        assert row["result"] == "not checked"
        assert check.page in row["explanation"]
        assert row["site_edition"] is None and row["page_sha256"] is None
    assert census.failed(outcomes) is True


def test_an_unavailable_edition_writes_not_checked_for_every_check(tmp_path):
    outcomes = census.unavailable(
        "the Pages artifact of run 123 expired before its census",
        out=tmp_path / "records", now=NOW, label="run123",
    )
    assert [o.check for o in outcomes] == [check.name for check in census.CHECKS]
    for outcome in outcomes:
        (row,) = _rows(outcome)
        assert row["result"] == "not checked"
        assert row["explanation"] == "edition unavailable: the Pages artifact of run 123 expired before its census"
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
    fx = _named(census.run(_edition(tmp_path), out=tmp_path / "records", now=early, label="run42"), "fx-cny")
    assert set(fx.results) == {"not yet published"}
    assert census.failed([fx]) is False


def test_cli_exit_codes(tmp_path):
    edition = tmp_path / "edition"
    edition.mkdir()
    out = tmp_path / "records"
    done = subprocess.run(
        [sys.executable, "-m", "verify", "census", "--edition", str(edition), "--out", str(out)],
        capture_output=True, text=True, cwd=REPO,
    )
    assert done.returncode == 1, done.stderr  # not checked: the page is missing
    assert "not checked" in done.stdout
    assert len(list(out.rglob("*.jsonl"))) == len(census.CHECKS)  # one per registered check

    unknown = subprocess.run(
        [sys.executable, "-m", "verify", "census", "--edition", str(edition), "--check", "nope"],
        capture_output=True, text=True, cwd=REPO,
    )
    assert unknown.returncode == 2
