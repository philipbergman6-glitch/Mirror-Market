"""scripts/backfill_jse_mtm.py — the JSE's dated MTM archive into the DB (#706)."""

from __future__ import annotations

import importlib.util
import sys
from datetime import date
from pathlib import Path

import pytest

from pipeline import query

ROOT = Path(__file__).resolve().parents[1]
FIXTURES = Path(__file__).parent / "fixtures" / "jse_mtm"


def _load():
    spec = importlib.util.spec_from_file_location("backfill_jse_mtm", ROOT / "scripts" / "backfill_jse_mtm.py")
    assert spec and spec.loader
    module = importlib.util.module_from_spec(spec)
    sys.modules["backfill_jse_mtm"] = module
    spec.loader.exec_module(module)
    return module


backfill = _load()

LISTING_2015 = """
<a href="/Reports/Downloadable-Files/Download?filepath=Safex/agriculture.stats/2015/AGR0529.xls">AGR0529</a>
<a href="/Reports/Downloadable-Files/Download?filepath=Safex/agriculture.stats/2015/AMDFULL0601.xls">AMDFULL0601</a>
<a href="/Reports/Downloadable-Files/Download?filepath=Safex/agriculture.stats/2015/AGR0601.xls">AGR0601</a>
<a href="/Reports/Downloadable-Files/Download?filepath=Safex/agriculture.stats/2015/AGR0601.xls">AGR0601 again</a>
"""


def test_listing_names_each_session_once_and_ignores_the_full_report():
    assert backfill.archive_sessions(LISTING_2015, 2015) == [date(2015, 5, 29), date(2015, 6, 1)]


def test_a_listing_with_no_files_fails_rather_than_reading_as_an_empty_year():
    with pytest.raises(SystemExit, match="no AGR"):
        backfill.archive_sessions("<html>Sorry, you have been blocked</html>", 2015)


class _Resp:
    def __init__(self, content: bytes, url: str = ""):
        self.content, self.status_code, self.url = content, 200, url
        self.text = content.decode("latin-1")


def _serve(monkeypatch, files: dict[str, bytes]):
    from fetchers import jse_mtm

    def fake_get(url, **_):
        if "RequestNode" in url:
            return _Resp(LISTING_2015.encode(), url)
        return _Resp(files.get(url.rsplit("/", 1)[-1], (FIXTURES / "missing_day_soft404.html").read_bytes()), url)

    monkeypatch.setattr(jse_mtm.requests, "get", fake_get)
    monkeypatch.setattr(backfill.requests, "get", fake_get)
    monkeypatch.setattr(jse_mtm, "retry_sleep", lambda attempt: None)


def test_backfill_stores_each_listed_session_and_reports_a_missing_file(patched_db, monkeypatch):
    _serve(monkeypatch, {"AGR0601.xls": (FIXTURES / "agr_2015-06-01.xls").read_bytes()})
    report = backfill.backfill(date(2015, 1, 1), date(2015, 12, 31), delay=0)
    assert report.stored == [date(2015, 6, 1)]
    assert report.failed == {date(2015, 5, 29): "JSE MTM: response is not an .xls file (an HTML page answers a missing day)"}
    head = query.read_jse_mtm()
    assert {str(d.date()) for d in head["Date"]} == {"2015-06-01"}
    assert head[head["commodity"] == "Soybean (SAFEX)"].iloc[0]["Close"] == 4710.0  # Jul-15, OI 3846


def test_a_file_whose_header_names_another_day_is_refused(patched_db, monkeypatch):
    """The archive's own trap: AGR0529 serving the 1 June file is a wrong
    number under a right-looking name."""
    _serve(monkeypatch, {
        "AGR0529.xls": (FIXTURES / "agr_2015-06-01.xls").read_bytes(),
        "AGR0601.xls": (FIXTURES / "agr_2015-06-01.xls").read_bytes(),
    })
    report = backfill.backfill(date(2015, 5, 29), date(2015, 5, 29), delay=0)
    assert report.stored == []
    assert "2015-06-01" in report.failed[date(2015, 5, 29)]
    assert query.read_jse_mtm().empty


def test_sessions_already_stored_are_skipped_on_a_resumed_run(patched_db, monkeypatch):
    _serve(monkeypatch, {"AGR0601.xls": (FIXTURES / "agr_2015-06-01.xls").read_bytes()})
    backfill.backfill(date(2015, 6, 1), date(2015, 6, 1), delay=0)
    again = backfill.backfill(date(2015, 6, 1), date(2015, 6, 1), delay=0)
    assert again.stored == [] and again.skipped == [date(2015, 6, 1)]
