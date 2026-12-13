"""AL12 #652: the replay of the three known CNY FX-boundary sessions (spec #639 story 39).

Seam: ``verify.fx_replay.main`` (and ``check``). The ECB document is the
network boundary: the saved copy holds the real reference dates around the
three sessions, cut from the live full-history document on 2026-12-09
(Source: ECB). It carries no fix for 2025-12-25, 2025-12-26 or 2026-04-03; the
newest earlier fixes are 2025-12-24 and 2026-04-02.

No edition that displayed those sessions exists, so the page cases below use
the Dalian fixture page re-dated to the session: they prove the check reads a
caption when it is handed one, not that an edition ever showed it.
"""

from __future__ import annotations

from datetime import datetime, timezone
from pathlib import Path

import pytest

from verify import fx_replay, record, tolerances

FIXTURES = Path(__file__).parent / "fixtures" / "verify"
ECB_HIST = FIXTURES / "ecb_eurofxref_hist_fx_boundaries.xml"
NOW = datetime(2026, 12, 9, 12, 0, 0, tzinfo=timezone.utc)


def _check(session: str, edition: Path | None = None) -> list[dict]:
    rows = fx_replay.check(session, ecb_document=ECB_HIST.read_bytes(), ecb_url=f"saved copy: {ECB_HIST.name}",
                           tolerances_path=tolerances.DEFAULT_PATH, now=NOW, edition=edition)
    return [record.committed(row) for row in rows]


def _edition(tmp_path: Path, session: str, caption: str | None) -> Path:
    """The Dalian fixture page with its first DCE leg dated ``session`` and captioned ``caption``."""
    edition = tmp_path / "edition"
    (edition / "markets").mkdir(parents=True)
    html = (FIXTURES / "dalian_edition.html").read_text(encoding="utf-8")
    html = html.replace("@USD_PER_CNY@", "0.1426").replace("@CNY_PER_USD@", "7.01").replace("@FX_AS_OF@", "2025-12-24")
    shown = f'<div class="caption">{caption}</div>' if caption else ""
    html = html.replace('<div class="caption">as of 2026-11-24</div>',
                        f'{shown}<div class="caption">as of {session}</div>', 1)
    (edition / "markets" / "dalian.html").write_text(html, encoding="utf-8")
    return edition


@pytest.mark.parametrize("session, prior, gap, cross", [
    ("2025-12-25", "2025-12-24", 1, 1.1787 / 8.2679),
    ("2025-12-26", "2025-12-24", 2, 1.1787 / 8.2679),
    ("2026-04-03", "2026-04-02", 1, 1.1525 / 7.9495),
])
def test_each_known_session_is_a_boundary_with_its_fallback_fix_inside_the_cap(session, prior, gap, cross):
    (row,) = _check(session)
    assert (row["stratum"], row["series"], row["event_class"]) == ("6", "CNY/USD", "fx_boundary")
    assert (row["observation_date"], row["fx_date"]) == (session, prior)
    assert row["source_value"] == pytest.approx(cross, abs=1e-8)
    said = row["explanation"]
    assert f"carries no USD/CNY fix for {session}" in said
    assert f"its newest earlier fix is {prior} ({gap}d prior, inside the 3-day cap)" in said
    assert f"to read 'struck at FX {prior} ({gap}d prior)'" in said


def test_without_an_edition_the_caption_is_not_checked_and_the_record_says_exactly_that():
    (row,) = _check("2025-12-25")
    assert row["result"] == "not checked"  # never a pass by absence
    assert (row["page_sha256"], row["site_edition"], row["displayed_value"]) == (None, None, None)
    assert "Not checked: the caption itself, because no edition that displayed a DCE print dated 2025-12-25 can " \
           "be read" in row["explanation"]
    assert row["cause"] == "edition unavailable"  # #807: no edition to read is ours, never the ECB's


def test_a_page_showing_the_required_caption_passes(tmp_path):
    (row,) = _check("2025-12-26", _edition(tmp_path, "2025-12-26", "struck at FX 2025-12-24 (2d prior)"))
    assert (row["result"], row["event_class"]) == ("pass", "fx_boundary")
    assert row["displayed_value"] == "struck at FX 2025-12-24 (2d prior)"
    assert row["contract_or_window"] == "leg DCE Soybean No.2 · headline"
    assert row["page_sha256"] is not None


def test_a_page_with_no_prior_close_label_on_the_session_is_a_metadata_fail(tmp_path):
    (row,) = _check("2025-12-25", _edition(tmp_path, "2025-12-25", None))
    assert (row["result"], row["material"]) == ("metadata fail", True)
    assert "carries no prior-close label" in row["explanation"]


def test_a_page_labelling_another_days_rate_or_the_wrong_day_count_is_a_metadata_fail(tmp_path):
    (row,) = _check("2025-12-26", _edition(tmp_path, "2025-12-26", "struck at FX 2025-12-23 (3d prior)"))
    assert row["result"] == "metadata fail"
    assert "reads 'struck at FX 2025-12-23 (3d prior)', not 'struck at FX 2025-12-24 (2d prior)'" in row["explanation"]


def test_an_edition_that_does_not_display_the_session_is_not_checked(tmp_path):
    (row,) = _check("2026-04-03", _edition(tmp_path, "2025-12-26", "struck at FX 2025-12-24 (2d prior)"))
    assert row["result"] == "not checked"
    assert "displays no DCE print dated 2026-04-03" in row["explanation"]
    assert row["cause"] == "edition unavailable"


def test_a_session_the_ecb_fixed_is_not_a_boundary():
    (row,) = _check("2025-12-23")
    assert (row["result"], row["event_class"]) == ("nothing to verify", "ordinary")


def test_a_session_outside_the_document_is_not_checked():
    (row,) = _check("2024-01-02")
    assert row["result"] == "not checked" and "covers 2025-12-22..2026-04-07" in row["explanation"]
    assert row["cause"] == "source has no figure"


def test_the_cli_replays_the_three_sessions_and_writes_one_records_file(tmp_path, capsys):
    code = fx_replay.main(["--ecb-xml", str(ECB_HIST), "--out", str(tmp_path / "records")], now=NOW)
    (path,) = sorted((tmp_path / "records").rglob("*.jsonl"))
    rows = record.read(path)
    assert [r["observation_date"] for r in rows] == ["2025-12-25", "2025-12-26", "2026-04-03"]
    assert path.name == "20261209T120000000000Z-fx-replay-local.jsonl"
    assert code == 1  # the captions went unchecked: never a silent green
