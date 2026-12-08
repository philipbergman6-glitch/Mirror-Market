"""AL9 #648: stratum 8 — one landed origin→destination row, recomputed against the public assumption stack.

Seam: ``verify.landed.check`` over a built edition. ``origins_edition.html`` is
sections 01 and 03 of the origins page published 2026-12-08 10:13 UTC: the
assumption stack is short of every route's inputs, so the page is fail-closed
and displays no landed total in any window. That is ``nothing to verify``,
which is neither a pass nor unverifiable (spec #639).
"""

from __future__ import annotations

from datetime import datetime, timezone
from pathlib import Path

from verify import landed, record

PAGE = Path(__file__).parent / "fixtures" / "verify" / "origins_edition.html"
NOW = datetime(2026, 12, 8, 12, 0, tzinfo=timezone.utc)


def _check(tmp_path: Path, *swaps: tuple[str, str]) -> record.Record:
    html = PAGE.read_text(encoding="utf-8")
    for old, new in swaps:
        assert old in html, old
        html = html.replace(old, new, 1)
    edition = tmp_path / "edition"
    edition.mkdir(exist_ok=True)
    (edition / "origins.html").write_text(html, encoding="utf-8")
    (got,) = landed.check(edition, now=NOW)
    return got


def test_a_fail_closed_origins_page_has_nothing_to_verify(tmp_path):
    got = _check(tmp_path)
    assert got.result == "nothing to verify"
    assert got.stratum == "8" and got.kind == "recompute" and got.page == "origins.html"
    assert got.material is None and got.displayed_value is None and got.delta_usd_mt is None
    # The reason is the page's own: every landed cell and waterfall total reads "not computed".
    assert "21 landed cells" in got.explanation and "21 waterfall totals" in got.explanation
    assert "No origin can be costed to the berth" in got.explanation
    record.write([got], tmp_path / "out", "landed")


def test_a_displayed_landed_total_is_never_nothing_to_verify(tmp_path):
    got = _check(tmp_path, (
        '<span class="lbl">Landed — not computed</span>\n<span class="amt muted">n/a</span>',
        '<span class="lbl">Landed cn_north, duty paid</span>\n<span class="amt">$612.40</span>',
    ))
    # Until the recompute against the assumption stack is built, a shown total is a loud gap.
    assert got.result == "not checked"
    assert "$612.40" in got.explanation and "not built" in got.explanation


def test_a_page_without_the_landed_sections_is_not_checked(tmp_path):
    got = _check(tmp_path, ('id="section-waterfall"', 'id="section-elsewhere"'))
    assert got.result == "not checked" and "section-waterfall" in got.explanation


def test_a_blank_landed_cell_is_unreadable_never_counted_as_n_a(tmp_path):
    got = _check(tmp_path, ('<td class="num strong"><span class="muted">n/a</span></td>',
                            '<td class="num strong"></td>'))
    assert got.result == "not checked"


def test_a_waterfall_with_no_totals_is_unreadable_never_nothing_to_verify(tmp_path):
    html = PAGE.read_text(encoding="utf-8").replace("wf-row total", "wf-row")
    edition = tmp_path / "edition"
    edition.mkdir()
    (edition / "origins.html").write_text(html, encoding="utf-8")
    (got,) = landed.check(edition, now=NOW)
    assert got.result == "not checked" and "no waterfall total" in got.explanation
