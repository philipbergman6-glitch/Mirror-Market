"""AL12 #652: the history-diff revision detector (spec #639, "Event classes").

Seam: ``verify.revisions.detect`` over a **fixture git repo** built in
``tmp_path``, never the real ``data/history/`` (which the suite may not write
and the detector only ever reads). Each case commits two or more snapshots of
a basket table and reads what the detector says changed between them.
"""

from __future__ import annotations

import subprocess
from datetime import datetime, timezone
from pathlib import Path

import pytest

from verify import revisions

BARS = "commodity,ticker,contract_month,Date,Open,High,Low,Close,Volume,fetched_date\n"
SINCE = datetime(2026, 12, 1, tzinfo=timezone.utc)


def _git(repo: Path, *args: str, when: str | None = None) -> str:
    env = {"GIT_AUTHOR_NAME": "t", "GIT_AUTHOR_EMAIL": "t@example.invalid", "GIT_COMMITTER_NAME": "t",
           "GIT_COMMITTER_EMAIL": "t@example.invalid", "HOME": str(repo), "PATH": "/usr/bin:/bin:/usr/local/bin",
           "GIT_CONFIG_NOSYSTEM": "1"}
    if when:
        env |= {"GIT_AUTHOR_DATE": when, "GIT_COMMITTER_DATE": when}
    return subprocess.run(["git", "-C", str(repo), *args], check=True, capture_output=True, text=True,
                          env=env).stdout.strip()


@pytest.fixture
def repo(tmp_path: Path) -> Path:
    root = tmp_path / "fixture-repo"
    (root / "data" / "history").mkdir(parents=True)
    _git(root, "init", "-q", "-b", "main")
    return root


def _snapshot(repo: Path, when: str, **tables: str) -> str:
    for name, body in tables.items():
        (repo / "data" / "history" / f"{name}.csv").write_text(body, encoding="utf-8")
    _git(repo, "add", "-A")
    _git(repo, "commit", "-q", "-m", "chore(data): daily history snapshot [skip ci]", when=when)
    return _git(repo, "rev-parse", "HEAD")


def _bar(close: str, *, day: str = "2026-12-03", ticker: str = "ZSF27.CBT", commodity: str = "Soybeans",
         fetched: str = "2026-12-04") -> str:
    return f"{commodity},{ticker},2027-01-01,{day},1100.0,1120.0,1095.0,{close},1000.0,{fetched}\n"


def test_a_changed_close_on_a_basket_key_is_a_revision_carrying_both_prints(repo):
    old = _snapshot(repo, "2026-12-04T08:00:00Z", contract_bars=BARS + _bar("1112.25"))
    new = _snapshot(repo, "2026-12-05T08:00:00Z", contract_bars=BARS + _bar("1113.5", fetched="2026-12-05"))
    scan = revisions.detect(repo, since=SINCE)
    (found,) = scan.revisions
    assert (found.table, found.column, found.old, found.new) == ("contract_bars", "Close", "1112.25", "1113.5")
    assert dict(found.key) == {"ticker": "ZSF27.CBT", "Date": "2026-12-03"}
    assert found.session == "2026-12-03"
    assert (found.before.sha, found.after.sha) == (old, new)
    assert found.before.committed_at == datetime(2026, 12, 4, 8, 0, tzinfo=timezone.utc)
    assert found.strata == ("1", "1b", "7")
    # Both prints, and where each was committed, in one sentence a record can carry.
    assert "1112.25 → 1113.5" in found.both_prints
    assert old[:8] in found.both_prints and new[:8] in found.both_prints


def test_a_value_the_snapshot_held_after_the_bar_was_final_is_a_provider_revision(repo):
    # The 2026-12-03 CBOT bar is final at 00:00 New York on the 4th (05:00 UTC).
    _snapshot(repo, "2026-12-04T08:00:00Z", contract_bars=BARS + _bar("1112.25"))
    _snapshot(repo, "2026-12-05T08:00:00Z", contract_bars=BARS + _bar("1113.5"))
    (found,) = revisions.detect(repo, since=SINCE).revisions
    assert found.event_class == "provider_revision"


def test_a_value_the_snapshot_held_before_the_bar_was_final_is_a_pre_final_capture(repo):
    _snapshot(repo, "2026-12-03T22:00:00Z", contract_bars=BARS + _bar("1110.0"))
    _snapshot(repo, "2026-12-04T08:00:00Z", contract_bars=BARS + _bar("1112.25"))
    (found,) = revisions.detect(repo, since=SINCE).revisions
    assert found.event_class == "pre_final_capture"


def test_a_table_with_no_finality_rule_is_always_a_provider_revision(repo):
    head = "date,product,position,ship_from,ship_to,price_usd_mt\n"
    _snapshot(repo, "2026-12-04T08:00:00Z", argentina_fob=head + "2026-12-03,Soybeans,12019000190C,2026-12,2027-04,488.0\n")
    _snapshot(repo, "2026-12-05T08:00:00Z", argentina_fob=head + "2026-12-03,Soybeans,12019000190C,2026-12,2027-04,485.0\n")
    (found,) = revisions.detect(repo, since=SINCE).revisions
    assert (found.table, found.strata, found.event_class) == ("argentina_fob", ("4",), "provider_revision")
    assert found.session == "2026-12-03"


def test_a_new_row_a_rewritten_fetch_date_and_a_reformatted_number_are_not_revisions(repo):
    _snapshot(repo, "2026-12-04T08:00:00Z", contract_bars=BARS + _bar("1112.25"))
    _snapshot(repo, "2026-12-05T08:00:00Z",
              contract_bars=BARS + _bar("1112.250", fetched="2026-12-05") + _bar("1120.0", day="2026-12-04"))
    assert revisions.detect(repo, since=SINCE).revisions == ()


def test_rows_and_columns_outside_the_basket_are_not_read(repo):
    _snapshot(repo, "2026-12-04T08:00:00Z",
              contract_bars=BARS + _bar("400.0", ticker="ZCH27.CBT", commodity="Corn") + _bar("1112.25"))
    _snapshot(repo, "2026-12-05T08:00:00Z",
              contract_bars=BARS + _bar("401.0", ticker="ZCH27.CBT", commodity="Corn")
              + _bar("1112.25").replace("1120.0", "1121.0"))  # the High, which no page prints
    assert revisions.detect(repo, since=SINCE).revisions == ()


def test_a_basket_row_that_disappears_is_a_revision_to_nothing(repo):
    _snapshot(repo, "2026-12-04T08:00:00Z", contract_bars=BARS + _bar("1112.25") + _bar("1120.0", day="2026-12-04"))
    _snapshot(repo, "2026-12-05T08:00:00Z", contract_bars=BARS + _bar("1120.0", day="2026-12-04"))
    (found,) = revisions.detect(repo, since=SINCE).revisions
    assert (found.old, found.new) == ("1112.25", None)
    assert "1112.25 → row removed" in found.both_prints


def test_every_consecutive_pair_inside_the_window_is_diffed_and_older_ones_are_not(repo):
    _snapshot(repo, "2026-11-20T08:00:00Z", contract_bars=BARS + _bar("1.0"))
    _snapshot(repo, "2026-11-21T08:00:00Z", contract_bars=BARS + _bar("2.0"))  # before the window: not reported
    _snapshot(repo, "2026-12-04T08:00:00Z", contract_bars=BARS + _bar("3.0"))  # vs the newest one before it
    _snapshot(repo, "2026-12-05T08:00:00Z", contract_bars=BARS + _bar("4.0"))
    scan = revisions.detect(repo, since=SINCE)
    assert [(r.old, r.new) for r in scan.revisions] == [("2.0", "3.0"), ("3.0", "4.0")]
    assert scan.pairs == 2


def test_a_commit_that_touches_no_history_file_is_not_a_snapshot(repo):
    _snapshot(repo, "2026-12-04T08:00:00Z", contract_bars=BARS + _bar("1112.25"))
    (repo / "README.md").write_text("x", encoding="utf-8")
    _git(repo, "add", "-A")
    _git(repo, "commit", "-q", "-m", "docs", when="2026-12-04T12:00:00Z")
    _snapshot(repo, "2026-12-05T08:00:00Z", contract_bars=BARS + _bar("1113.5"))
    scan = revisions.detect(repo, since=SINCE)
    assert scan.pairs == 1 and len(scan.revisions) == 1


def test_a_table_whose_columns_changed_is_named_and_not_compared(repo):
    _snapshot(repo, "2026-12-04T08:00:00Z", contract_bars=BARS + _bar("1112.25"))
    _snapshot(repo, "2026-12-05T08:00:00Z",
              contract_bars=BARS.replace("Volume,", "Volume,open_interest,") + _bar("1113.5").replace("1000.0,", "1000.0,5,"))
    scan = revisions.detect(repo, since=SINCE)
    assert scan.revisions == ()
    (note,) = scan.not_compared
    assert "contract_bars" in note and "columns changed" in note


def test_a_basket_table_without_its_key_columns_is_refused(repo):
    _snapshot(repo, "2026-12-04T08:00:00Z", contract_bars="commodity,Date,Close\nSoybeans,2026-12-03,1.0\n")
    _snapshot(repo, "2026-12-05T08:00:00Z", contract_bars="commodity,Date,Close\nSoybeans,2026-12-03,2.0\n")
    with pytest.raises(revisions.HistoryReadError, match="ticker"):
        revisions.detect(repo, since=SINCE)


def test_a_repo_with_no_snapshot_before_the_window_says_the_first_one_has_no_base(repo):
    _snapshot(repo, "2026-12-04T08:00:00Z", contract_bars=BARS + _bar("1112.25"))
    scan = revisions.detect(repo, since=SINCE)
    assert scan.revisions == () and scan.pairs == 0


def test_the_detector_never_writes_to_the_repo_it_reads(repo):
    _snapshot(repo, "2026-12-04T08:00:00Z", contract_bars=BARS + _bar("1112.25"))
    _snapshot(repo, "2026-12-05T08:00:00Z", contract_bars=BARS + _bar("1113.5"))
    before = (_git(repo, "rev-parse", "HEAD"), _git(repo, "status", "--porcelain"),
              sorted(p.name for p in (repo / ".git").iterdir()))
    revisions.detect(repo, since=SINCE)
    assert (_git(repo, "rev-parse", "HEAD"), _git(repo, "status", "--porcelain"),
            sorted(p.name for p in (repo / ".git").iterdir())) == before


def test_the_basket_tables_key_on_the_products_own_primary_keys():
    """Tripwire: the verifier's own key columns against the product's export keys (tests may import both)."""
    from pipeline import history

    for table in revisions.BASKET_TABLES:
        assert set(history.HISTORY_TABLES[table.name]) == set(table.key), table.name


def test_the_cli_reports_a_dry_run_and_writes_nothing(repo, capsys, tmp_path):
    _snapshot(repo, "2026-12-04T08:00:00Z", contract_bars=BARS + _bar("1112.25"))
    _snapshot(repo, "2026-12-05T08:00:00Z", contract_bars=BARS + _bar("1113.5"))
    code = revisions.main(["--repo", str(repo), "--days", "30"], now=datetime(2026, 12, 9, tzinfo=timezone.utc))
    out = capsys.readouterr().out
    assert code == 0
    assert "1 revision(s) on basket keys in 1 snapshot pair(s)" in out
    assert "contract_bars" in out and "1112.25 → 1113.5" in out


def test_a_pre_final_print_later_snapshots_kept_is_still_a_pre_final_capture(repo):
    """Cause ours however long it stood: the class turns on the first snapshot that held the print."""
    first = _snapshot(repo, "2026-12-03T23:00:00Z", contract_bars=BARS + _bar("1112.25"))  # before 00:00 NY D+1
    _snapshot(repo, "2026-12-04T12:00:00Z", contract_bars=BARS + _bar("1112.25", fetched="2026-12-05"))
    _snapshot(repo, "2026-12-05T08:00:00Z", contract_bars=BARS + _bar("1113.5", fetched="2026-12-05"))
    (found,) = revisions.detect(repo, since=SINCE).revisions
    assert found.event_class == "pre_final_capture" and found.captured.sha == first
    assert found.contract == "ZSF27"
    assert f"first captured in {first[:8]}" in found.both_prints


def test_the_old_print_is_dated_by_the_tables_own_last_commit(repo):
    table = _snapshot(repo, "2026-12-05T08:00:00Z", contract_bars=BARS + _bar("1112.25"))
    _snapshot(repo, "2026-12-05T08:05:00Z", layer_runs="run,layer\n1,cbot\n")
    _snapshot(repo, "2026-12-06T08:00:00Z", contract_bars=BARS + _bar("1113.5"))
    (found,) = revisions.detect(repo, since=SINCE).revisions
    assert found.before.sha == table and found.event_class == "provider_revision"
