"""AL3 #642: which editions the verify workflow censuses, and from what.

Seam: ``scripts/ci_verify.py``'s ``main`` against a fake GitHub (the API is
the network boundary) and a saved ECB document. Given the Pages publishers'
runs, their jobs and artifacts, and the run logs already committed, it
censuses every newly published edition from the very artifact the deploy
published (hashed), retries pending checks within their cap, stamps the weekly
ledger edition, and turns an edition it cannot read into ``not checked``
records and a red exit. A number not checked only because its source was down
or unreadable is warned and committed, never red (#807).
"""

from __future__ import annotations

import hashlib
import io
import json
import tarfile
import zipfile
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

import pytest

from scripts import ci_verify
from tests._verify_fakes import SyntheticDce
from tests.test_verify_fx_band import page_html
from verify import ams_pdf, census, cepea, dce_closes, dinem, ecb, fx_band, jse_mtm, ptax

FIXTURES = Path(__file__).parent / "fixtures" / "verify"
ECB_XML = FIXTURES / "ecb_eurofxref_2026-11-10_25.xml"
# AL8 #647: the fixture plus the 2026-12-07 reference date from the live
# hist-90d document, fetched 2026-12-08 (Source: ECB): the ZAR card below is
# struck on the SAFEX legs' 12-07 session, which the 11-25 fixture cannot reach.
ECB_DOC = ECB_XML.read_text(encoding="utf-8").replace(
    "<Cube>\n",
    '<Cube>\n<Cube time="2026-12-07"><Cube currency="USD" rate="1.0865"/><Cube currency="BRL" rate="6.1798"/>'
    '<Cube currency="CNY" rate="7.2423"/><Cube currency="INR" rate="100.751"/><Cube currency="ZAR" rate="18.9007"/>'
    "</Cube>\n", 1).encode("utf-8")
PTAX_CSV = FIXTURES / "ptax_fechamento_usd_2026-11-03_12-07.csv"
# Wednesday 2026-11-25 20:00 UTC: the ECB fixture carries the 24th's fix.
NOW = datetime(2026, 11, 25, 20, 0, tzinfo=timezone.utc)
# The MAGyP check, for the plan-only 72 h test.
(MAGYP,) = census.by_name(["magyp"])


CEPEA_XLS = {
    cepea.PARANA.url: FIXTURES / "cepea_soja_parana_2026-11-26_12-07.xls",
    cepea.PARANAGUA.url: FIXTURES / "cepea_soja_paranagua_2026-11-26_12-07.xls",
}

DINEM = {
    dinem.INDEX_URL: FIXTURES / "dinem_index_2026-12-07.html",
    dinem.circular_url("20261207", 2115, 227, 1): FIXTURES / "dinem_circular_2115_2026-12-07.html",
}

JSE = {jse_mtm.archive_url(date(2026, 12, 7)): FIXTURES / "jse_mtm_AGR1207_2026-12-07.xls"}


@pytest.fixture(autouse=True)
def saved_ecb(monkeypatch):
    monkeypatch.setattr(ecb, "fetch", lambda url=ecb.HIST_90D_URL: ECB_DOC)
    # Every registered check reads its saved publisher document (AL5 #644: CEPEA).
    monkeypatch.setattr(cepea, "fetch", lambda url: CEPEA_XLS[url].read_bytes())
    # AL6 #645: DINEM's saved index and circular 2115.
    monkeypatch.setattr(dinem, "fetch", lambda url: DINEM[url].read_bytes())
    # AL10 #650: the JSE's dated MTM file for 2026-12-07.
    monkeypatch.setattr(jse_mtm, "fetch", lambda url: JSE[url].read_bytes())
    monkeypatch.setattr(ptax, "fetch", lambda url: PTAX_CSV.read_bytes())  # AL8 #647: BRL vs PTAX


@pytest.fixture(autouse=True)
def saved_ams(monkeypatch):
    """AL7 #646: the AMS issues the fixture CBOT page shows."""
    saved = {ams_pdf.URL_3147: FIXTURES / "ams_3147_2026-12-07.pdf",
             ams_pdf.URL_3511: FIXTURES / "ams_3511_2026-11-30_12-04.pdf"}
    monkeypatch.setattr(ams_pdf, "fetch", lambda url: saved[url].read_bytes())


@pytest.fixture(autouse=True)
def synthetic_dce(monkeypatch):
    """DCE is the census's other network boundary (AL4 #643): serve quotes matching the synthetic legs."""
    monkeypatch.setattr(dce_closes, "live_source", SyntheticDce)


def _site_pages() -> dict[str, str]:
    """An edition every registered check can grade: each page as the product renders it."""
    dalian = (FIXTURES / "dalian_edition.html").read_text(encoding="utf-8")
    dalian = (dalian.replace("@USD_PER_CNY@", "0.1500").replace("@CNY_PER_USD@", "6.66")
              .replace("@FX_AS_OF@", "2026-11-24"))
    brazil = (FIXTURES / "brazil_edition.html").read_text(encoding="utf-8")
    for token, value in (("@PR_LABEL@", "CEPEA/ESALQ Paraná indicator"), ("@PR_BRL@", "2,651.00"),
                         ("@PR_USD@", "467.5"), ("@PR_AS_OF@", "2026-12-07"),
                         ("@PG_LABEL@", "CEPEA/ESALQ Paranaguá indicator"), ("@PG_BRL@", "2,749.50"),
                         ("@PG_USD@", "484.9"), ("@PG_AS_OF@", "2026-12-07")):
        brazil = brazil.replace(token, value)
    # AL8 #647: the BRL card struck on the CEPEA legs' own day (PTAX 12-07 venda 5.6706).
    brl = page_html(fx_band.BRL, usd_per="0.1763", home_per="5.67", fx_as_of="2026-12-07")
    currency = brl[brl.index('<section class="block" data-verify-stratum="6"'):brl.index("</body>")]
    brazil = brazil.replace("</body>", currency + "</body>")
    # AL9 #648: the published origins page, fail-closed (stratum 8 has nothing to verify).
    origins = (FIXTURES / "origins_edition.html").read_text(encoding="utf-8")
    cbot = (FIXTURES / "cbot_edition.html").read_text(encoding="utf-8")
    argentina = (FIXTURES / "argentina_edition.html").read_text(encoding="utf-8")
    south_africa = (FIXTURES / "south_africa_edition.html").read_text(encoding="utf-8")
    # AL8 #647: the ZAR card the product rendered for 2026-12-07 (its stored London-day bar).
    zar = page_html(fx_band.ZAR, usd_per="0.05747", home_per="17.40", fx_as_of="2026-12-07", rng="0.05735 – 0.05770")
    currency = zar[zar.index('<section class="block" data-verify-stratum="6"'):zar.index("</body>")]
    south_africa = south_africa.replace("</body>", currency + "</body>")
    # #791: a ZAR card with its London-day range is a build that lists india/price (#781).
    south_africa = south_africa.replace("india/currency south_africa/", "india/currency india/price south_africa/", 1)
    assert "india/price" in south_africa
    return {"./markets/dalian.html": dalian, "./markets/brazil.html": brazil, "./markets/argentina.html": argentina,
            "./markets/cbot.html": cbot,
            "./markets/south_africa.html": south_africa,
            "./origins.html": origins,
            "./markets/india.html": page_html(fx_band.INR, usd_per="0.01077", home_per="92.92",
                                              rng="0.01070 – 0.01080")}


def _site_tar(pages: dict[str, str] | None = None) -> bytes:
    buffer = io.BytesIO()
    with tarfile.open(fileobj=buffer, mode="w") as tar:
        for name, html in (pages or _site_pages()).items():
            body = html.encode("utf-8")
            info = tarfile.TarInfo(name)
            info.size = len(body)
            tar.addfile(info, io.BytesIO(body))
    return buffer.getvalue()


def _zip(tar: bytes) -> bytes:
    buffer = io.BytesIO()
    with zipfile.ZipFile(buffer, "w") as archive:
        archive.writestr("artifact.tar", tar)
    return buffer.getvalue()


def _iso(when: datetime) -> str:
    return when.isoformat().replace("+00:00", "Z")


def _deploy_steps(*conclusions: str, done: datetime) -> list[dict]:
    names = ["Deploy to GitHub Pages", "Deploy to GitHub Pages (retry 1)", "Deploy to GitHub Pages (retry 2)"]
    return [
        {"name": name, "conclusion": conclusion, "completed_at": _iso(done + timedelta(seconds=i))}
        for i, (name, conclusion) in enumerate(zip(names, conclusions, strict=False))
    ]


class FakeGitHub:
    def __init__(self) -> None:
        self.runs: dict[str, list[dict]] = {wf: [] for wf in ci_verify.PUBLISHERS}
        self.jobs: dict[int, list[dict]] = {}
        self.artifacts: dict[int, list[dict]] = {}
        self.blobs: dict[int, bytes] = {}
        self.downloads: list[int] = []

    def add(self, workflow: str, run_id: int, published: datetime, *, conclusions=("success", "skipped", "skipped"),
            artifact_name: str = "github-pages", expired: bool = False, attempt: int = 1,
            pages: dict[str, str] | None = None) -> bytes:
        self.runs[workflow].append({"id": run_id, "run_attempt": attempt, "created_at": _iso(published - timedelta(minutes=30)),
                                    "html_url": f"https://github.com/o/r/actions/runs/{run_id}"})
        self.jobs[run_id] = [{"name": "build-deploy", "steps": [
            {"name": "Upload Pages artifact", "conclusion": "success", "completed_at": _iso(published)},
            *_deploy_steps(*conclusions, done=published),
        ]}]
        tar = _site_tar(pages)
        artifact_id = run_id * 10
        self.artifacts[run_id] = [
            {"id": artifact_id + 1, "name": "pipeline-status", "expired": False, "digest": "sha256:aa"},
            {"id": artifact_id, "name": artifact_name, "expired": expired, "digest": "sha256:" + "b" * 64,
             "expires_at": _iso(published + timedelta(days=4))},
        ]
        self.blobs[artifact_id] = _zip(tar)
        return tar

    def list_runs(self, workflow: str, created_since: datetime) -> list[dict]:
        return [r for r in self.runs[workflow] if datetime.fromisoformat(r["created_at"]) >= created_since]

    def list_jobs(self, run_id: int) -> list[dict]:
        return self.jobs[run_id]

    def list_artifacts(self, run_id: int) -> list[dict]:
        return self.artifacts[run_id]

    def download(self, artifact_id: int) -> bytes:
        self.downloads.append(artifact_id)
        return self.blobs[artifact_id]


def _main(tmp_path: Path, gh: FakeGitHub, *, now: datetime = NOW, history: Path | None = None) -> int:
    history = history or tmp_path / "verification"
    history.mkdir(parents=True, exist_ok=True)
    return ci_verify.main(["--history", str(history), "--out", str(tmp_path / "out")], gh=gh, now=now)


def _logs(tmp_path: Path) -> list[dict]:
    return [json.loads(p.read_text(encoding="utf-8")) for p in sorted((tmp_path / "out" / "runs").rglob("*.json"))]


def _records(tmp_path: Path, log: dict, check: str = "fx-cny") -> list[dict]:
    path = tmp_path / "out" / log["checks"][check]["records"]
    return [json.loads(line) for line in path.read_text(encoding="utf-8").splitlines()]


def _commit(tmp_path: Path) -> Path:
    """What the workflow does after a run: the out tree lands in the committed history."""
    history = tmp_path / "verification"
    for path in (tmp_path / "out").rglob("*"):
        if path.is_file():
            target = history / path.relative_to(tmp_path / "out")
            target.parent.mkdir(parents=True, exist_ok=True)
            target.write_bytes(path.read_bytes())
    import shutil

    shutil.rmtree(tmp_path / "out")
    return history


# ---------------------------------------------------------------------------
def test_a_published_edition_is_censused_from_the_artifact_the_deploy_published(tmp_path):
    gh = FakeGitHub()
    tar = gh.add("deploy-dashboard.yml", 501, NOW - timedelta(hours=2))
    assert _main(tmp_path, gh) == 0
    (log,) = _logs(tmp_path)
    edition = log["edition"]
    assert edition["workflow"] == "deploy-dashboard.yml" and edition["run_id"] == 501
    assert edition["artifact_name"] == "github-pages" and edition["artifact_id"] == 5010
    assert edition["artifact_tar_sha256"] == hashlib.sha256(tar).hexdigest()
    assert edition["published_at"] == "2026-11-25T18:00:00Z"  # when its deploy step finished
    assert log["task"] == "census" and log["unavailable"] is None
    rows = _records(tmp_path, log)
    assert [r["result"] for r in rows] == ["pass", "pass"]
    assert {r["page"] for r in rows} == {"markets/dalian.html"}
    with tarfile.open(fileobj=io.BytesIO(tar)) as archive:
        page = archive.extractfile("./markets/dalian.html")
        assert page is not None
        page_hash = hashlib.sha256(page.read()).hexdigest()
    assert {r["page_sha256"] for r in rows} == {page_hash}
    assert log["checks"]["fx-zar"]["skipped"] is None and log["checks"]["fx-zar"]["results"]


def test_an_edition_already_censused_is_not_censused_again(tmp_path):
    gh = FakeGitHub()
    gh.add("deploy-dashboard.yml", 501, NOW - timedelta(hours=2))
    assert _main(tmp_path, gh) == 0
    history = _commit(tmp_path)
    assert _main(tmp_path, gh, now=NOW + timedelta(hours=3), history=history) == 0
    assert not (tmp_path / "out").exists() or not list((tmp_path / "out").rglob("*.json"))
    assert gh.downloads == [5010]


def test_every_publisher_edition_is_censused_and_a_run_that_did_not_deploy_is_not(tmp_path):
    gh = FakeGitHub()
    gh.add("refresh-prices.yml", 601, NOW - timedelta(hours=3), artifact_name="github-pages-1")
    gh.add("world-edition.yml", 701, NOW - timedelta(hours=4), artifact_name="github-pages-1")
    gh.add("refresh-prices.yml", 602, NOW - timedelta(hours=1), conclusions=("skipped", "skipped", "skipped"),
           artifact_name="github-pages-1")  # refused by its regression gate: nothing published
    assert _main(tmp_path, gh) == 0
    assert sorted(log["edition"]["run_id"] for log in _logs(tmp_path)) == [601, 701]


def test_a_deploy_that_failed_on_its_last_attempt_published_nothing(tmp_path):
    gh = FakeGitHub()
    gh.add("deploy-dashboard.yml", 501, NOW - timedelta(hours=2), conclusions=("success", "success", "failure"))
    assert _main(tmp_path, gh) == 0
    assert _logs(tmp_path) == []


def test_a_first_attempt_that_failed_under_continue_on_error_dates_the_edition_by_its_retry(tmp_path):
    # The API reports a continue-on-error step that failed as "success"; the retry
    # running at all says it failed. The edition went out when the retry finished.
    gh = FakeGitHub()
    gh.add("deploy-dashboard.yml", 501, NOW - timedelta(hours=2), conclusions=("success", "success", "skipped"))
    assert _main(tmp_path, gh) == 0
    (log,) = _logs(tmp_path)
    assert log["edition"]["published_at"] == "2026-11-25T18:00:01Z"


def test_an_expired_artifact_is_not_checked_and_fails_loudly(tmp_path):
    gh = FakeGitHub()
    gh.add("deploy-dashboard.yml", 501, NOW - timedelta(hours=2), expired=True)
    assert _main(tmp_path, gh) == 1
    (log,) = _logs(tmp_path)
    assert "expired" in log["unavailable"]
    (row,) = _records(tmp_path, log)
    assert row["result"] == "not checked"
    assert row["explanation"].startswith("edition unavailable: ")
    assert row["cause"] == "edition unavailable"
    assert gh.downloads == []


def _cepea_down(monkeypatch):
    def refused(url):
        raise cepea.SourceUnavailable(f"{url}: HTTP Error 403: Forbidden (3 attempts)")

    monkeypatch.setattr(cepea, "fetch", refused)


def test_a_source_that_was_down_is_committed_and_warned_but_the_run_stays_green(tmp_path, monkeypatch, capsys):
    # #807, 2026-12-12: CEPEA's front refused every census request; the run went red on it.
    _cepea_down(monkeypatch)
    gh = FakeGitHub()
    gh.add("deploy-dashboard.yml", 501, NOW - timedelta(hours=2))
    summary = tmp_path / "summary.md"
    monkeypatch.setenv("GITHUB_STEP_SUMMARY", str(summary))
    assert _main(tmp_path, gh) == 0
    (log,) = _logs(tmp_path)
    rows = _records(tmp_path, log, "cepea")
    assert rows and {(r["result"], r["cause"]) for r in rows} == {("not checked", "source down")}
    err = capsys.readouterr().err
    assert "::warning title=Verify census: source outage::" in err and "cepea" in err
    assert "::error" not in err
    assert "2 not checked (source down)" in summary.read_text(encoding="utf-8")


def test_a_source_outage_beside_an_unreadable_edition_is_still_red(tmp_path, monkeypatch, capsys):
    _cepea_down(monkeypatch)
    gh = FakeGitHub()
    gh.add("deploy-dashboard.yml", 501, NOW - timedelta(hours=2))
    gh.add("refresh-prices.yml", 601, NOW - timedelta(hours=1), artifact_name="github-pages-1", expired=True)
    assert _main(tmp_path, gh) == 1
    err = capsys.readouterr().err
    assert "::error title=Verify census failed::" in err
    assert "::warning title=Verify census: source outage::" in err


def test_two_candidate_artifacts_are_refused_not_guessed(tmp_path):
    gh = FakeGitHub()
    gh.add("deploy-dashboard.yml", 501, NOW - timedelta(hours=2))
    gh.artifacts[501].append({"id": 9999, "name": "github-pages", "expired": False, "digest": None})
    assert _main(tmp_path, gh) == 1
    (log,) = _logs(tmp_path)
    assert "2 Pages artifacts" in log["unavailable"]


def test_a_not_yet_published_source_is_retried_within_its_cap_then_left_standing(tmp_path, monkeypatch):
    gh = FakeGitHub()
    published = datetime(2026, 11, 24, 8, 0, tzinfo=timezone.utc)
    gh.add("refresh-prices.yml", 601, published, artifact_name="github-pages-1")
    lines = ECB_XML.read_text(encoding="utf-8").splitlines(keepends=True)
    early_doc = "".join(line for line in lines if '"2026-11-24"' not in line and '"2026-11-25"' not in line)
    monkeypatch.setattr(ecb, "fetch", lambda url=ecb.HIST_90D_URL: early_doc.encode("utf-8"))
    assert _main(tmp_path, gh, now=published + timedelta(hours=1)) == 0  # not yet published: not red
    (first,) = _logs(tmp_path)
    assert set(first["checks"]["fx-cny"]["results"]) == {"not yet published"}
    history = _commit(tmp_path)

    monkeypatch.setattr(ecb, "fetch", lambda url=ecb.HIST_90D_URL: ECB_XML.read_bytes())
    assert _main(tmp_path, gh, now=published + timedelta(hours=10), history=history) == 0
    (retry,) = _logs(tmp_path)
    assert retry["task"] == "retry" and retry["edition"]["run_id"] == 601
    assert set(retry["checks"]["fx-cny"]["results"]) == {"pass"}


def test_no_retry_once_the_cap_has_run_out(tmp_path, monkeypatch):
    gh = FakeGitHub()
    published = datetime(2026, 11, 24, 8, 0, tzinfo=timezone.utc)
    gh.add("refresh-prices.yml", 601, published, artifact_name="github-pages-1")
    lines = ECB_XML.read_text(encoding="utf-8").splitlines(keepends=True)
    early_doc = "".join(line for line in lines if '"2026-11-24"' not in line and '"2026-11-25"' not in line)
    monkeypatch.setattr(ecb, "fetch", lambda url=ecb.HIST_90D_URL: early_doc.encode("utf-8"))
    assert _main(tmp_path, gh, now=published + timedelta(hours=1)) == 0
    history = _commit(tmp_path)
    assert _main(tmp_path, gh, now=published + timedelta(hours=25), history=history) == 0
    assert _logs(tmp_path) == []


def test_the_first_run_does_not_reach_back_past_what_the_old_retention_kept(tmp_path):
    gh = FakeGitHub()
    gh.add("deploy-dashboard.yml", 501, NOW - timedelta(hours=30))  # before the regime: out of scope
    gh.add("deploy-dashboard.yml", 502, NOW - timedelta(hours=2))
    assert _main(tmp_path, gh) == 0
    assert [log["edition"]["run_id"] for log in _logs(tmp_path)] == [502]


def test_a_missed_edition_inside_the_lookback_is_still_censused(tmp_path):
    gh = FakeGitHub()
    gh.add("deploy-dashboard.yml", 501, NOW - timedelta(days=3, hours=2))
    assert _main(tmp_path, gh, now=NOW - timedelta(days=3)) == 0  # the regime starts
    history = _commit(tmp_path)
    gh.add("deploy-dashboard.yml", 502, NOW - timedelta(hours=40))  # a day and more with no verify run
    gh.add("deploy-dashboard.yml", 503, NOW - timedelta(hours=2))
    assert _main(tmp_path, gh, history=history) == 0
    assert sorted(log["edition"]["run_id"] for log in _logs(tmp_path)) == [502, 503]


def _regime_started(tmp_path: Path, gh: FakeGitHub, at: datetime) -> Path:
    gh.add("deploy-dashboard.yml", 401, at - timedelta(hours=1))
    assert _main(tmp_path, gh, now=at) == 0
    (log,) = _logs(tmp_path)
    assert log["ledger_edition"] is None
    return _commit(tmp_path)


def test_the_weekly_ledger_edition_is_stamped_once_from_friday_evening(tmp_path):
    friday = datetime(2026, 11, 27, 20, 0, tzinfo=timezone.utc)
    gh = FakeGitHub()
    history = _regime_started(tmp_path, gh, NOW)  # Wednesday: before the ledger week opens
    gh.add("refresh-prices.yml", 601, friday - timedelta(hours=3), artifact_name="github-pages-1")
    gh.add("refresh-prices.yml", 602, friday - timedelta(hours=1), artifact_name="github-pages-1")
    assert _main(tmp_path, gh, now=friday, history=history) == 0
    logs = {log["edition"]["run_id"]: log for log in _logs(tmp_path)}
    assert logs[602]["ledger_edition"] == "L-2026-11-27-1"  # the newest edition carries it
    assert logs[601]["ledger_edition"] is None
    assert {r["ledger_edition"] for r in _records(tmp_path, logs[602])} == {"L-2026-11-27-1"}
    history = _commit(tmp_path)

    gh.add("deploy-dashboard.yml", 603, friday + timedelta(hours=5))
    assert _main(tmp_path, gh, now=friday + timedelta(hours=6), history=history) == 0
    (later,) = _logs(tmp_path)
    assert later["ledger_edition"] is None  # one per ledger week


def test_a_week_whose_friday_had_no_census_is_stamped_by_the_next_one(tmp_path):
    gh = FakeGitHub()
    history = _regime_started(tmp_path, gh, NOW)
    monday = datetime(2026, 11, 30, 9, 0, tzinfo=timezone.utc)  # nothing published since Wednesday
    gh.add("refresh-prices.yml", 801, monday - timedelta(hours=1), artifact_name="github-pages-1")
    assert _main(tmp_path, gh, now=monday, history=history) == 0
    (log,) = _logs(tmp_path)
    assert log["ledger_edition"] == "L-2026-11-30-1"


def test_no_ledger_edition_on_the_first_run_or_before_friday_evening(tmp_path):
    gh = FakeGitHub()
    history = _regime_started(tmp_path, gh, NOW - timedelta(hours=1))  # the regime's first run: none
    gh.add("deploy-dashboard.yml", 501, NOW - timedelta(minutes=30))
    assert _main(tmp_path, gh, history=history) == 0  # Wednesday, ledger week opened before the regime
    (log,) = _logs(tmp_path)
    assert log["ledger_edition"] is None


def test_a_run_missing_its_attempt_number_is_refused_not_assumed(tmp_path):
    gh = FakeGitHub()
    gh.add("deploy-dashboard.yml", 501, NOW - timedelta(hours=2))
    del gh.runs["deploy-dashboard.yml"][0]["run_attempt"]
    assert _main(tmp_path, gh) == 2
    assert _logs(tmp_path) == []


def test_nothing_published_is_a_green_no_op(tmp_path):
    assert _main(tmp_path, FakeGitHub()) == 0
    assert _logs(tmp_path) == []


def test_an_edition_built_before_a_check_existed_is_skipped_logged_and_never_retried(tmp_path):
    # #778: the deploy before the check merged built a page that lists no
    # brazil/price locators. The census skips cepea there (no record, green),
    # logs why, and the next run counts it done.
    pages = _site_pages()
    manifest = '<meta name="mirror-market-verify-blocks" content="brazil/currency brazil/price dalian/currency">'
    assert manifest in pages["./markets/brazil.html"]
    pages["./markets/brazil.html"] = pages["./markets/brazil.html"].replace(manifest, "")
    gh = FakeGitHub()
    gh.add("deploy-dashboard.yml", 501, NOW - timedelta(hours=2), pages=pages)
    assert _main(tmp_path, gh) == 0
    (log,) = _logs(tmp_path)
    cepea_log = log["checks"]["cepea"]
    assert cepea_log["records"] is None and cepea_log["results"] == [] and cepea_log["crashed"] is None
    assert "built before cepea existed" in cepea_log["skipped"]
    assert log["checks"]["fx-cny"]["skipped"] is None and log["checks"]["fx-cny"]["results"] == ["pass", "pass"]
    history = _commit(tmp_path)
    assert _main(tmp_path, gh, now=NOW + timedelta(hours=3), history=history) == 0
    assert not (tmp_path / "out").exists() or not list((tmp_path / "out").rglob("*.json"))


def test_ams_transcripts_land_beside_the_records_and_a_later_census_grades_from_them(tmp_path, monkeypatch):
    """AL7 #646 (owner 2026-12-08): the fixed AMS URL serves only its newest issue, so the run's
    transcripts are committed under verification/sources/ and the next census reads them."""
    gh = FakeGitHub()
    gh.add("deploy-dashboard.yml", 501, NOW - timedelta(hours=2))
    assert _main(tmp_path, gh) == 0
    written = sorted(p.relative_to(tmp_path / "out").parts[:4] for p in (tmp_path / "out" / "sources").rglob("*.json"))
    assert written == [("sources", "usda_ams", "3147", "2026-12-07"), ("sources", "usda_ams", "3511", "2026-12-04")]
    history = _commit(tmp_path)
    # AMS has posted the next issue; a later edition still shows the 7 December one.
    pdf = (FIXTURES / "ams_3147_2026-12-07.pdf").read_bytes()
    real = ams_pdf.lines_of
    monkeypatch.setattr(ams_pdf, "lines_of", lambda document: real(pdf) if document == pdf else
                        [line.replace("12/7/2026", "12/8/2026").replace("December 7, 2026", "December 8, 2026")
                         for line in real(pdf)])
    monkeypatch.setattr(ams_pdf, "fetch", lambda url: {ams_pdf.URL_3147: pdf + b"\n% 8 Dec\n",
                                                        ams_pdf.URL_3511: (FIXTURES / "ams_3511_2026-11-30_12-04.pdf")
                                                        .read_bytes()}[url])
    gh.add("deploy-dashboard.yml", 502, NOW + timedelta(hours=1))
    assert _main(tmp_path, gh, now=NOW + timedelta(hours=3), history=history) == 0
    (log,) = _logs(tmp_path)
    for check in ("ams-gulf", "ams-zs"):
        rows = _records(tmp_path, log, check)
        assert {r["result"] for r in rows} == {"pass"}
        assert all("transcript" in r["source_vintage"] for r in rows)
    # Only the new issue is transcribed by the later run: the committed one is never rewritten.
    assert [p.parts[-2] for p in (tmp_path / "out" / "sources").rglob("*.json")] == ["2026-12-08"]


def test_a_magyp_circular_not_yet_published_is_retried_for_72_hours_then_stands():
    # AL6 #645: DINEM's HTML lags MAGyP's JSON by 40 h or more, so MAGyP's cap is 72 h, not the ECB's 24.
    magyp = MAGYP
    published = datetime(2026, 12, 7, 23, 0, tzinfo=timezone.utc)
    edition = ci_verify.Edition(workflow="deploy-dashboard.yml", run_id=700, run_attempt=1, run_url=None,
                                published_at=published, artifact={"id": 7000})
    history = ci_verify.History(first_run=published, latest={700: {"magyp": (published, ["not yet published"])}})

    def due(hours: int) -> list[str]:
        tasks = ci_verify.plan([edition], history, published + timedelta(hours=hours), checks=(magyp,))
        return [check.name for task in tasks for check in task.checks]

    assert due(48) == ["magyp"]   # past the ECB's 24 h, still inside MAGyP's cap
    assert due(71) == ["magyp"]
    assert due(73) == []          # the last record, `not yet published`, stands
