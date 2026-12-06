"""A missing world bundle stops the deploy, never the data (E1, 2026-12-01).

Before: deploy-dashboard saved the verified DB seed only when `generate_site` passed, and
`generate_site` hard-fails without the globe's bundle; refresh-prices stopped at the bundle pull,
before it fetched. Until the first morning edition is in R2 (or during an R2 outage) no seed was
saved, and after 21 days the world edition's `--require-fresh` seed would be refused: a deadlock.

Now the deploy workflows render and gate the *data pages* — every page but the globe — when the
bundle is missing (`--without-world`), save the seed from that verified run and commit history,
and still refuse to publish: no Pages upload, and a red run.
"""

from __future__ import annotations

from datetime import date, datetime, timezone
from pathlib import Path

import pytest

from tests.test_site_contract import site_db  # noqa: F401  (fixture)
from tests.test_site_promotion import _pages
from trust.site_promotion import PUBLISHED_ASSETS, expected_site_paths, verify_site_candidate

WORKFLOWS = Path(__file__).resolve().parent.parent / ".github" / "workflows"
WHEN = {"today": date(2026, 8, 18), "now": datetime(2026, 8, 18, 13, tzinfo=timezone.utc)}
NON_WORLD_ASSETS = {a for a in PUBLISHED_ASSETS if not a.startswith("world/")}


def _data_pages() -> dict[str, str]:
    pages = _pages()
    del pages["index.html"]
    return pages


# ── the contract, without the globe ──────────────────────────────────


def test_the_data_pages_verify_without_the_globe():
    verdict = verify_site_candidate(_data_pages(), assets=NON_WORLD_ASSETS, with_world=False, **WHEN)
    assert verdict.failures == ()
    assert "index.html" not in expected_site_paths(with_world=False)


def test_without_the_globe_is_still_a_real_gate():
    pages = _data_pages()
    pages["scan.html"] = pages["scan.html"].replace("<body>", '<body><div class="tomb"></div>')
    verdict = verify_site_candidate(pages, assets=NON_WORLD_ASSETS, with_world=False, **WHEN)
    assert verdict.failures == ("unexpected tombstone: scan.html",)


def test_the_full_contract_still_requires_the_globe():
    verdict = verify_site_candidate(_data_pages(), assets=NON_WORLD_ASSETS, **WHEN)
    assert "missing expected URL: index.html" in verdict.failures
    assert "missing published asset: world/data/world.json" in verdict.failures


@pytest.mark.usefixtures("site_db")
def test_generate_without_world_renders_every_page_but_the_globe_and_needs_no_bundle(tmp_path, monkeypatch):
    from scripts import generate_site
    from tests.test_site_contract import _stub_page

    # As tests/test_site_contract.py's `rendered`: scan and players pull the whole analysis stack
    # (which binds the real DB path at import) and are covered by their own tests.
    monkeypatch.setattr(generate_site, "_render_scan", lambda d, nav, **k: _stub_page(d / "scan.html"))
    monkeypatch.setattr(generate_site, "_render_players", lambda d, nav, **k: _stub_page(d / "players.html"))
    monkeypatch.setenv("MIRROR_WORLD_BUNDLE", str(tmp_path / "never-pulled"))
    out = tmp_path / "seed-check"
    results = generate_site.generate_site(output_dir=out, without_world=True)
    assert "world" not in {r.name for r in results}
    assert not (out / "index.html").exists() and not (out / "world").exists()
    for path in expected_site_paths(with_world=False):
        if path == "briefing.html":  # written by the scan render, stubbed above
            continue
        assert (out / path).is_file(), path


# ── the workflows ────────────────────────────────────────────────────


def _steps(workflow: str, job: str) -> list[dict]:
    import yaml

    return yaml.safe_load((WORKFLOWS / workflow).read_text(encoding="utf-8"))["jobs"][job]["steps"]


def _step(steps: list[dict], name: str) -> dict:
    found = [s for s in steps if s.get("name") == name]
    assert len(found) == 1, f"no single step named {name!r}"
    return found[0]


def _index(steps: list[dict], name: str) -> int:
    return [s.get("name") for s in steps].index(name)


WITHOUT_WORLD = "steps.world_bundle.outcome == 'failure' && '--without-world' || ''"


def test_deploy_dashboard_gates_the_data_without_the_globe_when_the_bundle_is_missing():
    steps = _steps("deploy-dashboard.yml", "build-deploy")
    pull = _step(steps, "Pull Mirror World bundle")
    assert pull["id"] == "world_bundle" and pull["continue-on-error"] is True
    assert WITHOUT_WORLD in _step(steps, "Generate static site")["run"]
    assert WITHOUT_WORLD in _step(steps, "Verify candidate promotion contract")["run"]


def test_deploy_dashboard_saves_the_seed_and_history_whether_or_not_the_globe_came():
    steps = _steps("deploy-dashboard.yml", "build-deploy")
    for name in ("Save the verified DB to R2", "Export history after briefing", "Commit history snapshots"):
        assert "world_bundle" not in str(_step(steps, name).get("if", "")), name
    # A new process: authoritative-state tables export only once it has imported.
    second_pass = _step(steps, "Export history after briefing")["run"]
    assert second_pass.index("import_history()") < second_pass.index("export_history()")
    # The seed is still only a verified one: its data pages passed generation and the smoke.
    seed_if = _step(steps, "Save the verified DB to R2")["if"]
    assert "steps.generate_site.outcome == 'success'" in seed_if
    assert "steps.smoke_candidate.outcome == 'success'" in seed_if


def test_deploy_dashboard_never_publishes_a_site_without_the_globe():
    steps = _steps("deploy-dashboard.yml", "build-deploy")
    for name in ("Upload Pages artifact", "Deploy to GitHub Pages"):
        assert "steps.world_bundle.outcome == 'success'" in _step(steps, name)["if"], name
    assert "steps.world_bundle.outcome == 'failure'" in _step(steps, "Enforce publication outcome")["if"]


def test_refresh_prices_gates_and_saves_the_data_without_the_globe_then_refuses_to_publish():
    steps = _steps("refresh-prices.yml", "refresh")
    pull = _step(steps, "Pull Mirror World bundle")
    assert pull["id"] == "world_bundle" and pull["continue-on-error"] is True
    assert WITHOUT_WORLD in _step(steps, "Fast refresh and gate the candidate")["run"]
    assert WITHOUT_WORLD in _step(steps, "Verify candidate promotion contract")["run"]
    assert "world_bundle" not in str(_step(steps, "Advance the verified seed").get("if", ""))

    refuse = _step(steps, "Refuse to publish without the globe")
    assert refuse["if"] == "${{ steps.world_bundle.outcome == 'failure' }}"
    assert "exit 1" in refuse["run"]
    assert _index(steps, "Advance the verified seed") < _index(steps, "Refuse to publish without the globe")
    assert _index(steps, "Refuse to publish without the globe") < _index(steps, "Upload Pages artifact")


# ── refresh_prices: the fast refresh's own gates, without the globe ──


def _candidate_writer(tmp_path, *, coverage):
    """A stand-in for generate_site: writes today's data pages (no globe) and their manifest."""
    import json as _json

    from scripts.generate_site import PageResult

    now = datetime.now(timezone.utc)
    today, yday = now.date().isoformat(), date.fromordinal(now.date().toordinal() - 1).isoformat()
    stamp = now.replace(microsecond=0).isoformat()

    def fake(*, output_dir, without_world=False, **_):
        out = Path(output_dir)
        results = []
        for path, html in _data_pages().items():
            html = (html.replace("2026-08-18T12:00:00+00:00", stamp)
                    .replace("2026-08-18", today).replace("2026-08-17", yday))
            (out / path).parent.mkdir(parents=True, exist_ok=True)
            (out / path).write_text(html, encoding="utf-8")
            results.append(PageResult(path, path, out / path, ok=True))
        manifest = {"schema_version": 1, "coverage": coverage,
                    "edition": {"pages": [{"name": p, "url": p, "ok": True} for p in _data_pages()]}}
        (out / "manifest.json").write_text(_json.dumps(manifest), encoding="utf-8")
        return results

    return fake


def _public_manifest(tmp_path, coverage) -> str:
    import json as _json

    pages = [{"name": p, "url": p, "ok": True} for p in expected_site_paths()]
    path = tmp_path / "public-manifest.json"
    path.write_text(_json.dumps({"schema_version": 1, "coverage": coverage, "edition": {"pages": pages}}))
    return str(path)


COVERAGE = [{"layer": "prices", "observed_at": "2026-11-30", "status": "success"}]


def test_refresh_without_the_globe_passes_its_gates_and_the_globe_page_is_not_counted_lost(tmp_path, monkeypatch):
    from scripts import generate_site, refresh_prices

    monkeypatch.setattr(generate_site, "generate_site", _candidate_writer(tmp_path, coverage=COVERAGE))
    code = refresh_prices.refresh(output_dir=tmp_path / "cand", skip_pipeline=True, without_world=True,
                                  public_manifest_source=_public_manifest(tmp_path, COVERAGE))
    assert code == refresh_prices.EXIT_OK


def test_refresh_without_the_globe_still_refuses_a_data_regression(tmp_path, monkeypatch):
    from scripts import generate_site, refresh_prices

    older = [{"layer": "prices", "observed_at": "2026-11-27", "status": "success"}]
    monkeypatch.setattr(generate_site, "generate_site", _candidate_writer(tmp_path, coverage=older))
    code = refresh_prices.refresh(output_dir=tmp_path / "cand", skip_pipeline=True, without_world=True,
                                  public_manifest_source=_public_manifest(tmp_path, COVERAGE))
    assert code == refresh_prices.EXIT_REGRESSION


def test_a_full_refresh_still_needs_the_globe(tmp_path, monkeypatch):
    from scripts import generate_site, refresh_prices

    monkeypatch.setattr(generate_site, "generate_site", _candidate_writer(tmp_path, coverage=COVERAGE))
    code = refresh_prices.refresh(output_dir=tmp_path / "cand", skip_pipeline=True,
                                  public_manifest_source=_public_manifest(tmp_path, COVERAGE))
    assert code == refresh_prices.EXIT_CONTRACT_FAILED
