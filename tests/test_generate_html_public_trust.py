from __future__ import annotations

from datetime import date, datetime, timezone

from jinja2 import Environment, FileSystemLoader

from scripts import generate_html
from trust import (
    CandidateEditionRender,
    CriticalNumberProvenance,
    EditionPublicTrustState,
    FreshnessState,
    QualityState,
    QueryCacheBuild,
)


def test_dashboard_template_can_render_public_trust_metadata_without_raw_values() -> None:
    trust_state = EditionPublicTrustState(
        edition_id="edn_" + "1" * 64,
        generated_at=datetime(2026, 8, 10, 12, 33, tzinfo=timezone.utc),
        critical_freshness={
            "dst_" + "2" * 64: FreshnessState.CURRENT,
            "dst_" + "3" * 64: FreshnessState.STALE,
        },
        degraded_dataset_ids=("dst_" + "3" * 64,),
        critical_numbers=(
            CriticalNumberProvenance(
                label="agrural_paranagua.soybean.beans.fob",
                source_id="src_agrural",
                dataset_id="dst_" + "3" * 64,
                dataset_key="agrural_paranagua",
                as_of_date=date(2026, 8, 10),
                quality_state=QualityState.ACCEPTED,
                observation_id="obs_" + "4" * 64,
                revision_id="rev_" + "5" * 64,
            ),
        ),
    )
    public_trust = generate_html._build_public_trust_metadata(trust_state)
    template = Environment(
        loader=FileSystemLoader(str(generate_html.TEMPLATE_DIR)),
        autoescape=True,
    ).get_template("dashboard.html.j2")

    html = template.render(
        sections=[],
        generated_at="2026-08-10 12:33 UTC",
        masthead={
            "day_line": "Monday · 10 August 2026",
            "fresh_count": 1,
            "total_layers": 2,
            "stale_layers": [],
        },
        freshness_items=[],
        public_trust=public_trust,
    )

    assert "Public Trust Metadata" in html
    assert trust_state.edition_id in html
    assert "2026-08-10T12:33:00+00:00" in html
    assert "current" in html
    assert "stale" in html
    assert "dst_" + "3" * 64 in html
    assert "agrural_paranagua.soybean.beans.fob" in html
    assert "src_agrural" in html
    assert "obs_" + "4" * 64 in html
    assert "rev_" + "5" * 64 in html
    assert "499.50" not in html


def test_static_site_candidate_renderer_writes_candidate_dashboard_without_touching_public_docs(
    tmp_path,
    monkeypatch,
) -> None:
    trust_state = _public_trust_state()
    public_docs = tmp_path / "docs"
    public_docs.mkdir()
    public_index = public_docs / "index.html"
    public_index.write_text("current public dashboard", encoding="utf-8")
    candidate_dir = tmp_path / "candidates" / trust_state.edition_id
    cache_path = tmp_path / "trusted-query-cache.sqlite"
    cache_path.write_text("cache placeholder", encoding="utf-8")
    _stub_static_generation_dependencies(monkeypatch)

    renderer = generate_html.static_site_candidate_renderer(public_trust_state=trust_state)
    artifacts = renderer(cache_path, candidate_dir, object())

    # The headline renders as scan.html (W2): index.html is the globe.
    dashboard = candidate_dir / "scan.html"
    # The briefing page rides along (wayfinding pass, 2026-10-07): same
    # context, same call, so the two pages cannot disagree.
    assert artifacts == {"dashboard": dashboard, "briefing_page": candidate_dir / "briefing.html"}
    assert dashboard.is_file()
    html = dashboard.read_text(encoding="utf-8")
    assert "Public Trust Metadata" in html
    assert trust_state.edition_id in html
    assert "499.50" not in html
    assert public_index.read_text(encoding="utf-8") == "current public dashboard"
    assert not (candidate_dir / "players.html").exists()


def test_static_site_deployer_copies_rendered_dashboard_to_public_scan(tmp_path) -> None:
    public_dir = tmp_path / "public"
    candidate_dir = tmp_path / "candidate"
    candidate_dir.mkdir()
    rendered_dashboard = candidate_dir / "scan.html"
    rendered_dashboard.write_text("<main>verified edition</main>", encoding="utf-8")
    render = CandidateEditionRender(
        edition_id="edn_" + "1" * 64,
        output_dir=candidate_dir,
        cache_build=QueryCacheBuild(
            cache_path=candidate_dir / "trusted-query-cache.sqlite",
            mode="edition",
            revision_count=0,
            edition_id="edn_" + "1" * 64,
        ),
        generated_artifact_paths={"dashboard": rendered_dashboard},
    )

    evidence = generate_html.static_site_deployer(public_dir=public_dir)(object(), render)

    assert evidence == ("deployed.dashboard.scan.html",)
    assert (public_dir / "scan.html").read_text(encoding="utf-8") == "<main>verified edition</main>"
    # index.html is the globe; this deployer never renders or overwrites it.
    assert not (public_dir / "index.html").exists()


def test_static_artifact_contract_exposes_trust_metadata_without_prohibited_raw_data(
    tmp_path,
    monkeypatch,
) -> None:
    trust_state = _public_trust_state_with_degradation()
    candidate_dir = tmp_path / "candidate" / trust_state.edition_id
    public_dir = tmp_path / "public"
    cache_path = tmp_path / "trusted-query-cache.sqlite"
    cache_path.write_text("raw artifact content: 499.50 BRL/saca", encoding="utf-8")
    _stub_static_generation_dependencies(monkeypatch)

    artifacts = generate_html.static_site_candidate_renderer(public_trust_state=trust_state)(
        cache_path,
        candidate_dir,
        object(),
    )
    render = CandidateEditionRender(
        edition_id=trust_state.edition_id,
        output_dir=candidate_dir,
        cache_build=QueryCacheBuild(
            cache_path=cache_path,
            mode="edition",
            revision_count=1,
            edition_id=trust_state.edition_id,
        ),
        generated_artifact_paths=artifacts,
    )

    evidence = generate_html.static_site_deployer(public_dir=public_dir)(object(), render)

    candidate_html = (candidate_dir / "scan.html").read_text(encoding="utf-8")
    public_html = (public_dir / "scan.html").read_text(encoding="utf-8")
    assert evidence == ("deployed.briefing_page.briefing.html", "deployed.dashboard.scan.html")
    assert public_html == candidate_html
    assert trust_state.edition_id in public_html
    assert "2026-08-10T12:33:00+00:00" in public_html
    assert "dst_" + "2" * 64 in public_html
    assert "current" in public_html
    assert "dst_" + "3" * 64 in public_html
    assert "stale" in public_html
    assert "agrural_paranagua.soybean.beans.fob" in public_html
    assert "src_agrural" in public_html
    assert "2026-08-10" in public_html
    assert "accepted" in public_html
    assert "obs_" + "4" * 64 in public_html
    assert "rev_" + "5" * 64 in public_html
    assert "499.50" not in public_html
    assert "BRL/saca" not in public_html
    assert "raw artifact content" not in public_html


def _public_trust_state() -> EditionPublicTrustState:
    return EditionPublicTrustState(
        edition_id="edn_" + "1" * 64,
        generated_at=datetime(2026, 8, 10, 12, 33, tzinfo=timezone.utc),
        critical_freshness={"dst_" + "2" * 64: FreshnessState.CURRENT},
        degraded_dataset_ids=(),
        critical_numbers=(
            CriticalNumberProvenance(
                label="agrural_paranagua.soybean.beans.fob",
                source_id="src_agrural",
                dataset_id="dst_" + "2" * 64,
                dataset_key="agrural_paranagua",
                as_of_date=date(2026, 8, 10),
                quality_state=QualityState.ACCEPTED,
                observation_id="obs_" + "4" * 64,
                revision_id="rev_" + "5" * 64,
            ),
        ),
    )


def _public_trust_state_with_degradation() -> EditionPublicTrustState:
    return EditionPublicTrustState(
        edition_id="edn_" + "1" * 64,
        generated_at=datetime(2026, 8, 10, 12, 33, tzinfo=timezone.utc),
        critical_freshness={
            "dst_" + "2" * 64: FreshnessState.CURRENT,
            "dst_" + "3" * 64: FreshnessState.STALE,
        },
        degraded_dataset_ids=("dst_" + "3" * 64,),
        critical_numbers=(
            CriticalNumberProvenance(
                label="agrural_paranagua.soybean.beans.fob",
                source_id="src_agrural",
                dataset_id="dst_" + "3" * 64,
                dataset_key="agrural_paranagua",
                as_of_date=date(2026, 8, 10),
                quality_state=QualityState.ACCEPTED,
                observation_id="obs_" + "4" * 64,
                revision_id="rev_" + "5" * 64,
            ),
        ),
    )


def _stub_static_generation_dependencies(monkeypatch) -> None:
    monkeypatch.setattr(generate_html, "validate_players", lambda: [])
    monkeypatch.setattr(
        generate_html,
        "_safe_call",
        lambda _fn, label: "" if label == "briefing" else None,
    )


def test_safe_call_keeps_valid_briefing_that_mentions_failed_layers():
    briefing = "Data freshness\n- PSD: fetch failed; using last known good data"

    assert generate_html._safe_call(lambda: briefing, "briefing") == briefing
