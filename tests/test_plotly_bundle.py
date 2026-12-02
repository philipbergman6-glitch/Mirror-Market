"""M15 (QA 2026-12-01): the headline's Plotly is a self-hosted partial bundle.

The full 4.6 MB build from cdn.plot.ly carried ~40 trace types; scan.html
draws scatter, bar and (when a leg has OHLC) candlestick. Market pages draw no
Plotly figure at all — their ledger is inline SVG — so they load none.
"""

from __future__ import annotations

import re
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
TEMPLATES = ROOT / "app" / "templates"
BUNDLE = "plotly-finance-2.35.0.min.js"


def _bundle_traces() -> set[str]:
    text = (ROOT / "app" / "assets" / BUNDLE).read_text(encoding="utf-8")
    return set(re.findall(r'moduleType:"trace",name:"([a-z]+)"', text))


def test_no_template_loads_plotly_from_a_third_party_host():
    hits = [p.name for p in TEMPLATES.rglob("*.j2") if "cdn.plot.ly" in p.read_text(encoding="utf-8")]
    assert hits == []


def test_the_headline_loads_the_self_hosted_bundle_and_market_pages_load_none():
    dashboard = (TEMPLATES / "dashboard.html.j2").read_text(encoding="utf-8")
    assert f'<script src="{{{{ root }}}}assets/{BUNDLE}"></script>' in dashboard
    market = (TEMPLATES / "market_page.html.j2").read_text(encoding="utf-8")
    assert "plotly" not in market.lower()


def test_the_bundle_draws_every_trace_type_the_chart_builders_construct():
    """A figure whose trace type the partial bundle lacks renders blank, with
    no error a build would see. Every ``go.<Trace>(`` the builders call must be
    registered in the shipped bundle."""
    used = set()
    for src in (ROOT / "app" / "charts.py", ROOT / "scripts" / "generate_html.py"):
        used |= {m.lower() for m in re.findall(r"\bgo\.([A-Z][A-Za-z]+)\(", src.read_text(encoding="utf-8"))}
    used -= {"figure"}
    assert used, "no trace constructors found: the regex no longer matches the builders"
    assert used <= _bundle_traces(), sorted(used - _bundle_traces())


def test_bundle_and_licence_ship_and_are_published_assets():
    from trust.site_promotion import PUBLISHED_ASSETS

    assert (ROOT / "app" / "assets" / BUNDLE).stat().st_size < 1_500_000
    assert "MIT License" in (ROOT / "app" / "assets" / "LICENSE.plotly").read_text(encoding="utf-8")
    assert f"assets/{BUNDLE}" in PUBLISHED_ASSETS
    assert "assets/LICENSE.plotly" in PUBLISHED_ASSETS
