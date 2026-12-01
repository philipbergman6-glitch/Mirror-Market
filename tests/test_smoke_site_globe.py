"""The smoke proves the front page's globe drew a frame, not only that its layout fits.

E1 (2026-12-01): under the smoke's own Chrome flags the front page rendered "Edition failed to
load: THREE.WebGLRenderer: Error creating WebGL context." and the smoke still passed, because the
probe read only the `qa-overflow` layout marker. The page now reports the globe in its own
marker, `qa-globe`: `pending` (template default), `drawn` (three.js rendered a frame on a live
WebGL context) or `failed: <reason>`. index.html must carry it and it must say `drawn`.
"""

from __future__ import annotations

import subprocess

import pytest

from scripts import smoke_site


def _page(globe: str | None, overflow: str = "ok") -> str:
    marker = f'<meta name="qa-globe" content="{globe}">' if globe is not None else ""
    return f'<html><head><meta name="qa-overflow" content="{overflow}">{marker}</head><body></body></html>'


def _browser(monkeypatch, stdout: str) -> list[list[str]]:
    calls: list[list[str]] = []

    def run(command, **kwargs):
        calls.append(command)
        return subprocess.CompletedProcess(command, 0, stdout=stdout, stderr="")

    monkeypatch.setattr(smoke_site.subprocess, "run", run)
    return calls


@pytest.fixture
def front(monkeypatch):
    monkeypatch.setattr(smoke_site, "expected_site_paths", lambda **_: ["index.html"])


@pytest.fixture
def market(monkeypatch):
    monkeypatch.setattr(smoke_site, "expected_site_paths", lambda **_: ["markets/cbot.html"])


def test_a_drawn_globe_passes(monkeypatch, front):
    _browser(monkeypatch, _page("drawn"))
    assert smoke_site._viewport_failures("http://127.0.0.1:1/", "chrome") == []


def test_a_globe_that_failed_to_load_fails_the_smoke_with_its_reason(monkeypatch, front):
    _browser(monkeypatch, _page("failed: THREE.WebGLRenderer: Error creating WebGL context."))
    failures = smoke_site._viewport_failures("http://127.0.0.1:1/", "chrome")
    assert failures == [
        f"globe did not render at {w}px: index.html — THREE.WebGLRenderer: Error creating WebGL context."
        for w in (1440, 390)
    ]


def test_a_globe_still_pending_when_the_budget_ends_fails_the_smoke(monkeypatch, front):
    _browser(monkeypatch, _page("pending"))
    failures = smoke_site._viewport_failures("http://127.0.0.1:1/", "chrome")
    assert len(failures) == 2
    assert failures[0].startswith("globe did not render at 1440px: index.html — no frame drawn within the")


def test_a_front_page_without_the_globe_marker_fails_the_smoke(monkeypatch, front):
    _browser(monkeypatch, _page(None))
    failures = smoke_site._viewport_failures("http://127.0.0.1:1/", "chrome")
    assert failures[0] == "globe did not render at 1440px: index.html — the page carries no qa-globe marker"


def test_a_layout_overflow_on_the_front_page_is_still_reported(monkeypatch, front):
    _browser(monkeypatch, _page("drawn", overflow="overflow:12"))
    failures = smoke_site._viewport_failures("http://127.0.0.1:1/", "chrome")
    assert failures[0] == "viewport overflow at 1440px: index.html (overflow:12)"


def test_a_page_without_a_globe_needs_no_globe_marker(monkeypatch, market):
    _browser(monkeypatch, _page(None))
    assert smoke_site._viewport_failures("http://127.0.0.1:1/", "chrome") == []


def test_the_browser_runs_webgl_on_software_gl(monkeypatch, front):
    """No GPU on a CI runner: WebGL runs on ANGLE's SwiftShader backend, which Chrome only allows
    with --enable-unsafe-swiftshader. Measured 2026-12-01 against the real front page (E1):
    macOS Chrome 158 and Linux Chromium 156 both drew with these two flags inside the 1500 ms
    budget. --disable-gpu is gone: on Chrome 158 it left the page no WebGL context (the E1
    failure), and with SwiftShader beside it Chrome hung past 45 s.
    """
    calls = _browser(monkeypatch, _page("drawn"))
    smoke_site._viewport_failures("http://127.0.0.1:1/", "chrome")
    assert calls
    for c in calls:
        assert "--use-angle=swiftshader" in c and "--enable-unsafe-swiftshader" in c, c
        assert "--disable-gpu" not in c, c
