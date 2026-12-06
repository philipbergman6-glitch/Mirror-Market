"""Browser probes run in isolation and get one serial re-run for transient failures.

After #735 put 4 headless Chromes on the 4-vCPU runner at once, every red smoke
lost exactly the first batch of four (CI runs 47132041112, 47326755957,
47362569452: "browser timed out at 1440px" on index/scan/briefing/players), and
two runs lost one page to `net::ERR_CERT_VERIFIER_CHANGED` (47362569452,
47462342400). Neither says anything about the page. A probe that hits one is
re-run once, alone, after the pool; a second failure stays a FAIL.
"""

from __future__ import annotations

import re
import subprocess
from pathlib import Path

import pytest

from scripts import smoke_site

OK = '<html><head><meta name="qa-overflow" content="ok"></head><body></body></html>'
CERT_CHANGED = (
    "[1:2:1204/152109.1:ERROR:components/headless/command_handler/"
    "headless_command_handler.cc:403] Page load failed: net::ERR_CERT_VERIFIER_CHANGED\n"
)
RESET = (
    "[1:2:1204/152109.1:ERROR:components/headless/command_handler/"
    "headless_command_handler.cc:403] Page load failed: net::ERR_CONNECTION_RESET\n"
)


@pytest.fixture
def one_page(monkeypatch):
    monkeypatch.setattr(smoke_site, "expected_site_paths", lambda **_: ["players.html"])


def _profile(command: list[str]) -> Path:
    found = [a for a in command if a.startswith("--user-data-dir=")]
    assert len(found) == 1, command
    return Path(found[0].split("=", 1)[1])


def test_each_probe_gets_its_own_fresh_profile_dir_removed_afterwards(monkeypatch):
    monkeypatch.setattr(smoke_site, "expected_site_paths", lambda **_: ["a.html", "b.html", "c.html"])
    seen: list[tuple[Path, bool, list[str]]] = []

    def run(command, **kwargs):
        profile = _profile(command)
        seen.append((profile, profile.is_dir(), list(profile.iterdir()) if profile.is_dir() else []))
        (profile / "Default").mkdir()  # Chrome writes into it
        return subprocess.CompletedProcess(command, 0, stdout=OK, stderr="")

    monkeypatch.setattr(smoke_site.subprocess, "run", run)
    assert smoke_site._viewport_failures("https://example.test/", "chrome") == []
    assert len(seen) == 6
    assert len({profile for profile, _, _ in seen}) == 6  # never shared
    assert all(existed and contents == [] for _, existed, contents in seen)  # fresh and empty
    assert not any(profile.exists() for profile, _, _ in seen)  # cleaned up


def _scripted(monkeypatch, outcomes: dict[tuple[int, str], list]) -> list[tuple[int, str]]:
    """Each (width, page) answers from its own list in turn: a str is stdout, an exception is raised,
    a (stdout, stderr) tuple is both. Pages with no script answer OK."""
    calls: list[tuple[int, str]] = []

    def run(command, **kwargs):
        width = int(re.search(r"--window-size=(\d+),", " ".join(command)).group(1))
        key = (width, command[-1].rsplit("/", 1)[1])
        calls.append(key)
        answer = outcomes.get(key, [OK]).pop(0) if outcomes.get(key) else OK
        if isinstance(answer, BaseException):
            raise answer
        stdout, stderr = answer if isinstance(answer, tuple) else (answer, "")
        return subprocess.CompletedProcess(command, 0, stdout=stdout, stderr=stderr)

    monkeypatch.setattr(smoke_site.subprocess, "run", run)
    return calls


def _timeout():
    return subprocess.TimeoutExpired(["chrome"], 30)


def test_a_timeout_is_rerun_alone_after_the_pool_and_a_measured_pass_counts(monkeypatch, capsys):
    monkeypatch.setattr(smoke_site, "expected_site_paths", lambda **_: ["a.html", "b.html"])
    calls = _scripted(monkeypatch, {(1440, "a.html"): [_timeout(), OK]})
    assert smoke_site._viewport_failures("https://example.test/", "chrome") == []
    # every first-pass probe first, then the one re-run
    assert sorted(calls[:4]) == sorted([(1440, "a.html"), (1440, "b.html"), (390, "a.html"), (390, "b.html")])
    assert calls[4:] == [(1440, "a.html")]
    out = capsys.readouterr().out
    assert "RETRY: browser timed out at 1440px: a.html — re-running alone" in out
    assert "RETRY: 1440px a.html measured on the re-run alone" in out


def test_a_second_timeout_stays_a_fail_and_says_it_was_rerun(monkeypatch, one_page, capsys):
    calls = _scripted(monkeypatch, {(390, "players.html"): [_timeout(), _timeout()]})
    failures = smoke_site._viewport_failures("https://example.test/", "chrome")
    assert failures == ["browser timed out at 390px: players.html (again when re-run alone)"]
    assert calls.count((390, "players.html")) == 2  # one re-run, never more
    assert "RETRY: browser timed out at 390px: players.html — re-running alone" in capsys.readouterr().out


def test_a_cert_verifier_change_is_rerun_alone(monkeypatch, one_page, capsys):
    calls = _scripted(monkeypatch, {(1440, "players.html"): [("", CERT_CHANGED), OK]})
    assert smoke_site._viewport_failures("https://example.test/", "chrome") == []
    assert calls.count((1440, "players.html")) == 2
    assert (
        "RETRY: viewport probe incomplete at 1440px: players.html — page load failed "
        "(net::ERR_CERT_VERIFIER_CHANGED); nothing measured — re-running alone"
    ) in capsys.readouterr().out


def test_a_rerun_that_fails_differently_reports_both(monkeypatch, one_page):
    _scripted(monkeypatch, {(1440, "players.html"): [("", CERT_CHANGED), _timeout()]})
    assert smoke_site._viewport_failures("https://example.test/", "chrome") == [
        "browser timed out at 1440px: players.html (re-run alone; first try: viewport probe incomplete "
        "at 1440px: players.html — page load failed (net::ERR_CERT_VERIFIER_CHANGED); nothing measured)"
    ]


@pytest.mark.parametrize("answer, expected", [
    (("", RESET), "page load failed (net::ERR_CONNECTION_RESET)"),
    ('<html><head><meta name="qa-overflow" content="overflow:9"></head></html>', "viewport overflow"),
])
def test_a_failure_about_the_page_is_not_rerun(monkeypatch, one_page, capsys, answer, expected):
    calls = _scripted(monkeypatch, {(1440, "players.html"): [answer, OK]})
    failures = smoke_site._viewport_failures("https://example.test/", "chrome")
    assert len(failures) == 1 and expected in failures[0]
    assert calls.count((1440, "players.html")) == 1
    assert "RETRY" not in capsys.readouterr().out
