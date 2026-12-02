"""The post-deploy smoke retries a published asset until a deadline.

Observed 2026-12-02 (Refresh Prices run 46821259639): `deploy-pages` reported
success, the smoke asked for `assets/LICENSE.lightweight-charts` once about 6 s
later, got an error and failed the run, yet the file was served 200 minutes
afterwards. A Pages propagation blip is not a missing asset. A real 404 still
fails, but only once the deadline has passed.
"""

from __future__ import annotations

from pathlib import Path
from urllib.error import HTTPError

from scripts import smoke_site
from trust.site_promotion import PUBLISHED_ASSETS

BASE = "https://example.test/site/"


class _Clock:
    def __init__(self) -> None:
        self.t = 0.0

    def __call__(self) -> float:
        return self.t

    def sleep(self, seconds: float) -> None:
        self.t += seconds


class _Response:
    status = 200

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False


def _not_found(url: str) -> HTTPError:
    return HTTPError(url, 404, "Not Found", hdrs=None, fp=None)  # type: ignore[arg-type]


def test_an_asset_that_fails_once_then_serves_is_found():
    flaky = PUBLISHED_ASSETS[0]
    calls: dict[str, int] = {}

    def opener(url: str, timeout: float):
        calls[url] = calls.get(url, 0) + 1
        if url.endswith(flaky) and calls[url] == 1:
            raise ConnectionResetError("propagation blip")
        return _Response()

    clock = _Clock()
    found = smoke_site._available_assets(
        None, BASE, timeout=60, interval=2, opener=opener, sleep=clock.sleep, clock=clock,
    )
    assert found == set(PUBLISHED_ASSETS)
    assert calls[BASE + flaky] == 2
    assert clock.t == 2.0  # one wait, then the retry succeeded


def test_an_asset_that_always_404s_is_missing_after_the_deadline(capsys):
    gone = PUBLISHED_ASSETS[0]

    def opener(url: str, timeout: float):
        if url.endswith(gone):
            raise _not_found(url)
        return _Response()

    clock = _Clock()
    found = smoke_site._available_assets(
        None, BASE, timeout=60, interval=2, opener=opener, sleep=clock.sleep, clock=clock,
    )
    assert gone not in found
    assert found == set(PUBLISHED_ASSETS) - {gone}
    assert clock.t >= 60  # it waited the deadline out before calling it missing
    assert "gave up" in capsys.readouterr().out


def test_every_asset_present_waits_for_nothing():
    clock = _Clock()
    found = smoke_site._available_assets(
        None, BASE, timeout=60, interval=2,
        opener=lambda url, timeout: _Response(), sleep=clock.sleep, clock=clock,
    )
    assert found == set(PUBLISHED_ASSETS)
    assert clock.t == 0.0


def test_a_missing_file_under_root_fails_at_once(tmp_path: Path):
    present = PUBLISHED_ASSETS[0]
    (tmp_path / present).parent.mkdir(parents=True, exist_ok=True)
    (tmp_path / present).write_text("x")

    def no_sleep(seconds: float) -> None:
        raise AssertionError("a local root is never retried")

    found = smoke_site._available_assets(tmp_path, None, sleep=no_sleep)
    assert found == {present}
