"""A server-side hiccup on one published page is retried, briefly, before it fails the smoke.

Update Dashboard run 49124789947 (2026-12-13, main a84157c7) deployed, then its smoke
crashed on ``HTTP Error 503: Service Unavailable`` from GitHub Pages while reading one
page in ``_load_remote``; the site served 200 moments later and the next world-edition
deploy smoked clean. The propagation wait and the asset check already retry; the page
read did not. A 5xx or a dropped connection is asked again after 10 s and 30 s; a 4xx
(a page that is really missing) and a third 5xx still fail.
"""

from __future__ import annotations

from email.message import Message
from urllib.error import HTTPError, URLError

import pytest

from scripts import smoke_site

URL = "https://example.test/Mirror-Market/players.html"


def _http_error(code: int) -> HTTPError:
    return HTTPError(URL, code, "boom", Message(), None)


def _script(*outcomes):
    calls: list[str] = []
    queue = list(outcomes)

    def fetch(url: str) -> str:
        calls.append(url)
        outcome = queue.pop(0)
        if isinstance(outcome, BaseException):
            raise outcome
        return outcome

    return fetch, calls


def test_a_503_then_200_reads_the_page_after_one_wait():
    fetch, calls = _script(_http_error(503), "<html>ok</html>")
    waits: list[float] = []
    assert smoke_site._fetch_page(URL, fetch=fetch, sleep=waits.append) == "<html>ok</html>"
    assert calls == [URL, URL]
    assert waits == [10]


def test_a_dropped_connection_is_retried_like_a_5xx():
    fetch, calls = _script(URLError("connection reset"), _http_error(502), "<html>ok</html>")
    waits: list[float] = []
    assert smoke_site._fetch_page(URL, fetch=fetch, sleep=waits.append) == "<html>ok</html>"
    assert waits == [10, 30]


def test_three_5xx_fail_and_name_every_attempt():
    fetch, calls = _script(_http_error(503), _http_error(503), _http_error(500))
    with pytest.raises(RuntimeError, match=r"players\.html.*3 attempts.*503.*503.*500"):
        smoke_site._fetch_page(URL, fetch=fetch, sleep=lambda _s: None)
    assert len(calls) == 3


def test_a_404_is_not_retried():
    fetch, calls = _script(_http_error(404))
    with pytest.raises(HTTPError):
        smoke_site._fetch_page(URL, fetch=fetch, sleep=lambda _s: pytest.fail("a 404 must not wait"))
    assert calls == [URL]


def test_load_remote_reads_pages_through_the_retrying_fetch(monkeypatch):
    monkeypatch.setattr(smoke_site, "expected_site_paths", lambda **_: ["players.html"])
    fetch, calls = _script(_http_error(503), "<html>ok</html>")
    monkeypatch.setattr(smoke_site, "_fetch", fetch)
    monkeypatch.setattr(smoke_site.time, "sleep", lambda _s: None)
    assert smoke_site._load_remote("https://example.test/Mirror-Market") == {"players.html": "<html>ok</html>"}
    assert len(calls) == 2
