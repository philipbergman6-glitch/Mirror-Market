"""Smoke a private site candidate or the real public GitHub Pages artifact."""

from __future__ import annotations

import argparse
import contextlib
import os
import re
import shutil
import signal
import subprocess
import sys
import tempfile
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from datetime import datetime, timezone
from http.server import SimpleHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.error import HTTPError, URLError
from urllib.request import urlopen

from bs4 import BeautifulSoup

PROJECT_ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(PROJECT_ROOT))

from trust.site_promotion import (  # noqa: E402
    PUBLISHED_ASSETS,
    expected_site_paths,
    verify_site_candidate,
)


def _load_local(root: Path) -> dict[str, str]:
    return {
        path: (root / path).read_text(encoding="utf-8")
        for path in expected_site_paths()
        if (root / path).is_file()
    }


def _fetch(url: str) -> str:
    with urlopen(url, timeout=30) as response:  # noqa: S310 - explicit smoke target
        if response.status != 200:
            raise RuntimeError(f"{url}: HTTP {response.status}")
        return response.read().decode("utf-8")


PAGE_RETRY_WAITS = (10, 30)  # seconds before the 2nd and 3rd read of one page


def _fetch_page(url: str, *, fetch=None, sleep=None) -> str:
    """Read one published page, asking again after a 5xx or a dropped connection.

    GitHub Pages answers a burst of 503s right after a deploy (Update Dashboard run
    49124789947 smoked red on one while the site served 200 moments later). A 4xx is a
    page that is really missing and fails at once; a third 5xx fails, naming every try.
    """
    fetch = fetch or _fetch
    sleep = sleep or time.sleep
    errors: list[str] = []
    for attempt in range(len(PAGE_RETRY_WAITS) + 1):
        if attempt:
            sleep(PAGE_RETRY_WAITS[attempt - 1])
        try:
            return fetch(url)
        except HTTPError as exc:
            if exc.code < 500:
                raise
            errors.append(f"HTTP {exc.code}")
        except URLError as exc:
            errors.append(str(exc.reason) or type(exc).__name__)
        print(f"page read: {url} — {errors[-1]} (attempt {attempt + 1})")
    raise RuntimeError(f"{url}: not served after {len(errors)} attempts: {'; '.join(errors)}")


def _load_remote(base_url: str) -> dict[str, str]:
    base = base_url.rstrip("/") + "/"
    return {path: _fetch_page(base + path) for path in expected_site_paths()}


def _generated_at(html: str) -> datetime | None:
    stamp = BeautifulSoup(html, "html.parser").select_one(
        'meta[name="mirror-market-generated-at"]'
    )
    raw = stamp.get("content", "") if stamp else ""
    try:
        generated = datetime.fromisoformat(str(raw))
    except (TypeError, ValueError):
        return None
    return generated if generated.tzinfo else generated.replace(tzinfo=timezone.utc)


def _candidate_stamp(candidate: Path) -> datetime:
    index = candidate / "index.html"
    if not index.is_file():
        raise SystemExit(f"--candidate {candidate}: no index.html to read a generation stamp from")
    stamp = _generated_at(index.read_text(encoding="utf-8"))
    if stamp is None:
        raise SystemExit(f"--candidate {candidate}: index.html carries no generation stamp")
    return stamp


def _wait_for_propagation(
    base_url: str,
    expected: datetime,
    *,
    timeout: float,
    interval: float,
    fetch=_fetch,
    sleep=time.sleep,
    clock=time.monotonic,
) -> bool:
    """Block until the public index carries the candidate's own stamp, or give up.

    GitHub Pages reports a deployment as done before its CDN serves it
    everywhere: observed 2026-09-17, the public index still carried the
    previous night's edition 37 s after `deploy-pages` returned, and the
    promotion-window check then failed a deploy that had in fact succeeded.
    So the smoke asks the live site for the stamp it just uploaded and only
    grades what it sees once that stamp — or a newer one — is what comes back.

    Returns False on timeout. The caller records that failure and also grades
    the served pages, retaining both propagation and content diagnostics.
    """
    url = base_url.rstrip("/") + "/index.html"
    deadline = clock() + timeout
    while True:
        try:
            served = _generated_at(fetch(url))
        except Exception as exc:  # noqa: BLE001 — a 404 mid-propagation is expected
            served = None
            print(f"propagation: index not readable yet ({exc})")
        if served is not None and served >= expected:
            print(f"propagation: public index carries {served.isoformat()}; recovered before deadline")
            return True
        if clock() >= deadline:
            print(
                f"propagation: gave up after {int(timeout)}s — public index carries "
                f"{served.isoformat() if served else 'no stamp'}, candidate is "
                f"{expected.isoformat()}"
            )
            return False
        sleep(interval)


def _candidate_failures(pages: dict[str, str], expected: datetime) -> list[str]:
    """A recent prior edition must not pass as the candidate just deployed."""
    failures = []
    for path, html in pages.items():
        served = _generated_at(html)
        if served is None or served < expected:
            failures.append(
                f"{path}: candidate {expected.isoformat()} not visible; served "
                f"{served.isoformat() if served else 'no stamp'}"
            )
    return failures


def _chrome_binary(explicit: str | None) -> str | None:
    if explicit:
        return explicit
    candidates = (
        "google-chrome", "google-chrome-stable", "chromium", "chromium-browser",
        "/Applications/Google Chrome.app/Contents/MacOS/Google Chrome",
    )
    return next((candidate for candidate in candidates if Path(candidate).exists() or shutil.which(candidate)), None)


VIRTUAL_TIME_BUDGET_MS = 1500
_PAGE_LOAD_FAILED = re.compile(r"Page load failed: (\S+)")
#: Load errors about the browser's own environment, not the page: Chrome's certificate verifier was
#: reconfigured under an in-flight request (CI runs 47362569452, 47462342400). Re-run once, alone.
TRANSIENT_LOAD_ERRORS = frozenset({"net::ERR_CERT_VERIFIER_CHANGED"})


def _probe_failure(
    width: int,
    path: str,
    stdout: str,
    stderr: str,
    *,
    expected: datetime | None = None,
) -> str | None:
    """One browser probe's verdict: None when it measured a fit, else why not.

    Only a probe that *measured* something may say "viewport overflow". The
    page's own script writes `overflow:<px>` or `ok` into the `qa-overflow`
    marker. Anything else means nothing was measured, and that is a different
    failure with its own message — never an overflow and never a pass (#617):

    * Headless Chrome exits 0 when navigation fails: empty DOM, the reason
      only on stderr (`Page load failed: net::ERR_…`).
    * A page with no marker at all is not our page — a CDN error page, say
      GitHub's 404 ("Page not found · GitHub Pages"), which Chrome also dumps
      with exit 0. Before #617 both read as "viewport overflow (missing)".
    * `pending` is the template's default: the dump happened before the
      reporting script ran within the virtual-time budget.
    * With `expected`, a probe that measured an older edition than the
      candidate measured the wrong page, so its `ok` does not count.
    """
    where = f"at {width}px: {path}"
    load_failed = _PAGE_LOAD_FAILED.search(stderr)
    if load_failed:
        return f"viewport probe incomplete {where} — page load failed ({load_failed.group(1)}); nothing measured"
    soup = BeautifulSoup(stdout, "html.parser")
    meta = soup.select_one('meta[name="qa-overflow"]')
    if meta is None:
        title = soup.title.get_text(strip=True) if soup.title else ""
        shown = f"title {title!r}" if title else "empty document"
        return (
            f"viewport probe incomplete {where} — the browser rendered a page without "
            f"the qa-overflow marker ({shown}); nothing measured"
        )
    state = str(meta.get("content", ""))
    if state == "pending":
        return (
            f"viewport probe incomplete {where} — marker still 'pending' when the "
            f"{VIRTUAL_TIME_BUDGET_MS} ms virtual-time budget ended; nothing measured"
        )
    if state.startswith("overflow:"):
        return f"viewport overflow {where} ({state})"
    if state != "ok":
        return f"viewport probe unreadable {where} — marker {state!r}; nothing measured"
    globe = _globe_failure(width, path, soup)
    if globe:
        return globe
    if expected is not None:
        served = _generated_at(stdout)
        if served is None or served < expected:
            return (
                f"viewport probe measured another edition {where} — browser saw "
                f"{served.isoformat() if served else 'no stamp'}, candidate is "
                f"{expected.isoformat()}"
            )
    return None


# The front page's globe reports itself in its own marker (world/app.js qaGlobe, the template
# app/templates/world.html.j2): a layout that fits proves nothing about a globe that never drew —
# E1 (2026-12-01) passed this smoke with "Error creating WebGL context" on the page.
GLOBE_PAGES = frozenset({"index.html"})


def _globe_failure(width: int, path: str, soup: BeautifulSoup) -> str | None:
    """None when the page has no globe or its globe drew a frame; else why not."""
    meta = soup.select_one('meta[name="qa-globe"]')
    if meta is None:
        if path in GLOBE_PAGES:
            return f"globe did not render at {width}px: {path} — the page carries no qa-globe marker"
        return None
    state = str(meta.get("content", ""))
    if state == "drawn":
        return None
    if state.startswith("failed: "):
        why = state[len("failed: "):]
    elif state == "pending":
        why = f"no frame drawn within the {VIRTUAL_TIME_BUDGET_MS} ms virtual-time budget"
    else:
        why = f"marker {state!r}"
    return f"globe did not render at {width}px: {path} — {why}"


#: Browser probes at once (#701 speed). Each is its own headless Chrome with its own fresh profile,
#: but they still share the runner's CPUs: every probe renders in software (SwiftShader), and the
#: hosted runner has 4 vCPUs. At 4 at once (#735) the step went from a mean ~54 s serial to ~43 s,
#: and every red run lost exactly the first batch of four to the 30 s timeout (CI runs 47132041112,
#: 47326755957, 47362569452). 2 keeps part of the gain with headroom per browser; a probe that
#: still times out is re-run once, alone (_viewport_failures).
VIEWPORT_JOBS = 2
#: Wall-clock seconds one browser probe gets before it is a timeout.
PROBE_TIMEOUT_S = 30
VIEWPORTS = ((1440, 1000), (390, 844))


def _run_browser(command: list[str], *, timeout: float) -> subprocess.CompletedProcess[str]:
    """Run one browser in its own process group; on timeout kill the whole group, then re-raise.

    subprocess.run's timeout kills only Chrome's main process; its renderer and GPU children
    outlived it and kept the CPU busy through the solo re-run that exists to escape exactly that
    contention. POSIX only (os.killpg): the runners are Linux, development is macOS.
    """
    proc = subprocess.Popen(
        command, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True, start_new_session=True,
    )
    try:
        stdout, stderr = proc.communicate(timeout=timeout)
    except subprocess.TimeoutExpired:
        with contextlib.suppress(ProcessLookupError):  # the group exited between the timeout and the kill
            os.killpg(proc.pid, signal.SIGKILL)
        try:
            proc.communicate(timeout=5)  # reap; bounded in case a process outside the group holds a pipe
        except subprocess.TimeoutExpired:
            proc.wait()
        raise
    return subprocess.CompletedProcess(command, proc.returncode, stdout, stderr)


@dataclass(frozen=True)
class _Probe:
    """One probe's verdict (None = measured a fit) and whether the failure says nothing about the page."""

    verdict: str | None
    transient: bool = False


def _viewport_probe(
    base_url: str, chrome: str, width: int, height: int, path: str, expected: datetime | None,
) -> _Probe:
    """One page at one width: a verdict of None when it measured a fit, else the failure."""
    # Its own fresh profile: no lock, cache or first-run state shared with a probe running beside it.
    # A browser killed on timeout can leave a child still writing there, hence ignore_cleanup_errors.
    with tempfile.TemporaryDirectory(prefix="smoke-chrome-", ignore_cleanup_errors=True) as profile:
        command = [
            # Software WebGL for the globe on a GPU-less runner (tests/test_smoke_site_globe.py
            # has the measurements); --disable-gpu would leave the page no WebGL context.
            chrome, "--headless=new", "--use-angle=swiftshader", "--enable-unsafe-swiftshader", "--no-sandbox",
            "--run-all-compositor-stages-before-draw",
            f"--user-data-dir={profile}",
            f"--virtual-time-budget={VIRTUAL_TIME_BUDGET_MS}",
            f"--window-size={width},{height}", "--dump-dom",
            base_url.rstrip("/") + "/" + path,
        ]
        try:
            result = _run_browser(command, timeout=PROBE_TIMEOUT_S)
        except subprocess.TimeoutExpired:
            # A hung browser is a verdict, not a crash: name the page and
            # keep checking the rest, so the run summary shows the extent.
            return _Probe(f"browser timed out at {width}px: {path}", transient=True)
    if result.returncode:
        return _Probe(f"browser failed at {width}px: {path} (exit {result.returncode})")
    load_failed = _PAGE_LOAD_FAILED.search(result.stderr or "")
    return _Probe(
        _probe_failure(width, path, result.stdout, result.stderr or "", expected=expected),
        transient=load_failed is not None and load_failed.group(1) in TRANSIENT_LOAD_ERRORS,
    )


def _viewport_failures(
    base_url: str,
    chrome: str,
    *,
    expected: datetime | None = None,
    with_world: bool = True,
) -> list[str]:
    """Every page at every width, VIEWPORT_JOBS at once; failures in width-then-page order.

    A probe that times out or loses its load to a TRANSIENT_LOAD_ERRORS error measured nothing about
    the page, so it is re-run once, alone, after the pool, and says so on stdout (RETRY:). Its
    second verdict is final: a pass only when the re-run measured one, never a silent pass.
    """
    probes = [(w, h, path) for w, h in VIEWPORTS for path in expected_site_paths(with_world=with_world)]
    with ThreadPoolExecutor(max_workers=VIEWPORT_JOBS) as pool:
        results = list(pool.map(lambda pr: _viewport_probe(base_url, chrome, pr[0], pr[1], pr[2], expected), probes))
    # A transient failure gets one re-run, alone, once the pool is done; its second verdict is final.
    verdicts = []
    for (width, height, path), first in zip(probes, results, strict=True):
        if not first.transient:
            verdicts.append(first.verdict)
            continue
        print(f"RETRY: {first.verdict} — re-running alone")
        again = _viewport_probe(base_url, chrome, width, height, path, expected)
        if again.verdict is None:
            print(f"RETRY: {width}px {path} measured on the re-run alone")
            continue
        if again.verdict == first.verdict:
            verdicts.append(f"{again.verdict} (again when re-run alone)")
        else:
            verdicts.append(f"{again.verdict} (re-run alone; first try: {first.verdict})")
    return [v for v in verdicts if v]


def _serve(root: Path):
    handler = lambda *args, **kwargs: SimpleHTTPRequestHandler(  # noqa: E731
        *args, directory=str(root), **kwargs
    )
    server = ThreadingHTTPServer(("127.0.0.1", 0), handler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    return server, f"http://127.0.0.1:{server.server_port}/"


def _available_assets(
    root: Path | None,
    base_url: str | None,
    *,
    timeout: float = 60.0,
    interval: float = 2.0,
    max_interval: float = 15.0,
    opener=urlopen,
    sleep=time.sleep,
    clock=time.monotonic,
) -> set[str]:
    """Which non-page published files are actually there.

    Under ``root`` a missing file is missing at once: nothing is propagating.
    Against the live site each asset not yet served is retried with backoff
    until ``timeout``. Observed 2026-12-02 (Refresh Prices run 46821259639):
    one request about 6 s after `deploy-pages` returned failed for
    `assets/LICENSE.lightweight-charts`, and the file was served 200 soon
    after, so a single try turned a Pages blip into a red run. A real 404
    still comes back missing, once the deadline has passed.
    """
    if root is not None:
        return {asset for asset in PUBLISHED_ASSETS if (root / asset).is_file()}
    if base_url is None:
        raise ValueError("_available_assets needs a root or a base_url")
    base = base_url.rstrip("/") + "/"
    found: set[str] = set()
    reasons: dict[str, str] = {}
    deadline = clock() + timeout
    wait = interval
    while True:
        for asset in PUBLISHED_ASSETS:
            if asset in found:
                continue
            try:
                with opener(base + asset, timeout=30) as response:  # noqa: S310 - explicit smoke target
                    if response.status == 200:
                        found.add(asset)
                        continue
                    reasons[asset] = f"HTTP {response.status}"
            except Exception as exc:  # noqa: BLE001 — retried until the deadline
                reasons[asset] = str(exc) or type(exc).__name__
        missing = [asset for asset in PUBLISHED_ASSETS if asset not in found]
        if not missing:
            if reasons:
                print("assets: every published asset served; recovered before deadline")
            return found
        detail = "; ".join(f"{asset}: {reasons[asset]}" for asset in missing)
        remaining = deadline - clock()
        if remaining <= 0:
            print(f"assets: gave up after {int(timeout)}s — not served: {detail}")
            return found
        print(f"assets: not served yet ({detail}); retrying in {min(wait, remaining):g}s")
        sleep(min(wait, remaining))
        wait = min(wait * 2, max_interval)


def _publication_latency_report(pages: dict[str, str], base_url: str | None) -> list[str]:
    """Measure generation -> publicly readable, the one leg nothing else can.

    Every other interval in the latency chain is observable from inside the
    build. This one is not: the deploy happens after the process that
    generated the page has exited, so the only way to learn it is to ask the
    live site and compare its own stamp against now. That is exactly what
    this smoke step is already doing, so it measures it here rather than
    inventing a second job to do the same fetch.

    It REPORTS and does not fail. A slow Pages deploy is a real operational
    fact and belongs in the log, but failing the post-deploy smoke over it
    would raise a deploy alert for a site that published correctly — and this
    step's failures block the publication outcome. The objective it is
    measured against is enforced in scripts/latency_report.py, which is where
    a threshold belongs.
    """
    if base_url is None:
        return []
    index = pages.get("index.html")
    if not index:
        return []
    generated = _generated_at(index)
    if generated is None:
        return []
    delay = datetime.now(timezone.utc) - generated
    print(
        f"PUBLICATION LATENCY: generated {generated.isoformat()}, publicly readable "
        f"within {int(delay.total_seconds())}s (upper bound — includes the wait "
        "before this check asked)"
    )
    return []


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser()
    source = parser.add_mutually_exclusive_group(required=True)
    source.add_argument("--root", type=Path)
    source.add_argument("--url")
    parser.add_argument("--browser", action="store_true")
    parser.add_argument("--chrome")
    parser.add_argument(
        "--candidate", type=Path,
        help=(
            "with --url: the local candidate just deployed. The smoke waits until the "
            "public index carries that candidate's generation stamp before grading, "
            "bounded by --propagation-timeout."
        ),
    )
    parser.add_argument("--propagation-timeout", type=float, default=240.0,
                        help="seconds to wait for the CDN to serve the candidate (default 240)")
    parser.add_argument("--propagation-interval", type=float, default=10.0)
    parser.add_argument("--asset-timeout", type=float, default=60.0,
                        help="with --url: seconds to keep retrying a published asset "
                             "that is not served yet (default 60)")
    parser.add_argument(
        "--without-world", action="store_true",
        help="the data pages alone (no world bundle): never a publishable candidate",
    )
    args = parser.parse_args(argv)
    with_world = not args.without_world
    if args.candidate and not args.url:
        parser.error("--candidate only makes sense with --url")

    propagation_failures: list[str] = []
    expected = None
    if args.url and args.candidate:
        expected = _candidate_stamp(args.candidate)
        propagated = _wait_for_propagation(
            args.url, expected,
            timeout=args.propagation_timeout, interval=args.propagation_interval,
        )
        if not propagated:
            propagation_failures.append("candidate propagation deadline exceeded; publication recovery unconfirmed")
    pages = _load_local(args.root) if args.root else _load_remote(args.url)
    assets = _available_assets(args.root, args.url, timeout=args.asset_timeout)
    verdict = verify_site_candidate(pages, assets=assets, with_world=with_world)
    failures = list(verdict.failures) + propagation_failures
    if expected is not None:
        failures.extend(_candidate_failures(pages, expected))
    failures.extend(_publication_latency_report(pages, args.url))

    server = None
    if args.browser:
        chrome = _chrome_binary(args.chrome)
        if chrome is None:
            failures.append("Chrome/Chromium is unavailable for viewport validation")
        else:
            if args.root:
                server, base_url = _serve(args.root)
            else:
                base_url = args.url
            try:
                failures.extend(_viewport_failures(base_url, chrome, expected=expected, with_world=with_world))
            finally:
                if server:
                    server.shutdown()

    if failures:
        for failure in failures:
            print(f"FAIL: {failure}")
        return 1
    print(f"PROMOTION CONTRACT PASSED: {len(pages)} URLs")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
