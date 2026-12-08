"""A headless Chrome, driven over the DevTools protocol (CDP), for publishers
that only answer a JavaScript browser.

DCE runs an anti-bot check (瑞数) on dce.com.cn: a client that runs no
JavaScript gets HTTP 412 and a challenge script, and a browser that announces
automation (``navigator.webdriver``, a ``HeadlessChrome`` user agent) is served
HTTP 400 after the challenge. So the verifier runs a real Chrome, headless,
with no automation flag and the browser's own user agent minus the
``Headless`` marker, and makes its requests from inside the page, where the
site's own script signs them. It reads a handful of public pages a day.

Nothing here opens a window: Chrome always starts with ``--headless=new``.

The binary is ``$VERIFY_CHROME`` when set (the census workflow points it at
the Chrome ``browser-actions/setup-chrome`` installs), else the first Chrome or
Chromium on ``PATH``, else the macOS application. None of them is a
``BrowserUnavailable`` with the reason, never a silent skip.
"""

from __future__ import annotations

import contextlib
import json
import os
import shutil
import signal
import subprocess
import sys
import tempfile
import time
import urllib.request
from pathlib import Path
from types import TracebackType
from typing import Any

from websockets.sync.client import ClientConnection, connect

_CANDIDATES = (
    "google-chrome", "google-chrome-stable", "chrome", "chromium", "chromium-browser",
    "/Applications/Google Chrome.app/Contents/MacOS/Google Chrome",
)
_START_TIMEOUT_S = 20.0
_CALL_TIMEOUT_S = 60.0


class BrowserUnavailable(RuntimeError):
    """Chrome could not be found, started or driven."""


def chrome_binary() -> str:
    explicit = os.environ.get("VERIFY_CHROME", "").strip()
    if explicit:
        if not (Path(explicit).is_file() and os.access(explicit, os.X_OK)):
            raise BrowserUnavailable(f"VERIFY_CHROME={explicit} is not an executable Chrome")
        return explicit
    for name in _CANDIDATES:
        found = shutil.which(name) or (name if Path(name).is_file() else None)
        if found:
            return found
    raise BrowserUnavailable(f"no Chrome found (set VERIFY_CHROME; looked for {', '.join(_CANDIDATES)})")


class HeadlessChrome:
    """One headless Chrome with a fresh profile and one page, closed on exit."""

    def __init__(self, binary: str | None = None) -> None:
        self._binary = binary
        self._process: subprocess.Popen[bytes] | None = None
        self._profile: str | None = None
        self._socket: ClientConnection | None = None
        self._next_id = 0

    def __enter__(self) -> HeadlessChrome:
        try:
            self._start()
        except BaseException:
            self.close()
            raise
        return self

    def __exit__(self, kind: type[BaseException] | None, exc: BaseException | None, tb: TracebackType | None) -> None:
        self.close()

    def _start(self) -> None:
        binary = self._binary or chrome_binary()
        self._profile = tempfile.mkdtemp(prefix="verify-chrome-")
        args = [
            binary, "--headless=new", "--remote-debugging-port=0", f"--user-data-dir={self._profile}",
            "--no-first-run", "--no-default-browser-check", "--disable-extensions",
            # dce.com.cn answers plain HTTP only; Chrome's HTTPS-first upgrade would fail the load.
            "--disable-features=HttpsUpgrades,HttpsFirstBalancedModeAutoEnable",
            # Without this Chrome sets navigator.webdriver, which the anti-bot check refuses.
            "--disable-blink-features=AutomationControlled",
            "about:blank",
        ]
        if sys.platform.startswith("linux"):
            args.insert(1, "--no-sandbox")  # GitHub's runners, as scripts/smoke_site.py does
        try:
            self._process = subprocess.Popen(args, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
                                             start_new_session=True)
        except OSError as exc:
            raise BrowserUnavailable(f"could not start Chrome at {binary}: {exc}") from exc
        port_file = Path(self._profile) / "DevToolsActivePort"
        deadline = time.monotonic() + _START_TIMEOUT_S
        while not (port_file.is_file() and port_file.read_text().strip()):
            if self._process.poll() is not None:
                raise BrowserUnavailable(f"Chrome at {binary} exited at start (status {self._process.returncode})")
            if time.monotonic() > deadline:
                raise BrowserUnavailable(f"Chrome at {binary} opened no DevTools port in {_START_TIMEOUT_S:g} s")
            time.sleep(0.1)
        port = port_file.read_text().split()[0]
        try:
            with urllib.request.urlopen(f"http://127.0.0.1:{port}/json/list", timeout=10) as answer:
                targets = json.load(answer)
            page = next(t["webSocketDebuggerUrl"] for t in targets if t.get("type") == "page")
            self._socket = connect(page, max_size=None, open_timeout=10)
        except (OSError, StopIteration, KeyError, ValueError) as exc:
            raise BrowserUnavailable(f"could not attach to Chrome's page over DevTools: {exc!r}") from exc
        version = self.call("Browser.getVersion")
        agent = str(version.get("userAgent", "")).replace("HeadlessChrome", "Chrome")
        self.call("Network.enable")
        self.call("Network.setUserAgentOverride", userAgent=agent)
        self.call("Page.enable")

    def call(self, method: str, **params: Any) -> dict[str, Any]:
        """One DevTools command; its ``result``, or ``BrowserUnavailable`` on an error or a timeout."""
        if self._socket is None:
            raise BrowserUnavailable("the browser is not running")
        self._next_id += 1
        ident = self._next_id
        self._socket.send(json.dumps({"id": ident, "method": method, "params": params}))
        deadline = time.monotonic() + _CALL_TIMEOUT_S
        while True:
            try:
                message = json.loads(self._socket.recv(timeout=max(0.1, deadline - time.monotonic())))
            except TimeoutError as exc:
                raise BrowserUnavailable(f"{method} got no answer in {_CALL_TIMEOUT_S:g} s") from exc
            except Exception as exc:  # noqa: BLE001 — a dropped socket is the browser gone, said as such
                raise BrowserUnavailable(f"{method}: the DevTools connection failed: {exc!r}") from exc
            if message.get("id") != ident:
                continue  # an event; nothing here subscribes to one
            if "error" in message:
                raise BrowserUnavailable(f"{method} failed: {message['error']}")
            result: dict[str, Any] = message.get("result", {})
            return result

    def navigate(self, url: str) -> None:
        answer = self.call("Page.navigate", url=url)
        if answer.get("errorText"):
            raise BrowserUnavailable(f"loading {url} failed: {answer['errorText']}")

    def evaluate(self, expression: str) -> Any:
        """Run ``expression`` in the page, awaiting a promise; its JSON value."""
        answer = self.call("Runtime.evaluate", expression=expression, awaitPromise=True, returnByValue=True)
        if "exceptionDetails" in answer:
            detail = answer["exceptionDetails"].get("exception", {}).get("description") or answer["exceptionDetails"]
            raise BrowserUnavailable(f"the page raised: {detail}")
        return answer.get("result", {}).get("value")

    def close(self) -> None:
        if self._socket is not None:
            with contextlib.suppress(Exception):  # closing a dead socket is not news
                self._socket.close()
            self._socket = None
        if self._process is not None:
            if self._process.poll() is None:
                try:
                    os.killpg(self._process.pid, signal.SIGTERM)  # Chrome's renderer and GPU children too
                except (ProcessLookupError, PermissionError):
                    self._process.terminate()
                try:
                    self._process.wait(timeout=10)
                except subprocess.TimeoutExpired:
                    os.killpg(self._process.pid, signal.SIGKILL)
                    self._process.wait(timeout=10)
            self._process = None
        if self._profile is not None:
            shutil.rmtree(self._profile, ignore_errors=True)
            self._profile = None
