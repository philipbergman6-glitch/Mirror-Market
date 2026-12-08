"""DCE's own daily quotes (日行情, ``dayQuotes``), read the way a reader's browser does.

The product's fetcher reads Dalian prices from Sina Finance via AKShare. This
reads the exchange itself: the JSON its public report page
(``/frontend/dcereport/``) requests from ``/dcereport/publicweb/dailystat/
dayQuotes`` for one variety and one trade date, with its own parser. The
endpoint only answers requests the page's anti-bot script has signed, so the
live source runs a headless Chrome (``verify.browser``) and makes each request
from inside the page.

DCE stamps a trade date on each answer, never a publication time
(``VINTAGE_NOTE``).

``SavedDce`` replays answers saved as files (``dce_dayquotes_<v>_<yyyymmdd>.json``
and ``maxTradeDate.json``, the names ``LiveDce(save_to=…)`` writes), so a
check can be re-run on exactly what DCE said.
"""

from __future__ import annotations

import json
import re
import time
from dataclasses import dataclass
from datetime import date
from pathlib import Path
from types import TracebackType
from typing import Any, Protocol

from verify import browser

ORIGIN = "http://www.dce.com.cn"
FRONTEND_PATH = "/frontend/dcereport/"
DAY_QUOTES_PATH = "/dcereport/publicweb/dailystat/dayQuotes"
MAX_TRADE_DATE_PATH = "/dcereport/publicweb/maxTradeDate"
VINTAGE_NOTE = "publication time not stated"
IDENTITY = (
    f"DCE 日行情 dayQuotes (POST {DAY_QUOTES_PATH}, by variety and trade date), read in a headless "
    "browser past DCE's anti-bot check; the product's fetcher reads Sina Finance via AKShare, "
    "a different publisher's document"
)
_CHALLENGE_TIMEOUT_S = 45.0
# A GitHub runner's first browser was held at the challenge past the timeout and a
# fresh one went straight through (probe run 48030724307, 2026-12-08), so the page
# gets one more browser before DCE is reported down.
_PAGE_ATTEMPTS = 2


@dataclass(frozen=True)
class Variety:
    code: str
    name: str
    product: str      # the tolerance file's product: bean, meal or oil
    grid_cny: int     # the minimum price fluctuation (最小变动价位), CNY/MT


# DCE's trading rules: 1 CNY/MT for No.1, No.2 and meal; 2 CNY/MT for soybean oil
# (research/2026-11-25-accuracy-v4-v6-proposals.md, "DCE ticks").
VARIETIES: dict[str, Variety] = {
    "a": Variety("a", "豆一 No.1 soybean", "bean", 1),
    "b": Variety("b", "豆二 No.2 soybean", "bean", 1),
    "m": Variety("m", "豆粕 soybean meal", "meal", 1),
    "y": Variety("y", "豆油 soybean oil", "oil", 2),
}
# Block 01's leg labels name the variety, never the contract.
_LABEL_VARIETY = (
    (re.compile(r"\bNo\.?\s*1\b"), "a"),
    (re.compile(r"\bNo\.?\s*2\b"), "b"),
    (re.compile(r"\bMeal\b", re.IGNORECASE), "m"),
    (re.compile(r"\bOil\b", re.IGNORECASE), "y"),
)
_CONTRACT = re.compile(r"^([A-Za-z]{1,2})(\d{4})$")


class SourceUnavailable(RuntimeError):
    """DCE could not be reached, or refused the browser."""


class NoBrowser(SourceUnavailable):
    """The verifier has no headless browser to read DCE with: its own setup, not DCE."""


class DceDocumentError(ValueError):
    """DCE answered, but not with a document this parser can trust."""


def variety_of_label(label: str) -> str:
    named = [code for pattern, code in _LABEL_VARIETY if pattern.search(label)]
    if len(named) != 1:
        raise ValueError(f"leg label {label!r} names {len(named)} DCE soybean varieties, expected one")
    return named[0]


def variety_of_contract(contract: str) -> str:
    match = _CONTRACT.match(contract)
    if match is None or match.group(1).lower() not in VARIETIES:
        raise ValueError(f"{contract!r} is not a DCE soybean-complex contract (a/b/m/y + YYMM)")
    return match.group(1).lower()


def report_url(variety: str) -> str:
    return f"{ORIGIN}{FRONTEND_PATH}#/zh/dayFuturesQuotation?variety={variety}"


@dataclass(frozen=True)
class Quote:
    contract: str
    close: float | None        # 收盘价
    settlement: float | None   # 结算价
    open_interest: int | None  # 持仓量
    volume: int | None         # 成交量; 0 means the contract did not trade, and DCE's close is a carried price


@dataclass(frozen=True)
class DayQuotes:
    variety: str
    trade_date: date
    quotes: tuple[Quote, ...]  # empty: DCE held no session that day

    @property
    def by_contract(self) -> dict[str, Quote]:
        return {quote.contract: quote for quote in self.quotes}

    @property
    def most_held(self) -> Quote | None:
        held = [q for q in self.quotes if q.open_interest is not None]
        return max(held, key=lambda q: q.open_interest or 0) if held else None


def _envelope(document: bytes | str, what: str) -> Any:
    try:
        parsed = json.loads(document)
    except (ValueError, UnicodeDecodeError) as exc:
        head = document[:80] if isinstance(document, str) else document[:80].decode("utf-8", "replace")
        raise DceDocumentError(f"{what}: not JSON ({head!r})") from exc
    if not isinstance(parsed, dict) or parsed.get("success") is not True or parsed.get("code") != 200:
        message = parsed.get("msg") if isinstance(parsed, dict) else None
        raise DceDocumentError(f"{what}: DCE answered without success ({message!r})")
    return parsed.get("data")


def _price(raw: Any, where: str) -> float | None:
    if raw is None or (isinstance(raw, str) and raw.strip() in ("", "-", "--")):
        return None
    try:
        return float(str(raw).replace(",", ""))
    except ValueError as exc:
        raise DceDocumentError(f"{where}: price {raw!r} is not a number") from exc


def parse_day_quotes(document: bytes | str, variety: str, trade_date: date) -> DayQuotes:
    what = f"DCE dayQuotes {variety} {trade_date:%Y%m%d}"
    data = _envelope(document, what)
    if not isinstance(data, list):
        raise DceDocumentError(f"{what}: 'data' is not a list of rows")
    contract_shape = re.compile(rf"^{re.escape(variety)}\d{{4}}$")
    quotes = []
    for row in data:
        if not isinstance(row, dict):
            raise DceDocumentError(f"{what}: a row is not an object")
        contract = row.get("contractId")
        if contract is None:
            continue  # 小计 / 总计: the variety's subtotal and total rows
        if not isinstance(contract, str) or not contract_shape.match(contract):
            raise DceDocumentError(f"{what}: the answer lists {contract!r}, not a {variety} contract")
        interest, volume = row.get("openInterest"), row.get("volumn")  # DCE's own spelling
        quotes.append(Quote(
            contract=contract,
            close=_price(row.get("close"), f"{what} {contract} close"),
            settlement=_price(row.get("clearPrice"), f"{what} {contract} clearPrice"),
            open_interest=int(interest) if isinstance(interest, (int, float)) else None,
            volume=int(volume) if isinstance(volume, (int, float)) else None,
        ))
    return DayQuotes(variety=variety, trade_date=trade_date, quotes=tuple(quotes))


def parse_max_trade_date(document: bytes | str) -> date:
    data = _envelope(document, "DCE maxTradeDate")
    raw = data.get("tradeDate") if isinstance(data, dict) else None
    if not isinstance(raw, str) or not re.fullmatch(r"\d{8}", raw):
        raise DceDocumentError(f"DCE maxTradeDate: tradeDate {raw!r} is not YYYYMMDD")
    return date(int(raw[:4]), int(raw[4:6]), int(raw[6:]))


def _file_name(variety: str, trade_date: date) -> str:
    return f"dce_dayquotes_{variety}_{trade_date:%Y%m%d}.json"


MAX_TRADE_DATE_FILE = "maxTradeDate.json"


class Source(Protocol):
    def max_trade_date(self) -> date: ...
    def day_quotes(self, variety: str, trade_date: date) -> DayQuotes: ...
    def url_for(self, variety: str, trade_date: date) -> str: ...


class SavedDce:
    """DCE answers saved as files: a replay, never a fetch."""

    def __init__(self, directory: Path) -> None:
        self.directory = directory

    def _read(self, name: str) -> bytes:
        path = self.directory / name
        if not path.is_file():
            raise SourceUnavailable(f"no saved DCE answer {name} in {self.directory}")
        return path.read_bytes()

    def max_trade_date(self) -> date:
        return parse_max_trade_date(self._read(MAX_TRADE_DATE_FILE))

    def day_quotes(self, variety: str, trade_date: date) -> DayQuotes:
        return parse_day_quotes(self._read(_file_name(variety, trade_date)), variety, trade_date)

    def url_for(self, variety: str, trade_date: date) -> str:
        return f"saved copy: {_file_name(variety, trade_date)} ({report_url(variety)})"


# The page's own XHR, which the anti-bot script hooks and signs. JSON in, status and body out.
_XHR = """new Promise((resolve) => {
  const x = new XMLHttpRequest();
  x.open(%(method)s, %(path)s);
  x.setRequestHeader('Content-Type', 'application/json');
  x.setRequestHeader('Accept', 'application/json, text/plain, */*');
  x.onload = () => resolve({status: x.status, body: x.responseText});
  x.onerror = () => resolve({status: 0, body: 'network error'});
  x.send(%(body)s);
})"""


class LiveDce:
    """dce.com.cn through one headless Chrome, opened on first use and closed by ``close``."""

    def __init__(self, *, chrome: str | None = None, save_to: Path | None = None) -> None:
        self._chrome = chrome
        self._save_to = save_to
        self._browser: browser.HeadlessChrome | None = None
        self._max_trade_date: date | None = None

    def __enter__(self) -> LiveDce:
        return self

    def __exit__(self, kind: type[BaseException] | None, exc: BaseException | None, tb: TracebackType | None) -> None:
        self.close()

    def close(self) -> None:
        if self._browser is not None:
            self._browser.close()
            self._browser = None

    def _page(self) -> browser.HeadlessChrome:
        if self._browser is not None:
            return self._browser
        refusals: list[str] = []
        for _ in range(_PAGE_ATTEMPTS):
            try:
                self._browser = self._open_page()
                return self._browser
            except NoBrowser:
                raise
            except SourceUnavailable as exc:
                refusals.append(str(exc))
        raise SourceUnavailable(f"{_PAGE_ATTEMPTS} fresh browsers, each refused: " + "; ".join(refusals))

    def _open_page(self) -> browser.HeadlessChrome:
        try:
            chrome = browser.HeadlessChrome(self._chrome).__enter__()
        except browser.BrowserUnavailable as exc:
            raise NoBrowser(f"no headless browser to read DCE with: {exc}") from exc
        try:
            chrome.navigate(report_url("b"))
            # The challenge page (HTTP 412, untitled) runs its script, sets a cookie
            # and reloads; the report app that replaces it carries a title.
            deadline = time.monotonic() + _CHALLENGE_TIMEOUT_S
            while not chrome.evaluate("document.readyState === 'complete' && document.title.trim() !== ''"):
                if time.monotonic() > deadline:
                    raise SourceUnavailable(
                        f"DCE's anti-bot check did not let the headless browser through in "
                        f"{_CHALLENGE_TIMEOUT_S:g} s (page {chrome.evaluate('location.href')!r})"
                    )
                time.sleep(0.5)
        except browser.BrowserUnavailable as exc:
            chrome.close()
            raise SourceUnavailable(f"DCE's report page could not be loaded: {exc}") from exc
        except SourceUnavailable:
            chrome.close()
            raise
        return chrome

    def _request(self, method: str, path: str, body: dict[str, str] | None, save_as: str) -> str:
        chrome = self._page()
        script = _XHR % {
            "method": json.dumps(method), "path": json.dumps(path),
            "body": json.dumps(json.dumps(body)) if body is not None else "null",
        }
        try:
            answer = chrome.evaluate(script)
        except browser.BrowserUnavailable as exc:
            raise SourceUnavailable(f"DCE request {path} failed in the browser: {exc}") from exc
        status = answer.get("status") if isinstance(answer, dict) else None
        text = answer.get("body") if isinstance(answer, dict) else None
        if status != 200 or not isinstance(text, str):
            raise SourceUnavailable(
                f"DCE answered {path} with HTTP {status} (its anti-bot check refuses an unsigned or "
                f"automated request): {str(text)[:120]!r}"
            )
        if self._save_to is not None:
            self._save_to.mkdir(parents=True, exist_ok=True)
            (self._save_to / save_as).write_text(text, encoding="utf-8")
        return text

    def max_trade_date(self) -> date:
        if self._max_trade_date is None:
            text = self._request("GET", MAX_TRADE_DATE_PATH, None, MAX_TRADE_DATE_FILE)
            self._max_trade_date = parse_max_trade_date(text)
        return self._max_trade_date

    def day_quotes(self, variety: str, trade_date: date) -> DayQuotes:
        body = {"varietyId": variety, "tradeDate": f"{trade_date:%Y%m%d}", "tradeType": "1",
                "statisticsType": "0", "contractId": "", "lang": "zh"}
        text = self._request("POST", DAY_QUOTES_PATH, body, _file_name(variety, trade_date))
        return parse_day_quotes(text, variety, trade_date)

    def url_for(self, variety: str, trade_date: date) -> str:
        return report_url(variety)
