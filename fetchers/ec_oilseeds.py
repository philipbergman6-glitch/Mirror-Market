"""
Layer 22 — European Commission Oilseeds Market Observatory weekly world prices.

The EU rapeseed leg of the Europe market page. The Euronext MATIF (contract
ECO) board is Layer 37 (``fetchers/matif.py``: last trades in EUR/t, never
settlements). The Commission publishes a weekly physical FOB assessment: `Rapeseed - EU Moselle`, sourced by
the EC from the International Grains Council, CC BY 4.0, no API key.

What this is NOT:
    - Not a futures price. There is no term structure, no open interest, and
      no daily print. A page rendering this must say so rather than implying
      MATIF coverage.
    - Not a proxy. EU Moselle is a real European physical rapeseed FOB quote
      in the real region; it is simply weekly rather than daily.

Two traps this module exists to survive:

1.  **The xlsx deep link is a CIRCABC GUID.** The World Bank Pink Sheet taught
    the lesson (fetchers/worldbank.py): a rotated-away GUID keeps serving a
    frozen file with HTTP 200, so the layer stays green on stale data forever.
    The link is therefore resolved from the observatory landing page each run,
    anchored on the link *text* ("World oilseed prices") rather than the
    filename — the published filename contains an upstream typo
    ("oliseeds-world-prices.xlsx") that a tidy-up would silently break.
    Only the node GUID is taken from that link: CIRCABC retired the
    `/sd/a/` share scheme on 2026-12-11 (every such link 404s while the same
    GUID downloads under `/rest/download/`), so the download URL is built
    from the GUID (#810). No pinned fallback — unresolved means failed.

2.  **The EUR/t block is derived, not independently quoted.** Verified against
    all 398 published rows on 2026-08-11: EUR equals USD divided by that row's
    ECB reference rate for 391 of the 393 rows that carry one. The other five
    rows read `n.q.`, and the two newest rows are converted at a rate two
    weeks stale (2026-08-05 quotes 605.52 USD / 530.79 EUR, an implied 1.1408
    against the 1.1554 printed on its own row — a 1.3% discrepancy). So the
    USD column is the authoritative series: 398 of 398 rows, no gaps, a
    perfect 7-day Wednesday cadence back to 2018-12-26. EUR is stored exactly
    as published — NULL where `n.q.` — and never recomputed by us, because
    inventing the missing conversions would mean picking a side in an upstream
    inconsistency and publishing the result as if it were the Commission's.
"""

import io
import logging
import re
import zipfile

import pandas as pd
import requests

from config import (
    EC_OILSEEDS_LANDING_URL,
    EC_OILSEEDS_SERIES,
    LAYER_MAX_DATA_AGE_DAYS,
    MAX_RETRIES,
)
from fetchers._backoff import retry_sleep

logger = logging.getLogger(__name__)

# The landing page links several oilseed workbooks (production, trade,
# customs surveillance). Anchor on the link text, which names the dataset,
# rather than on the href, which is an opaque GUID plus a misspelled filename.
# Any CIRCABC href shape is accepted: the page has carried `/sd/a/<guid>/…`,
# `/d/a/workspace/SpacesStore/<guid>/…` and `/rest/download/<guid>` links.
_WORLD_PRICES_ANCHOR_RE = re.compile(
    r'<a[^>]+href="(https://circabc\.europa\.eu/[^"]+)"[^>]*>\s*'
    r'World oilseed prices\s*</a>',
    re.IGNORECASE,
)

# A CIRCABC node is identified by its GUID; the scheme around it is not
# stable. On 2026-12-11 every `/sd/a/` link on the landing page started
# answering 404 while the same GUID kept downloading under `/rest/download/`
# (#810). So the GUID is read off the landing link each run and the download
# URL is built from it — one scheme, never a pinned file link.
_CIRCABC_GUID_RE = re.compile(
    r"[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}",
    re.IGNORECASE,
)
_CIRCABC_DOWNLOAD_URL = "https://circabc.europa.eu/rest/download/{guid}"


class WorldPricesLinkUnresolved(RuntimeError):
    """The landing page did not yield a current world-prices link.

    Raised, never patched over: a pinned fallback link is exactly the stale
    GUID this layer exists to refuse (CLAUDE.md invariant 10).
    """


# The Commission changes the title band without notice. Search this many rows
# for a configured series name instead of pinning the header to an index.
_HEADER_SCAN_ROWS = 20

# The workbook lays out the same series twice: a USD/t block, then a spacer,
# an ECB rate column, another spacer, and an EUR/t block. pandas disambiguates
# the repeated headers by appending ".1", which is how the EUR column is found.
_EUR_SUFFIX = ".1"

# "not quoted" — the Commission's sentinel for a week with no assessment.
_NOT_QUOTED = {"n.q.", "-", ""}


def _resolve_world_prices_url() -> str:
    """Resolve the current world-prices download URL from the landing page.

    Reads the "World oilseed prices" link off the observatory page, takes the
    CIRCABC node GUID from its href, and returns that node's download URL.
    Raises WorldPricesLinkUnresolved when the page is unreachable, carries no
    such link, or the link names no GUID — there is no pinned fallback.
    """
    for attempt in range(1, MAX_RETRIES + 1):
        try:
            resp = requests.get(
                EC_OILSEEDS_LANDING_URL,
                timeout=60,
                headers={"User-Agent": "Mozilla/5.0"},
            )
            resp.raise_for_status()
            break
        except requests.RequestException as exc:
            logger.warning(
                "Attempt %d/%d failed for EC oilseeds landing page: %s",
                attempt, MAX_RETRIES, exc,
            )
            if attempt == MAX_RETRIES:
                raise WorldPricesLinkUnresolved(
                    f"EC oilseeds landing page unreachable ({exc}): "
                    f"{EC_OILSEEDS_LANDING_URL}"
                ) from exc
            retry_sleep(attempt)

    match = _WORLD_PRICES_ANCHOR_RE.search(resp.text)
    if match is None:
        raise WorldPricesLinkUnresolved(
            "EC oilseeds landing page has no 'World oilseed prices' CIRCABC "
            f"link: {EC_OILSEEDS_LANDING_URL}"
        )
    href = match.group(1)
    guids = set(g.lower() for g in _CIRCABC_GUID_RE.findall(href))
    if len(guids) != 1:
        raise WorldPricesLinkUnresolved(
            f"EC 'World oilseed prices' link names {len(guids)} CIRCABC node "
            f"GUIDs, expected exactly 1: {href}"
        )
    url = _CIRCABC_DOWNLOAD_URL.format(guid=guids.pop())
    logger.info("EC world-prices link resolved from landing page: %s -> %s", href, url)
    return url


def _download_world_prices() -> bytes:
    """Download the world-prices xlsx, return raw bytes (b"" on failure)."""
    url = _resolve_world_prices_url()
    for attempt in range(1, MAX_RETRIES + 1):
        try:
            logger.info("Downloading EC oilseeds world prices ...")
            resp = requests.get(url, timeout=60)
            resp.raise_for_status()
            # CIRCABC can return an HTML 'Server temporarily unavailable'
            # page with HTTP 200. Treat it as a failed download so the normal
            # bounded retry applies, rather than sending it to openpyxl once.
            try:
                with zipfile.ZipFile(io.BytesIO(resp.content)) as archive:
                    if not {"[Content_Types].xml", "xl/workbook.xml"} <= set(archive.namelist()):
                        raise ValueError("response is not an XLSX workbook")
            except zipfile.BadZipFile as exc:
                raise ValueError("response is not an XLSX workbook (possibly an HTTP-200 error page)") from exc
            logger.info(
                "EC world prices downloaded (%d KB)", len(resp.content) // 1024
            )
            return resp.content

        except (requests.RequestException, ValueError) as exc:
            logger.warning(
                "Attempt %d/%d failed for EC world prices: %s",
                attempt, MAX_RETRIES, exc,
            )
            if attempt < MAX_RETRIES:
                retry_sleep(attempt)

    logger.error("All %d attempts failed for EC world-prices download", MAX_RETRIES)
    return b""


def _numeric(value) -> float | None:
    """Parse a price cell, mapping the Commission's sentinels to None.

    `n.q.` ("not quoted") and `-` are real published values meaning the week
    carries no assessment — distinct from a parse failure, but both must land
    as NULL rather than as a number.
    """
    if value is None or (isinstance(value, float) and pd.isna(value)):
        return None
    if isinstance(value, str) and value.strip().lower() in _NOT_QUOTED:
        return None
    try:
        return float(value)
    except (TypeError, ValueError):
        return None


def _parse_world_prices(raw_bytes: bytes) -> dict[str, pd.DataFrame]:
    """Parse the `Data` sheet into one DataFrame per configured series.

    Returns
    -------
    dict
        {series_label: DataFrame} with columns Date, price_usd, price_eur.
        Empty when the workbook is unreadable or the configured series are
        absent — both are failures, never "nothing published this week".
    """
    try:
        preview = pd.read_excel(
            io.BytesIO(raw_bytes),
            sheet_name="Data",
            header=None,
            nrows=_HEADER_SCAN_ROWS,
            engine="openpyxl",
        )
        configured = set(EC_OILSEEDS_SERIES)
        header_rows = [
            int(str(index))
            for index, row in preview.iterrows()
            if configured.intersection(
                str(value).strip() for value in row if pd.notna(value)
            )
        ]
        if not header_rows:
            logger.error(
                "EC world prices header not found in first %d rows",
                _HEADER_SCAN_ROWS,
            )
            return {}
        df = pd.read_excel(
            io.BytesIO(raw_bytes),
            sheet_name="Data",
            header=header_rows[0],
            engine="openpyxl",
        )
    except (ValueError, KeyError, OSError, zipfile.BadZipFile) as exc:
        # openpyxl raises ValueError on a malformed workbook and KeyError when
        # the `Data` sheet is missing. Non-zip bytes — a CIRCABC error page or
        # a truncated download served as 200 — raise zipfile.BadZipFile, which
        # is NOT an OSError subclass and would otherwise escape as a crash.
        logger.error("Failed to parse EC world-prices xlsx: %s", exc)
        return {}

    if df.empty:
        logger.warning("EC world-prices Data sheet is empty")
        return {}

    date_col = df.columns[0]
    dates = pd.to_datetime(df[date_col], errors="coerce")
    df = df[dates.notna()].copy()
    df["_date"] = dates[dates.notna()]

    if df.empty:
        logger.error("EC world-prices Data sheet has no parseable dates")
        return {}

    results: dict[str, pd.DataFrame] = {}
    for source_col, label in EC_OILSEEDS_SERIES.items():
        if source_col not in df.columns:
            # Hard-fail rather than skip: a renamed column is a silent
            # amputation of the only leg the Europe page has.
            logger.error(
                "EC world prices has no column %r — available: %s",
                source_col, [c for c in df.columns if not str(c).startswith("Unnamed")],
            )
            continue

        eur_col = f"{source_col}{_EUR_SUFFIX}"
        if eur_col not in df.columns:
            logger.warning(
                "EC world prices has no EUR column %r — storing USD only",
                eur_col,
            )

        out = pd.DataFrame({
            "Date": df["_date"].values,
            "price_usd": [_numeric(v) for v in df[source_col]],
            "price_eur": (
                [_numeric(v) for v in df[eur_col]] if eur_col in df.columns
                else [None] * len(df)
            ),
        })
        out = out.dropna(subset=["price_usd"])
        if out.empty:
            logger.error("EC series %r parsed to zero priced rows", source_col)
            continue

        out = out.sort_values("Date").reset_index(drop=True)
        results[label] = out
        logger.info(
            "  %s: %d weekly quotes, %s → %s (%d without a EUR conversion)",
            label, len(out),
            out["Date"].min().strftime("%Y-%m-%d"),
            out["Date"].max().strftime("%Y-%m-%d"),
            int(out["price_eur"].isna().sum()),
        )

    return results


def fetch_ec_oilseed_prices() -> dict[str, pd.DataFrame]:
    """
    Download and parse the EC weekly world oilseed prices.

    Returns
    -------
    dict
        {series_label: DataFrame} with columns Date, price_usd, price_eur.

        Empty when the download failed, the parse failed, **or** the workbook
        that came back is older than the stale-file budget. An empty return is
        graded as a layer failure by main.py (DictLayer.empty_fails), never as
        an empty-success — the workbook carries ~400 rows of history on every
        fetch, so "nothing came back" can only mean the source broke.
    """
    raw_bytes = _download_world_prices()
    if not raw_bytes:
        return {}

    results = _parse_world_prices(raw_bytes)
    if not results:
        return {}

    # Stale-file guard, mirroring fetchers/worldbank.py: a CIRCABC GUID that
    # has rotated away keeps serving the old workbook with HTTP 200. Detecting
    # that and storing the file anyway would be worse than not detecting it,
    # so the whole payload is discarded.
    latest = max(df["Date"].max() for df in results.values())
    age_days = (pd.Timestamp.today().normalize() - latest.normalize()).days
    budget = LAYER_MAX_DATA_AGE_DAYS["ec_oilseeds"]
    if age_days > budget:
        logger.error(
            "EC world prices end %s (%d days ago, budget %d) — the CIRCABC "
            "link is probably a stale GUID; discarding the workbook rather "
            "than storing it. Check %s",
            latest.strftime("%Y-%m-%d"), age_days, budget,
            EC_OILSEEDS_LANDING_URL,
        )
        return {}

    return results
