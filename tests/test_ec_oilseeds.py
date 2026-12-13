"""Layer 22 — EC Oilseeds Observatory weekly EU rapeseed (issue #163).

This layer exists because Euronext MATIF settlements are licensed and this
project publishes (#148). The Commission's weekly physical FOB assessment is
the licence-clean substitute, and these tests pin the three ways it can lie
to us quietly.

1.  **The stale GUID.** The xlsx sits behind an opaque CIRCABC link. A link
    that has rotated away still answers HTTP 200 with a frozen workbook, so
    "the fetch succeeded" proves nothing. Two defences are pinned: the URL is
    re-resolved from the landing page by *link text* each run — hard-failing,
    never falling back to a pinned link, when it cannot be (#810) — and a
    workbook older than the recency budget is discarded rather than stored.

2.  **`n.q.` is a published value, not a gap in transmission.** The EUR block
    carries the string "n.q." for weeks the Commission did not convert. Parsed
    naively that is either a crash or — worse — a coerced number.

3.  **EUR is derived from USD, and is currently inconsistent.** Verified over
    all 398 rows on 2026-08-11: EUR = USD / the row's ECB rate for 391 of the
    393 rows carrying one, but the two newest rows convert at a rate two weeks
    stale (1.3% off). So USD is authoritative and EUR is stored verbatim —
    never recomputed, never back-filled.

No network: the workbook bytes are built in-memory.
"""

from __future__ import annotations

import io
from contextlib import closing

import pandas as pd
import pytest

import fetchers.ec_oilseeds as ec
from config import (
    EC_OILSEEDS_CADENCE,
    EC_OILSEEDS_QUOTE_KIND,
    EC_OILSEEDS_SERIES,
    LAYER_MAX_DATA_AGE_DAYS,
)
from pipeline.clean import clean_ec_oilseeds

SERIES_COL = "Rapeseed - EU Moselle"
SERIES_LABEL = EC_OILSEEDS_SERIES[SERIES_COL]


def _workbook(
    rows: list[tuple], *, eur_block: bool = True, title_rows: int = 2
) -> bytes:
    """Build a workbook shaped like the real one.

    Layout mirrors the published file: two title rows, a header row, then the
    USD block, a spacer, the ECB rate, a spacer, and the EUR block repeating
    the same series names (which is how pandas ends up appending ".1").
    """
    header = [
        "Wednesday", SERIES_COL, "Rapeseed - Canada",
        "Unnamed: 3", "Exchange rate: Spot, ECB reference - U.S. Dollar/Euro",
        "Unnamed: 5",
    ]
    if eur_block:
        header += [SERIES_COL, "Rapeseed - Canada"]

    data = []
    for date, usd, eur in rows:
        row = [date, usd, 579.41, None, 1.1554, None]
        if eur_block:
            row += [eur, 507.9]
        data.append(row)

    frame = pd.DataFrame([[None] * len(header)] * title_rows + [header] + data)
    buf = io.BytesIO()
    with pd.ExcelWriter(buf, engine="openpyxl") as writer:
        frame.to_excel(writer, sheet_name="Data", header=False, index=False)
    return buf.getvalue()


def _fresh_rows(n: int = 4) -> list[tuple]:
    """n weekly Wednesday rows ending today — inside any recency budget."""
    end = pd.Timestamp.today().normalize()
    return [
        (end - pd.Timedelta(weeks=i), 605.52 - i, 530.78 - i) for i in range(n)
    ]


@pytest.fixture(autouse=True)
def _fresh_process():
    """Each test is its own process as far as the resolved link goes (#834)."""
    resolve = ec._resolve_world_prices_url  # tests may monkeypatch it away
    resolve.cache_clear()
    yield
    resolve.cache_clear()


@pytest.fixture
def no_network(monkeypatch):
    """Fail loudly if a test reaches for the network."""
    def _boom(*a, **k):
        raise AssertionError("test attempted a real HTTP request")
    monkeypatch.setattr(ec.requests, "get", _boom)


# ---------------------------------------------------------------------------
# Link resolution — the stale-GUID trap
# ---------------------------------------------------------------------------


def test_http_200_unavailable_page_is_retried_before_returning_workbook(monkeypatch):
    from types import SimpleNamespace

    workbook = _workbook(_fresh_rows())
    payloads = iter([b"<html><title>Server temporarily unavailable</title></html>", workbook])
    calls = []

    def get(url, **kwargs):
        calls.append(url)
        return SimpleNamespace(content=next(payloads), raise_for_status=lambda: None)

    monkeypatch.setattr(ec, "_resolve_world_prices_url", lambda: "https://example.test/prices.xlsx")
    monkeypatch.setattr(ec.requests, "get", get)
    monkeypatch.setattr(ec, "retry_sleep", lambda _: None)
    assert ec._download_world_prices() == workbook
    assert len(calls) == 2


def test_persistent_http_200_non_workbook_exhausts_retries(monkeypatch):
    from types import SimpleNamespace

    calls = []

    def get(url, **kwargs):
        calls.append(url)
        return SimpleNamespace(content=b"<html>Server temporarily unavailable</html>", raise_for_status=lambda: None)

    monkeypatch.setattr(ec, "_resolve_world_prices_url", lambda: "https://example.test/prices.xlsx")
    monkeypatch.setattr(ec.requests, "get", get)
    monkeypatch.setattr(ec, "retry_sleep", lambda _: None)
    assert ec._download_world_prices() == b""
    assert len(calls) == ec.MAX_RETRIES


def _landing(html: str):
    class _Resp:
        text = html
        def raise_for_status(self): pass
    return lambda *a, **k: _Resp()


# The landing page's links section as captured live on 2026-12-13 (#810).
# Every `/sd/a/<guid>/<file>` href on it answers 404 since 2026-12-11; the
# same node GUID downloads under `/rest/download/<guid>`.
_LIVE_GUID = "2ddd7dcd-dff1-41b5-94b9-6cd207181a3c"
_LIVE_LANDING = (
    '<p><a href="https://agridata.ec.europa.eu/extensions/DashboardCereals/'
    'OilseedPrices.html">EU weekly oilseeds prices</a>&nbsp;– Agri-food data '
    'portal</p><p><a href="https://circabc.europa.eu/sd/a/'
    f'{_LIVE_GUID}/oliseeds-world-prices.xlsx">World oilseed prices</a></p>'
    '<h2 id="production">Production</h2><p><a href="https://circabc.europa.eu/'
    'sd/a/7df65463-6a2f-4561-9006-77535ac83765/Oilseeds%20and%20protein%20'
    'crops_Production%252c%20Area%20%26%20Yield.xlsx">EU oilseeds and protein '
    'crops production, area and yield</a></p>'
)


def test_resolver_turns_the_landing_link_into_its_download_url(monkeypatch):
    """#810: CIRCABC retired the `/sd/a/` share scheme — the landing page
    still links it and it 404s. The node GUID on that link is the identity;
    the resolver returns the node's download URL, read fresh each run."""
    monkeypatch.setattr(ec.requests, "get", _landing(_LIVE_LANDING))
    assert ec._resolve_world_prices_url() == (
        f"https://circabc.europa.eu/rest/download/{_LIVE_GUID}"
    )


@pytest.mark.parametrize("href", [
    f"https://circabc.europa.eu/rest/download/{_LIVE_GUID}?ticket=",
    f"https://circabc.europa.eu/d/a/workspace/SpacesStore/{_LIVE_GUID}/"
    "oliseeds-world-prices.xlsx",
    f"https://circabc.europa.eu/sd/a/{_LIVE_GUID.upper()}/world-prices.xlsx",
])
def test_resolver_reads_the_guid_from_any_circabc_link_shape(monkeypatch, href):
    """The other links on the same page already use `/rest/download/<guid>`
    (no filename) and `/d/a/workspace/SpacesStore/<guid>/…`; the page can
    move the world-prices link to either without breaking the layer."""
    monkeypatch.setattr(ec.requests, "get", _landing(
        '<p><a href="https://circabc.europa.eu/sd/a/'
        '7df65463-6a2f-4561-9006-77535ac83765/production.xlsx">'
        "EU oilseeds production</a></p>"
        f'<p><a href="{href}"> World oilseed prices </a></p>'
    ))
    assert ec._resolve_world_prices_url() == (
        f"https://circabc.europa.eu/rest/download/{_LIVE_GUID}"
    )


def test_resolver_follows_a_rotated_guid(monkeypatch):
    """A GUID the Commission rotates on the landing page is picked up on the
    next run — nothing about the old node is remembered."""
    rotated = "0b8e4f2a-1c3d-4e5f-8a9b-0c1d2e3f4a5b"
    monkeypatch.setattr(ec.requests, "get", _landing(
        _LIVE_LANDING.replace(_LIVE_GUID, rotated)
    ))
    assert ec._resolve_world_prices_url().endswith(f"/rest/download/{rotated}")


def test_resolver_retries_a_transient_landing_page_error(monkeypatch):
    """With no fallback, one 429 from the landing page's CDN would fail the
    layer; the landing fetch gets the same bounded retry as the download."""
    calls = []
    good = _landing(_LIVE_LANDING)

    def _get(*a, **k):
        calls.append(a)
        if len(calls) == 1:
            raise ec.requests.HTTPError("429 Client Error: Too Many Requests")
        return good()

    monkeypatch.setattr(ec.requests, "get", _get)
    monkeypatch.setattr(ec, "retry_sleep", lambda _: None)
    assert ec._resolve_world_prices_url().endswith(f"/rest/download/{_LIVE_GUID}")
    assert len(calls) == 2


def test_resolver_hard_fails_when_the_landing_page_is_down(monkeypatch):
    """No pinned fallback: a pinned CIRCABC link is the stale-GUID trap."""
    calls = []
    def _boom(*a, **k):
        calls.append(a)
        raise ec.requests.RequestException("dns")
    monkeypatch.setattr(ec.requests, "get", _boom)
    monkeypatch.setattr(ec, "retry_sleep", lambda _: None)
    with pytest.raises(ec.WorldPricesLinkUnresolved, match="unreachable"):
        ec._resolve_world_prices_url()
    assert len(calls) == ec.MAX_RETRIES


def test_resolver_hard_fails_when_the_link_is_gone(monkeypatch):
    monkeypatch.setattr(ec.requests, "get", _landing(
        _LIVE_LANDING.replace("World oilseed prices", "Oilseed prices archive")
    ))
    with pytest.raises(ec.WorldPricesLinkUnresolved, match="no 'World oilseed prices'"):
        ec._resolve_world_prices_url()


def test_resolver_hard_fails_when_the_link_names_no_guid(monkeypatch):
    monkeypatch.setattr(ec.requests, "get", _landing(
        '<a href="https://circabc.europa.eu/ui/group/agri/library/oilseeds">'
        "World oilseed prices</a>"
    ))
    with pytest.raises(ec.WorldPricesLinkUnresolved, match="0 CIRCABC node GUIDs"):
        ec._resolve_world_prices_url()


def test_resolver_reads_the_landing_page_once_per_process(monkeypatch):
    """#834: the world mods resolved the link, then the download resolved it
    again — parallel mods on one runner IP drew a 429. One read per process;
    the link is still read fresh on every run."""
    calls = []
    good = _landing(_LIVE_LANDING)

    def _get(*a, **k):
        calls.append(a)
        return good()

    monkeypatch.setattr(ec.requests, "get", _get)
    first = ec._resolve_world_prices_url()
    assert ec._resolve_world_prices_url() == first
    assert len(calls) == 1


def test_resolver_does_not_keep_a_failure(monkeypatch):
    """A failed resolve is not remembered: the next call reads the page."""
    monkeypatch.setattr(ec.requests, "get", _landing("<p>no link</p>"))
    with pytest.raises(ec.WorldPricesLinkUnresolved):
        ec._resolve_world_prices_url()
    monkeypatch.setattr(ec.requests, "get", _landing(_LIVE_LANDING))
    assert ec._resolve_world_prices_url().endswith(_LIVE_GUID)


def _http_429(retry_after: str | None):
    resp = ec.requests.Response()
    resp.status_code = 429
    if retry_after is not None:
        resp.headers["Retry-After"] = retry_after
    return ec.requests.HTTPError("429 Client Error: Too Many Requests", response=resp)


def _flaky_landing(monkeypatch, error):
    calls, sleeps = [], []
    good = _landing(_LIVE_LANDING)

    def _get(*a, **k):
        calls.append(a)
        if len(calls) == 1:
            raise error
        return good()

    monkeypatch.setattr(ec.requests, "get", _get)
    monkeypatch.setattr(ec.time, "sleep", sleeps.append)
    monkeypatch.setattr(ec, "retry_sleep", lambda n: sleeps.append(("backoff", n)))
    return calls, sleeps


def test_resolver_waits_what_a_429_retry_after_asks(monkeypatch):
    calls, sleeps = _flaky_landing(monkeypatch, _http_429("45"))
    assert ec._resolve_world_prices_url().endswith(_LIVE_GUID)
    assert sleeps == [45.0]
    assert len(calls) == 2


def test_resolver_gives_up_at_once_when_retry_after_is_past_the_bound(monkeypatch):
    """Retrying sooner than the server asked only draws another 429; waiting
    longer than the bound would stall the build. Fail now, with the reason."""
    calls, sleeps = _flaky_landing(
        monkeypatch, _http_429(str(ec.RETRY_AFTER_MAX_S + 1))
    )
    with pytest.raises(ec.WorldPricesLinkUnresolved, match="Retry-After"):
        ec._resolve_world_prices_url()
    assert sleeps == []
    assert len(calls) == 1


def test_resolver_reads_a_retry_after_http_date(monkeypatch):
    """RFC 9110 allows an HTTP-date; one already past means retry now."""
    calls, sleeps = _flaky_landing(
        monkeypatch, _http_429("Wed, 21 Oct 2015 07:28:00 GMT")
    )
    assert ec._resolve_world_prices_url().endswith(_LIVE_GUID)
    assert sleeps == [0.0]


def test_resolver_uses_its_own_backoff_on_a_429_without_retry_after(monkeypatch):
    calls, sleeps = _flaky_landing(monkeypatch, _http_429(None))
    assert ec._resolve_world_prices_url().endswith(_LIVE_GUID)
    assert sleeps == [("backoff", 1)]


def test_unresolved_link_fails_the_download_without_fetching(monkeypatch):
    """The download must not reach for any workbook URL when resolution
    failed — the error propagates and main grades the layer failed."""
    def _unresolved():
        raise ec.WorldPricesLinkUnresolved("gone")
    def _get(*a, **k):
        raise AssertionError("downloaded without a resolved link")
    monkeypatch.setattr(ec, "_resolve_world_prices_url", _unresolved)
    monkeypatch.setattr(ec.requests, "get", _get)
    with pytest.raises(ec.WorldPricesLinkUnresolved):
        ec.fetch_ec_oilseed_prices()


# ---------------------------------------------------------------------------
# Parsing
# ---------------------------------------------------------------------------


def test_parses_usd_and_eur(no_network):
    out = ec._parse_world_prices(_workbook(_fresh_rows()))
    df = out[SERIES_LABEL]
    assert list(df.columns) == ["Date", "price_usd", "price_eur"]
    assert len(df) == 4
    assert df["Date"].is_monotonic_increasing
    assert df["price_usd"].iloc[-1] == pytest.approx(605.52)


@pytest.mark.parametrize("title_rows", [1, 2, 4])
def test_finds_header_when_the_commission_moves_the_title_band(no_network, title_rows):
    out = ec._parse_world_prices(
        _workbook(_fresh_rows(), title_rows=title_rows)
    )

    assert SERIES_LABEL in out
    assert len(out[SERIES_LABEL]) == 4


@pytest.mark.parametrize("sentinel", ["n.q.", "-", ""])
def test_not_quoted_sentinels_become_null_not_numbers(no_network, sentinel):
    """`n.q.` is the Commission saying "no assessment this week". It must land
    as NULL — never coerced, never dropped along with the USD row that is
    perfectly good."""
    rows = _fresh_rows(3)
    rows[1] = (rows[1][0], 616.87, sentinel)
    df = ec._parse_world_prices(_workbook(rows))[SERIES_LABEL]

    assert len(df) == 3, "a missing EUR conversion must not drop the USD row"
    assert df["price_eur"].isna().sum() == 1
    assert df["price_usd"].notna().all()


def test_row_with_no_usd_price_is_dropped(no_network):
    rows = _fresh_rows(3)
    rows[0] = (rows[0][0], "n.q.", "n.q.")
    df = ec._parse_world_prices(_workbook(rows))[SERIES_LABEL]
    assert len(df) == 2


def test_missing_eur_block_still_yields_usd(no_network):
    """USD is the authoritative column; losing the derived block is a
    degradation, not an outage."""
    df = ec._parse_world_prices(
        _workbook(_fresh_rows(3), eur_block=False)
    )[SERIES_LABEL]
    assert len(df) == 3
    assert df["price_eur"].isna().all()


def test_renamed_series_column_yields_nothing(no_network, monkeypatch):
    """A silently renamed column would amputate the Europe page's only leg,
    so it must produce an empty result (graded as a failure) rather than a
    partial one."""
    monkeypatch.setitem(EC_OILSEEDS_SERIES, "Rapeseed - Somewhere Else", "X")
    monkeypatch.delitem(EC_OILSEEDS_SERIES, SERIES_COL)
    assert ec._parse_world_prices(_workbook(_fresh_rows())) == {}


def test_unreadable_workbook_returns_empty(no_network):
    assert ec._parse_world_prices(b"not a zip file at all") == {}


# The `Data` sheet's head as downloaded on 2026-12-13 (#834): an empty row 1,
# the block titles on row 2, the column headers on row 3. Until then the
# block titles were row 1. Trimmed to the first two blocks.
_LIVE_HEAD = [
    (None, None, None, None, None, None, None),
    (None, "Soyabeans prices - $/t", None, None, None,
     "Rapeseed prices - $/t", None),
    ("Wednesday", "Soyabeans - Argentina, Up River",
     "Soyabeans - Brazil, Paranagua", "Soyabeans - US Gulf",
     "Soyabeans - Ukraine", "Rapeseed - Australia", "Rapeseed - Canada"),
    (pd.Timestamp("2026-12-09"), 491.81, 493.28, 511.29, 415, 519.69, 583.91),
]


def test_locator_finds_the_header_row_below_an_empty_first_row():
    """#834: the Commission inserted an empty row 1; both world mods read
    fixed rows and failed. The header row is found by what it names."""
    assert ec.locate_header_row(_LIVE_HEAD, ["Soyabeans - Ukraine"]) == 2
    assert ec.locate_header_row(_LIVE_HEAD[1:], ["Soyabeans - Ukraine"]) == 1


def test_locator_hard_fails_when_no_row_names_the_columns():
    with pytest.raises(ec.WorldPricesFormatChanged, match="no row"):
        ec.locate_header_row(_LIVE_HEAD, ["Soyabeans - Somewhere Else"])


def test_locator_hard_fails_when_two_rows_name_the_columns():
    """Never guess between two candidate header rows."""
    with pytest.raises(ec.WorldPricesFormatChanged, match="rows 3 and 4"):
        ec.locate_header_row(
            [*_LIVE_HEAD[:3], _LIVE_HEAD[2]], ["Soyabeans - Ukraine"]
        )


def test_locator_reads_only_the_scan_window():
    head = [(None,)] * ec.HEADER_SCAN_ROWS + [_LIVE_HEAD[2]]
    with pytest.raises(ec.WorldPricesFormatChanged, match="no row"):
        ec.locate_header_row(head, ["Soyabeans - Ukraine"])


# ---------------------------------------------------------------------------
# Stale-file guard
# ---------------------------------------------------------------------------


def test_stale_workbook_is_discarded_not_stored(monkeypatch, caplog):
    """The F3a lesson from the Pink Sheet: detecting the trap and walking into
    it anyway is worse than not detecting it. The payload is dropped, which
    empty_fails=True then grades as a layer failure."""
    budget = LAYER_MAX_DATA_AGE_DAYS["ec_oilseeds"]
    old = pd.Timestamp.today().normalize() - pd.Timedelta(days=budget + 7)
    rows = [(old - pd.Timedelta(weeks=i), 605.52, 530.78) for i in range(3)]

    monkeypatch.setattr(ec, "_download_world_prices", lambda: _workbook(rows))
    with caplog.at_level("ERROR"):
        assert ec.fetch_ec_oilseed_prices() == {}
    assert "stale GUID" in caplog.text


def test_fresh_workbook_passes_the_guard(monkeypatch):
    monkeypatch.setattr(
        ec, "_download_world_prices", lambda: _workbook(_fresh_rows())
    )
    assert SERIES_LABEL in ec.fetch_ec_oilseed_prices()


def test_failed_download_returns_empty(monkeypatch):
    monkeypatch.setattr(ec, "_download_world_prices", lambda: b"")
    assert ec.fetch_ec_oilseed_prices() == {}


# ---------------------------------------------------------------------------
# Cleaning
# ---------------------------------------------------------------------------


def test_clean_preserves_eur_nulls():
    """Filling an `n.q.` — by carrying the last value forward or by dividing
    USD by a rate ourselves — would publish our arithmetic as the
    Commission's."""
    df = pd.DataFrame({
        "Date": pd.to_datetime(["2026-07-15", "2026-07-22", "2026-07-29"]),
        "price_usd": [606.06, 616.87, 604.94],
        "price_eur": [None, None, 530.37],
    })
    out = clean_ec_oilseeds(df)
    assert len(out) == 3
    assert out["price_eur"].isna().sum() == 2


def test_clean_sorts_dedupes_and_drops_unpriced_rows():
    df = pd.DataFrame({
        "Date": pd.to_datetime(
            ["2026-07-29", "2026-07-15", "2026-07-29", "2026-07-22"]
        ),
        "price_usd": [604.94, 606.06, 604.94, None],
        "price_eur": [530.37, None, 530.37, None],
    })
    out = clean_ec_oilseeds(df)
    assert list(out["Date"].dt.strftime("%Y-%m-%d")) == ["2026-07-15", "2026-07-29"]


def test_clean_does_not_mutate_the_original():
    df = pd.DataFrame({
        "Date": pd.to_datetime(["2026-07-29", "2026-07-15"]),
        "price_usd": [604.94, 606.06],
        "price_eur": [530.37, None],
    })
    before = df.copy()
    clean_ec_oilseeds(df)
    pd.testing.assert_frame_equal(df, before)


# ---------------------------------------------------------------------------
# Storage — the label must travel with the rows
# ---------------------------------------------------------------------------


def test_saved_rows_carry_cadence_and_quote_kind(tmp_path, monkeypatch):
    """Map #142 risk: board / physical / administered / assessment quotes all
    share a USD/MT axis and are trivially collapsed into one "price" line. A
    consumer that forgets to look the label up cannot lose it if it is on the
    row."""
    import sqlite3

    from pipeline import connection, store

    db = tmp_path / "t.db"
    monkeypatch.setattr(connection, "DB_PATH", db)
    monkeypatch.setattr(store, "DB_PATH", db, raising=False)
    monkeypatch.setattr(connection, "get_connection", lambda: sqlite3.connect(db))
    store.init_database()

    store.save_ec_oilseed_prices(SERIES_LABEL, pd.DataFrame({
        "Date": pd.to_datetime(["2026-07-29", "2026-08-05"]),
        "price_usd": [604.94, 605.52],
        "price_eur": [530.37, 530.79],
    }))

    with closing(sqlite3.connect(db)) as conn:
        rows = conn.execute(
            "SELECT series, Date, price_usd, price_eur, cadence, quote_kind "
            "FROM ec_oilseed_prices ORDER BY Date"
        ).fetchall()

    assert len(rows) == 2
    assert rows[0][0] == SERIES_LABEL
    assert rows[-1][2] == pytest.approx(605.52)
    assert {r[4] for r in rows} == {EC_OILSEEDS_CADENCE}
    assert {r[5] for r in rows} == {EC_OILSEEDS_QUOTE_KIND}


def test_null_eur_survives_the_round_trip(tmp_path, monkeypatch):
    import sqlite3

    from pipeline import connection, store

    db = tmp_path / "t.db"
    monkeypatch.setattr(connection, "DB_PATH", db)
    monkeypatch.setattr(connection, "get_connection", lambda: sqlite3.connect(db))
    store.init_database()

    store.save_ec_oilseed_prices(SERIES_LABEL, pd.DataFrame({
        "Date": pd.to_datetime(["2026-07-22"]),
        "price_usd": [616.87],
        "price_eur": [None],
    }))

    with closing(sqlite3.connect(db)) as conn:
        (eur,) = conn.execute(
            "SELECT price_eur FROM ec_oilseed_prices"
        ).fetchone()
    assert eur is None


# ---------------------------------------------------------------------------
# Pipeline wiring
# ---------------------------------------------------------------------------


def test_layer_is_registered_and_empty_fails():
    """A single-series layer has no LAYER_MIN_KEYS floor to derive grading
    from, so empty_fails must be set explicitly — otherwise an empty return
    would stamp a fresh last_success against a table that got no rows."""
    import main

    layers = {layer.key: layer for layer in main._build_dict_layers()}
    assert "ec_oilseeds" in layers
    assert layers["ec_oilseeds"].empty_fails is True
    assert layers["ec_oilseeds"].run_if is None


def test_recency_budget_is_configured():
    """Not listed in LAYER_MAX_DATA_AGE_DAYS = not checked. A weekly source
    behind a rotating link is precisely the shape that must be checked."""
    assert LAYER_MAX_DATA_AGE_DAYS["ec_oilseeds"] >= 14
