"""Brazil page, block 07 — ANEC weekly port shipments and line-up (#707).

The line a buyer reads: how many tonnes of beans, meal and corn loaded at
each Brazilian port last week, and how many are scheduled (line-up) this
week — beside the monthly customs exports, stamped weekly.

What these pin:

1. **Shipped and scheduled are kept apart and named**: "scheduled (line-up)",
   never shipments; a shipped figure for a window supersedes its line-up.
2. **Printed cells only** — a port with no cell renders a dash, not a 0.
3. **Stale says so with the last shipped week's dates**, past the 28-day budget,
   aged from the shipped week that dates the layer (#775), never the line-up.
4. **Attribution travels into the markup.**
5. **Writes are revision-safe**: a re-issued window replaces the old one
   whole, a cell the re-issue no longer prints included.
"""

from __future__ import annotations

import json
import sqlite3
from datetime import date, timedelta

import pandas as pd
import pytest
from jinja2 import Environment, FileSystemLoader

import config
from app.block_builders import SiteContext, build_blocks
from app.markets import load_markets
from pipeline import schema

TODAY = date(2026, 11, 25)
SHIPPED = (date(2026, 11, 8), date(2026, 11, 14))
SCHEDULED = (date(2026, 11, 15), date(2026, 11, 21))


def _insert(conn, window, basis, port, commodity, mt, week=45, lastmod="2026-11-19T19:31:55+00:00"):
    conn.execute(
        "INSERT INTO brazil_port_flows VALUES (?,?,?,?,?,?,?,?,?,?,?,?)",
        (window[0].isoformat(), window[1].isoformat(), basis, port, commodity, mt, 2026, week,
         "https://anec.com.br/biblioteca/estatisticas-semana-45-2026/", lastmod,
         "https://anec.com.br/redeilpf_content/w45.pdf", "0" * 64),
    )


def _seed(conn):
    # Week 45/2026 as printed (subset).
    _insert(conn, SHIPPED, "shipped", "SANTOS", "Soybeans", 145_548)
    _insert(conn, SHIPPED, "shipped", "SANTOS", "Soybean Meal", 126_034)
    _insert(conn, SHIPPED, "shipped", "PARANAGUÁ", "Soybeans", 126_532)
    _insert(conn, SHIPPED, "shipped", "VITÓRIA", "Sorghum", 71_405)        # not drawn
    _insert(conn, SCHEDULED, "scheduled", "SANTOS", "Soybeans", 318_218)
    _insert(conn, SCHEDULED, "scheduled", "VITÓRIA", "Soybeans", 70_494)
    # An older week's line-up for the window now shipped: superseded.
    _insert(conn, SHIPPED, "scheduled", "SANTOS", "Soybeans", 999_999, week=44)
    conn.commit()


@pytest.fixture
def ctx():
    conn = sqlite3.connect(":memory:")
    for ddl in (schema._CREATE_BRAZIL_PORT_FLOWS, schema._CREATE_BRAZIL_EXPORTS,
                schema._CREATE_DATA_FRESHNESS, schema._CREATE_PSD):
        conn.execute(ddl)
    yield SiteContext(conn=conn, today=TODAY)
    conn.close()


def _flows(ctx):
    registry = load_markets()
    blocks = build_blocks(registry["brazil"], None, ctx, markets=registry)
    sd = next(b for b in blocks if b.id == "supply_demand")
    return sd, sd.data["port_flows"]


def _cell(data, port, commodity, basis):
    i = next(
        i for i, col in enumerate(data["columns"])
        if (col["commodity"], col["basis"]) == (commodity, basis)
    )
    row = next(r for r in data["rows"] if r["port"] == port)
    return row["cells"][i]


def _html(sd):
    env = Environment(loader=FileSystemLoader("app/templates"), autoescape=True)
    return env.get_template("blocks/07_supply_demand.html.j2").render(block=sd)


def test_brazil_alone_names_the_anec_feed():
    markets = load_markets()
    assert markets["brazil"].port_flows == "anec"
    assert all(m.port_flows is None for slug, m in markets.items() if slug != "brazil")


def test_shipped_and_scheduled_windows_by_port(ctx):
    _seed(ctx.conn)
    _, flows = _flows(ctx)
    assert flows["state"] == "ok"
    data = flows["data"]
    assert (data["shipped"]["start"], data["shipped"]["end"]) == ("2026-11-08", "2026-11-14")
    assert (data["scheduled"]["start"], data["scheduled"]["end"]) == ("2026-11-15", "2026-11-21")
    assert data["scheduled"]["label"] == "scheduled (line-up)"
    assert _cell(data, "SANTOS", "Soybeans", "shipped") == 145_548
    assert _cell(data, "SANTOS", "Soybeans", "scheduled") == 318_218
    # A shipped figure supersedes the line-up for its own window: week 44's
    # scheduled 999,999 for 8–14 Nov is not drawn anywhere.
    assert 999_999 not in [v for r in data["rows"] for v in r["cells"]]
    # Printed cells only: Paranaguá has no scheduled soy cell — None, not 0.
    assert _cell(data, "PARANAGUÁ", "Soybeans", "scheduled") is None
    # Sorghum is stored but not drawn.
    assert {c["commodity"] for c in data["columns"]} == {"Soybeans", "Soybean Meal", "Maize"}
    soy_shipped = next(
        i for i, c in enumerate(data["columns"]) if (c["commodity"], c["basis"]) == ("Soybeans", "shipped")
    )
    assert data["totals"][soy_shipped] == 145_548 + 126_532
    json.dumps(flows)  # the envelope is plain JSON
    assert data["report"] == "week 45/2026"
    assert data["cadence"] == "weekly"


def test_markup_names_the_line_up_and_carries_attribution(ctx):
    _seed(ctx.conn)
    sd, _ = _flows(ctx)
    html = _html(sd)
    assert "scheduled (line-up)" in html
    assert "weekly" in html
    assert "08–14 Nov 2026" in html and "15–21 Nov 2026" in html
    assert config.ANEC_ATTRIBUTION.split(" (")[0] in html
    assert "Cargonave" in html
    assert ">318,218<" in html
    # The line-up is never called a shipment.
    assert "scheduled shipments" not in html.lower()


def test_stale_withholds_and_names_the_last_window(ctx):
    _seed(ctx.conn)
    late = SiteContext(conn=ctx.conn, today=SHIPPED[1] + timedelta(days=29))
    _, flows = _flows(late)
    assert flows["state"] == "empty"
    assert "2026-11-08" in flows["reason"] and "2026-11-14" in flows["reason"]
    assert "28-day" in flows["reason"]
    sd, _ = _flows(late)
    assert "08–14 Nov 2026" in _html(sd) or "2026-11-14" in _html(sd)


def test_inside_the_budget_on_its_last_day(ctx):
    _seed(ctx.conn)
    edge = SiteContext(conn=ctx.conn, today=SHIPPED[1] + timedelta(days=28))
    _, flows = _flows(edge)
    assert flows["state"] == "ok"


def test_no_rows_withholds_with_a_reason(ctx):
    _, flows = _flows(ctx)
    assert flows["state"] == "empty"
    assert "anec" in flows["reason"]


def test_a_broken_ingest_withholds_stored_rows(ctx):
    _seed(ctx.conn)
    ctx.conn.execute(
        "INSERT INTO data_freshness (layer_name, last_success, last_attempt, rows_fetched, status) "
        "VALUES (?,?,?,?,?)", ("anec", "2026-11-01", "2026-11-25T20:00:00", 0, "incomplete"))
    ctx.conn.commit()
    _, flows = _flows(ctx)
    assert flows["state"] == "empty"


def test_a_broken_ingest_past_the_budget_is_not_blamed_on_anec(ctx):
    # Our own failed fetch would also leave the rows old: the page names the
    # ingest, never "ANEC has published nothing newer" (#632 precedent).
    _seed(ctx.conn)
    ctx.conn.execute(
        "INSERT INTO data_freshness (layer_name, last_success, last_attempt, rows_fetched, status) "
        "VALUES (?,?,?,?,?)", ("anec", "2026-11-25", "2026-12-20T20:00:00", 0, "failed"))
    ctx.conn.commit()
    late = SiteContext(conn=ctx.conn, today=SCHEDULED[1] + timedelta(days=30))
    sd, flows = _flows(late)
    assert flows["state"] == "empty"
    assert "published nothing newer" not in flows["reason"]
    assert "Port shipments and line-up" in _html(sd)


def test_a_column_no_port_printed_sums_to_a_dash_not_a_zero(ctx):
    _seed(ctx.conn)
    _, flows = _flows(ctx)
    data = flows["data"]
    maize_scheduled = next(
        i for i, c in enumerate(data["columns"]) if (c["commodity"], c["basis"]) == ("Maize", "scheduled")
    )
    assert data["totals"][maize_scheduled] is None


# ---------------------------------------------------------------------------
# Revision-safe writes
# ---------------------------------------------------------------------------
def _frame(rows, lastmod, article="a"):
    return pd.DataFrame([
        {
            "week_start": w[0].isoformat(), "week_end": w[1].isoformat(), "basis": b,
            "port": p, "commodity": c, "mt": mt, "report_year": 2026, "report_week": 45,
            "article_url": article, "article_lastmod": lastmod, "pdf_url": "p", "pdf_sha256": "0" * 64,
        }
        for w, b, p, c, mt in rows
    ])


def test_a_reread_article_replaces_its_own_rows_whole(patched_db):
    from pipeline import store
    from pipeline.query import read_brazil_port_flows

    store.save_brazil_port_flows("port_flows", _frame([
        (SHIPPED, "shipped", "SANTOS", "Soybeans", 100),
        (SHIPPED, "shipped", "IMBITUBA", "Soybeans", 50),
        (SCHEDULED, "scheduled", "SANTOS", "Soybeans", 300),
    ], "2026-11-19"))
    # The article is re-issued: it revises Santos and no longer prints
    # Imbituba or the line-up. Nothing of the old issue survives beside it.
    store.save_brazil_port_flows("port_flows", _frame([
        (SHIPPED, "shipped", "SANTOS", "Soybeans", 120),
    ], "2026-11-26"))
    stored = read_brazil_port_flows()
    assert {(r.basis, r.port): r.mt for r in stored.itertuples()} == {("shipped", "SANTOS"): 120}


def test_another_articles_rows_are_kept_and_the_newer_issue_is_drawn(patched_db, ctx):
    # A compilation re-prints a week a weekly article already carried. Both
    # issues are kept (each article's rows are what lets the next run skip
    # its unchanged PDF); the page draws the newer issue of the window, and a
    # cell only the older issue printed is not drawn beside it.
    from pipeline import store
    from pipeline.query import read_brazil_port_flows

    store.save_brazil_port_flows("port_flows", _frame([
        (SHIPPED, "shipped", "SANTOS", "Soybeans", 100),
        (SHIPPED, "shipped", "IMBITUBA", "Soybeans", 50),
    ], "2026-11-19", article="weekly"))
    store.save_brazil_port_flows("port_flows", _frame([
        (SHIPPED, "shipped", "SANTOS", "Soybeans", 120),
    ], "2026-11-26", article="compilation"))
    stored = read_brazil_port_flows()
    assert set(stored["article_url"]) == {"weekly", "compilation"}

    stored.to_sql("brazil_port_flows", ctx.conn, if_exists="append", index=False)
    _, flows = _flows(ctx)
    data = flows["data"]
    assert _cell(data, "SANTOS", "Soybeans", "shipped") == 120
    assert "IMBITUBA" not in {r["port"] for r in data["rows"]}
