"""Brazil page, block 07 — ANEC monthly export projection vs shipped (Layer 38).

The line a buyer reads: what ANEC expects Brazil to ship this month (its
"monthly total based on shipment schedule"), as of which issue, next to what
ANEC's weekly reports say has shipped so far.

What these pin:

1. **A projection is never a shipment**: its own table, its own column,
   labelled "projected", with the issue it came from ("as of week N").
2. **The newest issue of each month wins**; older issues stay stored.
3. **Shipped so far counts only weeks wholly inside the month** and says
   which weeks and how many days they cover — a floor, never the month.
4. **A month with no projection is missing with a reason**, never a 0.
5. **Writes are revision-safe** (article-replaced) and the schema refuses junk.
"""

from __future__ import annotations

import json
import sqlite3
from datetime import date

import pandas as pd
import pytest
from jinja2 import Environment, FileSystemLoader

import config
from app.block_builders import SiteContext, build_blocks
from app.markets import load_markets
from pipeline import schema

TODAY = date(2026, 12, 2)
COMP = "https://anec.com.br/biblioteca/anec-estatisticas-de-2026-compilado-semana-32-a-41/"
WEEKLY = "https://anec.com.br/biblioteca/estatisticas-semana-45-2026/"
COMP_LASTMOD = "2026-10-30T14:30:42+00:00"


def _projection(conn, month, commodity, mt, week, lineup, article=COMP, lastmod=COMP_LASTMOD):
    conn.execute(
        "INSERT INTO brazil_export_projections VALUES (?,?,?,?,?,?,?,?,?,?,?)",
        (month, commodity, mt, 2026, week, lineup[0], lineup[1], article, lastmod,
         "https://anec.com.br/redeilpf_content/c.pdf", "0" * 64),
    )


def _shipped(conn, start, end, port, commodity, mt, week, article=COMP, lastmod=COMP_LASTMOD):
    conn.execute(
        "INSERT INTO brazil_port_flows VALUES (?,?,?,?,?,?,?,?,?,?,?,?)",
        (start, end, "shipped", port, commodity, mt, 2026, week, article, lastmod,
         "https://anec.com.br/redeilpf_content/c.pdf", "0" * 64),
    )


def _seed(conn):
    # Projections as printed (compilation weeks 32–41/2026).
    oct_lineup, sep_lineup, sep_early = ("2026-10-18", "2026-10-24"), ("2026-09-27", "2026-10-03"), (
        "2026-09-06", "2026-09-12")
    _projection(conn, "2026-10-01", "Soybeans", 6_401_519, 41, oct_lineup)
    _projection(conn, "2026-10-01", "Soybean Meal", 2_517_167, 41, oct_lineup)
    _projection(conn, "2026-10-01", "Maize", 6_871_429, 41, oct_lineup)
    _projection(conn, "2026-10-01", "Sorghum", 1_469_468, 41, oct_lineup)   # stored, not drawn
    _projection(conn, "2026-09-01", "Soybeans", 7_239_498, 38, sep_lineup)
    _projection(conn, "2026-09-01", "Soybean Meal", 1_961_540, 38, sep_lineup)
    _projection(conn, "2026-09-01", "Maize", 5_396_756, 38, sep_lineup)
    # An older issue's projection of September: kept, superseded by week 38.
    _projection(conn, "2026-09-01", "Soybeans", 7_738_339, 35, sep_early)
    # Shipped weeks (illustrative tonnages).
    _shipped(conn, "2026-09-20", "2026-09-26", "SANTOS", "Soybeans", 300_000, 38)
    _shipped(conn, "2026-09-27", "2026-10-03", "SANTOS", "Soybeans", 999_999, 39)  # straddles
    _shipped(conn, "2026-10-04", "2026-10-10", "SANTOS", "Soybeans", 200_000, 40)
    _shipped(conn, "2026-10-04", "2026-10-10", "PARANAGUÁ", "Soybeans", 150_000, 40)
    _shipped(conn, "2026-10-11", "2026-10-17", "SANTOS", "Soybeans", 197_202, 41)
    _shipped(conn, "2026-10-11", "2026-10-17", "SANTOS", "Soybean Meal", 114_709, 41)
    _shipped(conn, "2026-11-08", "2026-11-14", "SANTOS", "Soybeans", 145_548, 45,
             article=WEEKLY, lastmod="2026-11-19T19:31:55+00:00")
    conn.commit()


@pytest.fixture
def ctx():
    conn = sqlite3.connect(":memory:")
    for ddl in (schema._CREATE_BRAZIL_PORT_FLOWS, schema._CREATE_BRAZIL_EXPORT_PROJECTIONS,
                schema._CREATE_BRAZIL_EXPORTS, schema._CREATE_DATA_FRESHNESS, schema._CREATE_PSD):
        conn.execute(ddl)
    yield SiteContext(conn=conn, today=TODAY)
    conn.close()


def _block(ctx):
    registry = load_markets()
    blocks = build_blocks(registry["brazil"], None, ctx, markets=registry)
    sd = next(b for b in blocks if b.id == "supply_demand")
    return sd, sd.data["export_projection"]


def _html(sd):
    env = Environment(loader=FileSystemLoader("app/templates"), autoescape=True)
    return env.get_template("blocks/07_supply_demand.html.j2").render(block=sd)


def _row(data, month):
    return next(r for r in data["rows"] if r["month"] == month)


def _value(data, row, side, commodity):
    return row[side][data["commodities"].index(commodity)]


def test_newest_issue_projects_each_month_beside_shipped_so_far(ctx):
    _seed(ctx.conn)
    _, env = _block(ctx)
    assert env["state"] == "ok"
    data = env["data"]
    assert [r["month"] for r in data["rows"]] == ["2026-12", "2026-11", "2026-10", "2026-09"]
    october = _row(data, "2026-10")
    assert october["state"] == "projected"
    assert october["as_of"] == "week 41/2026"
    assert october["lineup"] == "18–24 Oct 2026"
    assert _value(data, october, "projected", "Soybeans") == 6_401_519
    assert _value(data, october, "projected", "Maize") == 6_871_429
    # Shipped so far: 4–10 Oct (200,000 + 150,000) and 11–17 Oct (197,202).
    # The week of 27 Sep–3 Oct straddles the month and is left out.
    assert _value(data, october, "shipped", "Soybeans") == 547_202
    assert _value(data, october, "shipped", "Soybean Meal") == 114_709
    assert _value(data, october, "shipped", "Maize") is None          # no port printed it
    assert october["shipped_windows"] == ["04–10 Oct 2026", "11–17 Oct 2026"]
    assert (october["shipped_days"], october["month_days"]) == (14, 31)
    # Sorghum is stored, not drawn.
    assert data["commodities"] == ["Soybeans", "Soybean Meal", "Maize"]
    json.dumps(env)


def test_a_later_issue_supersedes_an_earlier_projection_of_the_month(ctx):
    _seed(ctx.conn)
    _, env = _block(ctx)
    september = _row(env["data"], "2026-09")
    assert september["as_of"] == "week 38/2026"
    assert _value(env["data"], september, "projected", "Soybeans") == 7_239_498
    assert 7_738_339 not in [v for r in env["data"]["rows"] for v in r["projected"]]


def test_a_month_with_no_projection_is_missing_with_a_reason_never_zero(ctx):
    _seed(ctx.conn)
    _, env = _block(ctx)
    data = env["data"]
    for month in ("2026-12", "2026-11"):
        row = _row(data, month)
        assert row["state"] == "missing"
        assert row["projected"] == [None, None, None]
        assert row["as_of"] is None
    november = _row(data, "2026-11")
    assert "Nov 2026" in november["reason"]
    assert "week 41/2026" in november["reason"]   # the newest projection we hold
    assert "week 45/2026" in november["reason"]   # the later issue that printed none
    # Shipped so far still shows for a month without a projection.
    assert _value(data, november, "shipped", "Soybeans") == 145_548


def test_markup_keeps_projected_and_shipped_apart_and_names_the_issue(ctx):
    _seed(ctx.conn)
    sd, _ = _block(ctx)
    html = _html(sd)
    assert "Monthly export projection" in html
    assert "projected" in html and "shipped so far" in html
    assert "week 41/2026" in html and "18–24 Oct 2026" in html
    assert ">6,401,519<" in html and ">547,202<" in html
    assert "no projection" in html
    assert "based on shipment schedule" in html
    assert config.ANEC_ATTRIBUTION.split(" (")[0] in html
    # A forecast is never called shipments.
    assert "projected shipments" not in html.lower()


def test_no_projection_rows_withholds_with_a_reason(ctx):
    _, env = _block(ctx)
    assert env["state"] == "empty"
    assert "projection" in env["reason"]


def test_a_broken_ingest_withholds_the_projection(ctx):
    _seed(ctx.conn)
    ctx.conn.execute(
        "INSERT INTO data_freshness (layer_name, last_success, last_attempt, rows_fetched, status) "
        "VALUES (?,?,?,?,?)", ("anec", "2026-11-01", "2026-12-01T20:00:00", 0, "incomplete"))
    ctx.conn.commit()
    sd, env = _block(ctx)
    assert env["state"] == "empty"
    assert "Monthly export projection" in _html(sd)


# ---------------------------------------------------------------------------
# Writes
# ---------------------------------------------------------------------------
def _frame(rows, lastmod, article="a"):
    return pd.DataFrame([
        {"month": m, "commodity": c, "mt": mt, "report_year": 2026, "report_week": w,
         "lineup_start": "2026-10-18", "lineup_end": "2026-10-24", "article_url": article,
         "article_lastmod": lastmod, "pdf_url": "p", "pdf_sha256": "0" * 64}
        for m, c, mt, w in rows
    ])


def test_a_reissued_article_replaces_its_projection_whole(patched_db):
    from pipeline import store
    from pipeline.query import read_brazil_export_projections

    store.save_brazil_export_projections("export_projections", _frame([
        ("2026-10-01", "Soybeans", 6_000_000, 41), ("2026-10-01", "DDGS", 49_000, 41),
    ], "2026-10-30"))
    store.save_brazil_export_projections("export_projections", _frame([
        ("2026-10-01", "Soybeans", 6_401_519, 41),
    ], "2026-11-02"))
    stored = read_brazil_export_projections()
    assert stored[["commodity", "mt"]].values.tolist() == [["Soybeans", 6_401_519]]
    assert set(stored["article_lastmod"]) == {"2026-11-02"}


def test_save_refuses_a_month_that_is_not_a_first_of_month(patched_db):
    from pipeline import store

    with pytest.raises(ValueError, match="first-of-month"):
        store.save_brazil_export_projections("export_projections", _frame([
            ("2026-10-15", "Soybeans", 1, 41),
        ], "2026-10-30"))


def test_the_layer_routes_each_frame_to_its_own_table(patched_db):
    import main
    from pipeline.query import read_brazil_export_projections, read_brazil_port_flows

    main._save_anec("export_projections", _frame([("2026-10-01", "Soybeans", 6_401_519, 41)], "x"))
    assert len(read_brazil_export_projections()) == 1
    assert read_brazil_port_flows().empty
    with pytest.raises(ValueError, match="no table"):
        main._save_anec("projected_port_flows", pd.DataFrame({"a": [1]}))
