"""Brazil page, block 07 — ANEC monthly export projection vs shipped (Layer 38).

The line a buyer reads: what ANEC expects Brazil to ship this month (its
"monthly total based on shipment schedule"), as of which issue, next to what
ANEC's weekly reports say has shipped so far.

What these pin:

1. **A projection is never a shipment**: its own table, its own column,
   labelled "projected", with the issue it came from ("as of week N").
2. **The newest issue of each month wins**; older issues stay stored.
3. **Shipped is ANEC's month total once the month closes**; for the open
   month it is "shipped so far" — weeks wholly inside the month, named, with
   the days they cover: a floor, never the month.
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


def _month_total(conn, month, commodity, mt, week, article=COMP, lastmod=COMP_LASTMOD):
    conn.execute(
        "INSERT INTO brazil_monthly_shipments VALUES (?,?,?,?,?,?,?,?,?)",
        (month, commodity, mt, 2026, week, article, lastmod,
         "https://anec.com.br/redeilpf_content/c.pdf", "0" * 64),
    )


def _shipped(conn, start, end, port, commodity, mt, week, article=COMP, lastmod=COMP_LASTMOD):
    conn.execute(
        "INSERT INTO brazil_port_flows VALUES (?,?,?,?,?,?,?,?,?,?,?,?)",
        (start, end, "shipped", port, commodity, mt, 2026, week, article, lastmod,
         "https://anec.com.br/redeilpf_content/c.pdf", "0" * 64),
    )


W45 = {"article": WEEKLY, "lastmod": "2026-11-19T19:31:55+00:00"}


def _seed(conn):
    # Projections as printed: week 45 (November*), week 41 (October*), weeks
    # 38 and 35 (September*).
    nov, oct_, sep, sep_early = (
        ("2026-11-15", "2026-11-21"), ("2026-10-18", "2026-10-24"),
        ("2026-09-27", "2026-10-03"), ("2026-09-06", "2026-09-12"),
    )
    _projection(conn, "2026-11-01", "Soybeans", 4_395_190, 45, nov, **W45)
    _projection(conn, "2026-11-01", "Soybean Meal", 2_581_740, 45, nov, **W45)
    _projection(conn, "2026-11-01", "Maize", 8_057_774, 45, nov, **W45)
    _projection(conn, "2026-10-01", "Soybeans", 6_401_519, 41, oct_)
    _projection(conn, "2026-10-01", "Soybean Meal", 2_517_167, 41, oct_)
    _projection(conn, "2026-10-01", "Maize", 6_871_429, 41, oct_)
    _projection(conn, "2026-10-01", "Sorghum", 1_469_468, 41, oct_)   # stored, not drawn
    _projection(conn, "2026-09-01", "Soybeans", 7_239_498, 38, sep)
    _projection(conn, "2026-09-01", "Soybean Meal", 1_961_540, 38, sep)
    _projection(conn, "2026-09-01", "Maize", 5_396_756, 38, sep)
    # An older issue's projection of September: kept, superseded by week 38.
    _projection(conn, "2026-09-01", "Soybeans", 7_738_339, 35, sep_early)
    # ANEC's shipped month totals as printed: week 45 closes October and
    # revises September by a tonne (7.113.782 at week 41 → 7.113.783).
    _month_total(conn, "2026-10-01", "Soybeans", 6_003_836, 45, **W45)
    _month_total(conn, "2026-10-01", "Soybean Meal", 2_180_057, 45, **W45)
    _month_total(conn, "2026-10-01", "Maize", 5_625_445, 45, **W45)
    _month_total(conn, "2026-09-01", "Soybeans", 7_113_783, 45, **W45)
    _month_total(conn, "2026-09-01", "Soybeans", 7_113_782, 41)
    # Shipped weeks (illustrative tonnages).
    _shipped(conn, "2026-10-04", "2026-10-10", "SANTOS", "Soybeans", 200_000, 40)
    _shipped(conn, "2026-10-25", "2026-10-31", "SANTOS", "Soybeans", 250_000, 43)
    _shipped(conn, "2026-11-01", "2026-11-07", "SANTOS", "Soybeans", 999_999, 44)
    _shipped(conn, "2026-11-08", "2026-11-14", "SANTOS", "Soybeans", 145_548, 45, **W45)
    _shipped(conn, "2026-11-08", "2026-11-14", "PARANAGUÁ", "Soybeans", 126_532, 45, **W45)
    _shipped(conn, "2026-11-08", "2026-11-14", "SANTOS", "Soybean Meal", 126_034, 45, **W45)
    conn.commit()


@pytest.fixture
def ctx():
    conn = sqlite3.connect(":memory:")
    for ddl in (schema._CREATE_BRAZIL_PORT_FLOWS, schema._CREATE_BRAZIL_EXPORT_PROJECTIONS,
                schema._CREATE_BRAZIL_MONTHLY_SHIPMENTS, schema._CREATE_BRAZIL_EXPORTS,
                schema._CREATE_DATA_FRESHNESS, schema._CREATE_PSD):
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


def test_a_closed_month_shows_its_last_projection_beside_anecs_shipped_total(ctx):
    _seed(ctx.conn)
    _, env = _block(ctx)
    assert env["state"] == "ok"
    data = env["data"]
    # The newest three projected months, and December — after the newest
    # projection, up to today — drawn as missing.
    assert [r["month"] for r in data["rows"]] == ["2026-12", "2026-11", "2026-10", "2026-09"]
    october = _row(data, "2026-10")
    assert october["state"] == "projected"
    assert october["as_of"] == "week 41/2026"
    assert october["lineup"] == "18–24 Oct 2026"
    assert _value(data, october, "projected", "Soybeans") == 6_401_519
    # October is closed: ANEC's own month total from week 45, not a sum of
    # the weekly windows we happen to hold.
    assert october["shipped_basis"] == "month_total"
    assert october["shipped_as_of"] == "week 45/2026"
    assert _value(data, october, "shipped", "Soybeans") == 6_003_836
    assert _value(data, october, "shipped", "Maize") == 5_625_445
    # Sorghum is stored, not drawn.
    assert data["commodities"] == ["Soybeans", "Soybean Meal", "Maize"]
    json.dumps(env)


def test_the_open_month_shows_shipped_so_far_from_whole_weeks_only(ctx):
    _seed(ctx.conn)
    _, env = _block(ctx)
    data = env["data"]
    november = _row(data, "2026-11")
    assert november["as_of"] == "week 45/2026"
    assert _value(data, november, "projected", "Soybeans") == 4_395_190
    assert november["shipped_basis"] == "weeks"
    # 1–7 Nov (999,999) and 8–14 Nov (145,548 + 126,532).
    assert _value(data, november, "shipped", "Soybeans") == 999_999 + 272_080
    assert _value(data, november, "shipped", "Soybean Meal") == 126_034
    assert _value(data, november, "shipped", "Maize") is None          # no port printed it
    assert november["shipped_windows"] == ["01–07 Nov 2026", "08–14 Nov 2026"]
    assert (november["shipped_days"], november["month_days"]) == (14, 30)


def test_a_later_issue_supersedes_an_earlier_one(ctx):
    _seed(ctx.conn)
    ctx.conn.execute("UPDATE brazil_export_projections SET month = '2026-08-01' WHERE month = '2026-11-01'")
    ctx.conn.commit()
    # With November moved out of the way, September is among the newest three.
    _, env = _block(SiteContext(conn=ctx.conn, today=date(2026, 10, 20)))
    september = _row(env["data"], "2026-09")
    assert september["as_of"] == "week 38/2026"
    assert _value(env["data"], september, "projected", "Soybeans") == 7_239_498
    assert 7_738_339 not in [v for r in env["data"]["rows"] for v in r["projected"]]
    # The revised shipped total, week 45's, wins over week 41's.
    assert _value(env["data"], september, "shipped", "Soybeans") == 7_113_783


def test_a_month_with_no_projection_is_missing_with_a_reason_never_zero(ctx):
    _seed(ctx.conn)
    _, env = _block(ctx)
    data = env["data"]
    december = _row(data, "2026-12")
    assert december["state"] == "missing"
    assert december["projected"] == [None, None, None]
    assert december["as_of"] is None
    assert "Dec 2026" in december["reason"]
    assert "Nov 2026" in december["reason"] and "week 45/2026" in december["reason"]
    assert "since" not in december["reason"]    # no later issue to name


def test_a_week_across_the_month_end_is_left_out_and_its_issue_named(ctx):
    # Week 48 ships 29 Nov–5 Dec: it is in neither month's "so far", and as
    # an issue newer than the newest projection that printed none, the
    # missing December names it.
    _seed(ctx.conn)
    _shipped(ctx.conn, "2026-11-29", "2026-12-05", "SANTOS", "Soybeans", 888_888, 48,
             article="https://anec.com.br/biblioteca/estatisticas-semana-48-2026/")
    ctx.conn.commit()
    _, env = _block(ctx)
    data = env["data"]
    assert _value(data, _row(data, "2026-11"), "shipped", "Soybeans") == 999_999 + 272_080
    assert _value(data, _row(data, "2026-12"), "shipped", "Soybeans") is None
    assert "week 48/2026" in _row(data, "2026-12")["reason"]


def test_markup_keeps_projected_and_shipped_apart_and_names_the_issue(ctx):
    _seed(ctx.conn)
    sd, _ = _block(ctx)
    html = _html(sd)
    assert "Export projection vs shipped" in html
    assert "projected" in html and "shipped" in html
    assert "week 41/2026" in html and "18–24 Oct 2026" in html
    assert ">6,401,519<" in html and ">6,003,836<" in html
    assert "month total, week 45/2026" in html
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
    assert "Export projection vs shipped" in _html(sd)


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
    shipped = _frame([("2026-09-01", "Soybeans", 7_113_783, 45)], "x").drop(
        columns=["lineup_start", "lineup_end"])
    main._save_anec("monthly_shipments", shipped)
    assert len(read_brazil_export_projections()) == 1    # never into the forecast table
    with pytest.raises(ValueError, match="no table"):
        main._save_anec("projected_port_flows", pd.DataFrame({"a": [1]}))


def test_a_gap_between_projected_months_is_drawn_missing_not_skipped(ctx):
    _seed(ctx.conn)
    # Drop week 41's October projection: September and November remain.
    ctx.conn.execute("DELETE FROM brazil_export_projections WHERE month = '2026-10-01'")
    ctx.conn.commit()
    _, env = _block(ctx)
    data = env["data"]
    assert [r["month"] for r in data["rows"]] == ["2026-12", "2026-11", "2026-10", "2026-09"]
    october = _row(data, "2026-10")
    assert october["state"] == "missing" and october["projected"] == [None, None, None]
    assert "Oct 2026" in october["reason"]
    # Its shipped total still shows: ANEC closed October in week 45.
    assert _value(data, october, "shipped", "Soybeans") == 6_003_836


def test_a_printed_dash_renders_as_zero_and_a_blank_cell_as_the_dash(ctx):
    # ANEC's printed "-" is stored as 0 (its zero); a cell it left blank has
    # no row. The page must not collide them: 0 renders "0", no row renders
    # the "—" the caption defines as "not printed / not held".
    oct_ = ("2026-10-18", "2026-10-24")
    _projection(ctx.conn, "2026-10-01", "Soybeans", 6_401_519, 41, oct_)
    _projection(ctx.conn, "2026-10-01", "Soybean Meal", 0, 41, oct_)     # printed "-"
    # Maize: no projection row (blank)
    _month_total(ctx.conn, "2026-10-01", "Soybeans", 6_003_836, 45, **W45)
    _month_total(ctx.conn, "2026-10-01", "Maize", 0, 45, **W45)          # printed "-"
    # Soybean Meal: no shipped month-total row (blank)
    ctx.conn.commit()
    sd, xp = _block(ctx)
    data = xp["data"]
    row = _row(data, "2026-10")
    assert _value(data, row, "projected", "Soybean Meal") == 0
    assert _value(data, row, "projected", "Maize") is None
    assert _value(data, row, "shipped", "Maize") == 0
    assert _value(data, row, "shipped", "Soybean Meal") is None

    html = _html(sd)
    start = html.index("<td>Oct 2026</td>")
    tr = html[start:html.index("</tr>", start)]
    cells = [c.split("</td>")[0] for c in tr.split('<td class="num">')[1:]]
    by_col = dict(zip(
        [(c, side) for c in data["commodities"] for side in ("projected", "shipped")], cells, strict=True,
    ))
    dash = '<span class="muted">—</span>'
    assert by_col[("Soybean Meal", "projected")] == "0"
    assert by_col[("Maize", "shipped")] == "0"
    assert by_col[("Maize", "projected")] == dash
    assert by_col[("Soybean Meal", "shipped")] == dash
    assert "a 0 is ANEC&#39;s printed &#34;-&#34;" in html
