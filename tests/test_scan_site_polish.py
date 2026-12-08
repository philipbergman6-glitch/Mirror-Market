"""Fix cluster C (E2 QA audit, 2026-12-01): the scan and the site chrome.

Each test names the audit finding it pins.
"""
from __future__ import annotations


def _km_tile(label_start: str, key_metrics: dict) -> dict:
    from scripts import generate_html

    view = generate_html._build_command_center({"legs": [], "crush": {}, "key_metrics": key_metrics})
    assert view is not None
    return next(m for m in view["key_metrics"] if m["label"].startswith(label_start))


def test_s1_brl_tile_quotes_brl_per_usd_with_its_window_and_direction():
    # The cards beside it say "today"; a bare +7.0% read as a one-day move.
    # One convention with the globe (cluster D): BRL per USD, signed in that
    # convention, the currency's direction in words. USD per BRL went
    # 0.168124 -> 0.179934 (+7.02 %), so BRL per USD fell 6.56 %: the real
    # strengthened.
    tile = _km_tile("Brazilian real", {"brl_usd": 0.179934, "brl_weekly_chg": (0.179934 / 0.168124 - 1) * 100,
                                       "brl_usd_date": "2026-11-30"})
    assert tile["value"] == "5.5576"
    assert tile["unit"] == "BRL per USD"
    assert tile["delta"] == "-6.6% over 5 sessions · BRL stronger against USD"
    assert tile["delta_class"] == "down"   # colour follows the number shown


def test_s1_a_weaker_real_reads_weaker():
    # USD per BRL -2 % is BRL per USD +2.04 %.
    tile = _km_tile("Brazilian real", {"brl_usd": 0.17, "brl_weekly_chg": -2.0, "brl_usd_date": "2026-11-30"})
    assert tile["delta"] == "+2.0% over 5 sessions · BRL weaker against USD"
    assert tile["delta_class"] == "up"


def test_s1_never_shows_a_one_session_brl_move():
    # The Yahoo snapshot's 1-session BRL move has the wrong sign against BCB
    # PTAX on 27 -> 30 Nov 2026; only the 5-session move is shown.
    tile = _km_tile("Brazilian real", {"brl_usd": 0.18, "brl_weekly_chg": 1.0, "brl_daily_chg": 1.6})
    assert "today" not in tile["delta"] and "1.6" not in tile["delta"]


# ---------------------------------------------------------------------------
# M13: "NO PRINT SINCE" on six of eight rows on a normal morning read as an
# outage. A leg inside its own expected gap is awaiting its next print; only
# past that gap does it say "no print since" (amber).
# ---------------------------------------------------------------------------
from pathlib import Path  # noqa: E402

from jinja2 import Environment, FileSystemLoader  # noqa: E402

_TEMPLATES = Path(__file__).resolve().parents[1] / "app" / "templates"


def _ledger_row(**over) -> dict:
    from app.block_builders import ledger_pill

    row = {
        "label": "CBOT soybeans", "market_name": "CBOT", "market_label": "CBOT", "href": "markets/cbot.html",
        "kind": "board", "kind_label": "board · delayed", "usd_mt": 463.3, "has_home_quote": False,
        "usd_chg_pct": -0.4, "state": "no_print_since", "state_detail": "last printed 2026-11-30",
        "overdue": False, "as_of": "2026-11-30", "age_days": 1, "expected_gap_days": 3,
    }
    row.update(over)
    row.update(ledger_pill(row["state"], row["overdue"]))
    return row


def _ledger_pill(row: dict) -> str:
    from bs4 import BeautifulSoup

    env = Environment(loader=FileSystemLoader(str(_TEMPLATES)), autoescape=True)
    html = env.get_template("blocks/_ledger_table.html.j2").render(
        d={"rows": [row], "has_spread": False, "has_drilldown": False, "has_hazard": False}, root=""
    )
    pill = BeautifulSoup(html, "html.parser").select_one(".pill")
    assert pill is not None
    return " ".join(pill.get("class", [])) + " | " + pill.get_text(" ", strip=True)


def test_m13_leg_inside_its_gap_is_awaiting_not_silent():
    assert _ledger_pill(_ledger_row()) == "pill pill-no_print_since | awaiting print"


def test_m13_leg_past_its_gap_still_says_no_print_since_in_amber():
    pill = _ledger_pill(_ledger_row(overdue=True, age_days=6))
    assert pill == "pill pill-no_print_since overdue | no print since"


def test_m13_the_key_explains_both_pill_labels():
    from app import wayfinding

    ledger = wayfinding.how_to_read_vocabulary()["ledger"]["entries"]
    by_label = {e["label"]: e for e in ledger}
    assert "awaiting print" in by_label and "no print since" in by_label
    assert "overdue" in by_label["no print since"]["css"]
    assert "overdue" not in by_label["awaiting print"]["css"]


# ---------------------------------------------------------------------------
# M7 / M14 / m9: the shared <head> and chrome in _base.html.j2.
# ---------------------------------------------------------------------------
def _base_page(current_page, *, head_extra: str = "", **ctx):
    from bs4 import BeautifulSoup

    from app.templating import site_environment

    env = site_environment()
    child = (
        '{% extends "_base.html.j2" %}{% block title %}Mirror Market — Test Page{% endblock %}'
        '{% block head_extra %}' + head_extra + '{% endblock %}'
    )
    ctx.setdefault("market_nav", [])
    html = env.from_string(child).render(root="", current_page=current_page, **ctx)
    return BeautifulSoup(html, "html.parser")


def test_m14_every_page_carries_a_description_share_card_and_favicon():
    page = _base_page("scan")
    descriptions = page.select('meta[name="description"]')
    assert len(descriptions) == 1 and "Morning Scan" in descriptions[0]["content"]
    assert page.select_one('meta[property="og:title"]')["content"] == "Mirror Market — Test Page"
    assert page.select_one('meta[property="og:description"]')["content"] == descriptions[0]["content"]
    assert page.select_one('meta[name="twitter:card"]')["content"] == "summary"
    icon = page.select_one('link[rel="icon"]')
    assert icon is not None and icon["href"].startswith("data:image/svg+xml,")


def test_m14_a_market_page_description_names_the_market_and_claims_only_its_tier():
    full = _base_page("market", market={"name": "Argentina"}, tier={"tier": "page"})
    assert full.select_one('meta[name="description"]')["content"].startswith("Argentina soy prices in USD/MT")
    stub = _base_page("market", market={"name": "Europe"}, tier={"tier": "stub"})
    stub_text = stub.select_one('meta[name="description"]')["content"]
    assert stub_text.startswith("Europe") and "ledger" not in stub_text and "crush" not in stub_text
    brief = _base_page("market", market={"name": "India"}, tier={"tier": "brief"})
    assert "ledger" not in brief.select_one('meta[name="description"]')["content"]


def test_m14_the_globe_keeps_one_description():
    # _base writes the globe's description like every other page's; world.html.j2 writes none of its own.
    page = _base_page("world")
    descriptions = page.select('meta[name="description"]')
    assert len(descriptions) == 1 and "one globe" in descriptions[0]["content"]
    assert page.select_one('meta[property="og:description"]')["content"] == descriptions[0]["content"]
    world_template = (Path(__file__).resolve().parents[1] / "app" / "templates" / "world.html.j2").read_text(encoding="utf-8")
    assert 'name="description"' not in world_template


def test_m7_nav_has_no_separator_to_strand_and_the_utilities_travel_together():
    nav = _base_page("scan").select_one("nav.market-nav")
    assert nav.select(".mn-sep") == []
    utils = nav.select_one(".mn-utils")
    assert [a.get_text(strip=True) for a in utils.select("a")] == ["Briefing", "Accuracy", "How to read"]


def test_m7_the_utilities_fold_with_the_desk_group_never_alone():
    # Coordinator 2026-12-01: at 1024 the utilities wrapped onto a row of their
    # own. Desk and the utilities are one unit, so a fold carries both.
    nav = _base_page("scan").select_one("nav.market-nav")
    tail = nav.select_one(".mn-tail")
    assert tail is not None and tail.parent is nav
    assert [g.select_one(".mn-label, a").get_text(strip=True) for g in tail.select(":scope > .mn-group")] == ["Desk", "Briefing"]


def test_m9_a_stub_market_link_reads_as_a_stub_not_as_a_page():
    # With the AA dim, colour alone no longer sets the stub apart from the
    # muted market links: it carries its own underline style and says why.
    nav_item = {"href": "markets/europe.html", "name": "Europe", "tier": "stub", "slug": "europe"}
    page = _base_page("scan", market_nav=[nav_item])
    link = page.select_one("nav.market-nav a.stub")
    assert link.get_text(strip=True) == "Europe"
    assert "stub" in link["title"] and "daily price" in link["title"]
    css = page.select_one("style").get_text()
    rule = css[css.index(".market-nav a.stub {"):].split("}", 1)[0]
    assert "text-decoration" in rule and "dotted" in rule


def test_m9_base_ships_a_print_stylesheet_that_drops_the_navigation():
    css = _base_page("scan").select_one("style").get_text()
    assert "@media print" in css
    print_css = css[css.index("@media print"):]
    assert ".market-nav" in print_css and ".index-nav" in print_css and "break-inside: avoid" in print_css


# ---------------------------------------------------------------------------
# m12: "NGN/USD 0.0007 USD per NGN" lost the rate (1/1356.05 = 0.000737).
# ---------------------------------------------------------------------------
def _currency_val(usd_per_home: float) -> str:
    from bs4 import BeautifulSoup

    env = Environment(loader=FileSystemLoader(str(_TEMPLATES)), autoescape=True)
    html = env.get_template("blocks/05_currency.html.j2").render(block={"data": {
        "pair": "XXX/USD", "usd_per_home": usd_per_home, "home_per_usd": 1 / usd_per_home,
        "home_currency": "XXX", "as_of": "2026-11-30", "age_days": 1,
        "chg_5_pct": 0.1, "chg_21_pct": 0.2, "conversion_note": "",
    }})
    return BeautifulSoup(html, "html.parser").select_one(".mc-val").get_text(strip=True)


def test_m12_a_small_rate_keeps_four_significant_figures():
    assert _currency_val(1 / 1356.05) == "0.0007374"
    assert _currency_val(5.44962e-05) == "0.00005450"


def test_m12_ordinary_rates_keep_at_least_four_places():
    assert _currency_val(0.179934) == "0.1799"
    assert _currency_val(0.0576451) == "0.05765"


# ---------------------------------------------------------------------------
# m10: the scan had five names. It is the Morning Scan ("Scan" in the nav).
# ---------------------------------------------------------------------------
def test_m10_no_template_calls_the_scan_by_an_old_name():
    for path in _TEMPLATES.rglob("*.j2"):
        text = path.read_text().lower()
        for old in ("daily read", "daily soy complex read"):
            assert old not in text, f"{path.name} still says {old!r}"


# ---------------------------------------------------------------------------
# M11: briefing.html was the plain-text report in a monospace <pre> box.
# ---------------------------------------------------------------------------
_BRIEF = """=== Mirror Market Daily Briefing — 2026-12-01 ===
NOTE: Data is informational only.

PRICES:
  Note: technicals computed on the ratio-adjusted series.
  Soybeans:        463.3 USD/MT  (-0.4%)  Above 50-day MA  session 2026-11-30
  Wheat:           205.9 USD/MT  (-1.1%)  Below 50-day MA  session 2026-11-30
  Lean Hogs:       1,162.4 USD/MT  (+3.4%)  session 2026-11-30

WASDE ESTIMATES (USDA Monthly Forecasts):
  CORN:
    Production: 15,893 Million Bushels
  COTTON:
    Avg. Farm Price: 76.00 nan
  SOYBEANS:
    Exports: 1,635 Million Bushels

CORRELATIONS:
  Cross-commodity (daily returns):
    Soybeans vs Corn: 0.53 (moderate positive)
    Wheat vs Soybeans: 0.31 (weak positive)

MARKET DRIVERS:
  1. BRL/USD +7.0% over the week (BRL stronger) to 2026-11-30
     Reads as: Brazilian soy dearer in USD <b>
  6. Wheat curve in carry along every listed pair
     Reads as: the market pays to store

SIGNALS:
  [WARNING]  Soybean Oil RSI oversold (28)
  [WARNING]  Wheat RSI oversold (30)
"""


def _brief_soup():
    """The briefing section as the page renders it: builder data through the template."""
    from bs4 import BeautifulSoup

    from app.templating import site_environment
    from scripts import generate_html

    html = site_environment().get_template("briefing.html.j2").render(
        briefing_view=generate_html._build_briefing_view(_BRIEF), briefing_uri="", root="",
        current_page="briefing", market_nav=[], masthead={}, generated_at="",
    )
    return BeautifulSoup(html, "html.parser").select_one("#briefing .briefing")


def test_m11_each_report_section_is_a_headed_section():
    soup = _brief_soup()
    heads = [h.get_text(strip=True) for h in soup.select("section.bf-sec > h3")]
    assert heads == ["NOTE", "PRICES", "WASDE ESTIMATES (USDA Monthly Forecasts)", "CORRELATIONS",
                     "MARKET DRIVERS", "SIGNALS"]
    assert soup.select_one("section.bf-sec .bf-lede").get_text(strip=True) == "Data is informational only."
    assert "Mirror Market Daily Briefing — 2026-12-01" in soup.select_one(".bf-title").get_text()


def test_m11_a_row_keeps_its_label_its_value_and_its_signed_move():
    row = next(r for r in _brief_soup().select(".bf-row") if r.select_one(".bf-k") and r.select_one(".bf-k").get_text(strip=True) == "Soybeans")
    # the report's space-aligned columns stay apart once HTML collapses spaces
    assert row.select_one(".bf-v").get_text().startswith("463.3 USD/MT · (-0.4%) · Above 50-day MA · session")
    move = row.select_one(".down")
    assert move is not None and move.get_text() == "-0.4%"


def test_m11_rows_beyond_the_soy_complex_fold_away_but_stay():
    soup = _brief_soup()
    folded = " ".join(d.get_text(" ", strip=True) for d in soup.select("details.bf-off"))
    unfolded = " ".join(
        r.get_text(" ", strip=True) for r in soup.select(".bf-row") if not r.find_parent("details")
    )
    for kept in ("Soybeans", "BRL/USD", "Soybean Oil RSI", "Production 15,893", "Exports 1,635", "Soybeans vs Corn"):
        assert kept in unfolded, kept
    for gone in ("Wheat", "Lean Hogs", "COTTON", "Avg. Farm Price", "market pays to store", "Wheat vs Soybeans"):
        assert gone in folded and gone not in unfolded, gone
    assert all(not d.has_attr("open") for d in soup.select("details.bf-off"))


def test_m11_report_text_is_escaped():
    html = str(_brief_soup())
    assert "<b>" not in html and "&lt;b&gt;" in html


# ---------------------------------------------------------------------------
# m5 (block 01): a leg's price states its unit, "570.0 USD/MT", not "$570.0 /MT";
# the venue's own print beside it stays the one home print (verify/page.py).
# ---------------------------------------------------------------------------
def _leg_card(**over):
    from bs4 import BeautifulSoup

    leg = {"key": "DCE Soybean No.2", "usd_mt": 570.0, "has_home_quote": True,
           "home_value": 3800.0, "home_unit": "CNY/MT", "quotes": 1, "chg_1_pct": 0.4,
           "chg_21_pct": None, "home_chg_1_pct": None, "home_chg_21_pct": None,
           "as_of": "2026-11-24", "age_days": 1, "move_notes": [], **over}
    env = Environment(loader=FileSystemLoader(str(_TEMPLATES)), autoescape=True)
    html = env.get_template("blocks/01_price.html.j2").render(block={"data": {"legs": [leg]}})
    return BeautifulSoup(html, "html.parser").select_one(".mc")


def test_m5_a_leg_price_says_usd_mt():
    card = _leg_card()
    assert card.select_one(".mc-val").get_text(" ", strip=True) == "570.0 USD/MT"
    assert "$" not in card.get_text()


def test_m5_a_withheld_leg_price_prints_no_unit_on_an_absent_number():
    card = _leg_card(usd_mt=None, fx_reason="no CNY rate inside 3 days")
    assert card.select_one(".mc-val").get_text(" ", strip=True) == "n/a"
