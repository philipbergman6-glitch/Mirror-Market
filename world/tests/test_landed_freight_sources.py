"""landed's freight sources (#742 proposals 1 and 2, owner-approved 3 Dec 2026).

1. Listing-aware World Perspectives finder. WP's listing page names every issue. The dated PDF URL
   misses issues WP files under another name (12 Nov 2026 is `...-12nov2026v2.pdf`) or never posts as a
   public PDF, and a miss used to fall back silently to the older issue. Now the newest listed issue is
   the one used, or freight is withheld with "World Perspectives lists <date> but no public PDF at <url>".
2. The Shanghai Shipping Exchange CDFI (daily, soybean routes to North China) is a cross-check on every
   route it covers while WP is current, and the freight on those routes when WP is past its budget,
   labelled with its own source and date. Routes it does not cover stay n/a with WP's reason.

Fixtures are the real pages of 3 Dec 2026 (world/tests/fixtures); see landed_harness for the stubs.
"""
from __future__ import annotations

from pathlib import Path

import pytest

from world.tests.landed_harness import CDFI, LISTING, MAIN, WP_19NOV, WP_PDF, landed_env, run, run_raw

FINDER = ("i = M.wp_issue(); print(json.dumps({'date': i['date'].isoformat() if i.get('date') else None, "
          "'url': i.get('url'), 'withheld': M.freight_withheld(i)}))")


@pytest.fixture
def env(tmp_path: Path) -> dict[str, str]:
    return landed_env(tmp_path)


# ---- 2. listing-aware finder ---------------------------------------------------------------------
def test_a_listed_issue_with_no_public_pdf_is_withheld_not_replaced_by_an_older_issue(env):
    # 19 Nov is listed (locked article, no PDF link); its dated PDF is gone. 12 Nov's PDF still serves.
    got = run(FINDER, env, "2026-11-25", wp_pdfs=(WP_PDF.format("12nov2026"),))
    assert got["date"] is None and got["url"] is None, got
    assert got["withheld"].startswith(
        f"freight withheld: World Perspectives lists 19 Nov 2026 but no public PDF at {WP_19NOV}"), got


def _listing_before_19nov() -> str:
    """The real listing as it read before 19 Nov was posted: its first entry (19 Nov) cut out."""
    first = LISTING.index("<!-- Column -->")
    second = LISTING.index("<!-- Column -->", first + 1)
    assert "19 November 2026" in LISTING[first:second] and "12 November 2026" in LISTING[second:]
    return LISTING[:first] + LISTING[second:]


def test_the_pdf_the_article_links_wins_over_the_dated_url(env):
    # 12 Nov's article links ...-12nov2026v2.pdf; the plain dated URL also serves (as on 3 Dec).
    v2, plain = WP_PDF.format("12nov2026v2"), WP_PDF.format("12nov2026")
    got = run(FINDER, env, "2026-11-18", listing=_listing_before_19nov(), wp_pdfs=(plain, v2))
    assert got == {"date": "2026-11-12", "url": v2, "withheld": None}


def test_a_locked_article_falls_back_to_the_revised_dated_url(env):
    # 19 Nov's article is locked (no PDF link); only a v2 file exists.
    v2 = WP_PDF.format("19nov2026v2")
    got = run(FINDER, env, "2026-11-20", wp_pdfs=(v2,))
    assert got == {"date": "2026-11-19", "url": v2, "withheld": None}


def test_an_unreachable_article_page_names_that_failure_in_the_withheld_reason(env):
    # 19 Nov's article page cannot be fetched and no dated URL serves: the reason says why the
    # article's PDF link was never read, not only that the dated URLs 404ed.
    article = "https://worldperspectives.com/articles/transportation-perspectives-19-november"
    got = run(FINDER, env, "2026-11-25", wp_pdfs=(), articles={article: None})
    assert got["date"] is None, got
    assert f"article page {article} unreachable (ConnectionError: stub: article unreachable)" in got["withheld"], got
    assert f"no public PDF at {WP_19NOV}" in got["withheld"], got


def test_an_issue_posted_after_the_listing_was_read_is_found_at_its_dated_url(env):
    got = run(FINDER, env, "2026-12-04", wp_pdfs=(WP_19NOV, WP_PDF.format("3dec2026")))
    assert got == {"date": "2026-12-03", "url": WP_PDF.format("3dec2026"), "withheld": None}


def test_the_issue_date_is_the_title_date_not_the_post_date(env):
    # Listed "04 September 2026", titled "Transportation Perspectives - 3 September": the PDF is ...-3sep2026.pdf.
    code = "print(json.dumps({e['article']: e['date'].isoformat() for e in M.wp_listing(LISTING)}))"
    got = run(code, env, "2026-12-03")
    assert got["https://worldperspectives.com/articles/transportation-perspectives-3-september"] == "2026-09-03"
    assert got["https://worldperspectives.com/articles/transportation-perspectives-19-november"] == "2026-11-19"
    assert len(got) == 12


def test_an_unparseable_listing_is_a_format_change(env):
    r = run_raw(env, "M.wp_listing('<html>no entries</html>')")
    assert r.returncode != 0 and "no 'Transportation Perspectives' entry parsed (format changed)" in r.stderr


def test_an_unreachable_listing_withholds_freight_with_that_reason(env):
    got = run(FINDER, env, "2026-12-03", listing=None)
    assert got["date"] is None
    assert got["withheld"].startswith("freight withheld: World Perspectives' listing (https://worldperspectives.com/"
                                      "publications/transportation-perspectives) unreachable (ConnectionError)"), got


# ---- 1. Shanghai CDFI: cross-check, then fallback ------------------------------------------------
CDFI_URL = "https://en.sse.net.cn/currentIndex?indexName=cdfi"
SSE = "Shanghai Shipping Exchange, China Import Dry Bulk Freight Index (CDFI)"


def _leg(board: dict, origin: str) -> dict:
    row = next(r for r in board["rows"] if r["origin"] == origin)
    return next(g for g in row["legs"] if g["component"] == "ocean_freight")


def test_while_wp_is_current_cdfi_cross_checks_every_route_it_covers(env):
    landed = run(MAIN, env, "2026-12-03", usgc_ok=True)
    assert landed["freight"]["state"] == "ok" and landed["freight_fallback"] is None
    cn = landed["boards"][0]
    assert _leg(cn, "us_gulf")["source"]["publisher"] == "World Perspectives, Inc."
    X = landed["freight_checks"]["cdfi"]
    assert X["state"] == "ok" and X["date"] == "2026-12-03" and X["url"] == CDFI_URL
    rows = {(r["origin"], r["destination"]): r for r in X["routes"]}
    # Real values: WP 19 Nov table against the CDFI of 3 Dec (a daily spot index, 14 days later).
    for key, wp, cdfi in ((("us_gulf", "cn_north"), 71.5, 71.558), (("us_pnw", "cn_north"), 38.5, 35.258),
                          (("br_paranagua", "cn_north"), 54.5, 52.317)):
        r = rows[key]
        assert (r["wp"], r["cdfi"], r["wp_date"], r["cdfi_date"]) == (wp, cdfi, "2026-11-19", "2026-12-03"), r
        assert r["gap_usd_mt"] == round(cdfi - wp, 3), r
    assert "Mississippi(US Gulf)" in rows[("us_gulf", "cn_north")]["quote"]
    # The hand-entered CDFI lines are gone from the register: the fetched index replaces them.
    assert not [m for m in landed["freight_checks"]["manual"] if "CDFI" in m["publisher"]]


def test_past_wp_budget_cdfi_prices_the_routes_it_covers_labelled_with_its_source_and_date(env):
    landed = run(MAIN, env, "2026-12-04")
    wp_reason = landed["freight"]["reason"]
    assert landed["freight"]["state"] == "n/a" and "15 days old" in wp_reason
    fb = landed["freight_fallback"]
    assert fb["state"] == "ok" and fb["publisher"] == SSE and fb["date"] == "2026-12-03"
    assert fb["url"] == CDFI_URL and fb["age_days"] == 1 and fb["max_age_days"] == 7
    assert fb["applied"] == [["us_gulf", "cn_north"]]
    cn = landed["boards"][0]
    leg = _leg(cn, "us_gulf")
    assert leg["step"]["amount_usd_mt"] == 71.558
    assert leg["source"]["publisher"] == SSE and leg["source"]["as_of"] == "2026-12-03"
    assert leg["source"]["window"] is None  # the CDFI names no loading window
    gulf = next(r for r in cn["rows"] if r["origin"] == "us_gulf")
    assert gulf["rank"] == 1 and gulf["cfr_usd_mt"] == round(500.82 + 71.558, 3)
    assert cn["ranked_count"] == 1 and cn["winner"] is None  # a ranking of one is not a ranking
    # Routes the CDFI does not cover keep WP's reason; nothing else is priced.
    for board in landed["boards"]:
        for row in board["rows"]:
            if (row["origin"], board["destination"]) == ("us_gulf", "cn_north"):
                continue
            g = next(x for x in row["legs"] if x["component"] == "ocean_freight")
            assert g["step"] is None and row["cfr_usd_mt"] is None
            if row["origin"] in ("us_gulf", "ar_up_river"):
                assert g["miss"]["why"] == wp_reason, (row["origin"], board["destination"], g["miss"])
    # Duty-paid follows the freight that is priced.
    assert landed["duty_paid"]["state"] == "ok"
    assert [r["origin"] for r in landed["duty_paid"]["rows"]] == ["us_gulf"]


def test_past_both_budgets_nothing_is_priced_and_both_reasons_publish(env):
    landed = run(MAIN, env, "2026-12-11")  # CDFI of 3 Dec is 8 days old against 7
    fb = landed["freight_fallback"]
    assert fb["state"] == "n/a"
    for part in ("2026-12-03", CDFI_URL, "8 days old", "7-day budget"):
        assert part in fb["reason"], fb["reason"]
    for board in landed["boards"]:
        assert board["ranked_count"] == 0
        assert all(r["cfr_usd_mt"] is None for r in board["rows"])


def test_cdfi_unreachable_past_wp_budget_is_a_reason_not_a_crash(env):
    landed = run(MAIN, env, "2026-12-04", cdfi=None)
    assert landed["freight_fallback"] == {"state": "n/a", "publisher": SSE, "url": CDFI_URL,
                                          "reason": "Shanghai CDFI unreachable (ConnectionError)"}


def test_a_covered_route_with_no_value_that_day_stays_n_a_with_the_reason(env):
    blank = CDFI.replace('"currentContent":71.5580', '"currentContent":null')
    landed = run(MAIN, env, "2026-12-04", cdfi=blank)
    assert landed["freight_fallback"]["applied"] == []
    leg = _leg(landed["boards"][0], "us_gulf")
    assert leg["step"] is None
    assert "no value for Mississippi(US Gulf)—North China 66000/10% on 2026-12-03" in leg["miss"]["why"], leg["miss"]


# ---- a format change in one freight source withholds that source only (scoped, as #736/#743) ----------
def test_a_cdfi_format_change_withholds_the_cdfi_only(env):
    renamed = CDFI.replace("Mississippi(US Gulf)—North China", "Mississippi(US Gulf)—South China")
    # WP current: WP freight and the boards are untouched; the cross-check is n/a with the reason.
    landed = run(MAIN, env, "2026-12-03", cdfi=renamed, usgc_ok=True)
    assert landed["freight"]["state"] == "ok" and landed["boards"][0]["ranked_count"] == 2
    X = landed["freight_checks"]["cdfi"]
    assert X["state"] == "n/a" and "CDFI_CD23" in X["reason"] and "format changed" in X["reason"], X
    # WP past budget: the fallback is n/a with the same reason; nothing is priced from it.
    landed = run(MAIN, env, "2026-12-04", cdfi=renamed)
    fb = landed["freight_fallback"]
    assert fb["state"] == "n/a" and "CDFI_CD23" in fb["reason"] and "format changed" in fb["reason"], fb
    assert landed["boards"][0]["ranked_count"] == 0


def test_a_wp_listing_format_change_withholds_wp_freight_and_cdfi_still_prices_its_route(env):
    landed = run(MAIN, env, "2026-12-03", listing="<html>redesigned, no article-date spans</html>")
    fr = landed["freight"]
    assert fr["state"] == "n/a" and "format changed" in fr["reason"], fr
    assert "no 'Transportation Perspectives' entry parsed" in fr["reason"], fr
    assert landed["freight_fallback"]["applied"] == [["us_gulf", "cn_north"]]
    assert landed["ec"]["by_origin"]["us_gulf"]["usd_t"] == 500.82 and landed["duty_cn"]


def test_a_wp_table_format_change_withholds_wp_freight_with_that_reason(env):
    # The PDF serves but its vessel table is gone: the issue is found, its table is not read.
    code = "M._pdf_text = lambda content, url: 'Transportation Perspectives\\n19 November 2026\\nno table'\n" + MAIN
    landed = run(code, env, "2026-12-03")
    fr = landed["freight"]
    assert fr["state"] == "n/a" and "'Grain Vessel Market Indications' table not found (format changed)" in fr["reason"]
    assert landed["freight_fallback"]["state"] == "ok"


# ---- the issue date as printed (3 Dec 2026, #769) -------------------------------------------
WP_3DEC = WP_PDF.format("3dec2026")
# The real 3 Dec 2026 PDF's masthead (pypdf layout text, both extraction modes) and its vessel table. The
# masthead prints the date with two spaces, "3  December 2026"; every earlier issue printed one.
TEXT_3DEC = "wp_3dec2026_masthead_and_grain_vessel_table.txt"


def _serve_3dec(text_expr: str) -> str:
    """Answer the 3 Dec PDF with `text_expr` (Python, evaluated in the exporter); other PDFs keep the stub."""
    return ("_stub = M._pdf_text\n"
            f"M._pdf_text = lambda content, url: ({text_expr}) if url == {WP_3DEC!r} else _stub(content, url)\n")


def test_an_issue_date_printed_with_extra_spaces_is_read_and_its_table_priced(env):
    code = _serve_3dec(f"(FIX / {TEXT_3DEC!r}).read_text(encoding='utf-8')") + MAIN
    landed = run(code, env, "2026-12-04", wp_pdfs=(WP_19NOV, WP_3DEC), usgc_ok=True)
    fr = landed["freight"]
    assert fr["state"] == "ok" and fr["reason"] is None, fr
    assert (fr["issue_date"], fr["url"]) == ("2026-12-03", WP_3DEC)
    assert fr["window_sentence"] == "Rates are estimates for the 15 to 30-day forward period."
    # Each value next to the 3 Dec PDF line it was read from.
    got = {(r["origin"], r["destination"]): (r["value"], r["published"]) for r in fr["routes"]
           if r["publisher"] == "World Perspectives, Inc."}
    assert got[("us_gulf", "cn_north")] == (
        71.5, "65,000 US Gulf – China | $71.50 | Unchanged | North or South China")
    assert got[("us_gulf", "eu_rotterdam")] == (
        21.75, "60-70,000 US Gulf – Rotterdam | $21.75 | Up $0.25 | Handymax at +$2.50 more")
    assert got[("ua", "eu_rotterdam")] == (21.5, "50,000 Ukraine - Rotterdam | $21.50 | Down $0.25")
    assert got[("ar_up_river", "eu_rotterdam")] == (49.0, "60,000 Argentina - Rotterdam | $49.00 | Up $2.00")
    # Deep draft $55.00 plus the top-off "+$3.75-4.75": the low end, 58.75, is used.
    assert got[("ar_up_river", "cn_north")][0] == 58.75
    assert got[("us_pnw", "cn_north")] == (40.5, "PNW - China | $40.50 | Up $2.00")
    assert landed["freight_fallback"] is None


def test_a_later_date_containing_the_issue_date_does_not_prove_the_issue(env):
    # "13 December 2026" contains "3 December 2026": it must not pass as the 3 Dec issue's date.
    code = _serve_3dec("'Market Commentary – 13 December 2026\\n' + TABLE") + FINDER
    got = run(code, env, "2026-12-04", wp_pdfs=(WP_19NOV, WP_3DEC))
    assert got["date"] is None and "issue date 2026-12-03 not printed in the PDF" in got["withheld"], got
