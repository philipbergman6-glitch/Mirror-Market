"""AL8 #647: stratum 6 band pairs — BRL, ZAR, INR vs the ECB cross; BRL also vs BCB PTAX.

Seam: ``verify.fx_band.check`` (and its CLI). Given a rendered market page, a
saved ECB document and (for BRL) a saved PTAX closing CSV, it writes these
records. Expected values are worked by hand from the fixtures:

* ECB 2026-11-24: USD 1.0963, ZAR 19.2333, INR 101.8670, BRL 6.4349 per EUR,
  so 0.0570001 USD per ZAR (17.5438 ZAR per USD), 0.01076207 USD per INR,
  0.1703678 USD per BRL. 2026-11-20: 0.05724346 USD per ZAR.
* PTAX closing bulletin, venda (BRL per USD): 11-23 5.9708, 11-24 5.8573; none
  on 11-20 (Consciência Negra); the saved CSV ends 2026-12-07.

The legs are synthetic: SAFEX soybean 9,387.00 ZAR/MT, NCDEX 76,492.00 INR/MT,
CEPEA 2,651.00 BRL/MT.
"""

from __future__ import annotations

import json
import re
from datetime import date, datetime, timezone
from pathlib import Path

import pytest

from verify import census, ecb, fx_band, ptax, record, tolerances

FIXTURES = Path(__file__).parent / "fixtures" / "verify"
ECB_XML = FIXTURES / "ecb_eurofxref_2026-11-10_25.xml"
PTAX_CSV = FIXTURES / "ptax_fechamento_usd_2026-11-03_12-07.csv"
NOW = datetime(2026, 11, 25, 20, 0, 0, tzinfo=timezone.utc)
EDITION = "2026-11-25T19:24:28+00:00"
ALL_BLOCKS = "brazil/currency brazil/price india/currency india/price south_africa/currency south_africa/price"

SAFEX = ("Soybean (SAFEX)", "9,387.00", "ZAR")
NCDEX = ("Soybean (NCDEX Indore spot)", "76,492.00", "INR")
CEPEA = ("Soybean (CEPEA)", "2,651.00", "BRL")


def _leg(label: str, home: str, ccy: str, as_of: str, *, struck: str | None = None, usd: str = "540.0") -> str:
    caption = f'<div class="caption">struck at {struck}</div>' if struck else ""
    return (f'<div class="mc" data-verify-leg="{label}"><div class="mc-label">{label} · headline</div>'
            f'<div class="mc-val">{usd}<small class="mc-unit"> USD/MT</small></div>{caption}'
            f'<div class="mc-delta muted">{home} {ccy}/MT</div><div class="caption">as of {as_of}</div></div>')


def page_html(
    pair: fx_band.Pair, *, usd_per: str, home_per: str, fx_as_of: str = "2026-11-24", rng: str | None = None,
    legs: list[str] | None = None, edition: str = EDITION, blocks: str = ALL_BLOCKS,
) -> str:
    """A rendered market page for ``pair`` (also the census edition of tests/test_ci_verify.py)."""
    leg = {"ZAR": SAFEX, "INR": NCDEX, "BRL": CEPEA}[pair.foreign]
    legs = legs if legs is not None else [_leg(*leg, fx_as_of)]
    html = (FIXTURES / "fx_band_edition.html").read_text(encoding="utf-8")
    for key, value in {
        "@PAIR@": pair.series, "@CCY@": pair.foreign, "@USD_PER@": usd_per, "@HOME_PER@": home_per,
        "@FX_AS_OF@": fx_as_of, "@RANGE@": f'<div class="caption">London-day range {rng}</div>' if rng else "",
        "@LEGS@": "\n".join(legs), "@EDITION@": edition, "@BLOCKS@": blocks,
    }.items():
        html = html.replace(key, value)
    return html


def _edition(tmp_path: Path, pair: fx_band.Pair, **page: object) -> Path:
    root = tmp_path / "edition"
    (root / "markets").mkdir(parents=True, exist_ok=True)
    (root / pair.page).write_text(page_html(pair, **page), encoding="utf-8")  # type: ignore[arg-type]
    return root


def _check(edition: Path, pair: fx_band.Pair, *, now: datetime = NOW, ecb_doc: bytes | None = None,
           ptax_doc: bytes | None = None) -> list[dict]:
    rows = fx_band.check(
        edition, pair, ecb_document=ecb_doc or ECB_XML.read_bytes(), ecb_url=f"saved copy: {ECB_XML.name}",
        ptax_document=ptax_doc or PTAX_CSV.read_bytes(), ptax_url=f"saved copy: {PTAX_CSV.name}",
        tolerances_path=tolerances.DEFAULT_PATH, now=now,
    )
    return [record.committed(row) for row in rows]


def _one(rows: list[dict], unit: str, publisher: str = "ecb") -> dict:
    (row,) = [r for r in rows if r["displayed_unit"] == unit and r["publisher"] == publisher]
    return row


# ---------------------------------------------------------------------------
# ZAR: the volatile-day rule, the cap, and every field stated
# ---------------------------------------------------------------------------
def test_a_fix_inside_the_displayed_bar_is_an_explained_discrepancy_with_both_facts_stated(tmp_path):
    rows = _check(_edition(tmp_path, fx_band.ZAR, usd_per="0.05712", home_per="17.51",
                           rng="0.05690 – 0.05725"), fx_band.ZAR)
    assert len(rows) == 2  # one record per displayed ZAR/USD number
    usd = _one(rows, "USD per ZAR")
    assert usd["result"] == "discrepancy"
    # Material and explained are two fields: +0.00012 USD/ZAR on 9,387 ZAR/MT is
    # +1.13 USD/MT, above 0.5, and the ECB fix sits inside the London-day bar.
    assert usd["material"] is True and usd["disposition"] == "explained"
    assert usd["delta_usd_mt"] == pytest.approx(1.1258, abs=1e-3)
    assert usd["threshold"] == 0.5
    assert usd["source_value"] == pytest.approx(0.0570001, abs=1e-7)
    assert usd["tier"] == "2 (definition differs: London-day bar vs ECB 14:10 CET fix)"
    assert usd["kind"] == "band" and usd["stratum"] == "6" and usd["series"] == "ZAR/USD"
    assert usd["fx_date"] == usd["observation_date"] == "2026-11-24"
    assert usd["publisher"] == "ecb" and usd["transport"] == "independent document"
    assert "[0.05690, 0.05725]" in usd["band"] and "0.8 %" in usd["band"]
    assert "inside the displayed London-day bar" in usd["explanation"]
    assert re.fullmatch(r"verify/fx_band\.py@[0-9a-f]{40}(\+dirty)?", usd["verifier"])
    assert usd["site_edition"] == EDITION and len(usd["page_sha256"]) == 64
    home = _one(rows, "ZAR per USD")
    assert home["result"] == "discrepancy" and home["disposition"] == "explained"
    assert home["source_value"] == pytest.approx(17.5438, abs=1e-4)


def _withheld_leg(label: str, home: str, ccy: str, as_of: str) -> str:
    return (f'<div class="mc" data-verify-leg="{label}"><div class="mc-label">{label}</div>'
            f'<div class="mc-val">—</div><div class="caption">USD/MT withheld</div>'
            f'<div class="mc-delta muted">{home} {ccy}/MT</div><div class="caption">as of {as_of}</div></div>')


def test_materiality_is_taken_only_on_legs_the_displayed_rate_converted(tmp_path):
    # A withheld leg and a leg dated before the rate (converted at its own
    # day's FX) carry far larger home prints, but the 11-24 rate moved neither.
    legs = [_leg(*SAFEX, "2026-11-24"),
            _withheld_leg("Sunflower (SAFEX)", "99,000.00", "ZAR", "2026-11-24"),
            _leg("Soybean (SAFEX) · JUL27", "88,000.00", "ZAR", "2026-11-20")]
    rows = _check(_edition(tmp_path, fx_band.ZAR, usd_per="0.05712", home_per="17.51",
                           rng="0.05690 – 0.05725", legs=legs), fx_band.ZAR)
    usd = _one(rows, "USD per ZAR")
    assert usd["delta_usd_mt"] == pytest.approx(1.1258, abs=1e-3)  # 9,387 ZAR/MT, not 99,000 or 88,000
    assert "no displayed USD/MT figure" not in usd["explanation"]


def test_with_no_leg_struck_at_the_rate_materiality_says_whose_print_it_reads(tmp_path):
    # The only leg is dated before the rate: no figure on the page was
    # converted at it, so the record says the impact is what it would move.
    rows = _check(_edition(tmp_path, fx_band.ZAR, usd_per="0.05712", home_per="17.51", rng="0.05690 – 0.05725",
                           legs=[_leg(*SAFEX, "2026-11-20")]), fx_band.ZAR)
    usd = _one(rows, "USD per ZAR")
    assert usd["delta_usd_mt"] == pytest.approx(1.1258, abs=1e-3)
    assert "no displayed USD/MT figure on the page was struck at this rate" in usd["explanation"]


def test_a_fix_outside_the_bar_but_inside_the_cap_is_material_and_unexplained(tmp_path):
    # The fix 0.0570001 sits below the bar's Low 0.05705; 0.21 % is inside the
    # 0.8 % cap, which bounds the band but explains nothing by itself.
    rows = _check(_edition(tmp_path, fx_band.ZAR, usd_per="0.05712", home_per="17.51",
                           rng="0.05705 – 0.05725"), fx_band.ZAR)
    usd = _one(rows, "USD per ZAR")
    assert usd["result"] == "discrepancy"
    assert usd["material"] is True and usd["disposition"] == "unexplained"
    assert "outside the displayed London-day bar" in usd["explanation"]


def test_a_fix_inside_the_bar_but_beyond_the_cap_is_unexplained(tmp_path):
    # 0.05760 is 1.05 % above the fix: a bar that wide does not explain it.
    rows = _check(_edition(tmp_path, fx_band.ZAR, usd_per="0.05760", home_per="17.36",
                           rng="0.05690 – 0.05770"), fx_band.ZAR)
    usd = _one(rows, "USD per ZAR")
    assert usd["material"] is True and usd["disposition"] == "unexplained"
    assert "beyond the 0.8 % cap" in usd["explanation"]


def test_a_rate_matching_the_fix_passes(tmp_path):
    rows = _check(_edition(tmp_path, fx_band.ZAR, usd_per="0.05700", home_per="17.54",
                           rng="0.05690 – 0.05725"), fx_band.ZAR)
    assert {r["result"] for r in rows} == {"pass"}
    assert all(r["material"] is False and r["disposition"] is None for r in rows)


def test_a_bar_pair_with_no_displayed_range_is_not_checked_never_graded_on_the_cap_alone(tmp_path):
    rows = _check(_edition(tmp_path, fx_band.ZAR, usd_per="0.05712", home_per="17.51"), fx_band.ZAR)
    assert {r["result"] for r in rows} == {"not checked"}
    assert "no London-day range" in rows[0]["explanation"]
    assert {r["cause"] for r in rows} == {"page unreadable"}


# ---------------------------------------------------------------------------
# The FX date (A1, B20)
# ---------------------------------------------------------------------------
def test_a_prior_close_four_days_old_is_a_metadata_fail(tmp_path):
    legs = [_leg(*SAFEX, "2026-11-24", struck="FX 2026-11-20 (4d prior)")]
    rows = _check(_edition(tmp_path, fx_band.ZAR, usd_per="0.05724", home_per="17.47", fx_as_of="2026-11-20",
                           rng="0.05700 – 0.05740", legs=legs), fx_band.ZAR)
    for row in rows:
        assert row["result"] == "metadata fail"
        assert row["material"] is True and row["disposition"] == "unexplained"
        assert "4 days" in row["explanation"] and "at most 3" in row["explanation"]
        assert row["fx_date"] == "2026-11-20"


def test_an_unlabelled_prior_close_is_a_metadata_fail(tmp_path):
    # The leg is dated 11-24, the only rate on the page 11-23, and nothing says so.
    legs = [_leg(*SAFEX, "2026-11-24")]
    rows = _check(_edition(tmp_path, fx_band.ZAR, usd_per="0.05712", home_per="17.51", fx_as_of="2026-11-23",
                           rng="0.05700 – 0.05725", legs=legs), fx_band.ZAR)
    assert {r["result"] for r in rows} == {"metadata fail"}
    assert "no prior-close label" in rows[0]["explanation"]


def test_a_labelled_prior_close_inside_the_cap_is_no_fail(tmp_path):
    legs = [_leg(*SAFEX, "2026-11-25", struck="FX 2026-11-23 (2d prior)")]
    rows = _check(_edition(tmp_path, fx_band.ZAR, usd_per="0.05712", home_per="17.51", fx_as_of="2026-11-23",
                           rng="0.05700 – 0.05725", legs=legs), fx_band.ZAR)
    # 0.05712 / 17.51 is the 11-23 fix (0.05711884, 17.5074) to display rounding.
    assert {r["result"] for r in rows} == {"pass"}


def test_the_fx_date_still_matches_after_the_london_day_edge(tmp_path):
    # B20: the bar labelled 11-24 is the London day 11-24, final at London
    # midnight (00:00 UTC in GMT). An edition built and checked just after it,
    # on UTC date 11-25, still pairs the 11-24 bar with the 11-24 ECB fix and
    # the 11-24 price: no "not yet published" for 11-25, no FX-date fail.
    edition = _edition(tmp_path, fx_band.ZAR, usd_per="0.05712", home_per="17.51", rng="0.05690 – 0.05725",
                       edition="2026-11-25T00:20:00+00:00")
    rows = _check(edition, fx_band.ZAR, now=datetime(2026, 11, 25, 0, 30, tzinfo=timezone.utc))
    usd = _one(rows, "USD per ZAR")
    assert usd["result"] == "discrepancy" and usd["disposition"] == "explained"
    assert usd["fx_date"] == usd["observation_date"] == "2026-11-24"
    assert usd["source_value"] == pytest.approx(0.0570001, abs=1e-7)


def test_an_ecb_holiday_is_unverifiable_for_the_band_not_a_wrong_date(tmp_path):
    # A London-day bar trades on a TARGET holiday; the ECB fixes nothing to compare.
    xml = ECB_XML.read_text(encoding="utf-8")
    trimmed = re.sub(r'<Cube time="2026-11-24">.*?</Cube>\n', "", xml, count=1)
    assert "2026-11-24" not in trimmed
    rows = _check(_edition(tmp_path, fx_band.ZAR, usd_per="0.05712", home_per="17.51", rng="0.05690 – 0.05725"),
                  fx_band.ZAR, ecb_doc=trimmed.encode("utf-8"))
    assert {r["result"] for r in rows} == {"unverifiable"}
    assert "no reference rate for 2026-11-24" in rows[0]["explanation"]


def test_a_stale_ecb_copy_is_flagged_never_pending_forever(tmp_path):
    rows = _check(_edition(tmp_path, fx_band.ZAR, usd_per="0.05712", home_per="17.51", fx_as_of="2026-11-26",
                           rng="0.05690 – 0.05725"), fx_band.ZAR, now=datetime(2026, 11, 27, 12, tzinfo=timezone.utc))
    assert {r["result"] for r in rows} == {"not checked"}
    assert "source stale" in rows[0]["explanation"]
    assert {r["cause"] for r in rows} == {"source stale"}
    pending = _check(_edition(tmp_path, fx_band.ZAR, usd_per="0.05712", home_per="17.51", fx_as_of="2026-11-26",
                              rng="0.05690 – 0.05725"), fx_band.ZAR, now=datetime(2026, 11, 26, 12, tzinfo=timezone.utc))
    assert {r["result"] for r in pending} == {"not yet published"}


# ---------------------------------------------------------------------------
# INR: no cap, the bar alone
# ---------------------------------------------------------------------------
def test_inr_is_graded_on_its_bar_with_no_cap(tmp_path):
    rows = _check(_edition(tmp_path, fx_band.INR, usd_per="0.01077", home_per="92.92",
                           rng="0.01070 – 0.01080"), fx_band.INR)
    usd = _one(rows, "USD per INR")
    # +7.93e-6 USD/INR on 76,492 INR/MT is +0.61 USD/MT.
    assert usd["delta_usd_mt"] == pytest.approx(0.6065, abs=1e-3)
    assert usd["material"] is True and usd["disposition"] == "explained"
    assert "no cap" in usd["band"]


# ---------------------------------------------------------------------------
# BRL: exact vs PTAX only (owner 2026-12-08: no ECB comparison)
# ---------------------------------------------------------------------------
def test_brl_is_graded_exactly_against_ptax_and_never_against_the_ecb(tmp_path):
    rows = _check(_edition(tmp_path, fx_band.BRL, usd_per="0.1707", home_per="5.86"), fx_band.BRL)
    assert len(rows) == 2 and {r["publisher"] for r in rows} == {"bcb_ptax"}  # one record per displayed number
    ptax_usd = _one(rows, "USD per BRL", "bcb_ptax")
    assert ptax_usd["result"] == "pass" and ptax_usd["series"] == "BRL/USD"
    assert ptax_usd["tier"] == "1" and ptax_usd["kind"] == "exact"
    assert ptax_usd["source_value"] == pytest.approx(1 / 5.8573, abs=1e-8)
    assert ptax_usd["source_vintage"] == "bulletin date 2026-11-24; publication time unknown"
    assert _one(rows, "BRL per USD", "bcb_ptax")["source_value"] == 5.8573
    assert _one(rows, "BRL per USD", "bcb_ptax")["result"] == "pass"
    assert ptax_usd["source_url"] == f"saved copy: {PTAX_CSV.name}"


def test_brl_off_its_bulletin_is_a_material_discrepancy_never_explained(tmp_path):
    # 0.1712 vs 1 / 5.8573 = 0.170727: +0.00047 USD/BRL on 2,651 BRL/MT is +1.25 USD/MT.
    rows = _check(_edition(tmp_path, fx_band.BRL, usd_per="0.1712", home_per="5.86"), fx_band.BRL)
    usd = _one(rows, "USD per BRL", "bcb_ptax")
    assert usd["result"] == "discrepancy" and usd["material"] is True and usd["disposition"] == "unexplained"


def test_a_live_brl_run_names_the_dated_ptax_window_it_read(tmp_path, monkeypatch):
    asked: list[str] = []
    monkeypatch.setattr(ptax, "fetch", lambda url: asked.append(url) or PTAX_CSV.read_bytes())
    edition = _edition(tmp_path, fx_band.BRL, usd_per="0.1707", home_per="5.86")
    rows = fx_band.check(edition, fx_band.BRL, tolerances_path=tolerances.DEFAULT_PATH, now=NOW)
    assert asked == [ptax.url_for(date(2026, 11, 3), date(2026, 12, 1))]
    assert {row.source_url for row in rows} == set(asked)


def test_brl_showing_another_days_bulletin_is_a_wrong_fx_date(tmp_path):
    # 0.1675 / 5.97 is the 11-23 bulletin (5.9708) under an 11-24 date.
    rows = _check(_edition(tmp_path, fx_band.BRL, usd_per="0.1675", home_per="5.97"), fx_band.BRL)
    usd = _one(rows, "USD per BRL", "bcb_ptax")
    assert usd["result"] == "metadata fail" and usd["material"] is True
    assert "2026-11-23" in usd["explanation"]


def test_brl_dated_a_day_with_no_bulletin_is_a_wrong_fx_date(tmp_path):
    rows = _check(_edition(tmp_path, fx_band.BRL, usd_per="0.1684", home_per="5.94", fx_as_of="2026-11-20"),
                  fx_band.BRL)
    assert _one(rows, "USD per BRL", "bcb_ptax")["result"] == "metadata fail"
    assert "no closing bulletin for 2026-11-20" in _one(rows, "USD per BRL", "bcb_ptax")["explanation"]


def test_a_ptax_copy_past_due_is_stale_and_one_not_yet_due_is_pending(tmp_path):
    edition = _edition(tmp_path, fx_band.BRL, usd_per="0.1765", home_per="5.67", fx_as_of="2026-12-08")
    late = _check(edition, fx_band.BRL, now=datetime(2026, 12, 8, 23, 30, tzinfo=timezone.utc))
    assert _one(late, "USD per BRL", "bcb_ptax")["result"] == "not checked"
    assert "source stale" in _one(late, "USD per BRL", "bcb_ptax")["explanation"]
    assert _one(late, "USD per BRL", "bcb_ptax")["cause"] == "source stale"
    early = _check(edition, fx_band.BRL, now=datetime(2026, 12, 8, 14, 0, tzinfo=timezone.utc))
    assert _one(early, "USD per BRL", "bcb_ptax")["result"] == "not yet published"


def test_a_ptax_answer_that_is_an_html_page_is_not_checked(tmp_path):
    rows = _check(_edition(tmp_path, fx_band.BRL, usd_per="0.1707", home_per="5.86"), fx_band.BRL,
                  ptax_doc=b"<html><body>N\xe3o existe informa\xe7\xe3o</body></html>")
    ptax_rows = [r for r in rows if r["publisher"] == "bcb_ptax"]
    assert {r["result"] for r in ptax_rows} == {"not checked"}
    assert "HTML page" in ptax_rows[0]["explanation"] and len(rows) == 2
    assert {r["cause"] for r in ptax_rows} == {"source unreadable"}


# ---------------------------------------------------------------------------
# The PTAX parser
# ---------------------------------------------------------------------------
def test_the_ptax_csv_is_read_with_its_decimal_comma():
    rates = ptax.parse(PTAX_CSV.read_bytes())
    assert rates.by_date[date(2026, 11, 24)].venda == 5.8573
    assert date(2026, 11, 20) not in rates.by_date
    assert rates.last == date(2026, 12, 7)


@pytest.mark.parametrize("body, why", [
    (b"24112026;220;A;USD;5,8573;5,8567;1,0000;1,0000\n", "above venda"),
    (b"24112026;220;A;USD;5.8567;5.8573;1,0000;1,0000\n", "decimal-comma"),
    (b"21112026;220;A;USD;5,8567;5,8573;1,0000;1,0000\n", "weekend"),
    (b"24112026;978;A;EUR;6,1;6,2;1,0;1,0\n", "US dollar"),
    (b"24112026;220;A;USD;5,8567;5,8573;1,0000;1,0000\n24112026;220;A;USD;5,8567;5,8574;1,0000;1,0000\n",
     "two different"),
    (b"", "no closing bulletin"),
])
def test_a_ptax_document_this_parser_cannot_trust_is_refused(body, why):
    with pytest.raises(ptax.PtaxDocumentError, match=why):
        ptax.parse(body)


# ---------------------------------------------------------------------------
# The census
# ---------------------------------------------------------------------------
def test_the_census_registers_the_three_pairs_with_their_start(tmp_path):
    checks = {check.name: check for check in census.CHECKS}
    for pair in fx_band.PAIRS:
        check = checks[pair.name]
        assert (check.stratum, check.series, check.page) == ("6", pair.series, pair.page)
        assert check.reads == (f"{pair.market}/currency", f"{pair.market}/price")
    assert checks["fx-brl"].publisher == "bcb_ptax" and checks["fx-brl"].source_url == ptax.SERVICE_URL
    # #791: the ECB pairs read the London-day range, first printed by the build that listed india/price.
    assert {name: checks[name].registered_with for name in ("fx-brl", "fx-zar", "fx-inr")} == {
        "fx-brl": (), "fx-zar": ("india/price",), "fx-inr": ("india/price",)}
    assert {checks["fx-zar"].publisher, checks["fx-inr"].publisher} == {"ecb"}


def test_a_census_grades_a_band_pair_and_skips_an_edition_built_before_its_legs_were_located(tmp_path, monkeypatch):
    monkeypatch.setattr(ecb, "fetch", lambda url=ecb.HIST_90D_URL: ECB_XML.read_bytes())
    edition = _edition(tmp_path, fx_band.ZAR, usd_per="0.05712", home_per="17.51", rng="0.05690 – 0.05725")
    (outcome,) = census.run(edition, checks=census.by_name(["fx-zar"]), out=tmp_path / "records", now=NOW,
                            label="t")
    assert outcome.results == ("discrepancy", "discrepancy") and outcome.crashed is None
    older = _edition(tmp_path / "old", fx_band.ZAR, usd_per="0.05712", home_per="17.51",
                     blocks="south_africa/currency")
    (skipped,) = census.run(older, checks=census.by_name(["fx-zar"]), out=tmp_path / "records", now=NOW, label="t")
    assert skipped.path is None and "south_africa/price" in skipped.skipped


def test_the_cli_writes_records_and_exits_green_when_every_number_was_graded(tmp_path):
    edition = _edition(tmp_path, fx_band.ZAR, usd_per="0.05712", home_per="17.51", rng="0.05690 – 0.05725")
    out = tmp_path / "records"
    code = fx_band.main(["--edition", str(edition), "--pair", "fx-zar", "--ecb-xml", str(ECB_XML),
                         "--out", str(out)], now=NOW)
    assert code == 0
    (path,) = out.rglob("*.jsonl")
    assert {row["result"] for row in record.read(path)} == {"discrepancy"}


# ---------------------------------------------------------------------------
# #791: a band pair starts with the build that registered it (#781), not with
# the first build that located its blocks. Both fixtures are the deployed
# south_africa page, trimmed to blocks 01 and 05: deploy-dashboard run
# 48066434311 (built before #781: south_africa/* located by #782, but no
# London-day range) and refresh-prices run 48240291929 (after #781).
# ---------------------------------------------------------------------------
def _deployed_south_africa(tmp_path: Path, fixture: str) -> Path:
    edition = tmp_path / fixture
    (edition / "markets").mkdir(parents=True)
    html = (FIXTURES / fixture).read_text(encoding="utf-8")
    (edition / "markets" / "south_africa.html").write_text(html, encoding="utf-8")
    return edition


def test_a_band_pair_skips_an_edition_built_before_the_build_that_registered_it(tmp_path):
    edition = _deployed_south_africa(tmp_path, "south_africa_pre781_edition.html")
    (outcome,) = census.run(edition, checks=census.by_name(["fx-zar"]), out=tmp_path / "records",
                            now=datetime(2026, 12, 9, 6, 10, tzinfo=timezone.utc), label="run48066434311")
    assert outcome.skipped is not None and "india/price" in outcome.skipped
    assert outcome.path is None and outcome.results == () and census.failed([outcome]) is False


def test_a_band_pair_runs_on_an_edition_built_by_the_build_that_registered_it(tmp_path, monkeypatch):
    monkeypatch.setattr(ecb, "fetch", lambda url=ecb.HIST_90D_URL: (FIXTURES / "ecb_eurofxref_2026-12-01_07.xml")
                        .read_bytes())
    edition = _deployed_south_africa(tmp_path, "south_africa_post781_edition.html")
    (outcome,) = census.run(edition, checks=census.by_name(["fx-zar"]), out=tmp_path / "records",
                            now=datetime(2026, 12, 9, 6, 10, tzinfo=timezone.utc), label="run48240291929")
    assert outcome.skipped is None and outcome.crashed is None
    rows = [json.loads(line) for line in outcome.path.read_text(encoding="utf-8").splitlines()]
    assert all("London-day range" not in (row["explanation"] or "") or row["result"] != "not checked"
               for row in rows)


# ---------------------------------------------------------------------------
# #792 (owner 2026-12-09): the price block withheld, the rate still shown.
# Each pair still grades its rate; with no home/MT leg on the page a miss's
# USD/MT effect cannot be derived, so it counts material (#653's response
# still fires). A pass stays a pass. The band pairs keep the volatile-day rule:
# a fix inside the London-day bar still explains the miss.
# ---------------------------------------------------------------------------
def _price_withheld(tmp_path: Path, pair: fx_band.Pair, **page: object) -> Path:
    from tests.test_verify_withheld import _empty

    root = _edition(tmp_path, pair, **page)
    path = root / pair.page
    path.write_text(_empty(path.read_text(encoding="utf-8"), "price", withheld=True), encoding="utf-8")
    return root


PASSING = {"ZAR": ("0.05700", "17.54", "0.05690 – 0.05725"), "INR": ("0.01076", "92.92", "0.01070 – 0.01080"),
           "BRL": ("0.1707", "5.86", None)}
# Misses whose source value lies outside the displayed bar, so nothing explains them.
MISSING = {"ZAR": ("0.05712", "USD per ZAR", "0.05710 – 0.05725"), "INR": ("0.01077", "USD per INR",
                                                                            "0.01077 – 0.01080"),
           "BRL": ("0.1712", "USD per BRL", None)}


@pytest.mark.parametrize("pair", fx_band.PAIRS, ids=lambda p: p.name)
def test_a_rate_beside_a_withheld_price_block_that_matches_still_passes(tmp_path, pair):
    usd_per, home_per, rng = PASSING[pair.foreign]
    rows = _check(_price_withheld(tmp_path, pair, usd_per=usd_per, home_per=home_per, rng=rng), pair)
    assert len(rows) == 2
    for row in rows:
        assert row["result"] == "pass" and row["material"] is False
        assert row["delta_usd_mt"] is None and row["threshold"] is None  # no leg: no USD/MT effect stated


@pytest.mark.parametrize("pair", fx_band.PAIRS, ids=lambda p: p.name)
def test_a_rate_beside_a_withheld_price_block_that_misses_is_counted_material(tmp_path, pair):
    usd_per, unit, rng = MISSING[pair.foreign]
    home_per = PASSING[pair.foreign][1]
    rows = _check(_price_withheld(tmp_path, pair, usd_per=usd_per, home_per=home_per, rng=rng), pair)
    usd = _one(rows, unit, pair.publisher)
    assert usd["result"] == "discrepancy" and usd["material"] is True and usd["disposition"] == "unexplained"
    assert usd["delta_usd_mt"] is None and usd["threshold"] is None
    assert ("materiality could not be derived because block-price is withheld" in usd["explanation"]
            and f"so no {pair.foreign}/MT leg is shown: counted material" in usd["explanation"])
    assert "labelled 'withheld'" in usd["explanation"]


def test_a_band_miss_beside_a_withheld_price_block_is_still_explained_by_the_bar(tmp_path):
    # The volatile-day rule is unchanged: the ECB fix inside the London-day bar explains it; material all the same.
    rows = _check(_price_withheld(tmp_path, fx_band.ZAR, usd_per="0.05712", home_per="17.51",
                                  rng="0.05690 – 0.05725"), fx_band.ZAR)
    usd = _one(rows, "USD per ZAR")
    assert usd["result"] == "discrepancy" and usd["material"] is True and usd["disposition"] == "explained"
    assert "inside the displayed London-day bar" in usd["explanation"]
    assert "materiality could not be derived because block-price is withheld" in usd["explanation"]


# Owner 2026-12-13 (#807): the source answered, legibly, with no figure for what the page shows: red.
def test_a_rate_dated_before_the_ecb_or_ptax_document_has_no_figure(tmp_path):
    brl = _check(_edition(tmp_path / "brl", fx_band.BRL, usd_per="0.1707", home_per="5.86", fx_as_of="2026-11-02"),
                 fx_band.BRL)
    zar = _check(_edition(tmp_path / "zar", fx_band.ZAR, usd_per="0.05712", home_per="17.51", rng="0.05690 – 0.05725",
                          fx_as_of="2026-11-02"), fx_band.ZAR)
    unchecked = [r for r in brl + zar if r["result"] == "not checked"]
    assert {r["publisher"] for r in unchecked} == {"ecb", "bcb_ptax"}
    assert {r["cause"] for r in unchecked} == {"source has no figure"}
