"""AL5 #644: stratum 3, the CEPEA Paraná and Paranaguá indicators vs CEPEA's own XLS series.

Given a saved edition (a rendered markets/brazil.html) and the two saved CEPEA
series XLS, the CLI writes these records. Expected values are worked by hand
from the fixtures, which carry CEPEA's real rows for 2026-11-26..12-07: on
2026-12-07 Paraná printed 159.06 and Paranaguá 164.97 R$ per 60 kg sack, so
the product's BRL/MT prints are 159.06 x 1000/60 = 2,651.00 and
164.97 x 1000/60 = 2,749.50 (the live edition of 2026-12-08 showed exactly
these). The USD/MT prints are the live edition's: 467.5 and 484.9.
"""

from __future__ import annotations

import io
import os
import re
import time
import urllib.error
from datetime import datetime, timezone
from pathlib import Path

import pytest

from verify import agrural, cepea, record

FIXTURES = Path(__file__).parent / "fixtures" / "verify"
PARANA_XLS = FIXTURES / "cepea_soja_parana_2026-11-26_12-07.xls"
PARANAGUA_XLS = FIXTURES / "cepea_soja_paranagua_2026-11-26_12-07.xls"
NOW = datetime(2026, 12, 8, 12, 0, 0, tzinfo=timezone.utc)

PARANA_LABEL = "CEPEA/ESALQ Paraná indicator"
PARANAGUA_LABEL = "CEPEA/ESALQ Paranaguá indicator"


def _edition(
    tmp_path: Path,
    *,
    pr_brl: str = "2,651.00",
    pr_usd: str = "467.5",
    pr_as_of: str = "2026-12-07",
    pr_label: str = PARANA_LABEL,
    pg_brl: str = "2,749.50",
    pg_usd: str = "484.9",
    pg_as_of: str = "2026-12-07",
    pg_label: str = PARANAGUA_LABEL,
) -> Path:
    edition = tmp_path / "edition"
    (edition / "markets").mkdir(parents=True)
    html = (FIXTURES / "brazil_edition.html").read_text(encoding="utf-8")
    for token, value in (("@PR_BRL@", pr_brl), ("@PR_USD@", pr_usd), ("@PR_AS_OF@", pr_as_of),
                         ("@PR_LABEL@", pr_label), ("@PG_BRL@", pg_brl), ("@PG_USD@", pg_usd),
                         ("@PG_AS_OF@", pg_as_of), ("@PG_LABEL@", pg_label)):
        html = html.replace(token, value)
    (edition / "markets" / "brazil.html").write_text(html, encoding="utf-8")
    return edition


def _run(tmp_path: Path, edition: Path, *extra: str, now: datetime = NOW) -> tuple[int, list[dict]]:
    out = tmp_path / "records"
    argv = ["--edition", str(edition), "--out", str(out), *extra]
    if "--parana-xls" not in extra and "--parana-url" not in extra:
        argv += ["--parana-xls", str(PARANA_XLS)]
    if "--paranagua-xls" not in extra and "--paranagua-url" not in extra:
        argv += ["--paranagua-xls", str(PARANAGUA_XLS)]
    code = cepea.main(argv, now=now)
    rows = [row for path in sorted(out.rglob("*.jsonl")) for row in record.read(path)]
    return code, rows


def _by_series(rows: list[dict]) -> dict[str, dict]:
    return {row["series"]: row for row in rows}


# ---------------------------------------------------------------------------
# One case per grade
# ---------------------------------------------------------------------------
def test_both_indicators_matching_the_xls_pass_with_every_field_stated(tmp_path):
    code, rows = _run(tmp_path, _edition(tmp_path))
    assert code == 0
    assert len(rows) == 2  # one record per displayed CEPEA indicator
    parana = _by_series(rows)["CEPEA/ESALQ Paraná"]
    assert parana["result"] == "pass"
    assert parana["stratum"] == "3"
    assert parana["tier"] == "1" and parana["kind"] == "exact"
    assert parana["transport"] == "independent document"
    assert parana["publisher"] == "cepea"
    assert parana["page"] == "markets/brazil.html" and len(parana["page_sha256"]) == 64
    assert parana["site_edition"] == "2026-12-08T08:45:10.291623+00:00"
    assert parana["displayed_value"] == "2,651.00" and parana["displayed_unit"] == "BRL/MT"
    assert parana["observation_date"] == "2026-12-07"
    assert parana["fx_date"] is None  # the USD leg is graded under stratum 6
    # Committed with attribution, never withheld (owner rule 2026-12-01).
    assert parana["source_value"] == 159.06 and parana["source_unit"] == "BRL/sc"
    assert parana["delta_native"] == pytest.approx(0.0, abs=1e-9)
    assert parana["delta_usd_mt"] == pytest.approx(0.0, abs=1e-9)
    assert parana["threshold"] == 0.5
    assert parana["tolerance"].startswith("±0.0053 BRL/sc")
    assert parana["material"] is False and parana["disposition"] is None
    assert parana["source_url"] == f"saved copy: {PARANA_XLS.name}"
    assert "INDICADOR DA SOJA CEPEA/ESALQ - PARANÁ" in parana["source_identity"]
    assert "publication time unknown" in parana["source_vintage"]
    assert re.fullmatch(r"verify/cepea\.py@[0-9a-f]{40}(\+dirty)?", parana["verifier"])
    assert parana["verified_at"] == "2026-12-08T12:00:00Z"
    paranagua = _by_series(rows)["CEPEA/ESALQ Paranaguá"]
    assert paranagua["result"] == "pass" and paranagua["source_value"] == 164.97


def test_a_print_inside_cepeas_rounding_passes(tmp_path):
    # 2,651.08 BRL/MT = 159.0648 BRL/sc: 0.0048 off, inside 0.005 + 0.0003.
    _code, rows = _run(tmp_path, _edition(tmp_path, pr_brl="2,651.08"))
    assert _by_series(rows)["CEPEA/ESALQ Paraná"]["result"] == "pass"


def test_a_print_just_outside_the_tolerance_is_an_immaterial_discrepancy(tmp_path):
    # 2,651.10 BRL/MT = 159.066 BRL/sc: 0.006 off > 0.0053. In USD that is
    # 0.1 BRL/MT x 467.5/2,651.10 = 0.0176 USD/MT, under 0.5.
    code, rows = _run(tmp_path, _edition(tmp_path, pr_brl="2,651.10"))
    assert code == 0  # a discrepancy is a graded result, not a crash
    parana = _by_series(rows)["CEPEA/ESALQ Paraná"]
    assert parana["result"] == "discrepancy"
    assert parana["material"] is False and parana["disposition"] == "unexplained"
    assert parana["delta_native"] == pytest.approx(0.006, abs=1e-6)
    assert parana["delta_usd_mt"] == pytest.approx(0.0176, abs=1e-4)


def test_a_print_nine_reais_off_is_a_material_discrepancy(tmp_path):
    # 2,660.00 BRL/MT = 159.60 BRL/sc: 0.54 off; 9 BRL/MT x 467.5/2,660 = 1.58 USD/MT > 0.5.
    _code, rows = _run(tmp_path, _edition(tmp_path, pr_brl="2,660.00"))
    parana = _by_series(rows)["CEPEA/ESALQ Paraná"]
    assert parana["result"] == "discrepancy" and parana["material"] is True
    assert parana["delta_native"] == pytest.approx(0.54, abs=1e-6)
    assert parana["delta_usd_mt"] == pytest.approx(1.5818, abs=1e-3)


def test_the_paranagua_print_under_the_parana_name_is_an_indicator_swap(tmp_path):
    # The positional bug the fetcher guards against: Paranaguá's 164.97
    # (2,749.50 BRL/MT) filed on the card that names Paraná.
    code, rows = _run(tmp_path, _edition(tmp_path, pr_brl="2,749.50", pr_usd="484.9"))
    assert code == 0
    parana = _by_series(rows)["CEPEA/ESALQ Paraná"]
    assert parana["result"] == "metadata fail"
    assert parana["material"] is True and parana["disposition"] == "unexplained"
    assert parana["explanation"].startswith("indicator swap: the card names Paraná but shows CEPEA's Paranaguá print")
    assert parana["source_value"] == 159.06  # what Paraná printed, beside the swap
    assert _by_series(rows)["CEPEA/ESALQ Paranaguá"]["result"] == "pass"


def test_another_sessions_print_under_this_date_is_a_metadata_fail(tmp_path):
    # 2,651.00 is the 2026-12-07 print, dated 2026-12-04 (when Paraná printed 159.24).
    _code, rows = _run(tmp_path, _edition(tmp_path, pr_as_of="2026-12-04"))
    parana = _by_series(rows)["CEPEA/ESALQ Paraná"]
    assert parana["result"] == "metadata fail" and parana["material"] is True
    assert "wrong date" in parana["explanation"] and "2026-12-07" in parana["explanation"]


def test_a_date_cepea_printed_nothing_for_is_a_metadata_fail(tmp_path):
    # 2026-12-05 is a Saturday: CEPEA has no print to compare.
    _code, rows = _run(tmp_path, _edition(tmp_path, pr_as_of="2026-12-05"))
    parana = _by_series(rows)["CEPEA/ESALQ Paraná"]
    assert parana["result"] == "metadata fail" and parana["material"] is True
    assert "has no print for that date" in parana["explanation"]
    assert parana["delta_native"] is None  # nothing to subtract: never a zero


def test_a_date_after_the_series_is_not_yet_published(tmp_path):
    # Read 2026-12-08 22:00 UTC (19:00 Brasília): the 8th's print is out
    # after 18:01 Brasília, but a later run can still find it in the XLS.
    evening = datetime(2026, 12, 8, 22, 0, tzinfo=timezone.utc)
    code, rows = _run(tmp_path, _edition(tmp_path, pr_as_of="2026-12-08", pg_as_of="2026-12-08"), now=evening)
    assert code == 0
    assert {row["result"] for row in rows} == {"not yet published"}


def test_an_xls_a_day_past_due_is_stale_not_pending(tmp_path):
    # Read 2026-12-09 22:00 UTC: a full day after the 8th's print was due, an
    # XLS still ending on the 7th is a stale or frozen copy (CLAUDE.md
    # invariant 10's fixed-URL trap). It goes red, never "pending" forever.
    late = datetime(2026, 12, 9, 22, 0, tzinfo=timezone.utc)
    code, rows = _run(tmp_path, _edition(tmp_path, pr_as_of="2026-12-08", pg_as_of="2026-12-08"), now=late)
    assert code == 1
    for row in rows:
        assert row["result"] == "not checked"
        assert row["explanation"].startswith("source stale:")
        assert row["cause"] == "source stale"


def test_a_card_that_does_not_name_its_indicator_is_not_checked(tmp_path):
    # "Soybean (CEPEA)" alone never said Paraná: identity is read from
    # visible text, never inferred from position or a locator.
    code, rows = _run(tmp_path, _edition(tmp_path, pr_label="CEPEA/ESALQ indicator"))
    assert code == 1
    unnamed = next(row for row in rows if row["result"] == "not checked")
    assert unnamed["explanation"].startswith("identity unreadable")
    assert unnamed["cause"] == "page unreadable"
    assert unnamed["displayed_value"] == "2,651.00"


def test_a_series_document_titled_for_the_other_indicator_is_not_checked(tmp_path):
    code, rows = _run(tmp_path, _edition(tmp_path), "--parana-xls", str(PARANAGUA_XLS))
    assert code == 1
    parana = _by_series(rows)["CEPEA/ESALQ Paraná"]
    assert parana["result"] == "not checked"
    assert parana["explanation"].startswith("source identity:")
    assert parana["cause"] == "source unreadable"
    assert _by_series(rows)["CEPEA/ESALQ Paranaguá"]["result"] == "pass"


def test_a_source_that_is_down_writes_not_checked_and_exits_non_zero(tmp_path):
    missing = (tmp_path / "nowhere" / "soja.xls").as_uri()
    code, rows = _run(tmp_path, _edition(tmp_path), "--parana-url", missing, "--paranagua-url", missing)
    assert code == 1
    assert len(rows) == 2
    for row in rows:
        assert row["result"] == "not checked"
        assert row["explanation"].startswith("source down:")
        assert row["cause"] == "source down"


class _Answers:
    """A stand-in for cepea.org.br: one scripted answer per request, an HTTP status or the XLS bytes."""

    def __init__(self, *answers: int | bytes) -> None:
        self.answers = list(answers)
        self.calls = 0

    def __call__(self, request, timeout):
        self.calls += 1
        answer = self.answers.pop(0)
        if isinstance(answer, int):
            raise urllib.error.HTTPError(request.full_url, answer, "scripted", None, None)  # type: ignore[arg-type]
        return io.BytesIO(answer)


_LIVE_URL = "https://www.cepea.org.br/br/indicador/series/soja.aspx?id=12"


def _run_against(tmp_path: Path, monkeypatch, answers: _Answers) -> tuple[int, dict]:
    """Paraná fetched from a scripted cepea.org.br (no network, no waiting); Paranaguá from its saved XLS."""
    monkeypatch.setattr(cepea.urllib.request, "urlopen", answers)
    monkeypatch.setattr(cepea, "_sleep", lambda _s: None)
    code, rows = _run(tmp_path, _edition(tmp_path), "--parana-url", _LIVE_URL)
    return code, _by_series(rows)["CEPEA/ESALQ Paraná"]


class _CepeaOrigin:
    """cepea.org.br's origin as probed 2026-12-13 (cache-busted, so Cloudflare's cache answered nothing).

    It refused (Apache "403 Forbidden") every User-Agent carrying one of these
    tokens, and the bare "Mozilla/5.0", whatever the path: the series XLS and
    the indicator page alike. It served "soy-verifier/1" and
    "Mozilla/5.0 (compatible; soy-verifier/1)"."""

    REFUSED_TOKENS = ("python-urllib", "python-requests", "curl/")

    def __init__(self, document: bytes) -> None:
        self.document = document
        self.agents: list[str] = []

    def __call__(self, request, timeout):
        agent = request.get_header("User-agent") or ""
        self.agents.append(agent)
        folded = agent.casefold()
        if not agent or agent == "Mozilla/5.0" or any(token in folded for token in self.REFUSED_TOKENS):
            raise urllib.error.HTTPError(request.full_url, 403, "Forbidden", None, None)  # type: ignore[arg-type]
        return io.BytesIO(self.document)


def test_the_verifiers_request_is_one_cepeas_origin_serves(monkeypatch):
    # #811: "soy-verifier/1 (+python-urllib)" was refused at the origin every
    # time; it passed only when Cloudflare's cache (s-maxage=300) held a copy
    # someone else had fetched — the "random" 403s from runners.
    origin = _CepeaOrigin(PARANA_XLS.read_bytes())
    monkeypatch.setattr(cepea.urllib.request, "urlopen", origin)
    monkeypatch.setattr(cepea, "_sleep", lambda _s: pytest.fail("a served request needs no retry"))
    assert cepea.fetch(_LIVE_URL) == PARANA_XLS.read_bytes()
    assert len(origin.agents) == 1


def test_a_403_is_final_at_once_with_its_reason(tmp_path, monkeypatch):
    # #811: the origin's 403 is a refusal of the request itself, the same every
    # time; asking again could only pass on a copy Cloudflare cached for someone
    # else, which would hide the next refusal rather than clear it.
    answers = _Answers(403, PARANA_XLS.read_bytes())
    code, parana = _run_against(tmp_path, monkeypatch, answers)
    assert answers.calls == 1
    assert code == 1
    assert parana["result"] == "not checked"
    assert parana["explanation"] == f"source down: {_LIVE_URL}: HTTP Error 403: scripted"


def test_a_server_error_that_clears_on_a_retry_is_graded(tmp_path, monkeypatch):
    answers = _Answers(503, PARANA_XLS.read_bytes())
    code, parana = _run_against(tmp_path, monkeypatch, answers)
    assert answers.calls == 2
    assert code == 0
    assert parana["result"] == "pass"


def test_a_server_error_on_every_attempt_is_still_not_checked_with_its_reason(tmp_path, monkeypatch):
    # The retry never masks an outage (invariant 1): bounded, then the reason stands.
    answers = _Answers(*[503] * 10)
    code, parana = _run_against(tmp_path, monkeypatch, answers)
    assert answers.calls == 3
    assert code == 1
    assert parana["result"] == "not checked"
    assert parana["explanation"] == f"source down: {_LIVE_URL}: HTTP Error 503: scripted (3 attempts)"
    assert parana["cause"] == "source down"


def test_a_404_is_not_retried(tmp_path, monkeypatch):
    # A missing document is not transient: asking again cannot help.
    answers = _Answers(404, PARANA_XLS.read_bytes())
    code, parana = _run_against(tmp_path, monkeypatch, answers)
    assert answers.calls == 1
    assert code == 1
    assert parana["explanation"] == f"source down: {_LIVE_URL}: HTTP Error 404: scripted"


def test_a_challenge_page_in_place_of_the_xls_is_unreadable_not_a_pass(tmp_path):
    challenge = tmp_path / "challenge.xls"
    challenge.write_text("<!DOCTYPE html><title>Just a moment...</title>", encoding="utf-8")
    _code, rows = _run(tmp_path, _edition(tmp_path), "--parana-xls", str(challenge))
    parana = _by_series(rows)["CEPEA/ESALQ Paraná"]
    assert parana["result"] == "not checked"
    assert "not an XLS" in parana["explanation"]
    assert parana["cause"] == "source unreadable"


def test_cepeas_value_is_committed_with_its_attribution(tmp_path):
    # Owner rule 2026-12-01: licensing never gates data. The value is
    # committed and credited; nothing withholds it.
    from verify import publishers

    _code, rows = _run(tmp_path, _edition(tmp_path))
    for row in rows:
        assert row["source_value"] is not None
        assert publishers.attribution(row["publisher"]) == "CEPEA (CC BY-NC 4.0)"


# ---------------------------------------------------------------------------
# Stratum 3u: AgRural Paranaguá, carried as unverifiable
# ---------------------------------------------------------------------------
def _origins_edition(tmp_path: Path) -> Path:
    edition = tmp_path / "edition"
    edition.mkdir(parents=True, exist_ok=True)
    (edition / "origins.html").write_text(
        '<html><head><meta name="mirror-market-generated-at" content="2026-12-08T08:45:10.291623+00:00">'
        "</head><body><td>Paranaguá</td><td>agrural</td></body></html>", encoding="utf-8")
    return edition


def test_the_agrural_row_is_unverifiable_with_its_reason_and_never_a_pass(tmp_path):
    out = tmp_path / "records"
    code = agrural.main(["--edition", str(_origins_edition(tmp_path)), "--out", str(out)], now=NOW)
    assert code == 0  # unverifiable is a stated result, not a failed run
    (row,) = [row for path in out.rglob("*.jsonl") for row in record.read(path)]
    assert row["stratum"] == "3u" and row["series"] == "AgRural Paranaguá"
    assert row["result"] == "unverifiable"
    assert row["explanation"] == "no publisher of record; a port delivered bid, not FOB (B21 #483)"
    assert row["tier"] == "unverifiable"
    assert row["material"] is None and row["disposition"] is None
    # Nothing was fetched, so nothing is claimed about a source.
    assert row["source_url"] is None and row["source_value"] is None and row["publisher"] is None
    assert row["page"] == "origins.html" and len(row["page_sha256"]) == 64
    assert row["site_edition"] == "2026-12-08T08:45:10.291623+00:00"


def test_an_agrural_row_without_its_page_says_why_it_carries_no_stamp(tmp_path):
    edition = tmp_path / "edition"
    edition.mkdir()
    out = tmp_path / "records"
    assert agrural.main(["--edition", str(edition), "--out", str(out)], now=NOW) == 0
    (row,) = [row for path in out.rglob("*.jsonl") for row in record.read(path)]
    assert row["result"] == "unverifiable" and row["page_sha256"] is None
    assert row["explanation"] == f"{agrural.REASON}; the edition has no origins.html, so no page stamp or hash"


def test_the_verifier_never_names_agruralcombr():
    # It is never fetched: no module of the verifier carries its address.
    sources = {path.name: path.read_text(encoding="utf-8") for path in Path(agrural.__file__).parent.glob("*.py")}
    assert not [name for name, text in sources.items() if "agrural.com" in text.lower()]


@pytest.mark.network
@pytest.mark.skipif(not os.environ.get("RUN_NETWORK_TESTS"),
                    reason="live probe of cepea.org.br; set RUN_NETWORK_TESTS=1 to run")
@pytest.mark.parametrize("indicator", cepea.INDICATORS, ids=lambda i: i.name)
def test_cepeas_live_series_xls_parses_under_its_own_title(indicator):
    # The live file trips xlrd's strict compound-document check (observed
    # 2026-12-08); the parser must still read it, and read the right series.
    # A query CEPEA ignores makes Cloudflare's cache miss, so the origin itself
    # answers the verifier's request: a cached copy someone else fetched hid
    # the origin refusing the old User-Agent (#811).
    series = cepea.parse(cepea.fetch(f"{indicator.url}&cache-miss={time.time_ns()}"))
    assert series.title == indicator.xls_title
    assert 60 < series.by_date[series.last] < 300  # R$ per 60 kg sack, not per MT or kg


# Owner 2026-12-13 (#807): the source answered, legibly, with no figure for what the page shows: red.
def test_a_print_dated_before_the_series_document_has_no_figure(tmp_path):
    code, rows = _run(tmp_path, _edition(tmp_path, pr_as_of="2026-11-02"))
    parana = _by_series(rows)["CEPEA/ESALQ Paraná"]
    assert parana["result"] == "not checked" and ", not 2026-11-02" in parana["explanation"]
    assert parana["cause"] == "source has no figure"
    assert code == 1
