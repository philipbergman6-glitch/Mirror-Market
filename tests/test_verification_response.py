"""AL13 #653: what a failed accuracy check triggers, decided from committed records alone.

Seams (spec #639 "Testing Decisions"): *given these committed records*, the
site withholds this number through the block envelope and the briefing
carries this signal; and the verify workflow's relay, run with a fake GitHub
client, opens, comments on change and closes on re-verify. No test here reaches
GitHub or the network.
"""

from __future__ import annotations

import json
from dataclasses import replace
from datetime import date, datetime, timezone
from pathlib import Path
from typing import Any

import pytest
from bs4 import BeautifulSoup

import config
from app import verification_response as response
from app.accuracy_ledger import ledger_anchor
from app.blocks import make_block
from app.templating import site_environment
from scripts import ci_accuracy_discrepancy as relay
from scripts import generate_site
from verify import record as vrecord

INR = ("markets/india.html", "6", "INR/USD")
DCE = ("markets/dalian.html", "2", "DCE Soybean No.2")


def _record(key=INR, *, at: str, observed: str = "2026-12-08", result: str = "discrepancy",
            material: bool | None = True, disposition: str | None = "unexplained", kind: str = "exact",
            explanation: str | None = "the fix lies outside the displayed bar", delta: float = -2.0,
            verifier: str = "verify/fx_band.py@abcdef1", cause: str | None = None) -> vrecord.Record:
    page, stratum, series = key
    graded = result in ("pass", "discrepancy", "metadata fail")
    return vrecord.Record(
        ledger_edition=None, site_edition="2026-12-09T06:01:14+00:00", page=page, page_sha256="ab" * 32,
        stratum=stratum, series=series, displayed_value="0.01078", displayed_unit="USD per INR",
        observation_date=observed, contract_or_window=None, fx_date=observed, event_class="ordinary",
        tier="1", kind=kind, source_identity="a test publisher", source_url=None,
        source_vintage="publication time unknown", transport="independent document",
        source_value=0.0108 if graded else None, source_unit="USD per INR", conversion=None,
        delta_native=0.00002 if graded else None, delta_usd_mt=delta if graded and result != "pass" else None,
        tolerance="±5e-06", threshold=0.5, band=None, tolerance_version="v2 sha256:x", result=result,
        material=material, disposition=disposition, explanation=explanation, owner=None, issue=None,
        verifier=verifier, verified_at=at, publisher="ecb", cause=cause,
    )


def _ok(key=INR, *, at: str, observed: str = "2026-12-08", verifier: str = "verify/fx_band.py@abcdef1"
        ) -> vrecord.Record:
    return _record(key, at=at, observed=observed, result="pass", material=False, disposition=None, explanation=None,
                   verifier=verifier)


PERSON = "human (PB)"


def _explained(key=INR, *, at: str, observed: str = "2026-12-08", result: str = "discrepancy") -> vrecord.Record:
    return _record(key, at=at, observed=observed, result=result, disposition="explained",
                   explanation="the publisher revised the print after we read it", verifier=PERSON)


def _write(directory: Path, *records: vrecord.Record) -> Path:
    for n, each in enumerate(records):
        vrecord.write([each], directory / each.verified_at[:10], f"{each.verified_at.replace(':', '')}-{n}")
    return directory


def _assess(tmp_path: Path, *records: vrecord.Record) -> response.Assessment:
    return response.assess_directory(_write(tmp_path / "records", *records))


def _fx_block(as_of: str = "2026-12-08"):
    return make_block("currency", state="ok", data={"pair": "INR/USD", "as_of": as_of, "rate": 0.01078},
                      verify_stratum=6, verify_located=True)


def _render(block, root: str = "../") -> BeautifulSoup:
    html = site_environment().get_template("blocks/_block.html.j2").render(block=block, root=root)
    return BeautifulSoup(html, "html.parser")


def _withheld(assessment, slug="india", block=None):
    anchors = frozenset({ledger_anchor(*INR), ledger_anchor(*DCE)})
    (out,) = response.withhold_blocks([block or _fx_block()], slug, assessment.withholdings, ledger_anchors=anchors)
    return out


NOW = datetime(2026, 12, 9, 18, tzinfo=timezone.utc)
T1, T2, T3, T4 = "2026-12-09T06:00:00Z", "2026-12-09T09:00:00Z", "2026-12-09T12:00:00Z", "2026-12-09T15:00:00Z"
T5 = "2026-12-09T17:00:00Z"
UNTIL = "until it is re-verified or explained"


# --- withholding -------------------------------------------------------------------
def test_one_failing_pass_shows_the_number_and_warns(tmp_path):
    assessment = _assess(tmp_path, _ok(at=T1), _record(at=T2))
    block = _withheld(assessment)
    assert block.state == "ok" and block.data["rate"] == 0.01078
    (signal,) = response.briefing_signals(assessment)
    assert signal["severity"] == "warning"
    assert "still shown; an issue is filed" in signal["description"]
    assert f"accuracy.html#{ledger_anchor(*INR)}" in signal["description"]


def test_two_consecutive_failing_passes_withhold_it_with_its_reason_and_alert(tmp_path):
    assessment = _assess(tmp_path, _record(at=T1), _record(at=T2))
    block = _withheld(assessment)
    assert block.state == "empty" and block.data is None  # nothing invented, nothing left behind
    assert block.reason == ("withheld: INR/USD as of 2026-12-08 differed materially from Source: ECB · derived "
                            "cross on 2 consecutive verification passes, and nobody has explained why. It stays "
                            "withheld until it is re-verified or explained")
    html = _render(block)
    assert html.select_one(".es-label").get_text() == "withheld"
    assert html.select_one(".empty-state a")["href"] == f"../accuracy.html#{ledger_anchor(*INR)}"
    (signal,) = response.briefing_signals(assessment)
    assert signal["severity"] == "alert" and f"withheld from the site {UNTIL}" in signal["description"]


def test_consecutive_failing_passes_count_across_sessions_prints(tmp_path):
    # The series is the number: a fault that recurs on each new session is withheld all the same.
    assessment = _assess(tmp_path, _record(at=T1, observed="2026-12-08"), _record(at=T2, observed="2026-12-09"))
    assert _withheld(assessment).state == "empty"


def test_a_pass_that_could_not_grade_the_number_neither_extends_nor_breaks_the_run(tmp_path):
    unchecked = _record(at=T2, result="not checked", material=None, disposition=None, explanation="source down",
                        cause="source down")
    assert _withheld(_assess(tmp_path, _record(at=T1), unchecked, _record(at=T3))).state == "empty"


def test_an_explained_discrepancy_never_counts(tmp_path):
    explained = _record(at=T2, disposition="explained", explanation="explained by the definition difference")
    assessment = _assess(tmp_path, _record(at=T1), explained)  # the census's own explanation clears it
    assert _withheld(assessment).state == "ok"
    assert response.briefing_signals(assessment) == []


def test_a_metadata_fail_withholds_it_on_the_next_edition_with_a_warning(tmp_path):
    meta = _record(at=T1, result="metadata fail", explanation="the page's FX date 2026-12-05 is not the price date")
    assessment = _assess(tmp_path, meta)
    block = _withheld(assessment)
    assert block.state == "empty"
    assert "failed its metadata check (the page's FX date 2026-12-05 is not the price date)" in block.reason
    (signal,) = response.briefing_signals(assessment)
    assert signal["severity"] == "warning"
    assert f"withheld from the next edition {UNTIL}" in signal["description"]


def test_a_census_re_grade_of_the_same_print_clears_it_before_it_is_withheld(tmp_path):
    assessment = _assess(tmp_path, _record(at=T1), _ok(at=T2))
    assert _withheld(assessment).state == "ok"
    assert response.briefing_signals(assessment) == []
    assert not assessment.series[INR].unexplained


def test_a_later_sessions_pass_clears_nothing(tmp_path):
    # Owner 2026-12-09: only the failing print, re-graded pass or explained, clears it.
    assessment = _assess(tmp_path, _record(at=T1), _ok(at=T2, observed="2026-12-09"))
    assert _withheld(assessment).state == "ok"  # shown: one failing pass, the run broken
    (signal,) = response.briefing_signals(assessment)
    assert signal["severity"] == "warning" and "as of 2026-12-08" in signal["description"]


def test_a_new_sessions_print_never_lifts_a_withholding(tmp_path):
    held = (_record(at=T1), _record(at=T2))
    assert _withheld(_assess(tmp_path / "a", *held), block=_fx_block("2026-12-09")).state == "empty"
    assessment = _assess(tmp_path / "b", *held, _ok(at=T3, observed="2026-12-09"))
    assert _withheld(assessment).state == "empty"


def test_only_a_persons_record_releases_a_withholding(tmp_path):
    held = (_record(at=T1), _record(at=T2))
    census = _assess(tmp_path / "census", *held, _ok(at=T3))
    assert _withheld(census).state == "empty"  # the census reading a stale edition is no release
    assert _withheld(_assess(tmp_path / "pass", *held, _ok(at=T3, verifier=PERSON))).state == "ok"
    released = _assess(tmp_path / "explained", *held, _explained(at=T3))
    assert _withheld(released).state == "ok"
    assert response.briefing_signals(released) == []


def test_a_person_explaining_a_metadata_fail_releases_it(tmp_path):
    meta = _record(at=T1, result="metadata fail", explanation="wrong FX date")
    assert _withheld(_assess(tmp_path, meta, _explained(at=T2, result="metadata fail"))).state == "ok"


def test_every_failing_print_must_clear_before_it_is_released(tmp_path):
    two = (_record(at=T1, observed="2026-12-08"), _record(at=T2, observed="2026-12-09"))
    partly = _assess(tmp_path / "a", *two, _explained(at=T3, observed="2026-12-08"))
    block = _withheld(partly)
    assert block.state == "empty" and "as of 2026-12-09" in block.reason
    cleared = _assess(tmp_path / "b", *two, _explained(at=T3, observed="2026-12-08"),
                      _ok(at=T4, observed="2026-12-09", verifier=PERSON))
    assert _withheld(cleared).state == "ok"


def test_only_the_routed_block_of_the_routed_market_is_withheld(tmp_path):
    assessment = _assess(tmp_path, _record(DCE, at=T1), _record(DCE, at=T2))
    price = make_block("price", state="ok", data={"legs": [{"key": "DCE Soybean No.2", "as_of": "2026-12-08"}]})
    crush = make_block("crush", state="ok", data={"as_of": "2026-12-08"})
    out = response.withhold_blocks([price, crush], "dalian", assessment.withholdings, ledger_anchors=frozenset())
    assert [b.state for b in out] == ["empty", "ok"]
    assert response.withhold_blocks([price], "brazil", assessment.withholdings,
                                    ledger_anchors=frozenset())[0].state == "ok"


# One graded series per (page, stratum, series family) the verifiers wrote by
# 2026-12-13. Pinned, not read from verification/records: that tree is committed
# on main in [skip ci] commits, so a test reading it breaks the next PR (#815).
# A series a verifier adds later with no route is still caught where it lands:
# the site build says it as `::error title=Accuracy withholding not applied::`.
@pytest.mark.parametrize("page, stratum, series, block", [
    ("markets/argentina.html", "4", "Argentina FOB · Soybeans", "price"),
    ("markets/brazil.html", "3", "CEPEA/ESALQ Paranaguá", "price"),
    ("markets/brazil.html", "6", "BRL/USD", "currency"),
    ("markets/cbot.html", "1b", "ZS · basis block board leg", "basis"),
    ("markets/cbot.html", "1b", "ZS · crush bean leg", "crush"),
    ("markets/cbot.html", "5", "US Gulf soybeans · basis over the board", "basis"),
    ("markets/cbot.html", "9", "Crude soybean oil · Iowa · FOB · truck/rail · ask avg", "crush"),
    ("markets/cbot.html", "9", "Soybean meal 46.5–48% · Illinois · FOB · rail · premium low", "crush"),
    ("markets/dalian.html", "2", "DCE Soybean No.2", "price"),
    ("markets/dalian.html", "2", "DCE crush oil leg", "crush"),
    ("markets/dalian.html", "6", "CNY/USD", "currency"),
    ("markets/dalian.html", "7", "DCE crush margin", "crush"),
    ("markets/india.html", "6", "INR/USD", "currency"),
    ("markets/south_africa.html", "6", "ZAR/USD", "currency"),
    ("markets/south_africa.html", "10", "SAFEX soybean (JSE MTM)", "price"),
])
def test_every_graded_series_has_exactly_one_withholding_route(page, stratum, series, block):
    slug = page.removeprefix("markets/").removesuffix(".html")
    routes = {r[3] for r in config.VERIFY_WITHHOLD_ROUTES
              if (r[0], r[1]) == (slug, stratum) and series.startswith(r[2])}
    assert routes == {block}, f"{series}: routes {routes}"
    assert response.route_for((page, stratum, series)) == (slug, block)


@pytest.mark.parametrize("series, block", [("CBOT crush oil leg", "crush"), ("CBOT crush legs", "crush"),
                                           ("CBOT cash panel board close", "crush"),
                                           ("CBOT basis board leg", "basis")])
def test_the_human_cme_sittings_series_route_to_the_block_they_read(series, block):
    # Stratum 1 (AL11 #651): verify/cme_sitting.py reads cbot/crush (with the cash panel) and cbot/basis.
    assert response.route_for(("markets/cbot.html", "1", series)) == ("cbot", block)


def test_a_withholding_with_no_route_is_shown_and_said_as_an_error(tmp_path, capsys):
    landed = ("origins.html", "8", "Landed origin to destination")
    _write(tmp_path / "records", _record(landed, at=T1), _record(landed, at=T2))
    withholdings, _ = generate_site.verification_withholdings(tmp_path / "records", now=NOW)
    assert [w.route for w in withholdings] == [None]
    assert "::error title=Accuracy withholding not applied::" in capsys.readouterr().out


# --- no path from a verification result to a deploy failure --------------------------
def test_unreadable_records_withhold_nothing_and_never_raise_in_the_site_build(tmp_path, capsys):
    bad = tmp_path / "records" / "2026-12-09"
    bad.mkdir(parents=True)
    (bad / "x.jsonl").write_text('{"not": "a record"}\n', encoding="utf-8")
    assert generate_site.verification_withholdings(tmp_path / "records", now=NOW) == ((), frozenset())
    assert "::error title=Accuracy withholding not applied::" in capsys.readouterr().out
    assert generate_site.verification_withholdings(tmp_path / "missing", now=NOW) == ((), frozenset())


def test_a_withheld_block_links_only_a_row_the_ledger_renders(tmp_path):
    # The promotion contract fails a dead anchor, which would block the deploy:
    # where the ledger refuses (here: one pass naming two ledger editions), the
    # print is still withheld, its reason stands, and no link is drawn.
    first = replace(_record(at=T2), ledger_edition="L-2026-12-09-1")
    second = replace(_record(DCE, at=T2), ledger_edition="L-2026-12-09-2")
    records = _write(tmp_path / "records", _record(at=T1), first, second)
    withholdings, anchors = generate_site.verification_withholdings(records, now=NOW)
    assert withholdings and anchors == frozenset()
    (block,) = response.withhold_blocks([_fx_block()], "india", withholdings, ledger_anchors=anchors)
    assert block.state == "empty" and block.reason.startswith("withheld: INR/USD")
    assert _render(block).select_one(".empty-state a") is None

    records = _write(tmp_path / "ok", _record(at=T1), _record(at=T2))
    withholdings, anchors = generate_site.verification_withholdings(records, now=NOW)
    assert anchors == {ledger_anchor(*INR)}


def test_unreadable_records_are_a_warning_signal_never_a_raised_briefing(tmp_path, monkeypatch):
    (signal,) = response.briefing_signals_from(tmp_path / "missing")
    assert signal["severity"] == "warning" and "unreadable" in signal["description"]

    def boom(_):
        raise RuntimeError("anything at all")
    monkeypatch.setattr(response, "assess_directory", boom)
    (signal,) = response.briefing_signals_from(tmp_path)
    assert signal["severity"] == "warning" and "RuntimeError: anything at all" in signal["description"]


def test_the_market_page_renders_withheld_blocks(tmp_path, monkeypatch):
    # The site's own seam: _render_market applies the withholdings it is handed.
    assessment = _assess(tmp_path, _record(at=T1), _record(at=T2))
    seen = {}

    def fake_build(market, tier, ctx, *, markets, block_ids):
        return [_fx_block()]

    class Tpl:
        def render(self, **kw):
            seen.update(kw)
            return ""

    class Env:
        def get_template(self, _):
            return Tpl()

    class Market:
        url = "markets/india.html"

    class Tier:
        tier = generate_site.TIER_PAGE

    monkeypatch.setattr(generate_site, "build_blocks", fake_build)
    monkeypatch.setattr(generate_site, "_env", lambda: Env())
    generate_site._render_market(tmp_path / "out", [], slug="india", markets={"india": Market()},
                                 tiers={"india": Tier()}, ctx=None, now=NOW,
                                 withholdings=assessment.withholdings, ledger_anchors=frozenset())
    (block,) = seen["blocks"]
    assert block.state == "empty" and block.reason.startswith("withheld: INR/USD")


# --- the ledger links both ways --------------------------------------------------------
def test_the_ledger_anchors_the_row_and_links_the_filed_issue(tmp_path):
    records = _write(tmp_path / "records", _record(at=T1))
    path = generate_site._render_accuracy(tmp_path / "out", [], now=datetime(2026, 12, 9, 18, tzinfo=timezone.utc),
                                          records_dir=records)
    page = BeautifulSoup(path.read_text(encoding="utf-8"), "html.parser")
    row = page.select_one(f"#discrepancies tr#{ledger_anchor(*INR)}")
    assert row is not None
    link = row.find("a", string="the issue filed for it")
    assert link["href"].startswith(f"{config.GITHUB_REPO_URL}/issues?q=")
    assert ledger_anchor(*INR) in link["href"]


# --- the relay ---------------------------------------------------------------------------
class FakeGitHub:
    def __init__(self) -> None:
        self.issues: dict[int, dict[str, Any]] = {}
        self.calls: list[tuple] = []
        self.labels: set[str] = set()

    def open_issues(self, label: str) -> list[dict[str, Any]]:
        return [{"number": n, "title": i["title"], "body": i["thread"][0]}
                for n, i in self.issues.items() if i["open"] and label in i["labels"]]

    def thread(self, number: int) -> list[str]:
        return list(self.issues[number]["thread"])

    def ensure_label(self, name: str, description: str, color: str) -> None:
        self.labels.add(name)
        self.calls.append(("label", name))

    def create(self, title: str, labels, body: str, assignee: str) -> None:
        number = 100 + len(self.issues)
        self.issues[number] = {"title": title, "labels": set(labels), "thread": [body], "open": True,
                               "assignee": assignee}
        self.calls.append(("create", number))

    def comment(self, number: int, body: str) -> None:
        self.issues[number]["thread"].append(body)
        self.calls.append(("comment", number))

    def close(self, number: int, body: str) -> None:
        self.issues[number]["thread"].append(body)
        self.issues[number]["open"] = False
        self.calls.append(("close", number))


def _relay(records: Path, gh: FakeGitHub) -> int:
    return relay.main(["--records", str(records), "--records", str(records.parent / "absent"), "--owner", "owner"],
                      gh=gh)


def test_the_relay_opens_comments_on_change_only_and_closes_on_re_verify(tmp_path):
    records, gh = tmp_path / "records", FakeGitHub()
    _write(records, _record(at=T1))
    assert _relay(records, gh) == 0
    ((number, issue),) = gh.issues.items()
    assert issue["labels"] == {"backlog:integrity", "accuracy-discrepancy"}
    assert "accuracy-discrepancy" in gh.labels  # created by the relay when missing
    assert issue["assignee"] == "owner"
    assert issue["title"] == f"Accuracy discrepancy: INR/USD on markets/india.html (stratum 6) [{ledger_anchor(*INR)}]"
    body = issue["thread"][0]
    assert f"{config.SITE_URL}accuracy.html#{ledger_anchor(*INR)}" in body
    assert "**by 2026-12-16**" in body  # Wed 9 Dec + 5 business days
    assert "still shown (1 consecutive failing pass; withheld at 2)" in body

    gh.calls.clear()
    assert _relay(records, gh) == 0
    assert gh.calls == []  # nothing changed: no comment

    _write(records, _record(at=T2))
    assert _relay(records, gh) == 0
    assert gh.calls == [("comment", number)]
    assert "withheld after 2 consecutive failing passes" in gh.issues[number]["thread"][-1]

    gh.calls.clear()
    _write(records, _ok(at=T3, observed="2026-12-09"), _ok(at=T4))  # a later session; the census re-reading
    assert _relay(records, gh) == 0
    assert gh.calls == [("comment", number)]  # the run broke, but the failing print stays open: no close
    assert gh.issues[number]["open"]

    gh.calls.clear()
    _write(records, _ok(at=T5, verifier=PERSON))
    assert _relay(records, gh) == 0
    assert gh.calls == [("close", number)]
    assert "**Re-verified:**" in gh.issues[number]["thread"][-1]
    assert "`human (PB)`" in gh.issues[number]["thread"][-1]


def test_the_relay_closes_an_issue_whose_print_is_explained(tmp_path):
    records, gh = tmp_path / "records", FakeGitHub()
    _write(records, _record(at=T1))
    assert _relay(records, gh) == 0
    ((number, _),) = gh.issues.items()
    _write(records, _explained(at=T2))
    assert _relay(records, gh) == 0
    assert not gh.issues[number]["open"]
    assert gh.issues[number]["thread"][-1].startswith("**Explained:**")


def test_an_immaterial_delta_on_an_exact_dataset_opens_one_integrity_defect(tmp_path):
    records, gh = tmp_path / "records", FakeGitHub()
    _write(records, _record(at=T1, material=False, disposition="explained", explanation="display rounding?"))
    assert _relay(records, gh) == 0
    ((_, issue),) = gh.issues.items()
    assert issue["labels"] == {"backlog:integrity"}
    assert issue["title"].startswith("Accuracy defect (immaterial, exact dataset): INR/USD")
    _write(records, _record(at=T2, material=False, disposition="explained", explanation="display rounding?"))
    gh.calls.clear()
    assert _relay(records, gh) == 0 and gh.calls == []  # one defect per number; a person closes it


def test_an_immaterial_band_delta_files_nothing(tmp_path):
    records, gh = tmp_path / "records", FakeGitHub()
    _write(records, _record(at=T1, material=False, disposition="explained", kind="band"))
    assert _relay(records, gh) == 0 and gh.issues == {}


def test_the_relay_says_it_cannot_decide_rather_than_guess(tmp_path, capsys):
    assert relay.main(["--records", str(tmp_path / "missing"), "--owner", "o"], gh=FakeGitHub()) == 1
    assert "::error title=Accuracy discrepancy relay could not decide::" in capsys.readouterr().out


def test_the_relay_needs_an_owner_to_assign(tmp_path, monkeypatch, capsys):
    monkeypatch.delenv("GITHUB_REPOSITORY_OWNER", raising=False)
    records = _write(tmp_path / "records", _record(at=T1))
    assert relay.main(["--records", str(records)], gh=FakeGitHub()) == 1
    assert "no owner to assign" in capsys.readouterr().out


def test_a_dry_run_never_calls_github(tmp_path, capsys):
    records = _write(tmp_path / "records", _record(at=T1), _record(at=T2))
    assert relay.main(["--records", str(records), "--dry-run"]) == 0
    out = capsys.readouterr().out
    assert "WOULD OPEN  [accuracy-discrepancy, backlog:integrity]" in out
    assert "WITHHELD    withheld: INR/USD" in out


@pytest.mark.parametrize("start, days, due", [("2026-12-09", 5, "2026-12-16"), ("2026-12-11", 5, "2026-12-18"),
                                              ("2026-12-12", 1, "2026-12-14")])
def test_the_deadline_counts_business_days(start, days, due):
    assert relay.business_days_after(date.fromisoformat(start), days).isoformat() == due


def test_markers_survive_a_round_trip():
    key = ("markets/x.html", "6", 'A "quoted" · series')
    assert relay._markers(relay.marker("discrepancy", key, "s")) == [("discrepancy", key, "s")]
    assert json.loads(relay.marker("defect", key, "open").split(": ", 1)[1].removesuffix(" -->"))["key"] == list(key)
