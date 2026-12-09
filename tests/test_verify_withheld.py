"""#792: every census check reads a block's own empty state as ``nothing to verify``.

#653 withholds a series through the block envelope: its block renders only its
own empty state, labelled ``withheld`` (``blocks/_block.html.j2``). A block the
product had no data for renders the same empty state, labelled ``no data``.
Either way the page shows no number, so a check has nothing to grade: the
record is ``nothing to verify`` and quotes the page's own label and reason
(``verify.page.own_empty_state``). A block that shows its own empty state *and*
a number says two things at once: the check refuses it (``not checked``, with
the reason), never picks one (#793).

Seam: the census registry's own ``run`` for each check, over a fixture edition
whose block is rendered by the product's real template (``app.templating``):
the verifier must read what the product actually renders. No test here reaches
the network: a check that tried to fetch its source would raise on the sandbox
guard (``tests/_guards.py``), which is itself proof the withheld path fetches
nothing.
"""

from __future__ import annotations

from datetime import datetime, timezone
from pathlib import Path

import pytest
from bs4 import BeautifulSoup

from app.blocks import STATE_EMPTY, make_block
from app.templating import site_environment
from verify import census, record

FIXTURES = Path(__file__).parent / "fixtures" / "verify"
NOW = datetime(2026, 12, 9, 18, tzinfo=timezone.utc)
STAMP = "2026-12-09T08:06:38+00:00"

# A reason as #653 words it (app/verification_response.py), and the link the template adds.
WITHHELD_REASON = ("withheld: SERIES as of 2026-12-08 differed materially from a test publisher on 2 "
                   "consecutive verification passes, and nobody has explained why. It stays withheld until "
                   "it is re-verified or explained")
NO_DATA_REASON = "the 2026-12-08 ingest returned no row for this block"


def _render_empty(block_id: str, stratum: int | None, *, withheld: bool) -> str:
    """The block as the product renders it empty: withheld on its record (#653), or with no data."""
    extra = {"withheld": True, "withheld_ledger": ["accuracy.html#x"]} if withheld else {}
    block = make_block(block_id, state=STATE_EMPTY, reason=WITHHELD_REASON if withheld else NO_DATA_REASON,
                       extra=extra, verify_stratum=stratum, verify_located=True)
    return site_environment().get_template("blocks/_block.html.j2").render(block=block, root="../")


def _section(soup: BeautifulSoup, block_id: str):
    (section,) = soup.select(f"section#block-{block_id}")
    return section


def _empty(html: str, block_id: str, *, withheld: bool = True) -> str:
    """The page with ``block_id``'s section replaced by its rendered empty state."""
    soup = BeautifulSoup(html, "html.parser")
    section = _section(soup, block_id)
    stratum = int(section["data-verify-stratum"]) if section.get("data-verify-stratum") else None
    section.replace_with(BeautifulSoup(_render_empty(block_id, stratum, withheld=withheld), "html.parser"))
    return str(soup)


def _ambiguous(html: str, block_id: str) -> str:
    """The page with ``block_id`` showing its own empty state beside the numbers it still renders."""
    soup = BeautifulSoup(html, "html.parser")
    section = _section(soup, block_id)
    rendered = BeautifulSoup(_render_empty(block_id, int(section["data-verify-stratum"]), withheld=True),
                             "html.parser")
    section.select_one(".block-head").insert_after(rendered.select_one(".empty-state"))
    return str(soup)


# Each census check that reads a market block: the pages it reads (fixture,
# where it sits in the edition, the blocks it reads there). agrural reads no
# number (always ``unverifiable``); landed reads the origins page's own
# sections, not the block envelope (tests/test_verify_landed.py).
CBOT, DALIAN = "markets/cbot.html", "markets/dalian.html"
CASES: dict[str, tuple[tuple[str, str, tuple[str, ...]], ...]] = {
    "fx-cny": (("dalian_edition.html", DALIAN, ("currency",)),),
    "fx-brl": (("fx_band_edition.html", "markets/brazil.html", ("currency",)),),
    "fx-zar": (("fx_band_edition.html", "markets/south_africa.html", ("currency",)),),
    "fx-inr": (("fx_band_edition.html", "markets/india.html", ("currency",)),),
    "cepea": (("brazil_edition.html", "markets/brazil.html", ("price",)),),
    "magyp": (("argentina_edition.html", "markets/argentina.html", ("price",)),),
    "jse-mtm": (("south_africa_edition.html", "markets/south_africa.html", ("price",)),),
    "dce": (("dalian_dce_edition.html", DALIAN, ("price", "crush")),),
    "crush": (("cbot_edition.html", CBOT, ("crush",)), ("dalian_dce_edition.html", DALIAN, ("crush",))),
    "ams-gulf": (("cbot_edition.html", CBOT, ("basis",)),),
    "ams-zs": (("cbot_edition.html", CBOT, ("basis", "crush")),),
    "ams-cash": (("cbot_edition.html", CBOT, ("crush",)),),
}


def _check(name: str) -> census.Check:
    (check,) = [c for c in census.CHECKS if c.name == name]
    return check


def _run(tmp_path: Path, name: str, change) -> list[record.Record]:
    """The check's census run over an edition of its fixture pages, each read block changed by ``change``."""
    edition = tmp_path / "edition"
    for fixture, page_name, blocks in CASES[name]:
        html = (FIXTURES / fixture).read_text(encoding="utf-8")
        for block_id in blocks:
            html = change(html, block_id)
        (edition / page_name).parent.mkdir(parents=True, exist_ok=True)
        (edition / page_name).write_text(html, encoding="utf-8")
    check = _check(name)
    extra: dict[str, object] = {}
    if check.reads_sources:
        extra["sources"] = None
    if check.reads_records:
        extra["records"] = (tmp_path / "records",)
    return check.run(edition, NOW, None, **extra)


@pytest.mark.parametrize("name", sorted(CASES))
def test_a_block_withheld_on_its_record_is_nothing_to_verify_with_the_pages_label_and_reason(tmp_path, name):
    records = _run(tmp_path, name, lambda html, block_id: _empty(html, block_id, withheld=True))
    assert records and {r.result for r in records} == {"nothing to verify"}
    for row in records:
        assert "labelled 'withheld'" in row.explanation
        assert "It stays withheld until it is re-verified or explained" in row.explanation
        assert row.displayed_value is None and row.source_value is None


@pytest.mark.parametrize("name", sorted(CASES))
def test_a_block_with_no_data_is_nothing_to_verify_and_says_which_kind(tmp_path, name):
    records = _run(tmp_path, name, lambda html, block_id: _empty(html, block_id, withheld=False))
    assert records and {r.result for r in records} == {"nothing to verify"}
    for row in records:
        assert "labelled 'no data'" in row.explanation and NO_DATA_REASON in row.explanation


@pytest.mark.parametrize("name", sorted(CASES))
def test_a_block_with_its_empty_state_and_numbers_is_refused(tmp_path, name):
    records = _run(tmp_path, name, _ambiguous)
    assert records and {r.result for r in records} == {"not checked"}
    assert all("empty state" in r.explanation for r in records)
