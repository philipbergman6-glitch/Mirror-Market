"""AL1 #640: the verification record and its committed form (spec #639).

Licensing never gates data (owner rule 2026-12-01): a committed record carries
the verifying value and the displayed value for every publisher and every
stratum, beside the deltas and the result. The publisher key still names a
known attribution, or the write is refused rather than guessed.
"""

from __future__ import annotations

from dataclasses import fields, replace

import pytest

from verify import publishers, record

SPEC_FIELDS = (
    "ledger_edition", "site_edition", "page", "page_sha256", "stratum", "series", "displayed_value",
    "displayed_unit", "observation_date", "contract_or_window", "fx_date", "event_class", "tier", "kind",
    "source_identity", "source_url", "source_vintage", "transport", "source_value", "source_unit", "conversion",
    "delta_native", "delta_usd_mt", "tolerance", "threshold", "band", "tolerance_version", "result", "material",
    "disposition", "explanation", "owner", "issue", "verifier", "verified_at",
)

BASE = record.Record(
    ledger_edition=None, site_edition="2026-11-24T19:24:28+00:00", page="markets/dalian.html",
    page_sha256="0" * 64, stratum="2", series="DCE Soybean Meal", displayed_value="3,081.00",
    displayed_unit="CNY/MT", observation_date="2026-11-24", contract_or_window="m2701 (inferred)",
    fx_date=None, event_class="ordinary", tier="1", kind="exact", source_identity="DCE 日行情",
    source_url=None, source_vintage="trade date 20261124; publication time unknown",
    transport="independent document", source_value=3082.0, source_unit="CNY/MT",
    conversion="CNY/MT as printed", delta_native=-1.0, delta_usd_mt=-0.15, tolerance="±0.5 CNY/MT",
    threshold=0.5, band=None, tolerance_version="v1 sha256:abcdefabcdef", result="discrepancy",
    material=False, disposition="unexplained", explanation="1 CNY under the DCE close", owner=None, issue=None,
    verifier="verify/dce.py@0123456789abcdef0123456789abcdef01234567", verified_at="2026-11-25T08:04:00Z",
    publisher="dce",
)


def test_the_schema_is_the_spec_field_list_in_order_plus_publisher_and_cause():
    names = tuple(f.name for f in fields(record.Record))
    assert names == (*SPEC_FIELDS, "publisher", "cause")


@pytest.mark.parametrize("publisher", sorted(publishers.PUBLISHER_ATTRIBUTION))
def test_every_publishers_value_is_committed(publisher):
    out = record.committed(replace(BASE, stratum="6", series="X/USD", publisher=publisher))
    assert out["source_value"] == 3082.0
    assert out["displayed_value"] == "3,081.00"
    assert out["delta_native"] == -1.0 and out["delta_usd_mt"] == -0.15
    assert out["result"] == "discrepancy"
    assert "withheld_reason" not in out


# The strata whose displayed value was withheld before 2026-12-01 (CBOT, DCE,
# CEPEA, AgRural, SAFEX): each is now committed like any other.
FORMERLY_WITHHELD_STRATA = ["1", "1b", "2", "3", "3u", "10"]


@pytest.mark.parametrize("stratum", FORMERLY_WITHHELD_STRATA)
def test_every_displayed_series_value_is_committed(stratum):
    # Stratum 1 is a person's CME read (AL11 #651): its records carry a human verifier.
    verifier = "human (PB)" if stratum == "1" else BASE.verifier
    out = record.committed(replace(BASE, stratum=stratum, publisher="usda_ams", verifier=verifier))
    assert out["displayed_value"] == "3,081.00"


def test_free_text_may_repeat_the_values():
    out = record.committed(replace(BASE, conversion="DCE close 3082.00 CNY/MT", explanation="page showed 3,081.00"))
    assert out["conversion"] == "DCE close 3082.00 CNY/MT"


def test_every_publisher_has_an_attribution_line():
    assert set(publishers.PUBLISHER_ATTRIBUTION) == {
        "cme_bulletin", "dce", "cepea", "magyp", "usda_ams", "ecb", "bcb_ptax", "cfets", "sarb", "fbil", "jse_mtm",
    }
    assert all(line.strip() for line in publishers.PUBLISHER_ATTRIBUTION.values())


def test_an_unknown_publisher_is_refused_rather_than_guessed():
    with pytest.raises(record.RecordError, match="refusing to guess"):
        record.committed(replace(BASE, publisher="somebody"))


@pytest.mark.parametrize("change, why", [
    ({"result": "fine"}, "result"),
    ({"event_class": "revision"}, "event_class"),
    ({"result": "metadata fail", "material": False}, "material at any delta"),
    ({"result": "pass", "material": True, "disposition": None}, "not material"),
    ({"result": "not checked", "explanation": None, "disposition": None, "material": None}, "reason"),
    ({"verifier": "claude"}, "verifier"),
    ({"ledger_edition": "2026-12-02"}, "ledger_edition"),
    ({"material": None}, "material"),
    # #807: a typed cause, from the closed list, and only on a number that went unchecked.
    ({"result": "not checked", "material": None, "disposition": None, "cause": "flaky"}, "cause"),
    ({"cause": "source down"}, "cause"),
])
def test_an_invalid_record_is_refused(change, why):
    with pytest.raises(record.RecordError, match=why):
        record.committed(replace(BASE, **change))


def test_a_human_record_names_initials():
    out = record.committed(replace(BASE, verifier="human (PB)"))
    assert out["verifier"] == "human (PB)"


# #807: why a number went unchecked is a typed cause, never read back out of free text.
NOT_CHECKED = replace(BASE, result="not checked", material=None, disposition=None,
                      explanation="source down: HTTP Error 403", cause="source down")


def test_a_not_checked_record_commits_its_cause():
    assert record.committed(NOT_CHECKED)["cause"] == "source down"


def test_a_new_not_checked_record_without_a_cause_is_refused_at_write(tmp_path):
    with pytest.raises(record.RecordError, match="cause"):
        record.write([replace(NOT_CHECKED, cause=None)], tmp_path, "x")
    assert not list(tmp_path.iterdir())


def test_a_record_written_before_causes_existed_still_validates():
    # Records committed before #807 carry no cause key: read back, the cause was never learned.
    row = record.committed(NOT_CHECKED)
    del row["cause"]
    assert record.Record(**row).cause is None
    record.committed(record.Record(**row))


def test_the_source_causes_are_a_named_subset_of_the_causes():
    assert set(record.SOURCE_CAUSES) == {"source down", "source unreadable", "source moved on"}
    assert set(record.SOURCE_CAUSES) < set(record.CAUSES)


def test_a_stale_source_and_a_source_with_no_figure_are_ours_not_the_sources():
    # Owner 2026-12-13 (#807): each is ambiguous with a wrong date or contract on
    # our page, so each turns the census red instead of warning.
    for cause in ("source stale", "source has no figure"):
        assert cause in record.CAUSES and cause not in record.SOURCE_CAUSES


def test_an_explanation_that_opens_with_a_cause_name_must_be_that_cause():
    # Owner 2026-12-13 (#807): the accuracy page shows the explanation; it never
    # names one cause while the record carries another.
    with pytest.raises(record.RecordError, match="opens with 'source unreadable'"):
        record.committed(replace(NOT_CHECKED, explanation="source unreadable: transcript", cause="verifier cannot grade"))
    with pytest.raises(record.RecordError, match="opens with 'page unreadable'"):
        record.committed(replace(BASE, explanation="page unreadable: no figure"))
    assert record.committed(replace(NOT_CHECKED, explanation="verifier cannot grade: transcript",
                                    cause="verifier cannot grade"))["cause"] == "verifier cannot grade"
