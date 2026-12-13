"""The verification record: one schema, two uses (spec #639, default V5-Q3).

It is the verifier's output and the ledger page's only input, so the two
cannot drift apart. Fields are the spec's list, in its order, plus
``publisher`` (the key the page's attribution line reads) and ``cause`` (why
a number went ``not checked``, typed, #807).

``None`` means "not learned / does not apply" and is written as JSON ``null``:
a pass has no disposition, a ``not checked`` record has no delta. A blank is
never a zero.
"""

from __future__ import annotations

import json
import re
from dataclasses import asdict, dataclass
from pathlib import Path
from typing import Any

from verify import publishers

# AL9 #648 (owner rule): a Tier 3 recompute that passes while a leg's own
# record has not verified is not "verified"; it reads these words instead.
RECOMPUTED = "recomputed; legs not yet verified"
RESULTS = (
    "pass", "discrepancy", "metadata fail", "unverifiable", "not yet published", "not checked", "nothing to verify",
    RECOMPUTED,
)
EVENT_CLASSES = ("ordinary", "contract_roll", "window_change", "fx_boundary", "pre_final_capture", "provider_revision")
KINDS = ("exact", "band", "recompute")
TRANSPORTS = ("same document, independent parser", "independent document")
DISPOSITIONS = ("explained", "unexplained")
# #807: why a number went ``not checked``, typed so nothing reads it back out of
# the free-text explanation. The source's side: the publisher was down,
# answered with nothing the verifier could read, or now serves only a newer
# issue and no transcript of the shown one was kept. Those are the publisher's
# outage: the census warns and the dead-check relay (AL15 #771) escalates.
# Every other cause turns the census red. Owner 2026-12-13: ``source stale``
# (the source still ends before a print that was due) and ``source has no
# figure`` (it answered, legibly, with no figure for the date or contract the
# page shows) are red too: each reads the same as a wrong date or contract on
# our page, and only a person can tell them apart.
SOURCE_CAUSES = ("source down", "source unreadable", "source moved on")
CAUSES = (*SOURCE_CAUSES, "source stale", "source has no figure", "page unreadable", "verifier cannot grade",
          "verifier crashed", "edition unavailable", "human step not run")
_LEDGER_EDITION = re.compile(r"^L-\d{4}-\d{2}-\d{2}-\d+$")
_VERIFIER = re.compile(r"^(verify/[\w/]+\.py@[0-9a-f]{7,40}(\+dirty|\+tree-unchecked)?|human \([A-Z]{2,4}\))$")


class RecordError(ValueError):
    """A record that would be wrong."""


@dataclass(frozen=True)
class Record:
    ledger_edition: str | None
    site_edition: str | None
    page: str
    page_sha256: str | None
    stratum: str
    series: str
    displayed_value: str | None
    displayed_unit: str | None
    observation_date: str | None
    contract_or_window: str | None
    fx_date: str | None
    event_class: str
    tier: str
    kind: str | None
    source_identity: str
    source_url: str | None
    source_vintage: str | None
    transport: str | None
    source_value: float | None
    source_unit: str | None
    conversion: str | None
    delta_native: float | None
    delta_usd_mt: float | None
    tolerance: str | None
    threshold: float | None
    band: str | None
    tolerance_version: str
    result: str
    material: bool | None
    disposition: str | None
    explanation: str | None
    owner: str | None
    issue: str | None
    verifier: str
    verified_at: str
    publisher: str | None
    # #807: one of CAUSES on a ``not checked`` record, else None. None on a
    # ``not checked`` record means one committed before causes existed: never learned.
    cause: str | None = None


def _validate(record: Record) -> None:
    def require(ok: bool, why: str) -> None:
        if not ok:
            raise RecordError(f"{record.series} on {record.page}: {why}")

    require(record.result in RESULTS, f"result {record.result!r} is not one of {RESULTS}")
    require(record.event_class in EVENT_CLASSES, f"event_class {record.event_class!r} is not one of {EVENT_CLASSES}")
    require(record.kind is None or record.kind in KINDS, f"kind {record.kind!r} is not one of {KINDS}")
    require(record.transport is None or record.transport in TRANSPORTS, f"transport {record.transport!r}")
    require(record.disposition is None or record.disposition in DISPOSITIONS, f"disposition {record.disposition!r}")
    require(record.ledger_edition is None or bool(_LEDGER_EDITION.match(record.ledger_edition)),
            f"ledger_edition {record.ledger_edition!r} is not L-YYYY-MM-DD-n")
    require(bool(_VERIFIER.match(record.verifier)), f"verifier {record.verifier!r} is not <script>@<sha> or human (XX)")
    require(bool(record.tolerance_version), "no tolerance_version")
    require(record.publisher is None or record.publisher in publishers.PUBLISHER_ATTRIBUTION,
            f"no attribution recorded for verifying publisher {record.publisher!r}: refusing to guess")
    if record.stratum == "1":
        # AL11 #651: stratum 1 is the weekly human CME read; a script never
        # fills it, so a week with no sitting stays "not checked".
        require(record.verifier.startswith("human ("), "a stratum-1 record is a person's CME read (human (XX))")
    if record.result in ("discrepancy", "metadata fail"):
        require(record.material is not None, "a discrepancy must say whether it is material")
        require(record.disposition is not None, "a discrepancy must say explained or unexplained")
    require(record.cause is None or record.cause in CAUSES, f"cause {record.cause!r} is not one of {CAUSES}")
    require(record.cause is None or record.result == "not checked",
            f"a {record.result!r} record has no cause; only a number not checked does")
    # Owner 2026-12-13 (#807): the accuracy page shows the explanation, so one
    # that opens with a cause's name names the record's own cause. A record
    # committed before causes existed (not checked, no cause) is exempt; a new
    # one cannot be written without its cause.
    opens = next((c for c in CAUSES if (record.explanation or "").startswith(c)), None)
    require(opens is None or opens == record.cause or (record.cause is None and record.result == "not checked"),
            f"the explanation opens with {opens!r} but the record's cause is {record.cause!r}")
    if record.result == "metadata fail":
        require(record.material is True, "a metadata fail is material at any delta")
    if record.result in ("pass", RECOMPUTED):
        require(record.material is False, f"a {record.result!r} record is not material")
    if record.result in ("not checked", "unverifiable", "not yet published", "nothing to verify", RECOMPUTED):
        require(bool(record.explanation), f"a {record.result!r} record must carry its reason")
    if record.disposition == "unexplained":
        require(record.explanation is not None, "an unexplained record still says what was found")


def committed(record: Record) -> dict[str, Any]:
    """The record as written to the public repo: every field, nothing withheld."""
    _validate(record)
    return asdict(record)


def write(records: list[Record], directory: Path, name: str) -> Path:
    """Append-only: one new JSONL file per run, never an existing one rewritten."""
    if not records:
        raise RecordError("no records to write")
    for each in records:
        if each.result == "not checked" and each.cause is None:
            raise RecordError(f"{each.series} on {each.page}: a new not checked record names its cause, one of "
                              f"{CAUSES} (#807)")
    lines = [json.dumps(committed(record), ensure_ascii=False, sort_keys=False) for record in records]
    directory.mkdir(parents=True, exist_ok=True)
    path = directory / f"{name}.jsonl"
    with path.open("x", encoding="utf-8") as handle:  # "x": an existing record file is never overwritten
        handle.write("\n".join(lines) + "\n")
    return path


def read(path: Path) -> list[dict[str, Any]]:
    return [json.loads(line) for line in path.read_text(encoding="utf-8").splitlines() if line.strip()]
