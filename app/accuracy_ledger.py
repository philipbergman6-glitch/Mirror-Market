"""The public accuracy ledger (``accuracy.html``, AL2 #641, spec #639).

The page's **only input is the committed verification records** under
``verification/records/`` (one JSON line per checked number, written by the
verifier in ``verify/`` or, for the human CME sitting, through a reviewed PR).
It never calls the verifier and never reads the product's database, so the
page and the records cannot drift apart. It reads two things from the
verifier package, both declared there for this page: the record schema and
its validator (``verify.record``) and each verifying publisher's attribution
line (``verify.publishers``). The verifier imports nothing from the product;
that boundary is one-way and stays so.

What the page shows, and the rules it keeps:

* **Verification pills** are their own set (:data:`PILLS`), never the
  propagation ledger's, so one glyph never carries two meanings. Every pill
  this module can emit is in the How to read key.
* **Material and explained are two facts.** A discrepancy's pill is its
  disposition; "material" / "immaterial" is printed beside it as text.
* **Nothing is a pass by absence.** A basket stratum with no record reads
  ``not checked`` with its reason; ``nothing to verify`` is printed as words,
  never as a pill.
* **Every value is shown** with its verifying publisher's attribution (owner
  rule 2026-12-01: licensing never gates data; the records commit every
  value). Where a record holds no value, the cell names why.
* **Edition identity** (spec #639: a weekly ledger edition, with an index of
  passes). A pass is the records sharing one ``verified_at``. Ledger editions
  are only the ``L-YYYY-MM-DD-n`` ids the census stamps on its records
  (``scripts/ci_verify.py``, one per ledger week) or a human sitting names; the
  page never invents one. A pass with no stamp is cited by its pass id
  ``P-<UTC date>-<n>`` (the n-th pass that day), a separate namespace, so a
  stamp landing later can never collide with an id already shown. Each pass's
  and edition's sha256 covers every record up to and including it (see
  :func:`records_sha256`), so neither changes when a later-dated pass lands.
  A pass that lands *back-dated* (a ``verified_at`` before one already shown,
  e.g. a human sitting merged after later census passes) would change them:
  such runs land in order.
* **Staleness**: the regime reads "lapsed" once the newest pass is older than
  ``ACCURACY_LAPSE_CADENCES`` x ``ACCURACY_LEDGER_CADENCE_DAYS``. Old results
  stay visible.
* **Failure-rate bound** per stratum, over *sessions* on a rolling
  ``ACCURACY_BOUND_WINDOW_DAYS``: the one-sided Clopper-Pearson upper bound at
  ``ACCURACY_BOUND_CONFIDENCE``, which is 1 - alpha^(1/n) when no session
  failed. A graded record with no observation date withholds its stratum's
  bound: its session is unknown, and it is never placed on the check's day.
* **Wording**: free text a record carries is printed verbatim unless it would
  make a claim no public page may make (``pricing.policy.scan``, e.g. calling a
  number a settlement); then the cell says the wording is withheld and why.
  Such a record must not be able to block a deploy through the promotion
  contract's language scan.
"""

from __future__ import annotations

import hashlib
import json
import math
from collections import defaultdict
from dataclasses import fields
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from typing import Any
from urllib.parse import quote

import config
from pricing.policy import scan
from verify import cme_sitting, publishers
from verify import record as vrecord

# Basket v1 (spec #639 "Basket v1"): stratum key, the name the verifier's
# tolerance file gives it, and who checks it. tests/test_accuracy_page.py pins
# the names to verify/tolerances.json so the two cannot drift.
BASKET_V1: tuple[tuple[str, str, str], ...] = (
    ("1", "CBOT ZS/ZL/ZM named-contract closes", "a person, weekly, from the CME Daily Bulletin"),
    ("1b", "CBOT ZS only, daily: AMS report 3147 futures price", "script"),
    ("2", "DCE No.2 / meal / oil", "script (headless browser)"),
    ("3", "CEPEA Paraná / Paranaguá", "script"),
    ("3u", "AgRural Paranaguá", "nobody: no independent source exists"),
    ("4", "MAGyP official FOB, one window", "script"),
    ("5", "US Gulf basis + local leg (AMS 3147)", "script"),
    ("6", "FX", "script"),
    ("7", "Board crush (CBOT named) + DCE crush (named months)", "script (recomputed from the displayed legs)"),
    ("8", "One landed origin to destination row", "script (recomputed from the displayed legs)"),
    ("9", "AMS 3511 cash oil / meal", "script"),
    ("10", "SAFEX soybean JSE MTM (ZAR/MT)", "script"),
)
_BASKET_KEYS = tuple(key for key, _, _ in BASKET_V1)

PRE_BUYER_LABEL = (
    "Basket v1 · pre-buyer. The project owner chose these strata before any physical buyer "
    "reviewed them. A buyer session may revise the basket (A12)."
)
EMPTY_REASON = "No verification pass has run yet."
NO_RECORD_REASON = "no record committed yet"
# AL11 #651: stratum 1 is a person's weekly CME read. The ledger knows a week
# had no sitting from the committed records alone: no stratum-1 record that
# read something (each one a person's, verify.record refuses a script's) is
# newer than one ledger cadence. That week reads these words, and is never
# filled in from AMS (1b).
HUMAN_STRATUM = cme_sitting.STRATUM
HUMAN_STEP_NOT_RUN = "not checked (human step not run)"
PUBLICATION_TIME_UNKNOWN = "publication time unknown"

# The verification pill set (spec #639, default V5-Q6; DESIGN.md decision log).
# key -> (label as it renders, one sentence of meaning for the How to read key).
PILLS: dict[str, tuple[str, str]] = {
    "pass": ("pass",
             "The number on the page matched the verifying publisher inside the stratum's stated "
             "tolerance. A pass is never inferred from a missing check."),
    "explained": ("explained",
                  "The number differed from the verifying publisher, and the cause is written down. "
                  "Whether the difference was material is printed beside the pill as a separate fact."),
    "unexplained": ("unexplained",
                    "The number differed from the verifying publisher and nobody has explained why yet. "
                    "Material and unexplained together is what the accuracy gate counts."),
    "unverifiable": ("unverifiable",
                     "No independent source exists to check this number against. It is never counted "
                     "as a pass, and the reason is printed beside it."),
    "not_yet_published": ("not yet published",
                          "The verifying publisher had not posted the date the page shows when the check "
                          "ran. A later run can still resolve it."),
    "not_checked": ("not checked",
                    "No check produced a grade: the source was down, the page could not be read, the "
                    "human step did not run, or no check of this stratum exists yet. The reason is printed."),
}
# Worst first: the pill a stratum row shows is the worst of its current records.
_PILL_ORDER = ("unexplained", "explained", "not_checked", "not_yet_published", "unverifiable", "pass")
_GRADED = ("pass", "discrepancy", "metadata fail")
# Results printed as words, never a pill (DESIGN.md decision log): "nothing to
# verify" is neither a pass nor unverifiable; a Tier 3 recompute whose legs have
# not all verified is not a pass either (AL9 #648, owner rule). Worst first.
WORDS = (vrecord.RECOMPUTED, "nothing to verify")
_DISCREPANT = ("discrepancy", "metadata fail")


# AL13 #653: the label the verify workflow's relay files an unexplained material
# discrepancy under (scripts/ci_accuracy_discrepancy.py), beside backlog:integrity.
DISCREPANCY_LABEL = "accuracy-discrepancy"


def ledger_anchor(page: str, stratum: str, series: str) -> str:
    """The id of a number's newest discrepancy row (section 03). Stable across passes, so a
    withheld block, a briefing signal and the auto-filed issue can all link the same row."""
    digest = hashlib.sha256(f"{page}\n{stratum}\n{series}".encode()).hexdigest()
    return f"d-{digest[:12]}"


def issue_search_url(anchor: str) -> str:
    """The auto-filed issue for a number, found by the anchor its title carries."""
    return f"{config.GITHUB_REPO_URL}/issues?q=" + quote(f'is:issue label:{DISCREPANCY_LABEL} "{anchor}"')


def material_unexplained(row: dict[str, Any]) -> bool:
    return row["result"] in _DISCREPANT and row["material"] is True and row["disposition"] == "unexplained"


def _pill_fields(pill: str | None) -> dict[str, Any]:
    return {"pill": pill, "pill_label": PILLS[pill][0] if pill else None,
            "pill_css": pill_css(pill) if pill else None}


def _window_label(days: int) -> str:
    return f"{days // 7} weeks" if days % 7 == 0 else f"{days} days"


class LedgerRecordError(ValueError):
    """A committed record the ledger cannot read honestly: no result is built on it."""


REFUSED_PREFIX = "ledger refused: "


def pill_css(key: str) -> str:
    if key not in PILLS:
        raise KeyError(f"no verification pill {key!r}")
    return f"vpill vpill-{key.replace('_', '-')}"


def pill_of(row: dict[str, Any]) -> str | None:
    """The pill a record renders, or None for a result in :data:`WORDS` (words, never a pill)."""
    result = row["result"]
    if result == "pass":
        return "pass"
    if result in _DISCREPANT:
        return str(row["disposition"])  # the validator guarantees explained / unexplained
    if result == "unverifiable":
        return "unverifiable"
    if result == "not yet published":
        return "not_yet_published"
    if result == "not checked":
        return "not_checked"
    if result in WORDS:
        return None
    raise LedgerRecordError(f"record result {result!r} has no rendering")


# ---------------------------------------------------------------------------
# Reading the records
# ---------------------------------------------------------------------------
_FIELDS = tuple(f.name for f in fields(vrecord.Record))
# Fields added after records were first committed: a record from before carries
# none of them, and reads them as never learned (``cause``, #807).
_LATER_FIELDS = ("cause",)


def _parse_instant(text: str, where: str, field: str = "verified_at") -> datetime:
    try:
        moment = datetime.fromisoformat(text.replace("Z", "+00:00"))
    except (TypeError, ValueError, AttributeError) as exc:
        raise LedgerRecordError(f"{where}: {field} {text!r} is not an ISO instant") from exc
    if moment.tzinfo is None:
        raise LedgerRecordError(f"{where}: {field} {text!r} carries no time zone")
    return moment.astimezone(timezone.utc)


def load_records(directory: Path) -> list[dict[str, Any]]:
    """Every committed record under ``directory``, validated by the verifier's own schema.

    A missing directory is a setup error, not an empty ledger: the empty state
    must mean "no pass has run", never "we looked in the wrong place".
    """
    if not directory.is_dir():
        raise LedgerRecordError(f"{directory} is not a directory: no verification records to read")
    rows: list[dict[str, Any]] = []
    for path in sorted(directory.rglob("*.jsonl")):
        for number, line in enumerate(path.read_text(encoding="utf-8").splitlines(), start=1):
            if not line.strip():
                continue
            where = f"{path.relative_to(directory).as_posix()}:{number}"
            try:
                row = json.loads(line)
            except json.JSONDecodeError as exc:
                raise LedgerRecordError(f"{where}: not JSON ({exc})") from exc
            if not isinstance(row, dict) or set(row) not in (set(_FIELDS), set(_FIELDS) - set(_LATER_FIELDS)):
                missing = sorted(set(_FIELDS) - set(row)) if isinstance(row, dict) else list(_FIELDS)
                extra = sorted(set(row) - set(_FIELDS)) if isinstance(row, dict) else []
                raise LedgerRecordError(f"{where}: not a verification record (missing {missing}, unknown {extra})")
            try:
                vrecord.committed(vrecord.Record(**row))
            except vrecord.RecordError as exc:
                raise LedgerRecordError(f"{where}: {exc}") from exc
            _parse_instant(row["verified_at"], where)
            rows.append(row)
    return rows


def canonical_line(row: dict[str, Any]) -> str:
    return json.dumps(row, sort_keys=True, ensure_ascii=False, separators=(",", ":"))


def records_sha256(rows: list[dict[str, Any]]) -> str:
    """sha256 over the records, one canonical JSON line each (keys sorted, no spaces),
    ordered by ``verified_at`` then by the line itself, each line ending in a newline."""
    lines = sorted((row["verified_at"], canonical_line(row)) for row in rows)
    return hashlib.sha256("".join(line + "\n" for _, line in lines).encode("utf-8")).hexdigest()


# ---------------------------------------------------------------------------
# Editions
# ---------------------------------------------------------------------------
def _passes(rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Every pass, oldest first: its id, the edition it stamps (if any), and the sha256 up to it."""
    grouped: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for row in rows:
        grouped[row["verified_at"]].append(row)
    ordered = sorted(grouped.items(), key=lambda item: _parse_instant(item[0], "pass"))
    nth_today: dict[str, int] = defaultdict(int)
    passes = []
    for at, members in ordered:
        stated = {row["ledger_edition"] for row in members}
        if len(stated) > 1:
            raise LedgerRecordError(
                f"the pass at {at} mixes ledger editions {sorted(map(str, stated))}: one pass, one edition"
            )
        moment = _parse_instant(at, "pass")
        day = moment.date().isoformat()
        nth_today[day] += 1
        upto = [row for row in rows if _parse_instant(row["verified_at"], "pass") <= moment]
        passes.append({
            "key": at, "id": f"P-{day}-{nth_today[day]}", "edition": members[0]["ledger_edition"],
            "closed_at": moment, "closed": _instant_label(moment), "records": len(members),
            "sha256": records_sha256(upto),
        })
    return passes


def _stamped_editions(passes: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """The ledger editions the records name, oldest first; one closes at its last pass."""
    by_id: dict[str, dict[str, Any]] = {}
    for each in passes:
        if each["edition"] is not None:
            by_id[each["edition"]] = {"id": each["edition"], "closed": each["closed"],
                                      "closed_at": each["closed_at"], "sha256": each["sha256"],
                                      "pass": each["id"]}
    return sorted(by_id.values(), key=lambda e: e["closed_at"])


# ---------------------------------------------------------------------------
# Small formatters
# ---------------------------------------------------------------------------
def _instant_label(moment: datetime) -> str:
    return moment.strftime("%d %b %Y %H:%M UTC").lstrip("0")


def _date_label(day: date) -> str:
    return day.strftime("%d %b %Y").lstrip("0")


def _window_day(row: dict[str, Any]) -> date:
    """The day that places a record in the counting window.

    The session it observed when the record states one; otherwise (a source
    that was down, a page that could not be read) the day the check ran. Only
    the counts use the fallback: a graded record with no observation date has
    no session, and the bound is withheld rather than guessed (see
    ``_stratum_row``).
    """
    if row["observation_date"]:
        return date.fromisoformat(row["observation_date"])
    return _parse_instant(row["verified_at"], "record").date()


def _say(text: Any) -> dict[str, Any] | None:
    """Record text, printed verbatim, or withheld with its reason when a public page may not say it."""
    if text is None:
        return None
    text = str(text)
    violations = scan(text, surface="accuracy.html")
    if violations:
        return {"text": None, "withheld": (
            f"wording withheld: the record's text makes a {violations[0].kind.value} claim no public "
            "page may make; the committed record holds it verbatim"
        )}
    return {"text": text, "withheld": None}


def _number(value: Any, digits: int = 4) -> str | None:
    if value is None:
        return None
    if isinstance(value, bool):
        raise LedgerRecordError(f"a boolean {value!r} where a number was expected")
    return f"{value:,.{digits}f}".rstrip("0").rstrip(".") if isinstance(value, float) else f"{value:,}"


def _delta_usd(value: Any) -> str | None:
    if value is None:
        return None
    if isinstance(value, bool):
        raise LedgerRecordError(f"a boolean {value!r} where a USD/MT delta was expected")
    return f"{value:+,.2f}"


def failure_rate_bound(failures: int, sessions: int, confidence: float) -> float | None:
    """One-sided Clopper-Pearson upper bound on the failure rate (1 - alpha^(1/n) at zero failures)."""
    if sessions <= 0:
        return None
    if not 0 <= failures <= sessions:
        raise ValueError(f"{failures} failures in {sessions} sessions")
    alpha = 1.0 - confidence
    if failures == sessions:
        return 1.0
    if failures == 0:
        return 1.0 - alpha ** (1.0 / sessions)

    def cdf(p: float) -> float:
        return sum(math.comb(sessions, i) * p ** i * (1 - p) ** (sessions - i) for i in range(failures + 1))

    low, high = failures / sessions, 1.0
    for _ in range(100):  # cdf falls as p rises; find p where it equals alpha
        mid = (low + high) / 2
        if cdf(mid) > alpha:
            low = mid
        else:
            high = mid
    return high


def _bound_text(failures: int, sessions: int, confidence: float, *, window: str, undated: int = 0) -> str:
    if undated:
        noun = "record carries" if undated == 1 else "records carry"
        return (f"bound withheld: {undated} graded {noun} no observation date, so the session "
                "is unknown")
    bound = failure_rate_bound(failures, sessions, confidence)
    if bound is None:
        return f"no graded session in {window}: no bound"
    # Rounded up, never down: "under" must stay true at the printed precision.
    pct = math.ceil(bound * 1000 - 1e-9) / 10
    noun = "session" if sessions == 1 else "sessions"
    fail_noun = "failure" if failures == 1 else "failures"
    return f"{failures} {fail_noun} in {sessions} {noun}, so under {pct:.1f} % at {confidence * 100:.0f} %"


# ---------------------------------------------------------------------------
# Rows
# ---------------------------------------------------------------------------
def _page_link(page: str | None, known_pages: frozenset[str]) -> dict[str, Any] | None:
    if not page:
        return None
    return {"page": page, "href": page if page in known_pages else None}


def _value_cell(value: Any, unit: Any) -> dict[str, Any]:
    shown = value if isinstance(value, str) else _number(value, 8)
    if shown is None:
        return {"text": None, "why": "no value: nothing was read for this check"}
    return {"text": f"{shown} {unit}".strip() if unit else shown, "why": None}


def _sample(row: dict[str, Any], pass_of: dict[str, dict[str, Any]],
            known_pages: frozenset[str]) -> dict[str, Any]:
    pill = pill_of(row)
    publisher = row["publisher"]
    vintage = row["source_vintage"]
    material = row["material"]
    return {
        "pass_id": pass_of[row["verified_at"]]["id"],
        "ledger_edition": pass_of[row["verified_at"]]["edition"],
        "stratum": row["stratum"],
        "series": row["series"],
        "page": _page_link(row["page"], known_pages),
        "page_sha256": row["page_sha256"],
        "site_edition": row["site_edition"],
        "displayed": _value_cell(row["displayed_value"], row["displayed_unit"]),
        "observation_date": row["observation_date"],
        "contract_or_window": _say(row["contract_or_window"]),
        "fx_date": row["fx_date"],
        "event_class": row["event_class"],
        "tier": row["tier"],
        "kind": row["kind"],
        "source_identity": _say(row["source_identity"]),
        "source_url": row["source_url"],
        "source_vintage": _say(vintage if vintage else PUBLICATION_TIME_UNKNOWN),
        "transport": row["transport"],
        "source": _value_cell(row["source_value"], row["source_unit"]),
        "attribution": publishers.attribution(publisher) if publisher else None,
        "conversion": _say(row["conversion"]),
        "delta_native": _number(row["delta_native"], 10),
        "delta_usd_mt": _delta_usd(row["delta_usd_mt"]),
        "tolerance": _say(row["tolerance"]),
        "threshold": _number(row["threshold"], 2),
        "band": _say(row["band"]),
        "tolerance_version": row["tolerance_version"],
        "result": row["result"],
        **_pill_fields(pill),
        "words": row["result"] if pill is None else None,
        "material": None if material is None else ("material" if material else "immaterial"),
        "explanation": _say(row["explanation"]),
        "owner": row["owner"],
        "issue": row["issue"],
        "verifier": row["verifier"],
        "verified_at": _instant_label(_parse_instant(row["verified_at"], "record")),
    }


def _discrepancy_rows(rows: list[dict[str, Any]], pass_of: dict[str, dict[str, Any]],
                      known_pages: frozenset[str]) -> list[dict[str, Any]]:
    """Section 03's rows, newest first. A number's newest row carries its anchor; an unexplained
    material row with no issue named on the record links the issue the verify workflow filed."""
    out, anchored = [], set()
    for row in rows:
        key = (row["page"], row["stratum"], row["series"])
        sample = _sample(row, pass_of, known_pages)
        sample["anchor"] = None if key in anchored else ledger_anchor(*key)
        anchored.add(key)
        sample["issue_search"] = (issue_search_url(ledger_anchor(*key))
                                  if material_unexplained(row) and not row["issue"] else None)
        out.append(sample)
    return out


def _current(rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """The newest result for each checked series on each page.

    Newest pass first, then newest site edition: one census pass can check
    several published editions (the run that catches up after a gap), and the
    reader's question is about the latest of them, not their sum.
    """
    def recency(row: dict[str, Any]) -> tuple[datetime, datetime]:
        site = row["site_edition"]
        return (_parse_instant(row["verified_at"], "record"),
                _parse_instant(site, "record", "site_edition") if site else datetime.min.replace(tzinfo=timezone.utc))

    newest: dict[tuple, tuple[datetime, datetime]] = {}
    for row in rows:
        key = (row["page"], row["stratum"], row["series"])
        newest[key] = max(newest.get(key, recency(row)), recency(row))
    return [row for row in rows if recency(row) == newest[(row["page"], row["stratum"], row["series"])]]


# The ledger's words for each event class (singular, plural), in the record vocabulary's order.
EVENT_WORDS = {
    "contract_roll": ("contract roll", "contract rolls"),
    "window_change": ("window change", "window changes"),
    "fx_boundary": ("FX boundary", "FX boundaries"),
    "pre_final_capture": ("pre-final capture", "pre-final captures"),
    "provider_revision": ("provider revision", "provider revisions"),
}
if set(EVENT_WORDS) | {"ordinary"} != set(vrecord.EVENT_CLASSES):
    raise RuntimeError("EVENT_WORDS no longer names every event class of verify/record.py")


def _stratum_row(key: str, name: str, who: str, rows: list[dict[str, Any]], current: list[dict[str, Any]],
                 *, window_start: date, today: date, confidence: float, window: str) -> dict[str, Any]:
    base = {"stratum": key, "name": name, "who": who}
    if not rows:
        return base | _pill_fields("not_checked") | {"words": None, "reason": NO_RECORD_REASON,
                       "tier": None, "kind": None, "attribution": None, "counts": None, "event_classes": None,
                       "tolerance": None,
                       "threshold": None, "last_checked": None, "bound": None}

    newest = max(rows, key=lambda r: _parse_instant(r["verified_at"], "record"))
    graded = [r for r in rows if r["result"] in _GRADED]
    newest_graded = max(graded, key=lambda r: _parse_instant(r["verified_at"], "record")) if graded else None
    pills = {pill_of(r) for r in current} - {None}
    pill = next((p for p in _PILL_ORDER if p in pills), None)
    reasons = sorted({r["explanation"] for r in current
                      if (pill_of(r) == pill or r["result"] in WORDS) and r["explanation"]}) if pill else []

    in_window = [r for r in rows if window_start <= _window_day(r) <= today]
    counts = {
        "pass": sum(r["result"] == "pass" for r in in_window),
        "immaterial": sum(r["result"] in _DISCREPANT and r["material"] is False for r in in_window),
        "material_explained": sum(r["result"] in _DISCREPANT and r["material"] is True
                                  and r["disposition"] == "explained" for r in in_window),
        "material_unexplained": sum(material_unexplained(r) for r in in_window),
        "unverifiable": sum(r["result"] == "unverifiable" for r in in_window),
        "not_yet_published": sum(r["result"] == "not yet published" for r in in_window),
        "not_checked": sum(r["result"] == "not checked" for r in in_window),
        "nothing_to_verify": sum(r["result"] == "nothing to verify" for r in in_window),
        "recomputed": sum(r["result"] == vrecord.RECOMPUTED for r in in_window),
    }
    sessions: dict[date, bool] = {}
    undated = 0
    for r in in_window:
        if r["result"] not in _GRADED:
            continue
        if not r["observation_date"]:
            undated += 1
            continue
        day = date.fromisoformat(r["observation_date"])
        sessions[day] = sessions.get(day, False) or bool(r["material"])
    publisher = newest["publisher"]
    # Words beside the pill: a pass pill from one crush never hides another
    # crush that was only recomputed.
    words = [w for w in WORDS if any(r["result"] == w for r in current)]
    return base | _pill_fields(pill) | {
        "words": " · ".join(words) if words else None,
        "reason": _say("; ".join(reasons) if reasons else (
            "; ".join(sorted({r["explanation"] for r in current if r["explanation"]})) if not pill else None)),
        "tier": newest["tier"],
        "kind": newest["kind"],
        "attribution": publishers.attribution(publisher) if publisher else None,
        "counts": counts,
        # AL12 #652: the same window's records by event class, in plain words
        # (owner 2026-12-09); ordinary records are not events and are not counted.
        "event_classes": [{"label": plural if n > 1 else singular, "count": n}
                          for event, (singular, plural) in EVENT_WORDS.items()
                          if (n := sum(r["event_class"] == event for r in in_window))],
        "tolerance": _say(newest_graded["tolerance"]) if newest_graded else None,
        "threshold": _number(newest_graded["threshold"], 2) if newest_graded else None,
        "last_checked": _instant_label(_parse_instant(newest["verified_at"], "record")),
        "bound": _bound_text(sum(sessions.values()), len(sessions), confidence, window=window,
                             undated=undated),
    }


def _human_step(row: dict[str, Any], rows: list[dict[str, Any]], now: datetime) -> dict[str, Any]:
    """Stratum 1 reads "not checked (human step not run)" when no sitting falls inside the last cadence.

    The last sitting's results stay in the counts, samples and bound; only the
    row's pill and reason say that this week nobody read the bulletin.
    """
    # A sitting that read nothing (every contract skipped, or the page could
    # not be read) is not the human step having run.
    sat = [r for r in rows if r["result"] != "not checked"]
    if not sat:
        return row | _pill_fields("not_checked") | {"reason": _say(HUMAN_STEP_NOT_RUN)}
    last = max(_parse_instant(r["verified_at"], "record") for r in sat)
    if now - last <= timedelta(days=config.ACCURACY_LEDGER_CADENCE_DAYS):
        return row
    days = (now.date() - last.date()).days
    return row | _pill_fields("not_checked") | {"words": None, "reason": _say(
        f"{HUMAN_STEP_NOT_RUN}: no CME sitting since {_instant_label(last)} ({days} days ago)")}


# ---------------------------------------------------------------------------
# The ledger
# ---------------------------------------------------------------------------
def build_ledger(
    rows: list[dict[str, Any]], *, now: datetime, known_pages: frozenset[str] = frozenset(),
) -> dict[str, Any]:
    """The page's view, in the block envelope ``{state, reason, data}``.

    ``state`` is ``empty`` before any pass (reason "No verification pass has run
    yet.") and ``ok`` otherwise. ``known_pages`` are the site's page paths: a
    record's page is linked only when the edition still publishes it.
    """
    if now.tzinfo is None:
        raise ValueError("now must be timezone-aware")
    now = now.astimezone(timezone.utc)
    today = now.date()
    window_start = today - timedelta(days=config.ACCURACY_BOUND_WINDOW_DAYS - 1)
    confidence = config.ACCURACY_BOUND_CONFIDENCE
    window = _window_label(config.ACCURACY_BOUND_WINDOW_DAYS)
    unknown = sorted({row["stratum"] for row in rows} - set(_BASKET_KEYS))
    if unknown:
        raise LedgerRecordError(f"records name strata {unknown} that basket v1 does not list")

    current = _current(rows)
    by_stratum: dict[str, list[dict[str, Any]]] = defaultdict(list)
    current_by_stratum: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for row in rows:
        by_stratum[row["stratum"]].append(row)
    for row in current:
        current_by_stratum[row["stratum"]].append(row)
    strata = [
        _stratum_row(key, name, who, by_stratum[key], current_by_stratum[key],
                     window_start=window_start, today=today, confidence=confidence, window=window)
        for key, name, who in BASKET_V1
    ]
    strata = [_human_step(row, by_stratum[HUMAN_STRATUM], now) if row["stratum"] == HUMAN_STRATUM else row
              for row in strata]
    data: dict[str, Any] = {
        "pre_buyer": PRE_BUYER_LABEL,
        "strata": strata,
        "basket": [{"stratum": k, "name": n, "who": w} for k, n, w in BASKET_V1],
        "window_start": _date_label(window_start),
        "window": window,
        "confidence": f"{confidence * 100:g} %",
        "alpha": f"{round(1 - confidence, 6):g}",
        "cadence_days": config.ACCURACY_LEDGER_CADENCE_DAYS,
        "lapse_days": config.ACCURACY_LEDGER_CADENCE_DAYS * config.ACCURACY_LAPSE_CADENCES,
    }
    if not rows:
        return {"state": "empty", "reason": EMPTY_REASON, "data": data | {
            "edition": None, "editions": [], "latest_pass": None, "passes": [], "summary": None, "lapsed": None,
            "discrepancies": [], "samples": [], "tolerance_versions": [],
        }}

    passes = _passes(rows)
    pass_of = {each["key"]: each for each in passes}
    editions = _stamped_editions(passes)

    last_pass = max(_parse_instant(row["verified_at"], "record") for row in rows)
    age_days = (today - last_pass.date()).days
    lapsed = None
    if now - last_pass > timedelta(days=data["lapse_days"]):
        lapsed = (f"Regime lapsed: last pass {_date_label(last_pass.date())}, {age_days} days ago. "
                  "The results below describe that pass, not today's edition.")

    pill_counts = {key: 0 for key in PILLS}
    word_counts = {word: 0 for word in WORDS}
    for row in current:
        pill = pill_of(row)
        if pill is None:
            word_counts[row["result"]] += 1
        else:
            pill_counts[pill] += 1
    unexplained_material = sum(material_unexplained(row) for row in current)
    checked_editions = sorted({row["site_edition"] for row in current if row["site_edition"]})

    discrepancies = [
        row for row in rows
        if row["result"] in _DISCREPANT and (
            window_start <= _window_day(row) <= today or material_unexplained(row))
    ]
    discrepancies.sort(key=lambda r: (_parse_instant(r["verified_at"], "record"), r["stratum"], r["series"]),
                       reverse=True)
    samples = sorted(current, key=lambda r: (_BASKET_KEYS.index(r["stratum"]), r["series"], r["page"],
                                             str(r["displayed_unit"])))

    versions: dict[str, dict[str, Any]] = {}
    for row in rows:
        moment = _parse_instant(row["verified_at"], "record")
        entry = versions.setdefault(row["tolerance_version"], {
            "version": row["tolerance_version"], "first": moment, "last": moment, "records": 0})
        entry["first"] = min(entry["first"], moment)
        entry["last"] = max(entry["last"], moment)
        entry["records"] += 1
    tolerance_versions = [
        {"version": v["version"], "first": _instant_label(v["first"]), "last": _instant_label(v["last"]),
         "records": v["records"]}
        for v in sorted(versions.values(), key=lambda v: v["first"])
    ]

    public = ("id", "edition", "closed", "records", "sha256")
    data |= {
        "edition": {k: editions[-1][k] for k in ("id", "closed", "sha256", "pass")} if editions else None,
        "editions": [{k: e[k] for k in ("id", "closed", "sha256", "pass")} for e in reversed(editions)],
        "latest_pass": {k: passes[-1][k] for k in public},
        "passes": [{k: each[k] for k in public} for each in reversed(passes)],
        "summary": {
            "last_pass": _instant_label(last_pass),
            "last_pass_date": _date_label(last_pass.date()),
            "age_days": age_days,
            "checked_editions": checked_editions,
            "numbers": len(current),
            "pills": [{"key": k, "label": PILLS[k][0], "css": pill_css(k), "count": pill_counts[k]}
                      for k in PILLS],
            "nothing_to_verify": word_counts["nothing to verify"],
            "words": [{"label": w, "count": n} for w, n in word_counts.items() if n],
            "unexplained_material": unexplained_material,
        },
        "lapsed": lapsed,
        "discrepancies": _discrepancy_rows(discrepancies, pass_of, known_pages),
        "samples": [_sample(r, pass_of, known_pages) for r in samples],
        "tolerance_versions": tolerance_versions,
    }
    return {"state": "ok", "reason": None, "data": data}


def ledger_from(directory: Path, *, now: datetime, known_pages: frozenset[str] = frozenset()) -> dict[str, Any]:
    """The page's ledger, or the labelled ``refused`` state when the records cannot be read.

    Owner 2026-12-08: a record the ledger cannot read refuses the *ledger*, not
    the deploy. The envelope's reason is ``"ledger refused: <why>"``; no
    result is shown from those records, and the caller must make the refusal
    loud (``scripts/generate_site._render_accuracy`` logs it and annotates the
    CI run). The empty state stays reserved for "no pass has run".
    """
    try:
        return build_ledger(load_records(directory), now=now, known_pages=known_pages)
    except LedgerRecordError as exc:
        empty = build_ledger([], now=now)["data"]
        return {"state": "refused", "reason": f"{REFUSED_PREFIX}{exc}", "data": empty}


def pointer(ledger: dict[str, Any]) -> dict[str, Any]:
    """The one line headline section 12 "About the Data" carries."""
    if ledger["state"] == "refused":
        return {"text": f"Accuracy ledger: {ledger['reason']}", "lapsed": False}
    if ledger["state"] == "empty":
        return {"text": f"Accuracy ledger: {EMPTY_REASON[0].lower()}{EMPTY_REASON[1:]}", "lapsed": False}
    summary = ledger["data"]["summary"]
    n = summary["unexplained_material"]
    return {
        "text": f"Accuracy ledger: last pass {summary['last_pass_date']}, {n} unexplained material",
        "lapsed": ledger["data"]["lapsed"] is not None,
    }


def how_to_read_entries() -> list[dict[str, str]]:
    """The verification pills as the How to read key renders them."""
    return [{"key": f"verify:{key}", "label": label, "meaning": meaning, "css": pill_css(key)}
            for key, (label, meaning) in PILLS.items()]


def headline_pointer(directory: Path, *, now: datetime) -> dict[str, Any]:
    """The headline's section 12 line, read from the same records the page reads.

    Unreadable records do not fail the headline: the line carries the same
    "ledger refused: <why>" the page shows.
    """
    return pointer(ledger_from(directory, now=now))
