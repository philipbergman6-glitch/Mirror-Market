"""The verifier's own transcripts of the AMS issues it has seen (AL7 #646, owner 2026-12-08).

AMS serves reports 3147 and 3511 at one fixed URL each, newest issue only, and
no archive the verifier can reach. An edition that shows yesterday's issue,
censused after AMS posted today's, could otherwise never be graded. So every
issue a check fetches is kept as a **transcript**: the PDF's text lines as this
package's parser reads them, with the PDF's sha256, the URL and the fetch time.
A later census grades the earlier issue from it.

Layout, under a sources root (``verification/sources/`` in CI)::

    usda_ams/<report>/<issue>/<pdf sha256[:16]>.json

``<issue>`` is the report date (3147) or the week's last day (3511). One file
per distinct PDF, written once and never rewritten: a corrected or final issue
is a new file beside the first. A transcript that cannot be read is refused,
never skipped (invariant 1).
"""

from __future__ import annotations

import hashlib
import json
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path

PUBLISHER_DIR = "usda_ams"
REPORTS = ("3147", "3511")
_FIELDS = ("publisher", "report", "issue", "url", "fetched_at", "pdf_sha256", "pdf_bytes", "lines")


class TranscriptError(ValueError):
    """A transcript on disk that is not one this module wrote."""


@dataclass(frozen=True)
class Sources:
    """Where transcripts are read from (committed, then this run's), and where new ones go."""

    read: tuple[Path, ...]
    write: Path | None


@dataclass(frozen=True)
class Transcript:
    report: str
    issue: str
    url: str
    fetched_at: datetime
    pdf_sha256: str
    lines: tuple[str, ...]
    path: str   # relative to its sources root: what a record cites

    def cite(self) -> str:
        stamp = self.fetched_at.isoformat(timespec="minutes").replace("+00:00", "Z")
        return (f"read from the verifier's transcript of the PDF fetched {stamp} "
                f"(sha256 {self.pdf_sha256[:16]}…, sources/{self.path})")


def _relative(report: str, issue: str, sha256: str) -> str:
    if report not in REPORTS:
        raise ValueError(f"no transcripts are kept for report {report!r}")
    return f"{PUBLISHER_DIR}/{report}/{issue}/{sha256[:16]}.json"


def save(sources: Sources | None, report: str, issue: str, *, document: bytes, lines: Sequence[str],
         url: str, fetched_at: datetime) -> Path | None:
    """Keep the transcript of one fetched issue, unless any sources root already holds it."""
    if sources is None or sources.write is None:
        return None
    sha256 = hashlib.sha256(document).hexdigest()
    relative = _relative(report, issue, sha256)
    if any((root / relative).is_file() for root in (*sources.read, sources.write)):
        return None
    target = sources.write / relative
    target.parent.mkdir(parents=True, exist_ok=True)
    body = {
        "publisher": PUBLISHER_DIR, "report": report, "issue": issue, "url": url,
        "fetched_at": fetched_at.astimezone(timezone.utc).isoformat(timespec="seconds").replace("+00:00", "Z"),
        "pdf_sha256": sha256, "pdf_bytes": len(document), "lines": list(lines),
    }
    with target.open("x", encoding="utf-8") as handle:
        json.dump(body, handle, ensure_ascii=False, indent=0)
        handle.write("\n")
    return target


def _read(path: Path, root: Path, report: str, issue: str) -> Transcript:
    try:
        body = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise TranscriptError(f"transcript {path} could not be read: {exc}") from exc
    if not isinstance(body, dict) or sorted(body) != sorted(_FIELDS):
        raise TranscriptError(f"transcript {path} carries fields {sorted(body) if isinstance(body, dict) else body!r}")
    lines = body["lines"]
    if (body["publisher"], body["report"], body["issue"]) != (PUBLISHER_DIR, report, issue):
        raise TranscriptError(f"transcript {path} says it is {body['publisher']} {body['report']} of "
                              f"{body['issue']}, filed as {report} of {issue}")
    if not isinstance(lines, list) or not lines or not all(isinstance(line, str) for line in lines):
        raise TranscriptError(f"transcript {path} carries no text lines")
    sha256 = str(body["pdf_sha256"])
    if path.name != f"{sha256[:16]}.json":
        raise TranscriptError(f"transcript {path} is filed under another PDF's hash ({sha256[:16]})")
    try:
        fetched_at = datetime.fromisoformat(str(body["fetched_at"]).replace("Z", "+00:00"))
    except ValueError as exc:
        raise TranscriptError(f"transcript {path} has no readable fetch time: {exc}") from exc
    if fetched_at.tzinfo is None:
        raise TranscriptError(f"transcript {path} states its fetch time without a zone")
    return Transcript(report=report, issue=issue, url=str(body["url"]), fetched_at=fetched_at,
                      pdf_sha256=sha256, lines=tuple(lines), path=path.relative_to(root).as_posix())


def issue(sources: Sources | None, report: str, issue_key: str) -> list[Transcript]:
    """Every transcript of one issue, oldest fetch first (one per distinct PDF)."""
    if sources is None:
        return []
    found: dict[str, Transcript] = {}
    for root in sources.read:
        folder = root / PUBLISHER_DIR / report / issue_key
        if not folder.is_dir():
            continue
        for path in sorted(folder.glob("*.json")):
            transcript = _read(path, root, report, issue_key)
            found.setdefault(transcript.pdf_sha256, transcript)
    return sorted(found.values(), key=lambda t: t.fetched_at)
