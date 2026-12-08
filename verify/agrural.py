"""Stratum 3u: the AgRural Paranaguá bid, carried as **unverifiable** (AL5 #644, spec #639).

No publisher of record exists for this number. AgRural is a consultancy, not
a benchmark: its Paranaguá figure is a gross truck-delivered ("sobre rodas")
port bid, not FOB-vessel (B21 #483), and no one else republishes it (V2 #475).
So there is nothing independent to check it against, and the record says so
on every edition instead of leaving a gap, or worse, a pass.

The check reads nothing from the page but its edition stamp and hash, and
fetches nothing: AgRural's site is never contacted by the verifier, because
the fetcher's own source is not an independent check of the fetcher.
"""

from __future__ import annotations

import argparse
import hashlib
import sys
from collections.abc import Sequence
from datetime import datetime, timezone
from pathlib import Path

from bs4 import BeautifulSoup

from verify import identity, page, record, tolerances

SCRIPT = "verify/agrural.py"
STRATUM = "3u"
SERIES = "AgRural Paranaguá"
# Where the bid renders: the origins page's Paranaguá row (the FOB comparison
# B21 corrected). The record links there; it reads no value from it.
DEFAULT_PAGE = "origins.html"
DEFAULT_OUT = Path("verification/records")
REASON = "no publisher of record; a port delivered bid, not FOB (B21 #483)"
SOURCE_IDENTITY = "none: AgRural is the only publisher of this bid, so no independent source exists"


class SetupError(RuntimeError):
    """Nothing can be recorded: the run itself is misconfigured (exit 2, no record)."""


def check(
    edition: Path, page_name: str, *, tolerances_path: Path, now: datetime, ledger_edition: str | None = None,
) -> list[record.Record]:
    """One ``unverifiable`` record for the edition's AgRural Paranaguá bid."""
    try:
        tol = tolerances.load(tolerances_path)
        block = tol.stratum(STRATUM)
    except (OSError, KeyError, tolerances.ToleranceFileError) as exc:
        raise SetupError(f"tolerance file: {exc}") from exc
    if block["kind"] != "unverifiable":
        raise SetupError(f"tolerance file grades stratum {STRATUM} as {block['kind']!r}, not unverifiable")
    try:
        verifier = identity.verifier_identity(SCRIPT)
    except identity.IdentityError as exc:
        raise SetupError(str(exc)) from exc

    site_edition: str | None = None
    sha256: str | None = None
    explanation = REASON
    path = edition / page_name
    if path.is_file():
        html = path.read_bytes()
        sha256 = hashlib.sha256(html).hexdigest()
        try:
            site_edition = page.site_edition(BeautifulSoup(html.decode("utf-8"), "html.parser"))
        except (page.PageReadError, UnicodeDecodeError) as exc:
            explanation = f"{REASON}; the page's edition stamp could not be read: {exc}"
    else:
        explanation = f"{REASON}; the edition has no {page_name}, so no page stamp or hash"
    return [record.Record(
        ledger_edition=ledger_edition, site_edition=site_edition, page=page_name, page_sha256=sha256,
        stratum=STRATUM, series=SERIES, displayed_value=None, displayed_unit=None, observation_date=None,
        contract_or_window=None, fx_date=None, event_class="ordinary", tier=str(block["tier"]), kind=None,
        source_identity=SOURCE_IDENTITY, source_url=None, source_vintage=None, transport=None, source_value=None,
        source_unit=None, conversion=None, delta_native=None, delta_usd_mt=None, tolerance=None, threshold=None,
        band=None, tolerance_version=tol.stamp, result="unverifiable", material=None, disposition=None,
        explanation=explanation, owner=None, issue=None, verifier=verifier,
        verified_at=now.astimezone(timezone.utc).isoformat(timespec="seconds").replace("+00:00", "Z"),
        publisher=None,
    )]


def main(argv: Sequence[str] | None = None, *, now: datetime | None = None) -> int:
    parser = argparse.ArgumentParser(prog="python -m verify agrural", description=__doc__.splitlines()[0])
    parser.add_argument("--edition", type=Path, required=True, help="root of a built site (e.g. docs/)")
    parser.add_argument("--page", default=DEFAULT_PAGE, help=f"page under the edition (default {DEFAULT_PAGE})")
    parser.add_argument("--out", type=Path, default=DEFAULT_OUT, help=f"records directory (default {DEFAULT_OUT})")
    parser.add_argument("--tolerances", type=Path, default=tolerances.DEFAULT_PATH)
    parser.add_argument("--ledger-edition", default=None, help="L-YYYY-MM-DD-n, when run inside a ledger pass")
    args = parser.parse_args(argv)
    now = now or datetime.now(timezone.utc)
    try:
        records = check(args.edition, args.page, tolerances_path=args.tolerances, now=now,
                        ledger_edition=args.ledger_edition)
    except SetupError as exc:
        print(f"verify agrural: {exc}", file=sys.stderr)
        return 2
    stamp = now.astimezone(timezone.utc)
    path = record.write(records, args.out / stamp.strftime("%Y-%m-%d"), f"{stamp:%Y%m%dT%H%M%S%fZ}-agrural")
    print(f"unverifiable      {SERIES} · {REASON}\nwrote {path}")
    return 0
