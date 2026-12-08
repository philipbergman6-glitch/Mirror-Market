"""Stratum 8: one landed origin→destination row, against the public assumption stack (AL9 #648, spec #639).

Tier 3, recompute. The origins page shows a landed total only when every rung
of the route's stack is entered and live; otherwise it is fail-closed, and
every landed cell reads "n/a" and every waterfall total "Landed — not
computed". While that holds there is no landed number to recompute, and the
record is ``nothing to verify``: neither a pass nor unverifiable.

What is read (visible text, every window the page carries, hidden or not):
section 01's "Landed" column and verdict line, and section 03's waterfall
totals. The origins page is not a market block, so it carries no
``data-verify-*`` locator and no entry in the located-block manifest: there is
no landed number to locate yet. The check therefore runs on every edition
(``reads=()`` in the census).

A displayed landed total is **not checked**, loudly: the recompute against the
public assumption stack is not built yet (#648 shipped the fail-closed record
the ticket's acceptance asks for). The census goes red on it, which is the
signal to build the recompute and locate the row, never a silent gap.
"""

from __future__ import annotations

import hashlib
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from bs4 import BeautifulSoup, Tag

from verify import identity, page, record, tolerances

SCRIPT = "verify/landed.py"
STRATUM = "8"
SERIES = "Landed origin to destination"
DEFAULT_PAGE = "origins.html"
KIND = "recompute"
TRANSPORT = "same document, independent parser"
SOURCE_IDENTITY = ("the origins page's own landed cells and waterfall totals "
                   "(the recompute against the assumption stack is not built)")
SOURCE_VINTAGE = "not applicable: recomputed from the page's own waterfall and assumptions"
NOT_SHOWN = frozenset({"n/a", "—"})  # what the page prints for no landed total; a blank is neither
NOT_COMPUTED = "Landed — not computed"


class SetupError(RuntimeError):
    """Nothing can be graded: the run itself is misconfigured."""


def _section(soup: BeautifulSoup, section_id: str) -> Tag:
    found = soup.select(f"section#{section_id}")
    if len(found) != 1:
        raise page.PageReadError(f"the page shows {len(found)} {section_id} sections, expected one")
    return found[0]


def _withheld(section: Tag) -> str:
    """The section's own empty state, as a reason, or '' when it renders its windows."""
    empty = section.find(class_="empty-state", recursive=False)
    return page.visible_text(empty) if isinstance(empty, Tag) else ""


def _decision_cells(section: Tag) -> tuple[list[str], list[str], list[str]]:
    """Section 01: each landed cell, each decisive verdict's landed line, each not-comparable reason."""
    cells: list[str] = []
    for table in section.select("table.dtable"):
        headers = [page.visible_text(th) for th in table.select("thead th")]
        if headers.count("Landed") != 1:
            raise page.PageReadError(f"a decision table has {headers.count('Landed')} 'Landed' columns, expected one")
        at = headers.index("Landed")
        for row in table.select("tbody tr"):
            tds = row.find_all("td", recursive=False)
            if len(tds) == 2 and tds[1].get("colspan") and "caption" in (tds[1].get("class") or []):
                continue  # a row's explanation line, beneath it
            if len(tds) != len(headers):
                raise page.PageReadError(f"a decision row shows {len(tds)} cells under {len(headers)} headers")
            cells.append(page.visible_text(tds[at]))
    if not cells:
        raise page.PageReadError("section 01 renders no decision row with a landed cell")
    verdicts = [text for sub in section.select(".verdict-sub") if "Landed" in (text := page.visible_text(sub))]
    reasons = [page.visible_text(r) for r in section.select(".verdict-blocked-text")]
    return cells, verdicts, reasons


def _waterfall_totals(section: Tag) -> list[tuple[str, str]]:
    totals = []
    for row in section.select(".wf-row.total"):
        label, amount = row.select_one(".lbl"), row.select_one(".amt")
        if label is None or amount is None:
            raise page.PageReadError("a waterfall total row shows no label or no amount")
        totals.append((page.visible_text(label), page.visible_text(amount)))
    if not totals:
        raise page.PageReadError("section 03 renders no waterfall total")
    return totals


def check(
    edition: Path,
    page_name: str = DEFAULT_PAGE,
    *,
    now: datetime,
    tolerances_path: Path = tolerances.DEFAULT_PATH,
    ledger_edition: str | None = None,
) -> list[record.Record]:
    """The stratum-8 record for one edition's origins page."""
    try:
        tol = tolerances.load(tolerances_path)
        block = tol.stratum(STRATUM)
    except (OSError, tolerances.ToleranceFileError) as exc:
        raise SetupError(f"tolerance file: {exc}") from exc
    if block["kind"] != KIND:
        raise SetupError(f"tolerance file grades stratum {STRATUM} as {block['kind']!r}; this check recomputes")
    try:
        verifier = identity.verifier_identity(SCRIPT)
    except identity.IdentityError as exc:
        raise SetupError(str(exc)) from exc
    path = edition / page_name
    html = path.read_bytes() if path.is_file() else None
    fields: dict[str, Any] = {
        "ledger_edition": ledger_edition, "site_edition": None, "page": page_name,
        "page_sha256": hashlib.sha256(html).hexdigest() if html is not None else None,
        "stratum": STRATUM, "series": SERIES, "displayed_value": None, "displayed_unit": None,
        "observation_date": None, "contract_or_window": None, "fx_date": None, "event_class": "ordinary",
        "tier": block["tier"], "kind": KIND, "source_identity": SOURCE_IDENTITY, "source_url": None,
        "source_vintage": SOURCE_VINTAGE, "transport": TRANSPORT, "source_value": None, "source_unit": None,
        "conversion": None, "delta_native": None, "delta_usd_mt": None, "tolerance": None, "threshold": None,
        "band": None, "tolerance_version": tol.stamp, "result": "not checked", "material": None,
        "disposition": None, "explanation": None, "owner": None, "issue": None, "verifier": verifier,
        "verified_at": now.astimezone(timezone.utc).isoformat(timespec="seconds").replace("+00:00", "Z"),
        "publisher": None,
    }
    if html is None:
        return [record.Record(**fields | {"explanation": f"the edition has no {page_name}"})]
    try:
        soup = BeautifulSoup(html.decode("utf-8"), "html.parser")
        fields["site_edition"] = page.site_edition(soup)
        decision, waterfall = _section(soup, "section-decision"), _section(soup, "section-waterfall")
        empty = {name: why for name, s in (("decision", decision), ("waterfall", waterfall)) if (why := _withheld(s))}
        cells, verdicts, reasons = _decision_cells(decision) if "decision" not in empty else ([], [], [])
        totals = _waterfall_totals(waterfall) if "waterfall" not in empty else []
    except (page.PageReadError, UnicodeDecodeError) as exc:
        return [record.Record(**fields | {"explanation": f"page unreadable: {exc}"})]

    shown = ([c for c in cells if c not in NOT_SHOWN] + verdicts
             + [f"{label}: {amount}" for label, amount in totals if label != NOT_COMPUTED or amount not in NOT_SHOWN])
    if shown:
        return [record.Record(**fields | {"explanation": (
            f"a landed total is displayed ({'; '.join(shown[:3])}{' …' if len(shown) > 3 else ''}); the recompute "
            "against the public assumption stack is not built yet (#784; #648 built the fail-closed record only)")})]
    said = [f"{len(cells)} landed cells read n/a", f"{len(totals)} waterfall totals read '{NOT_COMPUTED}'"]
    said += [f"section {name} withheld: {why}" for name, why in empty.items()]
    distinct = list(dict.fromkeys(reasons))
    reason = f"; decision: Not comparable — {' | '.join(distinct)}" if distinct else ""
    return [record.Record(**fields | {"result": "nothing to verify", "explanation": (
        f"the origins page is fail-closed, no landed total is displayed ({', '.join(said)}){reason}")})]
