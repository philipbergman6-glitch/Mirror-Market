"""The history-diff revision detector (AL12 #652, spec #639 "Event classes").

A number the product stored, displayed, and later stored differently is a
revision. This module finds them: it reads consecutive snapshot commits of
``data/history/`` (the product's committed CSVs) and reports every value that
changed on a basket key. **Read-only**: the only git commands run are ``log``,
``diff`` and ``show``, and nothing is ever written to the repo.

It holds its own description of the basket tables (:data:`BASKET_TABLES`:
key columns, the printed value columns, which rows are basket rows, which
strata display them) and imports no product code (invariant 7);
``tests/test_verify_revisions.py`` pins the key columns to the product's.

What it can see is what ``data/history/`` holds: CBOT named-contract bars
(strata 1, 1b, 7), CEPEA and AgRural (3, 3u), MAGyP FOB (4), Gulf bids (5) and
the JSE MTM (10). DCE prices (stratum 2) and FX rates (stratum 6) are not
committed there, so a revision of one of those is invisible to this detector.

Each revision is one of two event classes (spec #639):

* ``pre_final_capture``: cause ours. The snapshot held the old value before
  the session's bar was final. Only CBOT has a finality rule here: a bar dated
  D is final at 00:00 New York on D+1 (#627).
* ``provider_revision``: the snapshot held the old value after it was final
  (or the table has no finality rule), and the provider served another later.

Run it (a dry run: it prints and writes nothing)::

    python -m verify revisions --repo . --days 30
"""

from __future__ import annotations

import argparse
import csv
import subprocess
import sys
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import date, datetime, time, timedelta, timezone
from pathlib import Path
from zoneinfo import ZoneInfo

HISTORY_DIR = "data/history"
_NEW_YORK = ZoneInfo("America/New_York")


class HistoryReadError(RuntimeError):
    """The committed history could not be read as the basket tables describe it."""


@dataclass(frozen=True)
class Table:
    """One committed CSV that holds basket numbers, as the verifier reads it."""

    name: str
    key: tuple[str, ...]      # the row's identity
    values: tuple[str, ...]   # the columns a page prints
    session: str              # the key column that dates the print
    row_column: str           # basket rows are those whose value here …
    row_values: frozenset[str]  # … is one of these
    strata: tuple[str, ...]   # the basket strata that display these rows
    finality: str | None = None  # "cbot", or None where no rule says when a print is final
    contract: str | None = None  # the key column naming the contract ("ZSF27.CBT"), where rows are contracts


_SOY = frozenset({"Soybeans", "Soybean Oil", "Soybean Meal"})
BASKET_TABLES: tuple[Table, ...] = (
    Table("contract_bars", ("ticker", "Date"), ("Close",), "Date", "commodity", _SOY, ("1", "1b", "7"),
          finality="cbot", contract="ticker"),
    Table("brazil_spot_prices", ("Date", "commodity"), ("price_brl",), "Date", "commodity",
          frozenset({"Soybean (CEPEA)", "Soybean (ESALQ/B3 Paranaguá)", "Soybean (AgRural Paranaguá FOB)"}),
          ("3", "3u")),
    Table("argentina_fob", ("date", "position", "ship_from", "ship_to"), ("price_usd_mt",), "date", "product",
          _SOY | {"Sunflower Oil"}, ("4",)),
    Table("gulf_bids", ("report_date", "commodity", "location", "delivery"),
          ("basis_low", "basis_high", "price_low", "price_high"), "report_date", "commodity",
          frozenset({"Soybeans"}), ("5",)),
    Table("jse_mtm_prices", ("Date", "commodity"), ("Close",), "Date", "commodity",
          frozenset({"Soybean (SAFEX)"}), ("10",)),
)
NOT_IN_HISTORY = ("DCE prices (stratum 2) and FX rates (stratum 6) are not committed under data/history/, "
                  "so this detector cannot see a revision of either")


@dataclass(frozen=True)
class Snapshot:
    sha: str
    committed_at: datetime


@dataclass(frozen=True)
class Revision:
    table: str
    strata: tuple[str, ...]
    key: tuple[tuple[str, str], ...]  # (column, value) pairs, in the table's key order
    session: str                      # the date the print is for, as the row states it
    column: str
    old: str
    new: str | None                   # None: the row, or its print, is gone
    before: Snapshot                  # the last commit that wrote the table while it held ``old``
    after: Snapshot                   # the first holding ``new``
    event_class: str
    contract: str | None = None       # the named contract the print is of ("ZSF27"), where the table has one
    captured: Snapshot | None = None  # the first snapshot holding ``old``, where the class turned on finding it
    capture_unknown: bool = False     # the history read does not reach back to the first capture

    @property
    def id(self) -> str:
        """Stable across runs: one revision is handled once."""
        key = "|".join(value for _, value in self.key)
        return f"{self.after.sha[:12]}:{self.table}:{key}:{self.column}"

    @property
    def both_prints(self) -> str:
        key = ", ".join(f"{column} {value}" for column, value in self.key)
        new = self.new if self.new is not None else "row removed"
        first = ""
        if self.captured is not None and self.captured.sha != self.before.sha:
            first = f", first captured in {self.captured.sha[:8]} ({_iso(self.captured.committed_at)})"
        if self.capture_unknown:
            first = ", its first capture older than the history read, so a pre-final capture is not ruled out"
        return (f"history revision ({self.event_class}): {self.table} [{key}] {self.column} {self.old} → {new}; "
                f"old print in snapshot {self.before.sha[:8]} ({_iso(self.before.committed_at)}){first}, "
                f"new in {self.after.sha[:8]} ({_iso(self.after.committed_at)})")


@dataclass(frozen=True)
class Scan:
    revisions: tuple[Revision, ...]
    pairs: int                      # consecutive snapshot pairs diffed
    snapshots: tuple[Snapshot, ...]  # oldest first; the first is the base
    not_compared: tuple[str, ...]   # what could not be compared, and why


def _iso(when: datetime) -> str:
    return when.astimezone(timezone.utc).isoformat(timespec="seconds").replace("+00:00", "Z")


def _git(repo: Path, *args: str) -> str:
    try:
        done = subprocess.run(
            ["git", "-C", str(repo), "-c", "core.quotepath=off", *args], capture_output=True, check=True)
    except FileNotFoundError as exc:
        raise HistoryReadError("git is not installed") from exc
    except subprocess.CalledProcessError as exc:
        detail = exc.stderr.decode(errors="replace").strip()
        raise HistoryReadError(f"git {' '.join(args[:2])} failed: {detail}") from exc
    return done.stdout.decode("utf-8")


def snapshots(repo: Path, *, since: datetime, until: datetime | None = None,
              history_dir: str = HISTORY_DIR) -> tuple[Snapshot, ...]:
    """Every commit that changed ``history_dir`` from ``since`` on, oldest first, after the newest one before it."""
    def listed(*limits: str) -> list[Snapshot]:
        out = _git(repo, "log", "--first-parent", "--format=%H %cI", *limits, "--", history_dir)
        found = []
        for line in out.splitlines():
            sha, stamp = line.split(" ", 1)
            found.append(Snapshot(sha, datetime.fromisoformat(stamp).astimezone(timezone.utc)))
        return found

    inside = [s for s in listed(f"--since={_iso(since)}") if s.committed_at >= since
              and (until is None or s.committed_at <= until)]
    base = [s for s in listed("-1", f"--before={_iso(since - timedelta(seconds=1))}") if s.committed_at < since]
    return tuple(base + sorted(inside, key=lambda s: s.committed_at))


def _header(repo: Path, sha: str, path: str) -> list[str] | None:
    """The CSV's column names at ``sha``; None when the commit holds no such file."""
    listed = _git(repo, "ls-tree", "--name-only", sha, "--", path)
    if not listed.strip():
        return None
    first = _git(repo, "show", f"{sha}:{path}").split("\n", 1)[0]
    return next(csv.reader([first.rstrip("\r")]))


def _changed_rows(repo: Path, before: str, after: str, path: str, header: list[str]
                  ) -> tuple[list[dict[str, str]], list[dict[str, str]]]:
    diff = _git(repo, "diff", "--no-ext-diff", "--no-textconv", "--no-color", "-U0", before, after, "--", path)
    removed: list[dict[str, str]] = []
    added: list[dict[str, str]] = []
    for line in diff.splitlines():
        if line.startswith(("---", "+++")) or not line.startswith(("-", "+")):
            continue
        fields = next(csv.reader([line[1:].rstrip("\r")]), [])
        if fields == header or not fields:
            continue
        if len(fields) != len(header):
            raise HistoryReadError(f"{path} at {after[:8]}: a row has {len(fields)} fields, the header {len(header)} "
                                   "(a quoted line break is not read here)")
        (removed if line[0] == "-" else added).append(dict(zip(header, fields, strict=True)))
    return removed, added


def _same(old: str, new: str) -> bool:
    if old == new:
        return True
    try:
        return float(old) == float(new)
    except ValueError:
        return False


def final_at(table: Table, session: str) -> datetime | None:
    """When a print dated ``session`` became final, where a rule says so."""
    if table.finality is None:
        return None
    if table.finality == "cbot":  # #627: 00:00 New York on D+1
        day = date.fromisoformat(session) + timedelta(days=1)
        return datetime.combine(day, time(0, 0), tzinfo=_NEW_YORK).astimezone(timezone.utc)
    raise HistoryReadError(f"{table.name}: no finality rule {table.finality!r}")


def _writers(repo: Path, at: str, path: str) -> list[Snapshot]:
    """The commits that wrote ``path``, newest first, from ``at`` back."""
    out = _git(repo, "log", "--first-parent", "--format=%H %cI", at, "--", path)
    return [Snapshot(sha, datetime.fromisoformat(stamp).astimezone(timezone.utc))
            for sha, stamp in (line.split(" ", 1) for line in out.splitlines())]


def _held(repo: Path, table: Table, sha: str, path: str, key: tuple[str, ...], column: str, value: str) -> bool:
    """Whether ``path`` at ``sha`` holds ``value`` in ``column`` of the row ``key``."""
    for row in csv.DictReader(_git(repo, "show", f"{sha}:{path}").splitlines()):
        if tuple(row.get(name, "") for name in table.key) == key:
            return column in row and row[column] != "" and _same(row[column], value)
    return False


def _capture(repo: Path, table: Table, path: str, key: tuple[str, ...], column: str, value: str, session: str,
             writers: list[Snapshot]) -> tuple[str, Snapshot | None, bool]:
    """The class of a revised print, from when a snapshot first held it: (class, first holder found, unknown).

    A print a snapshot held before it was final is ours to answer for however
    long later snapshots kept it, so the table's writers are walked back from
    the last one holding it until one is before the finality instant, one does
    not hold it, or the history read ends.
    """
    final = final_at(table, session)
    if final is None:
        return "provider_revision", None, False
    holder: Snapshot | None = None
    for writer in writers:
        if holder is not None and not _held(repo, table, writer.sha, path, key, column, value):
            return "provider_revision", holder, False  # first captured after it was final
        holder = writer
        if writer.committed_at < final:
            return "pre_final_capture", holder, False
    shallow = _git(repo, "rev-parse", "--is-shallow-repository").strip() == "true"
    # A full history that ends while the print is held: this writer added it.
    return "provider_revision", holder, shallow


def _index(table: Table, rows: list[dict[str, str]], where: str) -> dict[tuple[str, ...], dict[str, str]]:
    indexed: dict[tuple[str, ...], dict[str, str]] = {}
    for row in rows:
        if row[table.row_column] not in table.row_values:
            continue
        key = tuple(row[column] for column in table.key)
        if key in indexed:
            raise HistoryReadError(f"{where}: key {key} appears twice on one side of the diff")
        indexed[key] = row
    return indexed


def _diff_table(repo: Path, table: Table, before: Snapshot, after: Snapshot, history_dir: str
                ) -> tuple[list[Revision], str | None]:
    path = f"{history_dir}/{table.name}.csv"
    old_header, new_header = _header(repo, before.sha, path), _header(repo, after.sha, path)
    if old_header is None or new_header is None:
        if old_header is None and new_header is None:
            return [], None
        gone = "removed" if new_header is None else "first committed"
        return [], f"{table.name}: file {gone} in {after.sha[:8]}; not compared with {before.sha[:8]}"
    needed = {*table.key, *table.values, table.row_column}
    for sha, header in ((before.sha, old_header), (after.sha, new_header)):
        missing = sorted(needed - set(header))
        if missing:
            raise HistoryReadError(f"{path} at {sha[:8]} has no column {', '.join(missing)}: the basket table "
                                   "description no longer matches the committed CSV")
    if old_header != new_header:
        return [], (f"{table.name}: columns changed between {before.sha[:8]} and {after.sha[:8]}; every line "
                    "differs, so the pair is not compared")
    removed, added = _changed_rows(repo, before.sha, after.sha, path, new_header)
    where = f"{path} {before.sha[:8]}..{after.sha[:8]}"
    old_rows, new_rows = _index(table, removed, where), _index(table, added, where)
    found: list[Revision] = []
    if not old_rows:
        return found, None
    # ``before`` may be a commit that wrote another file of the directory (the
    # layer-run record): the table's own last writer is when the old print was
    # last committed, and the edition built with it was published after that.
    writers = _writers(repo, before.sha, path)
    if not writers:
        raise HistoryReadError(f"{path}: no commit up to {before.sha[:8]} wrote it, yet it is there")
    for key, old in old_rows.items():
        new = new_rows.get(key)
        session = old[table.session]
        for column in table.values:
            was = old[column]
            if was == "":
                continue  # a blank is "never learned", not a print (invariant 2)
            now = None if new is None or new[column] == "" else new[column]
            if now is not None and _same(was, now):
                continue
            event_class, captured, unknown = _capture(repo, table, path, key, column, was, session, writers)
            found.append(Revision(
                table=table.name, strata=table.strata, key=tuple(zip(table.key, key, strict=True)),
                session=session, column=column, old=was, new=now, before=writers[0], after=after,
                event_class=event_class, captured=captured, capture_unknown=unknown,
                contract=old[table.contract].split(".")[0] if table.contract else None,
            ))
    return found, None


def detect(repo: Path, *, since: datetime, until: datetime | None = None,
           tables: Sequence[Table] = BASKET_TABLES, history_dir: str = HISTORY_DIR) -> Scan:
    """Every value change on a basket key between consecutive snapshots committed from ``since`` on."""
    if since.tzinfo is None:
        raise ValueError("since must be timezone-aware")
    shots = snapshots(repo, since=since, until=until, history_dir=history_dir)
    found: list[Revision] = []
    notes: list[str] = []
    pairs = 0
    for before, after in zip(shots, shots[1:], strict=False):
        pairs += 1
        for table in tables:
            revisions, note = _diff_table(repo, table, before, after, history_dir)
            found.extend(revisions)
            if note:
                notes.append(note)
    return Scan(revisions=tuple(found), pairs=pairs, snapshots=shots, not_compared=tuple(notes))


def main(argv: Sequence[str] | None = None, *, now: datetime | None = None) -> int:
    parser = argparse.ArgumentParser(prog="python -m verify revisions", description=__doc__.splitlines()[0])
    parser.add_argument("--repo", type=Path, default=Path("."), help="the git repo whose data/history/ is read")
    parser.add_argument("--days", type=int, default=30, help="how far back snapshot commits are diffed")
    args = parser.parse_args(argv)
    now = now or datetime.now(timezone.utc)
    try:
        scan = detect(args.repo, since=now - timedelta(days=args.days))
    except HistoryReadError as exc:
        print(f"verify revisions: {exc}", file=sys.stderr)
        return 2
    print(f"{len(scan.revisions)} revision(s) on basket keys in {scan.pairs} snapshot pair(s) "
          f"over the last {args.days} days (dry run: nothing written)")
    by_class: dict[tuple[str, str], int] = {}
    for found in scan.revisions:
        by_class[(found.table, found.event_class)] = by_class.get((found.table, found.event_class), 0) + 1
    for (table, event), count in sorted(by_class.items()):
        print(f"  {count:>5}  {table}  {event}")
    for found in scan.revisions:
        print(f"  {found.both_prints}")
    for note in scan.not_compared:
        print(f"  not compared: {note}")
    print(f"  {NOT_IN_HISTORY}")
    return 0
