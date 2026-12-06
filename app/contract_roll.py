"""The named contract behind a continuous futures leg, and its move on ONE contract (#701, #737).

A continuous front-month series (CBOT `prices`, Dalian `dce_futures`, SAFEX, the JSE MTM headline)
switches contracts on a roll, so its two latest prints can be two different contracts. Subtracting them
is cross-contract arithmetic (invariant 8). `session_move` names the contract on each session and, across
a roll, returns the newer contract's own prior close, or withholds with the reason. Pure reads on a
sqlite connection: no unit conversion here (the caller converts with the registry's `Source.to_usd_mt`).

The one site of this rule: app.block_builders.price_block strikes every lookback move of such a leg through
`session_move` (the site's market pages, the scan, world.json's price legs and the globe's masthead read
that block), and so does the headline ledger's board leg; world/mods/export_overnight reads it too.
Where each table names its contract and keeps a contract's own mark is `config.CONTINUOUS_FUTURES`, the
one declaration of it (the JSE MTM headline names its month on its own row, and a roll is measured on the
new month's own prior mark from `jse_mtm_curve`). Tested in tests/test_contract_roll.py,
tests/test_price_block_named_moves.py, tests/test_price_block_jse_roll.py and
world/tests/test_jse_mtm_room.py (the globe, through the block); the map itself, and the registry's
refusal of a board-quoted table it lacks, in tests/test_named_record_registry.py.
"""
from __future__ import annotations

import sqlite3
from dataclasses import dataclass

import config

MON = ["Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"]


# ── the named-contract record of each continuous table ───────────────────────
# Declared once in `config.CONTINUOUS_FUTURES` (pointers only; read there for what each field means)
# and parsed here into a typed view, hard-failing on a malformed entry. Every read of a named-contract
# record in this module is generic SQL over that view: no table is a code path (invariant 5).
@dataclass(frozen=True)
class SideRecord:
    """A side table of named-contract bars (CBOT Layer 11b, Dalian `dce_contract_bars`)."""

    table: str
    layer: str
    contract_column: str
    month_column: str
    close_column: str
    volume_column: str


@dataclass(frozen=True)
class OwnMark:
    """Where a listed contract's own mark on another day is stored."""

    table: str
    contract_column: str
    value_column: str
    per_commodity: bool


@dataclass(frozen=True)
class NamedRecord:
    """How one continuous futures table names the contract behind each print."""

    contract_on_row: str | None
    record: SideRecord | None
    own_mark: OwnMark | None
    adjusted_series: bool


def _fields(cls, raw: object, where: str) -> dict:
    names = {f for f in cls.__dataclass_fields__}
    if not isinstance(raw, dict) or set(raw) != names:
        got = sorted(raw) if isinstance(raw, dict) else raw
        raise ValueError(f"{where} has fields {got}, expected exactly {sorted(names)}")
    return raw


def parse_named_records(raw: dict[str, dict]) -> dict[str, NamedRecord]:
    """``config.CONTINUOUS_FUTURES`` as typed records. Raises on any malformed entry."""
    out: dict[str, NamedRecord] = {}
    for table, entry in raw.items():
        where = f"config.CONTINUOUS_FUTURES[{table!r}]"
        _fields(NamedRecord, entry, where)
        record = (SideRecord(**_fields(SideRecord, entry["record"], f"{where}['record']"))
                  if entry["record"] is not None else None)
        own = (OwnMark(**_fields(OwnMark, entry["own_mark"], f"{where}['own_mark']"))
               if entry["own_mark"] is not None else None)
        if (entry["contract_on_row"] is None) == (record is None):
            raise ValueError(f"{where} must name its contract in exactly one place: "
                             "`contract_on_row` (a column on the continuous row) or `record` (a side table)")
        if entry["adjusted_series"] and record is None:
            raise ValueError(f"{where}: an adjusted series is stitched from a side `record`, and it names none")
        out[table] = NamedRecord(entry["contract_on_row"], record, own, bool(entry["adjusted_series"]))
    return out


NAMED_RECORDS: dict[str, NamedRecord] = parse_named_records(config.CONTINUOUS_FUTURES)
FUTURES_TABLES = tuple(NAMED_RECORDS)
# The columns `adjusted_series_bars` returns, as analysis.loaders.enrich_with_technicals reads them.
ADJUSTED_BAR_COLUMNS = ("ticker", "contract_month", "Date", "Close", "Volume")


def named_record(table: str) -> NamedRecord:
    """The named-contract record of continuous table ``table``; raises for any other table."""
    try:
        return NAMED_RECORDS[table]
    except KeyError:
        raise ValueError(f"no named-contract record for table {table!r} "
                         f"(config.CONTINUOUS_FUTURES holds {sorted(NAMED_RECORDS)})") from None


def record_reads(table: str) -> dict[str, str]:
    """``{side table: the layer that writes it}`` a continuous leg of ``table`` is read against;
    empty where the contract is named on the row itself."""
    record = named_record(table).record
    return {record.table: record.layer} if record else {}


def contract_label(month_iso: str) -> str:
    """'2027-05[-01]' -> 'May 2027' (the page's contract wording)."""
    return f"{MON[int(month_iso[5:7]) - 1]} {month_iso[:4]}"


def _jse_month(code: str) -> str:
    """JSE 'MAR27' -> '2027-03'. Anything else is ambiguous: hard-fail."""
    m = code.strip().upper()
    if len(m) != 5 or m[:3].title() not in MON or not m[3:].isdigit():
        raise ValueError(f"SAFEX contract code {code!r} is not MMMYY")
    return f"20{m[3:]}-{MON.index(m[:3].title()) + 1:02d}"


def leg_contract(c: sqlite3.Connection, table: str, key: str, day: str, close: float) -> dict:
    """Which listed contract the continuous leg printed on `day`. A side record (CBOT, Dalian): the one
    named contract whose own close equals the continuous close (zero or several matches is reported,
    never guessed). A contract on the row (Grain SA or the JSE MTM headline): the code stored there."""
    spec = named_record(table)
    if spec.contract_on_row is not None:
        r = c.execute(f"SELECT {spec.contract_on_row}, Close FROM {table} WHERE commodity=? AND Date=?",  # noqa: S608 — names from the registry
                      (key, day)).fetchone()
        if r is None or not r[0]:
            return {"ticker": None, "month": None, "contract": None,
                    "reason": "contract not identified (no contract code stored), so a roll cannot be ruled out"}
        if r[1] is None or abs(r[1] - close) > 1e-6:
            raise ValueError(f"{table} {key} {day}: stored close {r[1]} != continuous close {close}")
        month = _jse_month(r[0])
        return {"ticker": r[0].upper(), "month": month, "contract": contract_label(month)}
    rec = spec.record
    assert rec is not None  # parse_named_records: exactly one of the two
    rows = c.execute(f"SELECT {rec.contract_column}, {rec.month_column}, {rec.close_column} FROM {rec.table} "  # noqa: S608 — names from the registry
                     f"WHERE commodity=? AND Date=? ORDER BY {rec.month_column}", (key, day)).fetchall()
    hits = [r for r in rows if abs(r[2] - close) < 1e-6]
    if len(hits) == 1:
        return {"ticker": hits[0][0], "month": hits[0][1][:7], "contract": contract_label(hits[0][1])}
    why = ("no named-contract bar stored" if not rows else
           "no listed contract closed at the same price" if not hits else
           f"{len(hits)} contracts closed at the same price")
    return {"ticker": None, "month": None, "contract": None,
            "reason": f"contract not identified ({why}), so a roll cannot be ruled out"}


def own_close(c: sqlite3.Connection, table: str, ticker: str, day: str, key: str) -> float | None:
    """The named contract's own close on `day`, or None when it is not stored (or, where the table
    keeps one contract per commodity per day, can never be). `key` is the commodity: a JSE code
    (MAR27) names soybeans and sunflower alike."""
    own = named_record(table).own_mark
    if own is None:
        return None
    if own.per_commodity:
        r = c.execute(f"SELECT {own.value_column} FROM {own.table} "  # noqa: S608 — names from the registry
                      f"WHERE commodity=? AND {own.contract_column}=? AND Date=?", (key, ticker, day)).fetchone()
    else:
        r = c.execute(f"SELECT {own.value_column} FROM {own.table} "  # noqa: S608 — names from the registry
                      f"WHERE {own.contract_column}=? AND Date=?", (ticker, day)).fetchone()
    return r[0] if r else None


def adjusted_series_bars(c: sqlite3.Connection, table: str, key: str, through: str) -> list[tuple] | None:
    """The named-contract bars of `key` up to `through`, in ``ADJUSTED_BAR_COLUMNS`` order, that
    analysis.loaders.enrich_with_technicals stitches into the named ratio-adjusted series (A4 #301).
    None where the table has no such series (``adjusted_series`` false in the map)."""
    spec = named_record(table)
    if not spec.adjusted_series:
        return None
    rec = spec.record
    assert rec is not None  # parse_named_records: an adjusted series needs a side record
    return c.execute(
        f"SELECT {rec.contract_column}, {rec.month_column}, Date, {rec.close_column}, {rec.volume_column} "  # noqa: S608 — names from the registry
        f"FROM {rec.table} WHERE commodity=? AND Date<=? ORDER BY Date", (key, through),
    ).fetchall()


def session_move(c: sqlite3.Connection, table: str, key: str, as_of: str, close: float,
                 prior_as_of: str, prior_close: float) -> dict:
    """The one-session move of continuous leg `key` from `prior_as_of` to `as_of`, on ONE contract.

    Returns the latest session's contract (`contract`, `contract_code`), and `prior_close`: the prior
    session's close OF THAT CONTRACT (the continuous prior close when no roll happened; the new contract's
    own stored close across a roll, with `rolled` saying so), or None with `reason` when no like-for-like
    move exists (a contract cannot be named, or the new contract's prior close is not stored)."""
    now = leg_contract(c, table, key, as_of, close)
    out = {"contract": now["contract"], "contract_code": now["ticker"], "prior_as_of": prior_as_of,
           "prior_close": None, "rolled": None, "reason": None}
    if now["contract"] is None:
        out["reason"] = now["reason"]
        return out
    was = leg_contract(c, table, key, prior_as_of, prior_close)
    if was["contract"] is None:
        out["reason"] = was["reason"]
        return out
    if now["ticker"] == was["ticker"]:
        out["prior_close"] = prior_close
        return out
    out["rolled"] = f"rolled from {was['contract']} to {now['contract']}"
    own = own_close(c, table, now["ticker"], prior_as_of, key)
    if own is None:
        out["reason"] = (f"no like-for-like session move: {out['rolled']} and no {now['contract']} close "
                         f"is stored for {prior_as_of}")
        return out
    out["prior_close"] = own
    return out

