"""Git-based history persistence for snapshot-only pipeline tables.

CI runs on an ephemeral runner with an empty SQLite DB each day. Most
layers re-download full history and self-heal, but a few sources only
publish "today's" values — without persistence their history is lost on
every run. Instead of a cloud DB (Turso was evaluated and rejected —
account friction, extra secrets, network dependency for a few KB/day),
these tables round-trip through CSV files committed to the repo:

    import_history()  — pipeline start: seed the empty DB from CSVs
    export_history()  — pipeline end:   dump the tables back to CSVs

The workflow commits data/history/ back to the repo after each run.

Import inserts only rows the DB does not already hold, keyed on a
NULL-safe comparison of the real primary key, so rows already present (a
local dev DB is always fresher than the last committed CSV) are never
clobbered; the fetch layers that follow use INSERT OR REPLACE and
overwrite with live values where they overlap. Export rewrites each CSV
atomically, sorted by primary key, so the daily git diff is stable and
append-only.

CSV has one blank and SQLite has two — "" and NULL — and the round trip
has to resolve that ambiguity from the column's own NOT NULL constraint
rather than guess. See _decode_row and the insert SQL in
import_history(); both were a source of silent row loss and of duplicate
rows on nullable-PK tables (#68).

A failed import must abort the run: exporting from a DB that failed to
seed would overwrite the committed CSVs with today-only data — the exact
history loss this module exists to prevent.
"""

import csv
import logging
import os
import sqlite3
from dataclasses import dataclass

from config import AFEX_PUBLISH_RAW, HISTORY_DIR, MATIF_PUBLISH, SEA_PUBLISH, SOPA_PUBLISH
from pipeline.connection import get_connection, managed_connection
from pipeline.public_view import check_history_export

logger = logging.getLogger(__name__)

# Table → primary-key columns (export sort order). Only snapshot-only
# tables belong here: sources whose upstream does not serve history, so
# the committed CSV is the only record. Self-healing layers (prices,
# weather, COT, PSD, ...) re-download their own history and stay out.
HISTORY_TABLES: dict[str, tuple[str, ...]] = {
    # Operational state must survive the ephemeral CI runner so a failed run
    # can report the real age of its last known good predecessor.
    "data_freshness": ("layer_name",),
    # The store layer's held-back revisions (pipeline/divergence.py). Here
    # because the release rule is evidence-only: a held value is released
    # when a *later, independent* run re-serves it (A2 #299), and on an
    # ephemeral runner "later run" only exists if yesterday's verdict does.
    # Without this row the same wrongly-held correction would be re-held
    # every morning forever. Never rendered — see query.read_quarantined_revisions.
    "quarantined_revisions": ("table_name", "row_key", "value_column", "incoming_value"),
    # The usable_partial streak (A3 #300 §6): "three consecutive runs" is a
    # fact about previous runners, so it has to ride along with data_freshness.
    "layer_partial_streak": ("layer_name",),
    # AgRural Paranaguá port bid (1 row/day, the Brazil basis source) + CEPEA
    # from cepea.org.br (~15 sessions deep — only recent self-heals).
    "brazil_spot_prices": ("Date", "commodity"),
    # Grain SA's page carries only the current session (last traded, not MTM).
    "safex_prices": ("Date", "commodity"),
    # Layer 18b, the JSE MTM file (#706). The JSE keeps a dated archive back
    # to 2009 (scripts/backfill_jse_mtm.py), so these CSVs are a record of
    # what was read rather than the only copy; both tables ride along so a
    # CI runner restores the page's headline without re-deriving it.
    "jse_mtm_curve": ("Date", "commodity", "contract"),
    "jse_mtm_prices": ("Date", "commodity"),
    # River stage (Layers 27/28). Here for the *Mississippi* leg: NWPS serves
    # a rolling ~30-day observed window and nothing older, so on an ephemeral
    # CI database the 2022/2023/2024 low-water episodes — the whole reason the
    # series is carried — would never accumulate. The Paraná leg would
    # self-heal from INA's own history back to 1884 and rides along because
    # both providers share one table, which costs ~3 rows/day.
    #
    # Forecast rows are exported too and are replaced by the observation when
    # their date arrives: the (gauge, Date) upsert is what makes that safe,
    # and fetchers/river.py cuts the forecast trace to dates strictly after
    # the newest observation so it can never overwrite one.
    "river_levels": ("gauge", "Date"),
    # Each run re-reads only a trailing month (the API itself serves back to
    # at least 2020), and the 2026-08 → 09-24 rows came from data.gov.in's
    # current-day snapshot, which no source reproduces exactly — so history
    # older than a month exists only where we keep it.
    "india_domestic_prices": ("Date", "commodity"),
    # Layers 32/33, published by owner decision 2026-10-21. Each rides on
    # its own publish switch, so
    # flipping the flag back withholds the CSV from the next export. SEA keeps
    # every sheet online, so its CSV is a publication more than a record;
    # SOPA overwrites its page in place, so its CSV is the only copy of each
    # revision once the day passes.
    **({"sea_india_rates": ("Date", "series")} if SEA_PUBLISH else {}),
    **({"sopa_crop_estimates": ("crop_year", "state", "fetched_date")} if SOPA_PUBLISH else {}),
    # Layer 37, public by owner decision 2026-12-01. Euronext keeps each
    # delayed trade file "at least 24 hours" and nothing older, so this CSV is
    # the only copy of every past session; the flag withholds it.
    **({"matif_futures": ("Date", "contract_month")} if MATIF_PUBLISH else {}),
    # Layer 36, published by owner decision 2026-11-05 on the same stance.
    # AFEX re-serves its full history every run, so this CSV is a publication
    # and a fallback record, not the only copy; the flag withholds it.
    **({"nigeria_spot_prices": ("Date", "commodity")} if AFEX_PUBLISH_RAW else {}),
    # One full curve per fetched_date — term-structure history.
    "forward_curve": ("fetched_date", "commodity", "contract_month"),
    # Named-contract daily bars (Layer 11b). Listed contracts self-heal by
    # re-download, but expired ones do not: Yahoo delists old symbols on no
    # published schedule (ZSN26 gone one month after expiry; ZSX25 still
    # served nine months after), so an expired contract's rows here are the
    # only copy anywhere — losing them un-builds the continuous series (A4).
    "contract_bars": ("ticker", "Date"),
    # NASS Fats & Oils (Layer 39): each release carries three months (the
    # data month, the one before, the year-ago month); the history beyond
    # that exists only where we keep it.
    "nass_fats_oils": ("month_end", "item"),
    # WA_GR101 report carries only the trailing three weeks.
    "inspections": ("commodity", "week_ending"),
    "inspection_port_flows": ("week_ending", "region", "port_area", "commodity"),
    "inspection_destinations": ("week_ending", "region", "country", "commodity"),
    # Keyed on the whole band, ship_to included (B40 #541) — see schema.py.
    "argentina_fob": ("date", "position", "ship_from", "ship_to"),
    # CONAB survey values are stamped with the fetch date; prior surveys
    # are unrecoverable from the source file.
    "brazil_estimates": ("source", "commodity", "crop_year", "attribute", "report_date"),
    # Layer 38 (#707): ANEC's listing serves the newest weekly article and an
    # occasional compilation; the 2021→ archive #73 saw is gone, so this CSV
    # is the only record of every past week. Re-issued windows are replaced
    # whole by the store, keyed on the cell.
    "brazil_port_flows": ("week_start", "basis", "port", "commodity", "article_url"),
    # The monthly page of each issue: its projection of the current month
    # (a forecast) and its shipped month totals, both revised issue to issue.
    "brazil_export_projections": ("month", "commodity", "report_year", "report_week", "article_url"),
    "brazil_monthly_shipments": ("month", "commodity", "report_year", "report_week", "article_url"),
    # AMS 3147 publishes a daily PDF; only the current report is served.
    "gulf_bids": ("report_date", "commodity", "location", "delivery"),
    # WASDE self-heals 12 months; the CSV preserves revisions beyond that.
    "wasde": ("commodity", "year", "attribute", "reference_period"),
    # The briefing is generated from that run's DB and stored by
    # analysis/briefing/orchestrator.py. Nothing upstream serves it: a past
    # day's text + snapshot_json cannot be reconstructed from any source, so
    # without this the CI runner writes one every day and deletes it.
    "briefings": ("briefing_date",),
    # The origin comparison this run published. Snapshot-only for the same
    # reason the briefing is, and one reason more: a ranking is a function of
    # that morning's prices AND of the assumption file as it stood at the time,
    # and an assumption leaves the working set the moment it expires. Nothing
    # upstream can reproduce "what did we say on the 12th, and what did we say
    # it on" once the day has passed — which is exactly the question section 08
    # of the origins page exists to answer.
    "origin_rankings": ("run_date", "destination", "window_start", "origin"),
    # Opportunity detections (Phase 4). Snapshot-only for the origin-ranking
    # reason and one more that is specific to it: an opportunity's ID is derived
    # from the date it was FIRST detected, so on an ephemeral CI runner without
    # this CSV every opportunity would be reborn under a new id every morning,
    # breaking the link to the trader's own workflow file, its age and its
    # expiry clock. Nothing private is in this table by construction — see
    # pipeline.store.save_opportunity_detections, which rejects it.
    "opportunity_detections": ("run_date", "identity"),
    # ESR is fetched for the *current* marketing year only
    # (fetchers/export_sales._current_market_year), so the prior year is never
    # re-requested. At each MY rollover (Sep 1 for soybeans) the outgoing
    # year's weekly series would vanish from an ephemeral DB.
    "export_sales": ("commodity", "week_ending", "country"),
    # SAGIS's DT-SWP export does serve history — 9 seasons (2018–2026) in
    # one file — so this layer self-heals for the window the file happens to
    # carry. That window is the catch: it is fixed-width, and nothing
    # upstream promises it grows. When 2018 rolls off, an ephemeral CI DB
    # loses that season permanently, because the only copy we ever had came
    # from the file that just dropped it. ~104 rows/year is cheap insurance
    # against a silent truncation we could not otherwise detect.
    #
    # Import only adds rows the DB lacks and the fetch that follows is
    # INSERT OR REPLACE, so SAGIS's ongoing revisions to closed seasons
    # still land: the CSV seeds, the live file overwrites, the export
    # re-writes.
    "sagis_deliveries": ("commodity", "season_year", "week_number"),
    # The SMD page lists only the *current* season's workbook plus the two
    # most recent finals (verified 2026-08-12: 2026/27, 2025/26F, 2024/25F).
    # Older seasons exist only as per-month announcement files, which this
    # layer does not fetch — so a season rolling off the landing page is
    # gone from an ephemeral CI database, permanently. ~12 rows/season/year.
    "sagis_supply_demand": ("commodity", "season_year", "month_number"),
    # Tropical-cyclone forecasts (Layers 34/35). Neither agency's live index
    # serves a past advisory and JTWC keeps no public per-advisory archive, so
    # what was in hand on a given day exists only here. The status table is
    # what lets a later read tell "asked, none active" from "never asked".
    # Both legitimately sit empty out of season — export_history's "is empty —
    # CSV left untouched" warning for cyclone_storms is expected then, not a
    # defect.
    "cyclone_source_status": ("source", "Date"),
    "cyclone_storms": ("source", "storm_id", "issued_at"),
    # The current storms' forecast tracks, which `analysis/hazards.py` needs
    # for every 'ok' storm the two tables above call current. They travel
    # with them: left in the R2 seed, a run that committed its CSVs and then
    # failed smoke paired the next run's newer storm row with the seed's
    # older track, and the hazard read refused the store as inconsistent
    # (2026-12-04, three surfaces down). The table is window-replaced per
    # source — the latest read only — so it is exported verbatim as state
    # (AUTHORITATIVE_STATE_TABLES): the CSV is never an archive of past
    # tracks, which keeps [P1 #6] ("summary rows only … detail for the latest
    # run only"). NHC's own archive can replay a past Atlantic/East Pacific
    # track if a study ever wants one.
    "cyclone_track_points": ("source", "storm_id", "issued_at", "tau_h"),
    # The flags the site actually published (slice 4, #390): a function of
    # that day's advisory and that day's place registry, reproducible from
    # neither once the advisory has been replaced. Empty out of season, like
    # cyclone_storms — the same expected warning.
    "hazard_flags": ("run_date", "place_id", "source", "storm_id"),
}


# Tables whose row *set* after a run is the state — an absent row carries
# meaning (a layer's usable_partial streak was cleared by a success; a source
# that answered "no storms" has no track). For these, export_history writes
# the table verbatim, header-only included, instead of applying the
# empty/shrink guards: those guards exist to protect downloaded history from
# a failed fetch, and applied here they resurrect a cleared streak on the
# next runner forever (#492 — #490 counted 19 runs across a full success).
# Only a table the pipeline replaces whole on every write may be listed —
# never an accumulating fetched-data table. cyclone_track_points qualifies:
# save_cyclone_frame deletes a source's rows and writes its latest read in
# one transaction, and a failed fetch writes nothing, so the verbatim export
# of a failed day re-exports yesterday's track unchanged.
AUTHORITATIVE_STATE_TABLES: frozenset[str] = frozenset(
    {"layer_partial_streak", "cyclone_track_points"}
)

# Tables import_history() seeded (or found no CSV for) in this process. A
# state table is only exported verbatim once it is here — otherwise an
# un-imported local DB would overwrite the committed state with nothing.
_SEEDED_TABLES: set[str] = set()


class HistoryImportError(RuntimeError):
    """A history CSV exists but could not be loaded into its table."""


def _csv_path(table: str) -> str:
    return os.path.join(HISTORY_DIR, f"{table}.csv")


def committed_tables() -> list[str]:
    """The HISTORY_TABLES tables whose CSV exists — those the CSV governs.

    A restored seed empties exactly these before import_history() refills
    them (pipeline/db_snapshot.py). A table with no CSV yet — one just added
    to HISTORY_TABLES, before the first deploy exports it — has no authority
    in data/history/ to defer to, so its seed rows stay: no later run has
    said anything they could contradict, and clearing them would leave the
    table empty beside the history tables that require it.
    """
    return [t for t in HISTORY_TABLES if os.path.exists(_csv_path(t))]


def _is_text_affinity(declared_type: str) -> bool:
    """SQLite affinity rule 2: TEXT if the declared type contains CHAR,
    CLOB or TEXT. Everything else stores "" as a text value in a numeric
    column, which is a poisoned cell, not a blank."""
    t = declared_type.upper()
    return "CHAR" in t or "CLOB" in t or "TEXT" in t


@dataclass(frozen=True)
class _ImportPlan:
    """How one CSV becomes rows in its table, derived from the live schema.

    The statement and the parameter binding are one decision, so they are
    built in one place. `bind` returns the row values followed by the
    primary-key values *again*, because the NOT EXISTS arm re-binds them;
    that order means nothing except in terms of the SQL it feeds. Built
    apart, the two drift silently — the row still carries the right
    *number* of parameters, they just stop meaning the same things.
    """

    table: str
    header: tuple[str, ...]
    sql: str
    pk_index: tuple[int, ...]
    not_null_text: frozenset[str]
    not_null_other: frozenset[str]

    @classmethod
    def build(
        cls, conn: sqlite3.Connection, table: str, header: list[str], path: str
    ) -> "_ImportPlan":
        info = conn.execute(f"PRAGMA table_info({table})").fetchall()
        unknown = set(header) - {r[1] for r in info}
        if unknown:
            raise HistoryImportError(
                f"{path}: columns {sorted(unknown)} not in table {table}"
            )
        not_null = [r for r in info if r[3]]
        text = frozenset(r[1] for r in not_null if _is_text_affinity(r[2]))

        # The table's *real* primary key, not the export sort order in
        # HISTORY_TABLES — the dedupe has to match what SQLite enforces.
        pk_cols = [r[1] for r in sorted(info, key=lambda r: r[5]) if r[5]]
        if not pk_cols:
            raise HistoryImportError(
                f"{table} has no primary key — a re-import could not tell a "
                "row it already holds from a new one"
            )
        missing_pk = [c for c in pk_cols if c not in header]
        if missing_pk:
            raise HistoryImportError(
                f"{path}: primary-key column(s) {missing_pk} absent from the "
                "CSV header"
            )
        # Not INSERT OR IGNORE: it ignores *every* constraint, so a row that
        # violates NOT NULL disappears without a word — and it dedupes on the
        # unique index, where NULL != NULL, so a nullable PK column
        # (wasde.reference_period, brazil_estimates.report_date) re-inserts a
        # duplicate on every import. The NULL-safe IS comparison does both
        # jobs: skip a row we already hold, raise on anything else.
        return cls(
            table=table,
            header=tuple(header),
            sql=(
                f"INSERT INTO {table} ({','.join(header)}) "
                f"SELECT {','.join('?' * len(header))} WHERE NOT EXISTS ("
                f"SELECT 1 FROM {table} WHERE "
                + " AND ".join(f"{c} IS ?" for c in pk_cols)
                + ")"
            ),
            pk_index=tuple(header.index(c) for c in pk_cols),
            not_null_text=text,
            not_null_other=frozenset(r[1] for r in not_null) - text,
        )

    def bind(self, row: list[str], path: str) -> list[object]:
        """One CSV row → this statement's parameters.

        Resolving the ""↔NULL ambiguity is the interesting half. csv.writer
        renders both NULL and "" as an empty field, so a blank cell alone
        cannot say which one it was. A NOT NULL column settles it: it could
        never have held NULL, so its blank was an empty string — and
        pipeline.store._str_cols defaults missing text to "" for exactly
        these columns, so those empty strings are real. gulf_bids.delivery
        is the live case.

        For a *nullable* column nothing settles it, and the blank reads back
        as NULL. That is a narrowing, not a resolution: a stored "" returns
        as NULL. It is unobservable today because no layer can put "" in a
        nullable column of a history table — gulf_bids rejects an unknown
        sale_type (fetchers/gulf_bids.py:177, :564) and an unmapped freight
        term (:585), and forward_curve builds label/ticker from format
        strings (fetchers/forward_curve.py:92, :94). Should a layer ever
        start writing "" where NULL is allowed, that column stops
        round-tripping, and the fix belongs at the write end — store NULL
        for "not given", per invariant 2.

        A blank in a NOT NULL *numeric* column is neither case: this export
        cannot produce one, so the CSV is corrupt and the run must stop
        rather than store the text "" in a REAL column.
        """
        out: list[object] = []
        # strict: a row with the wrong number of fields is a corrupt CSV, not
        # a row to pad or truncate into shape.
        for col, cell in zip(self.header, row, strict=True):
            if cell != "":
                out.append(cell)
            elif col in self.not_null_text:
                out.append("")
            elif col in self.not_null_other:
                raise HistoryImportError(
                    f"{path}: blank cell in NOT NULL non-text column '{col}' "
                    "— the CSV is corrupt (this export cannot produce one)"
                )
            else:
                out.append(None)
        return out + [out[i] for i in self.pk_index]


def import_history() -> int:
    """Seed the DB from committed history CSVs. Returns rows inserted.

    Missing directory or missing per-table files are normal (first run,
    or a table that has never exported). A present-but-unloadable CSV
    raises HistoryImportError — the caller must abort before export runs.
    """
    if not os.path.isdir(HISTORY_DIR):
        logger.info("History import: %s not present — nothing to seed", HISTORY_DIR)
        _SEEDED_TABLES.update(HISTORY_TABLES)
        return 0

    total = 0
    with managed_connection(get_connection()) as conn:
        for table in HISTORY_TABLES:
            path = _csv_path(table)
            if not os.path.exists(path):
                _SEEDED_TABLES.add(table)
                continue
            try:
                with open(path, newline="", encoding="utf-8") as fh:
                    reader = csv.reader(fh)
                    header = next(reader, None)
                    if not header:
                        logger.warning("History import: %s is empty — skipped", path)
                        continue
                    plan = _ImportPlan.build(conn, table, header, path)
                    rows = [plan.bind(raw, path) for raw in reader]
                before = conn.total_changes
                conn.execute("BEGIN")
                try:
                    conn.executemany(plan.sql, rows)
                    conn.execute("COMMIT")
                except Exception:
                    conn.execute("ROLLBACK")
                    raise
                inserted = conn.total_changes - before
                total += inserted
                _SEEDED_TABLES.add(table)
                logger.info(
                    "History import: %s ← %d rows (%d already held)",
                    table,
                    inserted,
                    len(rows) - inserted,
                )
            except HistoryImportError:
                raise
            except Exception as exc:
                raise HistoryImportError(f"{path}: {exc}") from exc
    logger.info("History import complete: %d rows across %d tables", total, len(HISTORY_TABLES))
    return total


def _csv_shape(path: str) -> tuple[int, list[str]]:
    """(data rows excluding header, header columns) of an existing CSV.

    Returns (0, []) when the file is absent — a first export has nothing
    to regress against.
    """
    if not os.path.exists(path):
        return 0, []
    with open(path, newline="", encoding="utf-8") as fh:
        reader = csv.reader(fh)
        header = next(reader, None) or []
        return sum(1 for _ in reader), header


def export_history() -> int:
    """Dump every history table to data/history/<table>.csv. Returns rows.

    Each file is written to a temp path and atomically renamed so a
    mid-write crash never leaves a truncated CSV for git to commit.
    Empty tables are skipped (never overwrite a populated CSV with an
    empty file — a table can be empty because its fetch layer failed).

    A *shrinking* export is refused for the same reason. The empty guard
    alone is not enough: a local DB that is merely behind the committed
    CSVs (import_history() not run first, or a layer that fetched fewer
    rows than last time) would otherwise silently replace good history
    with a shorter file. Set MIRROR_HISTORY_ALLOW_SHRINK=1 to override
    when a shrink is genuinely intended (a deliberate prune or a schema
    change that drops rows).

    AUTHORITATIVE_STATE_TABLES are the exception: there an absent row is
    itself the state, so they export verbatim (empty included) once
    import_history() has seeded them in this process.
    """
    allow_shrink = os.getenv("MIRROR_HISTORY_ALLOW_SHRINK", "").strip() == "1"
    total = 0
    with managed_connection(get_connection()) as conn:
        # Before any file is written: data/history/ is public by construction,
        # and a private layer's dated freshness row there would publish when
        # the desk last ran it (#567). In GitHub Actions — the only committer
        # of data/history/ — that is the breach: refused, never blanked. On a
        # desk it is the private switch doing its job: one WARNING, proceed
        # (owner decision on #567, option B).
        freshness = conn.execute("SELECT * FROM data_freshness")
        columns = [d[0] for d in freshness.description]
        check_history_export(dict(zip(columns, row, strict=True)) for row in freshness.fetchall())
        os.makedirs(HISTORY_DIR, exist_ok=True)
        for table, pk_cols in HISTORY_TABLES.items():
            cursor = conn.execute(
                f"SELECT * FROM {table} ORDER BY {', '.join(pk_cols)}"
            )
            rows = cursor.fetchall()
            header = [d[0] for d in cursor.description]
            path = _csv_path(table)
            if table in AUTHORITATIVE_STATE_TABLES:
                # Absence of a row *is* the state (a cleared streak), so the
                # empty and shrink guards below would freeze stale state in
                # the CSV — the defect of #492. Write the table verbatim,
                # but only when this process seeded it from the CSV first;
                # an un-imported local DB knows nothing and must not clobber.
                if table not in _SEEDED_TABLES and not allow_shrink:
                    existing_rows, _ = _csv_shape(path)
                    if existing_rows:
                        logger.error(
                            "History export: %s is authoritative state but "
                            "import_history() did not seed it in this process "
                            "— CSV left untouched (%d rows). Run import_history() "
                            "first, or set MIRROR_HISTORY_ALLOW_SHRINK=1.",
                            table,
                            existing_rows,
                        )
                        continue
                existing_rows, _ = _csv_shape(path)
                if len(rows) < existing_rows:
                    logger.info(
                        "History export: %s state shrank %d → %d rows (cleared state)",
                        table,
                        existing_rows,
                        len(rows),
                    )
                tmp_path = path + ".tmp"
                with open(tmp_path, "w", newline="", encoding="utf-8") as fh:
                    writer = csv.writer(fh)
                    writer.writerow(header)
                    writer.writerows(rows)
                os.replace(tmp_path, path)
                total += len(rows)
                logger.info("History export: %s → %d rows", table, len(rows))
                continue
            if not rows:
                logger.warning("History export: %s is empty — CSV left untouched", table)
                continue
            existing_rows, existing_header = _csv_shape(path)
            if len(rows) < existing_rows and not allow_shrink:
                logger.error(
                    "History export: %s would shrink %d → %d rows — CSV left "
                    "untouched. Run import_history() first, or set "
                    "MIRROR_HISTORY_ALLOW_SHRINK=1 if the shrink is intended.",
                    table,
                    existing_rows,
                    len(rows),
                )
                continue
            # A DB older than the schema (CREATE TABLE IF NOT EXISTS never
            # adds columns to an existing table) exports fewer columns and
            # would drop a whole field from the committed history. Row count
            # is unchanged in that case, so it needs its own guard.
            dropped = [c for c in existing_header if c not in header]
            if dropped and not allow_shrink:
                logger.error(
                    "History export: %s would drop column(s) %s — CSV left "
                    "untouched. The local DB predates the current schema; "
                    "recreate it, or set MIRROR_HISTORY_ALLOW_SHRINK=1 if the "
                    "columns were removed on purpose.",
                    table,
                    dropped,
                )
                continue
            tmp_path = path + ".tmp"
            with open(tmp_path, "w", newline="", encoding="utf-8") as fh:
                writer = csv.writer(fh)
                writer.writerow(header)
                writer.writerows(rows)
            os.replace(tmp_path, path)
            total += len(rows)
            logger.info("History export: %s → %d rows", table, len(rows))
    logger.info("History export complete: %d rows across %d tables", total, len(HISTORY_TABLES))
    return total
