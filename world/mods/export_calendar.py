"""Mirror World mod: calendar. The release calendar for the next 14 days.

Run from the Mirror-Market repo root:
    cd ~/Documents/Coding_Projects/Mirror-Market && .venv/bin/python <worktree>/mods/export_calendar.py

Source: analysis.futures.events.build_calendar + events_within, exactly as the
repo's workstation uses them: the next release of each source, as of the
edition date. Nothing here computes or repeats a date.
"""
from __future__ import annotations

import json
import sys
from datetime import date
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent))
import _edition as E  # noqa: E402

from analysis.futures import events as ev  # noqa: E402
from analysis.futures.release_schedule import (  # noqa: E402
    NASS_CALENDAR_URL,
    PUBLISHED_DATES,
    SCHEDULE_CHECKED_ON,
)
from pipeline.connection import get_connection  # noqa: E402

WINDOW_DAYS = 14      # the page shows the edition date plus the next 14 calendar days
LOOKAHEAD_DAYS = 45   # the workstation's own horizon, for "next after the window"

# The snapshot's rows for these two weekly layers lagged the deploy run's record
# (eia 9 Nov vs 23 Nov, ec_oilseeds 11 Nov vs 25 Nov), so build_calendar flagged
# them stale against the ledger beside it. Refresh into this worktree's copy only.
REFRESH = ("ec_oilseeds", "eia")
# A failed refresh is carried into the JSON with its reason and rendered as an n/a
# line on the page: the calendar itself needs no network, so it is not withheld.
# Under --no-refresh the edition DB stays frozen: each layer is recorded as not asked (ok null,
# never false: nothing failed), and its observation dates are the DB's own.
refresh_status = []
if E.NO_REFRESH:
    refresh_status = [{"layer": key, "ok": None,
                       "reason": "not re-fetched for this edition: the edition DB's own rows"} for key in REFRESH]
for key in (() if E.NO_REFRESH else REFRESH):
    try:
        ok = E.refresh(key)[key]
        reason = None if ok else "the layer run did not record a success"
    except Exception as exc:  # noqa: BLE001 (network, upstream or parse failure: recorded, never swallowed)
        ok, reason = False, f"{type(exc).__name__}: {exc}"
    if not ok:
        print(f"WARNING: refresh of {key} failed ({reason}); its observation dates are the snapshot's", file=sys.stderr)
    refresh_status.append({"layer": key, "ok": ok, "reason": reason})

# The edition date is the one the globe stamps (world.json generated_at), so the
# page's "today" and the calendar's as-of are the same fact.
world = json.loads((E.DATA / "world.json").read_text())
generated = world.get("generated_at")
if not generated:
    sys.exit("world.json has no generated_at: cannot fix the edition date")
AS_OF = date.fromisoformat(str(generated)[:10])

conn = get_connection()
try:
    calendar = ev.build_calendar(conn, as_of=AS_OF, horizon_days=LOOKAHEAD_DAYS)
finally:
    conn.close()

within = ev.events_within(calendar, WINDOW_DAYS)

# CONAB's grain survey date is a cadence rule in the repo ("rule"), not CONAB's calendar. Checked
# 2026-12-01: CONAB's grain page lists the 2026/27 surveys of 15 Oct and 13 Nov (09:00) and no
# December date (gov.br/conab .../safras/safra-de-graos; the 2026 calendar PDF was not reachable).
# A rule-derived day is not shown as a date: the release is listed as "date not yet confirmed".
# NASS Fats & Oils is a publisher-dated row until NASS's own calendar runs out (it carried 2026
# only when transcribed); past it the module falls back to a labelled cadence date, listed here
# as unconfirmed with NASS's last scheduled release. Inert while the row is publisher-dated.
_nass_last = max(PUBLISHED_DATES["nass_crush"])
UNCONFIRMED = {
    "conab": {
        "reason": "date not yet confirmed",
        "context": "2026/27 surveys so far: 15 Oct, 13 Nov",
        "checked_on": "2026-12-01",
        "checked_url": "https://www.gov.br/conab/pt-br/atuacao/informacoes-agropecuarias/safras/safra-de-graos",
    },
    "nass_crush": {
        "reason": "date not yet published by NASS",
        "context": f"NASS's release calendar ends at the {_nass_last.day} {_nass_last:%b %Y} release",
        "checked_on": SCHEDULE_CHECKED_ON["nass_crush"].isoformat(),
        "checked_url": NASS_CALENDAR_URL,
    },
}
unconfirmed = []
for e in list(calendar):
    u = UNCONFIRMED.get(e.source.key)
    if u and e.confidence.value == "rule":
        row = e.to_dict()
        row.pop("days_away", None)
        row.update(rule_date=row.pop("expected_date"), expected_date=None, **u)
        unconfirmed.append(row)
calendar = [e for e in calendar if not any(u["key"] == e.source.key for u in unconfirmed)]
within = [e for e in within if e in calendar]

# The module's what_moves line for ec_oilseeds predates the Cheapest landed board (the Europe
# page no longer prices off it alone). Corrected here, from what data/landed.json reads.
WHAT_MOVES = {"ec_oilseeds": "weekly soybean FOB by origin, the price legs of Cheapest landed"}

rows = []
for e in within:
    row = e.to_dict()
    row["observed_age_days"] = (AS_OF - e.last_observed).days if e.last_observed else None
    row["what_moves"] = WHAT_MOVES.get(row["key"], row["what_moves"])
    rows.append(row)
later = [e.to_dict() for e in calendar if e not in within]
for row in later:
    row["what_moves"] = WHAT_MOVES.get(row["key"], row["what_moves"])
no_date = sorted({s.key for s in ev.EVENT_SOURCES} - {e.source.key for e in calendar}
                 - {u["key"] for u in unconfirmed})

# The module's own wording for each confidence value, taken from a row that carries
# no stale suffix. A value with no clean row gets no legend line rather than invented text.
legend = {}
for e in calendar:
    if not e.stale and e.confidence.value not in legend:
        legend[e.confidence.value] = e.note

E.write("calendar", {
    "as_of": AS_OF.isoformat(),
    "window_days": WINDOW_DAYS,
    "lookahead_days": LOOKAHEAD_DAYS,
    "source": "analysis.futures.events.build_calendar / events_within",
    # Per publisher schedule: WASDE/NOPA and NASS were read on different days.
    "schedule_checked_on": {key: day.isoformat() for key, day in SCHEDULE_CHECKED_ON.items()},
    "refresh": refresh_status,
    "events": rows,
    "later": later,
    "unconfirmed": unconfirmed,
    "no_date_within_lookahead": [
        {"key": k, "name": s.name, "agency": s.agency}
        for k in no_date for s in ev.EVENT_SOURCES if s.key == k
    ],
    "legend": legend,
    "closures": {
        "state": "absent",
        "reason": "not part of the release calendar module",
    },
})
