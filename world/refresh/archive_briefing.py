"""Archive the edition's briefing into the edition DB copy, so export_overnight can compare.

Run from the repo clone root (cwd) with the repo venv, after export_world.py:
    python <build>/refresh/archive_briefing.py <build>/.cache/editions/briefings

export_overnight compares today's snapshot against the `briefings` row of the previous edition
date. The copy DB is rebuilt every morning from the R2 seed plus the committed CSVs, so a row this
job archived yesterday would be lost. This script therefore:
  1. re-inserts every briefing row a previous Mirror World edition archived (kept as JSON files in
     the store dir): the prior edition is what this site published, so those rows replace CI's
     row for the same date;
  2. generates today's briefing with the repo's own orchestrator (archive=True, into the copy only);
  3. checks the row exists for the edition date (world.json generated_at) and stages it in
     <store>/pending/; refresh.sh moves it into the store only when the whole build passed.
Hard-fails on a date mismatch (a run straddling midnight) or a missing row.
"""
from __future__ import annotations

import json
import sqlite3
import sys
from datetime import date
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "mods"))
import _edition as E  # noqa: E402  (points every DB seam at <build>/.cache/mirror_market.db)

import app.markets as _am  # noqa: E402

if hasattr(_am, "DB_PATH"):
    _am.DB_PATH = str(E.DB)

COLS = ("briefing_date", "generated_at", "text", "signals_json", "snapshot_json")

store = Path(sys.argv[1]) if len(sys.argv) > 1 else E.BUILD / ".cache" / "editions" / "briefings"
store.mkdir(parents=True, exist_ok=True)
world = json.loads((E.BUILD / "data" / "world.json").read_text())
edition = world["generated_at"][:10]
if date.today().isoformat() != edition:
    sys.exit(f"local date {date.today()} != edition date {edition}: the orchestrator archives under the "
             "local date, so overnight would find no row. Re-run the refresh.")

con = sqlite3.connect(E.DB)
have = [r[1] for r in con.execute("PRAGMA table_info(briefings)")]
if not set(COLS) <= set(have):
    sys.exit(f"briefings table lacks {sorted(set(COLS) - set(have))}: the repo schema changed")
restored = 0
for f in sorted(store.glob("*.json")):
    row = json.loads(f.read_text())
    if row["briefing_date"] >= edition:
        continue  # today's row is regenerated below; never carry a future row
    con.execute(f"INSERT OR REPLACE INTO briefings ({','.join(COLS)}) VALUES ({','.join('?' * len(COLS))})",
                tuple(row[c] for c in COLS))
    restored += 1
con.commit()
con.close()
print(f"archive_briefing: restored {restored} prior Mirror World edition briefing(s)", file=sys.stderr)

from analysis.briefing.orchestrator import generate_briefing_data  # noqa: E402

generate_briefing_data(archive=True)  # writes the `briefings` row for date.today() into the copy

con = sqlite3.connect(E.DB)
con.row_factory = sqlite3.Row
row = con.execute(f"SELECT {','.join(COLS)} FROM briefings WHERE briefing_date = ?", (edition,)).fetchone()
prior = con.execute("SELECT MAX(briefing_date) FROM briefings WHERE briefing_date < ?", (edition,)).fetchone()[0]
con.close()
if row is None:
    sys.exit(f"no briefing row for {edition} after archiving (the orchestrator logs and swallows archive errors)")
pending = store / "pending"  # refresh.sh promotes it into the store only after the whole build passed
pending.mkdir(exist_ok=True)
(pending / f"{edition}.json").write_text(json.dumps(dict(row), ensure_ascii=False))
print(f"archive_briefing: archived {edition}; prior edition briefing on file: {prior}", file=sys.stderr)
if prior is None:
    sys.exit("no prior briefing row: overnight cannot say what changed")
