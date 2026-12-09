# Verify event logs

One JSON file per verify run that found a revised print, written by
`scripts/ci_verify_events.py` (the event step of
`.github/workflows/verify-census.yml`, AL12 #652). An event is a set of value
changes on basket keys of one `data/history/` table and session between two
consecutive snapshot commits (`verify/revisions.py`, read-only). Each event
triggers one check of the edition that displayed the old print; the records
are in `../records/` (`<verified_at>-event-<check>-run<id>-<new snapshot>.jsonl`).
The ledger page does not read these logs. The workflow does: they are how a
run knows which revisions are already checked.

- **Layout:** `<YYYY-MM-DD of the run>/<verified_at>-events.json`. Created
  once, never rewritten. A run with no event due writes nothing.
- **Fields:** `verified_at`; `verify_run`; `task` (`event`); `since` (the
  lookback's start); `not_compared` (tables a snapshot pair could not be
  diffed on, with the reason); `events`, each with `revisions` (their ids),
  `event_class` (`provider_revision` or `pre_final_capture`), `table`,
  `session`, `strata`, `prints` (old and new value with both snapshots),
  `before` / `after` (snapshot sha and commit time), `edition` (the publisher
  run that displayed the old print, or `null`), `checks` (per check: its
  `records` file, the `results`, or why it wrote none), `unscripted` (strata
  no script grades: stratum 1 is the human CME sitting), `note`, and `closed`
  (`false` while a check left a number `not checked`: the next run retries
  it inside the 3-day lookback).
- **What the detector cannot see:** DCE prices (stratum 2) and FX rates
  (stratum 6) are not in `data/history/`, so their revisions raise no event.
- **Never `data/history/`:** the history-guard never sees this directory.
