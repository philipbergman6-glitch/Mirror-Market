# Verification records

One JSON line per checked number, written by the verifier (`verify/`, spec #639)
or, for the human CME sitting, through a reviewed PR. This directory is the
accuracy ledger's only input: `accuracy.html` (`app/accuracy_ledger.py`, AL2 #641)
renders from these files and nothing else, and refuses to render a record the
verifier's own validator (`verify/record.py`) rejects. It is **not** `data/history/`: the history-guard
never sees it.

- **Layout:** `<YYYY-MM-DD of the check>/<verified_at>-<check>.jsonl`. A file is
  created once and never rewritten; a later run writes a new file.
  The verify workflow (`.github/workflows/verify-census.yml`, AL3 #642) names
  its files `<verified_at>-<check>-run<publisher run id>.jsonl` and logs which
  edition each came from in `../runs/`. Records of the weekly ledger edition
  carry `ledger_edition` `L-YYYY-MM-DD-n`; every other record carries `null`.
- **Human sitting (stratum 1, AL11 #651):** `python -m verify cme-sitting --initials XX`
  writes `<verified_at>-cme-sitting.jsonl` here; the person opens a reviewed PR
  with it. Every stratum-1 record is a person's (`human (XX)`); a week with
  no sitting reads `not checked (human step not run)` on the ledger.
- **Event classes (AL12 #652):** every record carries one `event_class`, read
  from the page and the earlier records (`verify/events.py`); where two apply
  the stronger stands and each note is kept in `explanation`. A revised print
  in `data/history/` triggers a check of the edition that displayed the old
  one: `<verified_at>-event-<check>-run<id>-<new snapshot>.jsonl`, tagged
  `provider_revision` or `pre_final_capture` with both prints in
  `explanation`, logged in `../events/`.
- **Schema:** `verify/record.py` → `Record`, the spec's field list in order, plus
  `publisher`. `null` means not learned or not
  applicable, never zero.
- **Never re-graded:** each record stamps the `tolerance_version` it was graded
  under. A tolerance change grades only records written after it.
- **Nothing withheld:** every record carries the displayed value, the
  verifying value, the deltas and the result (owner rule 2026-12-01:
  licensing never gates data). `publisher` names its attribution line in
  `verify/publishers.py`.
