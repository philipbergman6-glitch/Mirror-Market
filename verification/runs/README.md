# Verify run logs

One JSON file per edition per verify run, written by `scripts/ci_verify.py`
(the verify workflow, `.github/workflows/verify-census.yml`, AL3 #642). They
say which edition was read and from what; the records themselves are in
`../records/`. The ledger page does not read these. The workflow does: they are
how a run knows which editions are already censused and which checks still
wait on a publisher.

- **Layout:** `<YYYY-MM-DD of the run>/<verified_at>-run<publisher run id>.json`.
  Created once, never rewritten.
- **Fields:** `verified_at`; `verify_run` (the Actions run URL); `task`
  (`census` of a new edition, or `retry` of pending checks); `ledger_edition`
  (`L-YYYY-MM-DD-n` on the weekly edition, else `null`); `edition` (the
  publisher `workflow`, `run_id`, `run_attempt`, `run_url`, `published_at` =
  when its deploy step finished, and the Pages `artifact_id`, `artifact_name`,
  GitHub's `artifact_digest` of the zip and `artifact_tar_sha256` of the
  `artifact.tar` the deploy published); `unavailable` (why the edition could
  not be read, else `null`); `checks` (per check: its `records` file, the
  `results` it wrote, and `crashed` with the reason when it did not finish).
- **Never `data/history/`:** the history-guard never sees this directory.
