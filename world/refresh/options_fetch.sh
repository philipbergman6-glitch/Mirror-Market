#!/usr/bin/env bash
# Evening read of the CBOT soy-complex option book, for the next morning's edition.
#
# The book can only be read between a session's close and the next reopen (14:00 to 19:00 CT
# Mon-Thu, Fri 14:00 to Sun 19:00 CT); the 07:00 London refresh is outside that. launchd fires
# this hourly (com.mirrorworld.options); mods/export_options.py --fetch-only decides:
#   exit 0  the session's book is stored (now or earlier) in mods/options_raw/sessions/<session>/
#   exit 3  outside every window: nothing read (the normal hourly no-op)
#   other   the read failed; the next hourly firing inside the window tries again
# The morning refresh (refresh.sh, exporter "options") builds from the newest stored book whose
# session the edition DB has. Nothing here deploys.
set -Eeuo pipefail
BUILD="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
OWNER_REPO="${MW_REPO:-$HOME/Documents/Coding_Projects/Mirror-Market}"
PY="${MW_PY:-$OWNER_REPO/.venv/bin/python}"
CLONE="$BUILD/.cache/repo"   # refresh.sh's clean clone of Mirror-Market main; the owner's checkout is never used
[[ -f "$CLONE/config.py" ]] || { echo "no repo clone at $CLONE: run refresh.sh once first" >&2; exit 2; }
cd "$CLONE"
set +e
"$PY" "$BUILD/mods/export_options.py" --fetch-only
rc=$?
set -e
[[ $rc -eq 3 ]] && exit 0   # outside the window is not a failure
echo "[$(date -u +%FT%TZ)] options fetch exit $rc" >&2
exit $rc
