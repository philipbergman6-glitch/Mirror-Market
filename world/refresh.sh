#!/usr/bin/env bash
# Mirror World daily refresh: current data in, every exporter run, smoke-checked, then deployed.
#
#   ./refresh.sh                     full refresh, deploy to the Vercel project linked in .vercel/
#   ./refresh.sh --no-deploy         everything except the deploy
#   ./refresh.sh --allow-fail a,b    deploy even if these exporters fail (their previous file stays)
#   ./refresh.sh --scheduled         launchd entry (fires hourly): runs only from 07:00 Europe/London,
#                                    once a deploy succeeded today it stops, and at most 3 attempts a day
#
# Steps (each timed in the log, .cache/refresh-logs/refresh-<UTC>.log):
#   1. preflight     tools, repo venv, Vercel link (only when deploying)
#   2. repo          a clean clone of Mirror-Market main in .cache/repo (fetch --depth 1). The
#                    owner's checkout is never pulled, written or switched.
#   3. seed          CI's verified DB from R2 via the repo's own `scripts/db_snapshot.py pull
#                    --require-fresh` (history tables cleared; the committed CSVs refill them)
#  3b. board         main.run(): the repo's fast-refresh layers + contract_bars into that seed
#   4. archive       the outgoing edition (data/*.json, landed freight files, edition DB) to
#                    .cache/editions/<stamp>/, for rollback and the before/after report
#   5. world         export_world.py (copies the seed, imports history CSVs, refreshes the
#                    price/FX/curve layers into the copy, writes data/world.json)
#   6. briefing      archives this edition's briefing into the copy, so overnight can compare
#   7. exporters     every mods/export_*.py in dependency order; new exporters run last. One
#                    failure is logged and the rest still run.
#   8. checks        every data/*.json parses and was written by this run; landed freight in date
#   9. smoke         desk, phone and ?earth=real: zero JS errors, no failed data request, a world
#  10. deploy        `vercel deploy --prod --yes`, then the hosted world.json must carry this edition
# Any failure before the deploy restores the outgoing edition locally and deploys nothing.
{ # The whole script is one block: bash parses it before running, so editing this file while a
  # refresh runs cannot corrupt that run.
set -Eeuo pipefail

BUILD="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
OWNER_REPO="${MW_REPO:-$HOME/Documents/Coding_Projects/Mirror-Market}"
PY="${MW_PY:-$OWNER_REPO/.venv/bin/python}"
CLONE="$BUILD/.cache/repo"
REPO_URL="${MW_REPO_URL:-https://github.com/philipbergman6-glitch/Mirror-Market.git}"
PORT="${MW_PORT:-4521}"
HOSTED="${MW_HOSTED_URL:-https://mirror-world-seven.vercel.app}"
EXPORTER_TIMEOUT="${MW_EXPORTER_TIMEOUT:-900}"
export PATH="/opt/homebrew/bin:/usr/local/bin:$HOME/.local/bin:/usr/bin:/bin:/usr/sbin:/sbin:$PATH"

# Exporters in dependency order. Anything matching mods/export_*.py that is in neither list runs
# after these, alphabetically.
ORDER=(
  contracts    # names the listed contract behind every leg in data/world.json
  chinaimport  # data/chinaimport.json, read by landed
  landed       # newest World Perspectives freight + EC FOB; reads chinaimport.json
  calendar     # reads world.json (edition date) and landed.json
  cyclones     # Layers 34/35
  overnight    # world.json against the prior edition's archived briefing
  argentina brazil eu logistics news pace policy spreads
  options      # newest stored evening book (refresh/options_fetch.sh) whose session the DB has
)
# Exporters the refresh does not run, with the reason (printed in every log and summary).
# (macOS ships bash 3.2: no associative arrays, so this is a function.)
SKIP_NAMES="intraday"
skip_reason() {
  case "$1" in
    intraday) echo "writes the local feed's 'not running' file; the hosted copy serves data/intraday.hosted.json" ;;
    *) echo "" ;;
  esac
}

DEPLOY=1
SCHEDULED=0
ALLOW_FAIL=","
while [[ $# -gt 0 ]]; do
  case "$1" in
    --no-deploy) DEPLOY=0 ;;
    --scheduled) SCHEDULED=1 ;;
    --allow-fail) ALLOW_FAIL=",${2:?--allow-fail needs a comma list},"; shift ;;
    -h|--help) sed -n '2,24p' "$0"; exit 0 ;;
    *) echo "unknown flag: $1" >&2; exit 2 ;;
  esac
  shift
done

STAMP="$(date -u +%Y%m%dT%H%M%SZ)"
TODAY_UTC="$(date -u +%F)"
LOGDIR="$BUILD/.cache/refresh-logs"
mkdir -p "$LOGDIR"

# The schedule gate. The repo's CI lands the CBOT board by ~06:05 UTC (cron-job.org fires the board
# slot at 01:00 New York) and the nightly deploy by ~04:10 UTC at the latest, so 07:00 London is
# after both in winter and summer. launchd uses the Mac's own zone, so the plist fires hourly and
# this gate decides in Europe/London. A missed hour (Mac asleep) runs on wake.
STATE="$BUILD/.cache/refresh-state"
mkdir -p "$STATE"
if [[ $SCHEDULED -eq 1 ]]; then
  LONDON_DAY="$(TZ=Europe/London date +%F)"; LONDON_HOUR="$(TZ=Europe/London date +%H)"
  [[ "$LONDON_HOUR" < "07" ]] && exit 0
  [[ -f "$STATE/$LONDON_DAY.deployed" ]] && exit 0
  tries=$(( $(cat "$STATE/$LONDON_DAY.attempts" 2>/dev/null || echo 0) ))
  [[ $tries -ge 3 ]] && exit 0
  echo $(( tries + 1 )) > "$STATE/$LONDON_DAY.attempts"
  find "$STATE" -type f -mtime +30 -delete 2>/dev/null || true
fi
LOG="$LOGDIR/refresh-$STAMP.log"
exec > >(tee -a "$LOG") 2>&1

LOCK="$BUILD/.cache/refresh.lock"
if ! mkdir "$LOCK" 2>/dev/null; then
  echo "FAIL: another refresh holds $LOCK (remove it if no refresh is running)"; exit 1
fi
SERVER_PID=""
cleanup() {
  [[ -n "$SERVER_PID" ]] && kill "$SERVER_PID" 2>/dev/null || true
  rmdir "$LOCK" 2>/dev/null || true
}
trap cleanup EXIT

T0=$(date +%s)
TIMES=()
FAILED=()
ARCHIVE=""
ROLLED_BACK=0

log() { printf '[%s] %s\n' "$(date -u +%H:%M:%S)" "$*"; }
die() { log "FAIL: $*"; rollback; summary; exit 1; }

rollback() {
  [[ -z "$ARCHIVE" || $ROLLED_BACK -eq 1 ]] && return 0
  ROLLED_BACK=1
  local failed_dir="$BUILD/.cache/editions/failed-$STAMP"
  mkdir -p "$failed_dir"
  cp -p "$BUILD"/data/*.json "$failed_dir/" 2>/dev/null || true
  cp -p "$ARCHIVE"/data/*.json "$BUILD/data/"
  cp -p "$ARCHIVE/landed_register.yml" "$BUILD/mods/landed_register.yml"
  rm -rf "$BUILD/mods/landed_assumptions" && cp -Rp "$ARCHIVE/landed_assumptions" "$BUILD/mods/landed_assumptions"
  if [[ -f "$ARCHIVE/mirror_market.db" ]]; then cp -p "$ARCHIVE/mirror_market.db" "$BUILD/.cache/mirror_market.db"; fi
  log "rolled back: the outgoing edition is restored; this run's files are in $failed_dir"
}

# step <name> <command...>: run, time, log. Returns the command's exit code.
step() {
  local name="$1"; shift
  local s=$(date +%s) rc=0
  log "▶ $name"
  "$@" || rc=$?
  local dt=$(( $(date +%s) - s ))
  TIMES+=("$(printf '%-22s %4ss  %s' "$name" "$dt" "$([[ $rc -eq 0 ]] && echo ok || echo "FAILED (exit $rc)")")")
  log "◀ $name: $([[ $rc -eq 0 ]] && echo ok || echo "FAILED exit $rc") in ${dt}s"
  return $rc
}

# in_repo [--timeout S] <command...>: run from the clone with the owner checkout's API keys in the
# environment. The timeout is a SIGALRM armed before exec (macOS has no coreutils timeout); it
# survives the exec chain, so an exporter hung on a socket is killed, exit 142.
in_repo() {
  local secs=0
  if [[ "$1" == "--timeout" ]]; then secs="$2"; shift 2; fi
  (cd "$CLONE" && exec perl -e 'alarm shift @ARGV; exec @ARGV or die "exec: $!"' "$secs" \
    "$PY" "$BUILD/refresh/repo_env.py" "$OWNER_REPO" "$@")
}

summary() {
  echo
  echo "════ refresh $STAMP summary ════"
  [[ ${#TIMES[@]} -gt 0 ]] && printf '%s\n' "${TIMES[@]}"
  for k in $SKIP_NAMES; do echo "skipped $k: $(skip_reason "$k")"; done
  [[ ${#FAILED[@]} -gt 0 ]] && echo "FAILED: ${FAILED[*]}"
  if [[ -n "$ARCHIVE" ]]; then
    local after="$BUILD/data"
    if [[ $ROLLED_BACK -eq 1 ]]; then after="$BUILD/.cache/editions/failed-$STAMP"; echo "(AFTER = this run's refused files; the site keeps BEFORE)"; fi
    python3 "$BUILD/refresh/summary.py" "$ARCHIVE/data" "$after" || true
  fi
  echo "total $(( $(date +%s) - T0 ))s · log $LOG"
}

# ── 1. preflight ────────────────────────────────────────────────────────────
preflight() {
  [[ -x "$PY" ]] || { echo "no repo venv python at $PY"; return 1; }
  [[ -f "$OWNER_REPO/config.py" ]] || { echo "no Mirror-Market checkout at $OWNER_REPO"; return 1; }
  for t in git node python3; do command -v "$t" >/dev/null || { echo "missing $t"; return 1; }; done
  [[ -x "${MW_CHROME:-/Applications/Google Chrome.app/Contents/MacOS/Google Chrome}" ]] || { echo "no Chrome for the smoke"; return 1; }
  [[ -d "$BUILD/node_modules/playwright-core" ]] || { echo "playwright-core missing: run npm install in $BUILD"; return 1; }
  if [[ $DEPLOY -eq 1 ]]; then
    command -v vercel >/dev/null || { echo "missing vercel CLI"; return 1; }
    [[ -f "$BUILD/.vercel/project.json" ]] || { echo "no .vercel/project.json: this folder is not linked to the Vercel project"; return 1; }
  fi
  [[ -f "$BUILD/data/world.json" ]] || { echo "no current data/world.json to archive"; return 1; }
  if lsof -nP -iTCP:"$PORT" -sTCP:LISTEN >/dev/null 2>&1; then echo "port $PORT is busy (set MW_PORT)"; return 1; fi
  echo "build $BUILD · deploy $DEPLOY · allow-fail ${ALLOW_FAIL//,/ }"
}
step preflight preflight || die "preflight"

# ── 2. repo clone at main ───────────────────────────────────────────────────
sync_repo() {
  if [[ ! -d "$CLONE/.git" ]]; then
    git clone --quiet --depth 1 --branch main "$REPO_URL" "$CLONE" || return 1
  else
    git -C "$CLONE" fetch --quiet --depth 1 origin main || return 1
    git -C "$CLONE" checkout --quiet --force --detach FETCH_HEAD || return 1
  fi
  git -C "$CLONE" log -1 --format='repo main %h · %cd · %s' --date=iso-strict
}
step repo sync_repo || die "could not sync the repo clone"

# ── 3. CI's verified DB from R2 ─────────────────────────────────────────────
pull_seed() {
  local db="$CLONE/data/storage/mirror_market.db"
  mkdir -p "$(dirname "$db")"
  rm -f "$db" "$db-wal" "$db-shm"
  in_repo --timeout 600 "$PY" scripts/db_snapshot.py --db "$db" pull --require-fresh || return 1
  [[ -s "$db" ]] || { echo "no seed placed (no_seed or stale_seed: see the line above)"; return 1; }
}
step seed pull_seed || die "R2 seed"

# ── 3b. the board on top of the seed ────────────────────────────────────────
# The repo's own fast refresh (config.FAST_REFRESH_LAYERS: prices, currencies, forward_curve) plus
# Layer 11b contract_bars, run by main.run() into the clone's seed DB, over the short window the seed
# allows. The seed can lag the board by a session (the CI board slot may not have run or advanced
# it); contract_bars is what the briefing's named series, contracts.json and spreads read, and the
# fast refresh does not carry it. export_world.py then copies this DB.
board() {
  in_repo --timeout 900 "$PY" -c 'import sys, main, config
sys.exit(main.run(layer_keys=tuple(config.FAST_REFRESH_LAYERS) + ("contract_bars",), history_period=main.FAST_REFRESH_HISTORY_PERIOD))' || return 1
  sqlite3 "$CLONE/data/storage/mirror_market.db" \
    "SELECT 'board: prices to ' || (SELECT MAX(Date) FROM prices WHERE commodity='Soybeans') || ', contract_bars to ' || (SELECT MAX(Date) FROM contract_bars WHERE commodity='Soybeans')"
}
step board board || die "board refresh into the seed"

# ── 4. archive the outgoing edition ─────────────────────────────────────────
archive_edition() {
  local gen
  gen="$(python3 -c 'import json,sys;print(json.load(open(sys.argv[1]))["generated_at"][:19].replace(":",""))' "$BUILD/data/world.json")"
  local a="$BUILD/.cache/editions/$gen"
  if [[ ! -d "$a/data" ]]; then
    mkdir -p "$a/data" || return 1
    cp -p "$BUILD"/data/*.json "$a/data/" || return 1
    cp -p "$BUILD/mods/landed_register.yml" "$a/" || return 1
    cp -Rp "$BUILD/mods/landed_assumptions" "$a/landed_assumptions" || return 1
  fi
  if [[ ! -f "$a/mirror_market.db" && -f "$BUILD/.cache/mirror_market.db" ]]; then
    cp -p "$BUILD/.cache/mirror_market.db" "$a/mirror_market.db" || return 1
  fi
  rm -rf "$BUILD/.cache/editions/briefings/pending"
  # keep the 14 newest edition archives and failed runs; the 65 MB edition DB only in the newest 2
  ls -1d "$BUILD"/.cache/editions/20* 2>/dev/null | sort -r | tail -n +3 | while read -r d; do rm -f "$d/mirror_market.db"; done
  ls -1d "$BUILD"/.cache/editions/20* 2>/dev/null | sort -r | tail -n +15 | xargs rm -rf 2>/dev/null || true
  ls -1d "$BUILD"/.cache/editions/failed-* 2>/dev/null | sort -r | tail -n +15 | xargs rm -rf 2>/dev/null || true
  ls -1t "$LOGDIR"/refresh-*.log 2>/dev/null | tail -n +61 | xargs rm -f 2>/dev/null || true
  ARCHIVE="$a"  # set only once complete: rollback restores from it
  echo "outgoing edition archived to $a"
}
step archive archive_edition || die "archive"

# ── 5. world.json ───────────────────────────────────────────────────────────
world() {
  in_repo --timeout 1800 "$PY" "$BUILD/export_world.py" || return 1
  python3 - "$BUILD/data/world.json" "$TODAY_UTC" <<'PY'
import json, sys
w = json.load(open(sys.argv[1]))
assert w.get("generated_at", "")[:10] == sys.argv[2], f"world.json generated_at {w.get('generated_at')} is not today {sys.argv[2]}"
assert len(w.get("markets") or {}) >= 8, "world.json has fewer than 8 markets"
h = w["markets"]["cbot"]["blocks"]["price"]["data"]["headline"]
assert h.get("home_value") is not None and h.get("as_of"), "no CBOT headline close"
print(f"world.json ok: {len(w['markets'])} markets, CBOT {h['home_value']} {h['home_unit']} on {h['as_of']}")
PY
}
step world world || die "export_world.py"

# ── 6. archive this edition's briefing (overnight compares against the prior one) ──
# TZ=UTC: the orchestrator files the row under date.today(), and the edition date is a UTC date.
briefing() { TZ=UTC in_repo --timeout 900 "$PY" "$BUILD/refresh/archive_briefing.py" "$BUILD/.cache/editions/briefings"; }
step briefing briefing || die "briefing archive"

# ── 7. every exporter ───────────────────────────────────────────────────────
RUN_START_EPOCH=$(date +%s)
RUN=()
for n in "${ORDER[@]}"; do [[ -f "$BUILD/mods/export_$n.py" ]] && RUN+=("$n") || log "note: ordered exporter $n not found"; done
for f in "$BUILD"/mods/export_*.py; do
  n="$(basename "$f" .py)"; n="${n#export_}"
  [[ " ${ORDER[*]} " == *" $n "* || " $SKIP_NAMES " == *" $n "* ]] && continue
  log "discovered new exporter $n: runs after the ordered list"
  RUN+=("$n")
done
OK_RUN=()
for n in "${RUN[@]}"; do
  if step "export_$n" in_repo --timeout "$EXPORTER_TIMEOUT" "$PY" "$BUILD/mods/export_$n.py"; then
    OK_RUN+=("$n")
  else
    FAILED+=("$n")
  fi
done

# ── 8. checks on the files ──────────────────────────────────────────────────
check_files() {
  python3 - "$BUILD/data" "$RUN_START_EPOCH" "$TODAY_UTC" ${OK_RUN[@]+"${OK_RUN[@]}"} <<'PY'
import json, sys
from datetime import date, datetime, timezone
from pathlib import Path
d, start, today, ran = Path(sys.argv[1]), int(sys.argv[2]), sys.argv[3], sys.argv[4:]
bad = []
for p in sorted(d.glob("*.json")):
    try:
        json.loads(p.read_text())
    except json.JSONDecodeError as e:
        bad.append(f"{p.name} does not parse: {e}")
for n in ran:  # every exporter that exited 0 must have written its file in this run
    p = d / f"{n}.json"
    if not p.exists() or p.stat().st_mtime < start:
        bad.append(f"{n} exited 0 but {n}.json was not written by this run")
# Landed freight (world/build.py check_landed is the same rule). `expires_on` is entry + 7 days and the
# entry is re-made every run, so it rolls forward; the real limit is the issue-age budget. Past it the
# exporter marks freight n/a with its reason and the mod still publishes (#742).
landed = json.loads((d / "landed.json").read_text())
fr = landed.get("freight") or {}
cross = (landed.get("freight_checks") or {}).get("cdfi") or {}
if cross.get("state") == "n/a" and not landed.get("freight_fallback"):
    print(f"WARNING: landed CDFI cross-check n/a, {cross.get('reason')}")
if fr.get("state") == "n/a":
    if fr.get("reason"):
        print(f"WARNING: landed publishes, {fr['reason']}")
    else:
        bad.append("landed.json freight is n/a without a reason")
    # World Perspectives withheld: the Shanghai CDFI prices the routes it covers inside its own budget (#742).
    fb = landed.get("freight_fallback")
    if fb and fb.get("state") == "n/a":
        if fb.get("reason"):
            print(f"WARNING: landed second freight source withheld, {fb['reason']}")
        else:
            bad.append("landed.json freight fallback is n/a without a reason")
    elif fb and fb.get("state") != "ok":
        bad.append(f"landed.json freight fallback state is {fb.get('state')}, not ok or n/a")
    elif fb:
        fage = date.fromisoformat(today).toordinal() - date.fromisoformat(str(fb["date"])[:10]).toordinal()
        print(f"landed freight: {fb.get('publisher')} of {fb['date']} prices {len(fb.get('applied') or [])} route(s), "
              f"{int(fb['max_age_days']) - fage} days left in its {fb['max_age_days']}-day budget")
        if fage > int(fb["max_age_days"]):
            bad.append(f"landed.json freight fallback {fb['date']} is {fage} days old, past its "
                       f"{fb['max_age_days']}-day budget, but applied")
elif fr.get("state") != "ok":
    bad.append(f"landed.json freight state is {fr.get('state')}, not ok or n/a")
elif not fr.get("issue_date") or not fr.get("expires_on") or fr.get("max_issue_age_days") is None:
    bad.append("landed.json freight lacks issue_date / expires_on / max_issue_age_days")
else:
    t = date.fromisoformat(today)
    issue = date.fromisoformat(fr["issue_date"][:10])
    last_ok = issue.toordinal() + int(fr["max_issue_age_days"])
    left = last_ok - t.toordinal()
    print(f"landed freight: World Perspectives issue {issue}, loading {fr.get('window_start')} to {fr.get('window_end')}, "
          f"entry expires {fr['expires_on']}, issue within its {fr['max_issue_age_days']}-day budget until "
          f"{date.fromordinal(last_ok)} ({left} days)")
    if left < 0:
        bad.append(f"landed.json freight issue {issue} is past its {fr['max_issue_age_days']}-day budget, but not withheld")
    elif left <= 2:
        print(f"WARNING: the freight issue leaves its age budget in {left} days and no newer issue is published yet")
for b in bad:
    print("CHECK FAILED:", b)
sys.exit(1 if bad else 0)
PY
}
step checks check_files || FAILED+=("checks")

# ── 9. smoke ────────────────────────────────────────────────────────────────
smoke() {
  (cd "$BUILD" && exec python3 -m http.server "$PORT" --bind 127.0.0.1 >/dev/null 2>&1) &
  SERVER_PID=$!
  for _ in $(seq 1 20); do curl -fsS -o /dev/null "http://127.0.0.1:$PORT/" 2>/dev/null && break; sleep 0.5; done
  local rc=0
  node "$BUILD/refresh/smoke.mjs" --url "http://127.0.0.1:$PORT/" --out "$BUILD/lab/refresh-smoke" --expect-date "$TODAY_UTC" || rc=$?
  kill "$SERVER_PID" 2>/dev/null || true; SERVER_PID=""
  return $rc
}
step smoke smoke || FAILED+=("smoke")

# ── gate ────────────────────────────────────────────────────────────────────
BLOCKING=()
for f in ${FAILED[@]+"${FAILED[@]}"}; do [[ "$ALLOW_FAIL" == *",$f,"* ]] || BLOCKING+=("$f"); done
if [[ ${#BLOCKING[@]} -gt 0 ]]; then
  die "blocking failures: ${BLOCKING[*]} (nothing deployed)"
fi
[[ ${#FAILED[@]} -gt 0 ]] && log "allowed failures (previous file kept): ${FAILED[*]}"

# ── 10. deploy ──────────────────────────────────────────────────────────────
deploy() {
  (cd "$BUILD" && vercel deploy --prod --yes) || return 1
  local want got
  want="$(python3 -c 'import json,sys;print(json.load(open(sys.argv[1]))["generated_at"])' "$BUILD/data/world.json")"
  for _ in 1 2 3 4 5 6; do
    got="$(curl -fsS "$HOSTED/data/world.json?r=$STAMP" | python3 -c 'import json,sys;print(json.load(sys.stdin)["generated_at"])' 2>/dev/null || true)"
    [[ "$got" == "$want" ]] && { echo "hosted world.json carries $got"; return 0; }
    sleep 10
  done
  echo "hosted world.json reads '$got', expected '$want'"; return 1
}
if [[ $DEPLOY -eq 1 ]]; then
  step deploy deploy || { log "FAIL: deploy (the local edition is built and checked; the hosted site is unchanged or unverified)"; summary; exit 1; }
  # The edition is published: its briefing becomes the prior edition for tomorrow's overnight.
  mv "$BUILD"/.cache/editions/briefings/pending/*.json "$BUILD/.cache/editions/briefings/" 2>/dev/null || true
  touch "$STATE/$(TZ=Europe/London date +%F).deployed"
else
  log "deploy skipped (--no-deploy); the edition is built locally, its briefing stays pending"
fi
summary
log "done"
exit 0
}
