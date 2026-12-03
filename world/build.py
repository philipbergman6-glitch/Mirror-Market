"""Build one Mirror World edition (contract C1): world.json, every mod's JSON, edition.json.

    python -m world.build --db PATH --out DIR [--no-refresh] [--books DIR] [--prev DIR] [--only a,b]
                          [--timeout S] [--jobs N]

Run from the repo root with the repo's venv. This is refresh.sh steps 5 to 8 in Python, for CI:

  5. world      export_world.py: history CSVs into the DB at --db (in place: --db is the build's
                working copy, never the repo DB), then data/world.json from the site's builders.
  6. briefing   refresh/archive_briefing.py: this edition's briefing row into the DB, so overnight
                can compare it with the prior edition's row (TZ=UTC, as refresh.sh runs it).
  7. exporters  every mods/export_*.py: ORDER first, then any other exporter alphabetically.
                One failure is recorded and the rest still run; an exporter whose dependency
                failed is not run and is recorded failed with that reason. Under --no-refresh up to
                --jobs (default DEFAULT_JOBS) run at once, each when what it waits for has finished
                (waits_for: DEPS, AFTER, and the DB writers world and briefing); with refreshes, one
                at a time. Each keeps its own timeout, from its own start. edition.json lists them in
                plan order, whatever order they finished in.
  8. checks     an exporter is ok only if it exited 0 AND wrote its data/<name>.json in this run
                AND that file parses (plus world.json's own content checks, and landed's freight
                fields). Anything else is failed, with the reason.

--prev DIR is the previous edition bundle (as pulled from R2). Exporters that compare against the
last edition (EU revisions, policy change flags) read ONLY DIR/state/<name>.json and write their
updated state to OUT/state/<name>.json: history for comparison, never data shown again. An exporter
that fails keeps its prior state (copied forward), so one outage does not reset that history.
Without --prev they record "no prior edition".

Companions (COMPANIONS): an exporter may ship named files beside its JSON. The one today is clouds
(#710): data/clouds.webp, the day's NASA satellite cloud texture, checked against the byte count in
clouds.json. A failed exporter's companions are removed with its JSON: no texture outlives its day.
clouds fetches from NASA GIBS even under --no-refresh (that flag freezes the DB; clouds never opens it).

Output in DIR: data/<name>.json per ok exporter (plus its companions), state/<name>.json, and edition.json:
    {edition_date, generated_at, session, exporters: {name: {state, reason, seconds}}, skipped}
  edition_date  world.json's generated_at date (UTC), the date the page stamps; null if world failed
  generated_at  when edition.json was written (UTC)
  session       the CBOT headline close's session date in world.json (the board the edition carries)
  exporters     world, briefing and every mod run; state is "ok" or "failed"
  skipped       exporters the build never runs, with the reason

Exit 0 when world is ok (mods may have failed: the page shows them n/a with their reason).
Exit 1 when world failed. Exit 2 on bad arguments or an output dir that is not a build's.

Nothing is carried over: DIR/data, DIR/state and DIR/edition.json are removed before the run, and
the exporters read only this run's files (DIR/data), the DB at --db and --prev's state/. The Mac build (refresh.sh)
runs the exporters directly with no MW_* environment and keeps its own paths (mods/_edition.py).
"""
from __future__ import annotations

import argparse
import json
import os
import shutil
import signal
import subprocess
import sys
import tempfile
import threading
import time
from collections import deque
from collections.abc import Callable
from concurrent.futures import FIRST_COMPLETED, Future, ThreadPoolExecutor, wait
from dataclasses import dataclass
from datetime import date, datetime, timezone
from pathlib import Path

HERE = Path(__file__).resolve().parent
REPO = HERE.parent

#: Exporters in dependency order (refresh.sh ORDER). Any other mods/export_*.py runs after these,
#: alphabetically.
ORDER = (
    "contracts",    # names the listed contract behind every leg in data/world.json
    "chinaimport",  # data/chinaimport.json, read by landed
    "landed",       # newest World Perspectives freight + EC FOB; reads chinaimport.json
    "calendar",     # reads world.json (edition date)
    "cyclones",     # Layers 34/35
    "overnight",    # world.json against the prior edition's archived briefing
    "argentina", "brazil", "eu", "logistics", "news", "pace", "policy", "spreads",
    "options",      # newest stored option book whose session the DB has
)

#: What each step reads from an earlier step. A step whose dependency failed is not run.
DEPS: dict[str, tuple[str, ...]] = {
    "briefing": ("world",),
    "contracts": ("world",),
    "landed": ("chinaimport",),
    "calendar": ("world",),
    "overnight": ("world", "briefing"),
    "biofuel": ("world",),
    "crush": ("world",),
    "facilities": ("world",),
}

#: Ordering only: a step waits for these to finish, whatever their outcome, but still runs when
#: they fail. calendar after landed is refresh.sh's ORDER (kept; calendar reads no landed file today).
AFTER: dict[str, tuple[str, ...]] = {"calendar": ("landed",)}

#: Steps that write into --db. Every other step starts only after all of these finished, so no
#: exporter reads the DB while it is being written (the sequential build's guarantee, kept).
DB_WRITERS = ("world", "briefing")

#: Steps at once under --no-refresh (a refreshing exporter writes into --db: those run one at a time).
DEFAULT_JOBS = 6

#: Exporters the build never runs, with the reason (recorded in edition.json).
SKIP = {
    "intraday": "the Mac feed's strip only: the site's front page does not load it (world/index.html data-standalone)",
}

#: Files an exporter ships beside its data/<name>.json (#710: the cloud texture). Each must be
#: written by this run; a failed exporter's are removed with its JSON, so no texture outlives its day.
COMPANIONS: dict[str, tuple[str, ...]] = {"clouds": ("clouds.webp",)}

#: Seconds before a step is killed (refresh.sh's budgets). clouds: two GIBS images and a colormap.
TIMEOUTS = {"world": 1800, "briefing": 900, "clouds": 600}
DEFAULT_TIMEOUT = 900

#: world.json must carry at least this many markets (refresh.sh step 5).
MIN_MARKETS = 8


class BuildError(Exception):
    """Bad arguments or an unsafe output dir: nothing was run."""


@dataclass
class Result:
    state: str
    reason: str | None
    seconds: float

    def as_json(self) -> dict:
        return {"state": self.state, "reason": self.reason, "seconds": round(self.seconds, 1)}


def _now() -> datetime:
    return datetime.now(timezone.utc)


# ── the output dir ──────────────────────────────────────────────────────────────────────────────
def prepare_out(out: Path) -> Path:
    """Empty DIR's previous edition (data/*.json, edition.json); refuse a dir that is not a build's.

    A build dir holds only data/ and state/ (JSON files) and edition.json. Anything else means --out
    points somewhere else (the repo root, world/), and removing data/ there would delete real files.
    """
    out.mkdir(parents=True, exist_ok=True)
    foreign = sorted(p.name for p in out.iterdir() if p.name not in ("data", "state", "edition.json"))
    if foreign:
        raise BuildError(f"--out {out} is not a build output dir (it holds {foreign[:5]}); "
                         "pass an empty or build-only dir")
    for sub in (out / "data", out / "state"):
        if sub.exists():
            if not sub.is_dir():
                raise BuildError(f"{sub} is not a directory")
            shipped = {f for files in COMPANIONS.values() for f in files} if sub.name == "data" else set()
            stray = sorted(p.name for p in sub.iterdir()
                           if not p.is_file() or (p.suffix != ".json" and p.name not in shipped))
            if stray:
                raise BuildError(f"{sub} holds non-JSON entries {stray[:5]}: not a build output dir")
    for sub in (out / "data", out / "state"):
        if sub.exists():
            shutil.rmtree(sub)
    (out / "edition.json").unlink(missing_ok=True)
    (out / "data").mkdir()
    return out / "data"


# ── one step ────────────────────────────────────────────────────────────────────────────────────
def run_step(name: str, argv: list[str], *, cwd: Path, env: dict[str, str], timeout: float) -> tuple[int | None, str]:
    """Run one step as its own process group; echo its output prefixed. (exit code | None on timeout, last line)."""
    proc = subprocess.Popen(argv, cwd=cwd, env=env, stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                            text=True, errors="replace", start_new_session=True)
    tail: deque[str] = deque(maxlen=20)

    def pump() -> None:
        assert proc.stdout is not None
        for line in proc.stdout:
            line = line.rstrip("\n")
            tail.append(line)
            print(f"[{name}] {line}", file=sys.stderr, flush=True)

    reader = threading.Thread(target=pump, daemon=True)
    reader.start()
    try:
        rc: int | None = proc.wait(timeout=timeout)
    except subprocess.TimeoutExpired:
        os.killpg(proc.pid, signal.SIGKILL)  # the whole group: a hung socket in a child dies too
        proc.wait()
        rc = None
    reader.join(timeout=5)
    last = next((ln.strip() for ln in reversed(tail) if ln.strip()), "")
    return rc, last


# ── checks on what a step wrote ─────────────────────────────────────────────────────────────────
def check_written(path: Path, started: float) -> str | None:
    """None when `path` was written by this run and parses; else the reason."""
    if not path.exists():
        return f"exited 0 but wrote no {path.name}"
    if path.stat().st_mtime < started:
        return f"exited 0 but {path.name} was not written by this run"
    try:
        json.loads(path.read_text())
    except (json.JSONDecodeError, UnicodeDecodeError) as e:
        return f"{path.name} does not parse: {e}"
    return None


def check_clouds(path: Path) -> str | None:
    """The texture is the one clouds.json describes (its byte count).

    So the page never pairs a label with another image."""
    meta = json.loads(path.read_text())
    if not isinstance(meta, dict):
        return f"{path.name} is not an object"
    tex = path.parent / str(meta.get("texture") or "")
    if not isinstance(meta.get("bytes"), int) or tex.name not in COMPANIONS["clouds"]:
        return f"{path.name} lacks texture / bytes"
    size = tex.stat().st_size
    if size != meta["bytes"]:
        return f"{tex.name} is {size} bytes; {path.name} records {meta['bytes']}"
    return None


def _check_companion(path: Path, started: float) -> str | None:
    if not path.is_file():
        return f"exited 0 but wrote no {path.name}"
    if path.stat().st_mtime < started:
        return f"exited 0 but {path.name} was not written by this run"
    return None


def check_world(path: Path, today: date) -> str | None:
    """refresh.sh step 5's content checks on world.json."""
    w = json.loads(path.read_text())
    if not isinstance(w, dict):
        return "world.json is not an object"
    gen = str(w.get("generated_at") or "")
    if gen[:10] != today.isoformat():
        return f"world.json generated_at {gen or None} is not today {today}"
    if len(w.get("markets") or {}) < MIN_MARKETS:
        return f"world.json has fewer than {MIN_MARKETS} markets"
    try:
        h = w["markets"]["cbot"]["blocks"]["price"]["data"]["headline"]
    except (KeyError, TypeError):
        return "world.json has no CBOT headline block"
    if h.get("home_value") is None or not h.get("as_of"):
        return "world.json has no CBOT headline close"
    return None


def check_landed(path: Path, today: date) -> str | None:
    """refresh.sh step 8's landed freight check. Freight is either ok (inside its issue-age budget, with an
    expiry) or n/a with the exporter's reason (#742: the mod still publishes, freight legs withheld)."""
    doc = json.loads(path.read_text())
    fr = doc.get("freight") or {}
    cross = (doc.get("freight_checks") or {}).get("cdfi") or {}
    if cross.get("state") == "n/a" and not doc.get("freight_fallback"):  # the fallback logs its own reason
        print(f"WARNING: landed CDFI cross-check n/a, {cross.get('reason')}", file=sys.stderr)
    state = fr.get("state")
    if state == "n/a":
        if not fr.get("reason"):
            return "landed.json freight is n/a without a reason"
        print(f"WARNING: landed publishes, {fr['reason']}", file=sys.stderr)
        return check_landed_fallback(doc.get("freight_fallback"), today)
    if state != "ok":
        return f"landed.json freight state is {state}, not ok or n/a"
    if not fr.get("issue_date") or not fr.get("expires_on") or fr.get("max_issue_age_days") is None:
        return "landed.json freight lacks issue_date / expires_on / max_issue_age_days"
    try:
        issue = date.fromisoformat(str(fr["issue_date"])[:10])
        budget = int(fr["max_issue_age_days"])
    except (TypeError, ValueError) as e:
        return f"landed.json freight issue_date / max_issue_age_days unreadable: {e}"
    age = today.toordinal() - issue.toordinal()
    left = budget - age
    print(f"landed freight: World Perspectives issue {issue}, {left} days left in its {budget}-day budget",
          file=sys.stderr)
    if left < 0:
        return (f"landed.json freight issue {issue} is {age} days old, past its {budget}-day budget, "
                "but not withheld")
    if left <= 2:
        print(f"WARNING: the freight issue leaves its age budget in {left} days", file=sys.stderr)
    return None


def check_landed_fallback(fb: dict | None, today: date) -> str | None:
    """With World Perspectives withheld, the second source (Shanghai CDFI, #742) either prices the routes it
    covers inside its own age budget, or is n/a with its reason. Absent (older files): nothing to check."""
    if not fb:
        return None
    if fb.get("state") == "n/a":
        if not fb.get("reason"):
            return "landed.json freight fallback is n/a without a reason"
        print(f"WARNING: landed second freight source withheld, {fb['reason']}", file=sys.stderr)
        return None
    if fb.get("state") != "ok":
        return f"landed.json freight fallback state is {fb.get('state')}, not ok or n/a"
    try:
        day = date.fromisoformat(str(fb["date"])[:10])
        budget = int(fb["max_age_days"])
    except (KeyError, TypeError, ValueError) as e:
        return f"landed.json freight fallback date / max_age_days unreadable: {e!r}"
    age = today.toordinal() - day.toordinal()
    n = len(fb.get("applied") or [])
    print(f"landed freight: {fb.get('publisher')} of {day} prices {n} route{'' if n == 1 else 's'}, "
          f"{budget - age} days left in its {budget}-day budget", file=sys.stderr)
    if age > budget:
        return f"landed.json freight fallback {day} is {age} days old, past its {budget}-day budget, but applied"
    return None


# ── the plan ────────────────────────────────────────────────────────────────────────────────────
def discover(root: Path) -> list[str]:
    """Mods to run: ORDER first (those present), then any other exporter alphabetically."""
    present = sorted(p.stem.removeprefix("export_") for p in (root / "mods").glob("export_*.py"))
    ordered = [n for n in ORDER if n in present]
    for n in ORDER:
        if n not in present:
            print(f"note: ordered exporter {n} not found", file=sys.stderr)
    rest = [n for n in present if n not in ORDER and n not in SKIP]
    for n in rest:
        print(f"discovered exporter {n}: runs after the ordered list", file=sys.stderr)
    return ordered + rest


def plan(root: Path, only: list[str] | None) -> list[str]:
    """Steps in run order: world, briefing, the mods. --only keeps the named ones and their dependencies."""
    steps = ["world", "briefing", *discover(root)]
    if only is None:
        return steps
    for n in only:
        if n in SKIP:
            raise BuildError(f"--only {n}: the build never runs it ({SKIP[n]})")
        if n not in steps:
            raise BuildError(f"--only {n}: no such exporter (known: {', '.join(steps)})")
    want: set[str] = set()
    todo = list(only)
    while todo:
        n = todo.pop()
        if n not in want:
            want.add(n)
            todo.extend(DEPS.get(n, ()))
    added = sorted(want - set(only))
    if added:
        print(f"--only: also running dependencies {', '.join(added)}", file=sys.stderr)
    return [n for n in steps if n in want]


def command(name: str, root: Path, *, no_refresh: bool, books: Path | None, store: Path) -> list[str]:
    py = sys.executable
    if name == "world":
        return [py, str(root / "export_world.py"), *(["--no-refresh"] if no_refresh else [])]
    if name == "briefing":
        return [py, str(root / "refresh" / "archive_briefing.py"), str(store)]
    argv = [py, str(root / "mods" / f"export_{name}.py")]
    if no_refresh:
        argv.append("--no-refresh")
    if name == "options" and books is not None:
        argv += ["--books", str(books)]
    return argv


# ── the build ───────────────────────────────────────────────────────────────────────────────────
def build(db: Path, out: Path, *, root: Path = HERE, repo: Path = REPO, no_refresh: bool = False,
          books: Path | None = None, prev: Path | None = None, only: list[str] | None = None,
          timeout: float = DEFAULT_TIMEOUT, jobs: int | None = None) -> int:
    db, out = Path(db).resolve(), Path(out).resolve()
    if not db.is_file():
        raise BuildError(f"--db {db} is not a file")
    if prev is not None:
        prev = Path(prev).resolve()
        if not prev.is_dir():
            raise BuildError(f"--prev {prev} is not a directory")
        if prev == out or out in prev.parents:
            raise BuildError("--prev is --out or inside it: the build empties --out before it reads --prev")
    if books is not None and not (Path(books) / "sessions").is_dir():
        raise BuildError(f"--books {books} has no sessions/ dir (layout: sessions/<date>/manifest.json)")
    if jobs is None:
        jobs = DEFAULT_JOBS if no_refresh else 1
    if jobs < 1:
        raise BuildError(f"--jobs {jobs}: needs at least 1")
    if jobs > 1 and not no_refresh:
        raise BuildError(f"--jobs {jobs} needs --no-refresh: an exporter that refreshes writes into --db, "
                         "and two writers at once would contend for it")
    steps = plan(root, only)
    data = prepare_out(out)
    today = _now().date()
    with tempfile.TemporaryDirectory(prefix="mw-build-") as work:
        work_dir = Path(work)
        store = work_dir / "briefings"  # this run's briefing archive: nothing carried from another run
        store.mkdir()
        # PYTHONUNBUFFERED: stdout and stderr reach the log in the order printed (the last line is the reason).
        env = {**os.environ, "MW_DB": str(db), "MW_OUT": str(out), "MW_WORK": str(work_dir / "scratch"),
               "PYTHONUNBUFFERED": "1"}
        env.pop("MW_PREV", None)  # never inherited: only --prev names the prior edition
        if prev is not None:
            env["MW_PREV"] = str(prev)
        results = _run_all(steps, jobs, prev=prev, state=out / "state", run=lambda name: _run_one(
            name, root=root, repo=repo, env=env, data=data, today=today, no_refresh=no_refresh,
            books=books, store=store, timeout=TIMEOUTS.get(name, timeout)))
    world = results.get("world")
    edition = {"edition_date": None, "generated_at": None, "session": None,
               "exporters": {n: r.as_json() for n, r in results.items()},
               "skipped": dict(SKIP)}
    if world is not None and world.state == "ok":
        w = json.loads((data / "world.json").read_text())
        edition["edition_date"] = w["generated_at"][:10]
        edition["session"] = w["markets"]["cbot"]["blocks"]["price"]["data"]["headline"]["as_of"]
    edition["generated_at"] = _now().isoformat(timespec="seconds")
    (out / "edition.json").write_text(json.dumps(edition, indent=1))
    _summary(results)
    return 0 if world is not None and world.state == "ok" else 1


def waits_for(name: str, steps: list[str]) -> tuple[str, ...]:
    """The planned steps `name` must wait for: its DEPS, its AFTER, and the DB writers."""
    want = [*DEPS.get(name, ()), *AFTER.get(name, ()), *(() if name in DB_WRITERS else DB_WRITERS)]
    return tuple(dict.fromkeys(n for n in want if n in steps and n != name))


def _run_all(steps: list[str], jobs: int, *, prev: Path | None, state: Path,
             run: Callable[[str], Result]) -> dict[str, Result]:
    """Run `steps`, up to `jobs` at once, each once every step it waits for has finished.

    A step whose DEPS failed is not run (failed, with that reason). Ready steps start in plan order.
    Results come back in plan order, whatever order they finished in."""
    done: dict[str, Result] = {}
    pending = list(steps)
    with ThreadPoolExecutor(max_workers=jobs) as pool:
        running: dict[Future[Result], str] = {}
        while pending or running:
            moved = True
            while moved:  # a step marked not-run can release others at once
                moved = False
                for name in [n for n in pending if all(w in done for w in waits_for(n, steps))]:
                    failed_deps = [d for d in DEPS.get(name, ()) if d in done and done[d].state != "ok"]
                    if failed_deps:
                        pending.remove(name)
                        done[name] = Result("failed", f"not run: needs {', '.join(failed_deps)}, which failed",
                                            0.0)
                        print(f"✗ {name}: {done[name].reason}", file=sys.stderr)
                        _keep_prior_state(name, prev, state)
                        moved = True
                    elif len(running) < jobs:
                        pending.remove(name)
                        running[pool.submit(run, name)] = name
            if not running:
                if pending:  # a cycle: never silently skipped
                    raise RuntimeError(f"steps {pending} wait on steps that cannot run")
                break
            finished, _ = wait(running, return_when=FIRST_COMPLETED)
            for fut in finished:
                name = running.pop(fut)
                done[name] = fut.result()
                if done[name].state != "ok":
                    _keep_prior_state(name, prev, state)
    return {n: done[n] for n in steps}


def _run_one(name: str, *, root: Path, repo: Path, env: dict[str, str], data: Path, today: date,
             no_refresh: bool, books: Path | None, store: Path, timeout: float) -> Result:
    argv = command(name, root, no_refresh=no_refresh, books=books, store=store)
    step_env = {**env, "TZ": "UTC"} if name == "briefing" else env
    print(f"▶ {name}", file=sys.stderr, flush=True)
    started = time.time()
    t0 = time.monotonic()
    rc, last = run_step(name, argv, cwd=repo, env=step_env, timeout=timeout)
    secs = time.monotonic() - t0
    if rc is None:
        reason: str | None = f"timed out after {timeout:g}s"
    elif rc != 0:
        reason = f"exit {rc}: {last}" if last else f"exit {rc}"
    elif name == "briefing":
        reason = None  # writes into the DB, not data/
    else:
        path = data / f"{name}.json"
        reason = check_written(path, started)
        for extra in COMPANIONS.get(name, ()):
            if reason is None:
                reason = _check_companion(data / extra, started)
        if reason is None and name == "clouds":
            reason = check_clouds(path)
        if reason is None and name == "world":
            reason = check_world(path, today)
        if reason is None and name == "landed":
            reason = check_landed(path, today)
    if reason is not None:
        # A failed exporter's file is never published: the page shows it n/a with this reason.
        for f in (f"{name}.json", *COMPANIONS.get(name, ())):
            (data / f).unlink(missing_ok=True)
    res = Result("ok" if reason is None else "failed", reason, secs)
    print(f"{'◀' if res.state == 'ok' else '✗'} {name}: {res.state} in {secs:.1f}s"
          + (f" ({reason})" if reason else ""), file=sys.stderr, flush=True)
    return res


def _keep_prior_state(name: str, prev: Path | None, state: Path) -> None:
    """A failed exporter's state is the prior edition's, unchanged: whatever it wrote is dropped."""
    (state / f"{name}.json").unlink(missing_ok=True)
    src = prev / "state" / f"{name}.json" if prev is not None else None
    if src is not None and src.is_file():
        state.mkdir(exist_ok=True)
        shutil.copy2(src, state / f"{name}.json")
        print(f"  {name}: prior state kept from --prev", file=sys.stderr)


def _summary(results: dict[str, Result]) -> None:
    print("\n════ world build summary ════", file=sys.stderr)
    for n, r in results.items():
        print(f"{n:<14} {r.state:<7} {r.seconds:7.1f}s  {r.reason or ''}", file=sys.stderr)
    for n, why in SKIP.items():
        print(f"skipped {n}: {why}", file=sys.stderr)


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(prog="python -m world.build", description=__doc__.split("\n\n")[0])
    ap.add_argument("--db", required=True, type=Path, help="the edition DB (written in place: pass a working copy)")
    ap.add_argument("--out", required=True, type=Path, help="output dir: data/*.json and edition.json")
    ap.add_argument("--no-refresh", action="store_true", help="no exporter re-fetches a layer into the DB")
    ap.add_argument("--books", type=Path, help="option books dir (sessions/<date>/) for export_options")
    ap.add_argument("--prev", type=Path, help="previous edition bundle: exporters read only its state/")
    ap.add_argument("--only", help="comma list of steps (their dependencies run too)")
    ap.add_argument("--timeout", type=float, default=DEFAULT_TIMEOUT, help="seconds per mod exporter")
    ap.add_argument("--jobs", type=int, help=f"steps at once (default {DEFAULT_JOBS} under --no-refresh, "
                    "else 1; more than 1 needs --no-refresh)")
    a = ap.parse_args(argv)
    only = [s.strip() for s in a.only.split(",") if s.strip()] if a.only else None
    if a.only is not None and not only:
        ap.error("--only needs at least one name")
    try:
        return build(a.db, a.out, no_refresh=a.no_refresh, books=a.books, prev=a.prev, only=only,
                     timeout=a.timeout, jobs=a.jobs)
    except BuildError as e:
        print(f"world.build: {e}", file=sys.stderr)
        return 2


if __name__ == "__main__":
    sys.exit(main())
