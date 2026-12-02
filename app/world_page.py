"""The globe (Mirror World) as the site's front page (W2, contract C2).

Two inputs make the page, and they are kept apart on purpose:

* **The page's code** — ``world/index.html``, ``app.js``, ``world.css``,
  ``mods/*.js|css`` and ``vendor/`` — is committed in this repo.
  ``world/index.html`` stays the one source of the page's markup: the mods'
  contract (``world/mods/README.md``) gives each mod the text between its
  markers *in that file*, so a template copy would be a second source that
  drifts. :func:`read_source` lifts its body, stylesheets and scripts out, and
  ``app/templates/world.html.j2`` wraps them in the site's ``_base`` chrome.
* **The edition's data** — ``DIR/data/*.json`` — comes from a *world bundle*
  built by ``python -m world.build`` (contract C1). It is never committed and
  never carried over: :func:`publish` replaces ``<candidate>/world/`` whole.

Everything lands under ``<candidate>/world/``; ``app.js`` resolves its own
fetches against the directory it was loaded from (its ``BASE`` constant), so
the same files work there and standalone.

A missing bundle, or one without a well-formed ``edition.json`` (C1), is a
hard failure (:class:`WorldBundleError`). There is no age limit: a bundle
carried forward when the morning build fails is published with its own date
shown on the page (:func:`read_edition`), never today's. The front page
is never a tombstone, and a globe with no data is a tombstone that looks like
a page.
"""

from __future__ import annotations

import json
import os
import re
import shutil
from dataclasses import dataclass, field
from datetime import date, datetime, timezone
from pathlib import Path
from urllib.parse import urlsplit

from bs4 import BeautifulSoup

PROJECT_ROOT = Path(__file__).resolve().parent.parent
WORLD_SOURCE_DIR = PROJECT_ROOT / "world"

# Where the page's files sit in the published site, relative to its root.
WORLD_URL_PREFIX = "world/"

# The bundle: an explicit argument, else this env var, else the build's
# default output folder (C1 writes there when run with `--out world/out`).
BUNDLE_ENV = "MIRROR_WORLD_BUNDLE"
DEFAULT_BUNDLE_DIR = WORLD_SOURCE_DIR / "out"

# The one data file the globe cannot draw without: C1 exits 1 when it fails,
# so its presence is what "the bundle exists" means. Every other mod file may
# legitimately be absent (that mod then shows n/a with its reason).
WORLD_JSON = "data/world.json"

# The edition record C1 writes beside data/. Required: it is what dates the
# page. A bundle carried forward when the morning build fails is published,
# on purpose, with its own (older) date shown, never today's.
EDITION_JSON = "edition.json"
EXPORTER_STATES = frozenset({"ok", "failed"})

# What the page gets of edition.json, beside the mods' data: each exporter's
# state and reason, so a failed mod draws n/a with the reason world.build
# recorded rather than its file's 404 (E1, 2026-12-01). Not the timings, and
# no filesystem path of the machine that built it (_public_reason).
PUBLISHED_STATES = "data/edition.json"
_ABS_PATH = re.compile(r"(?<![\w:/.])/(?:[^\s/]+/)+([^\s/]+)")
_EXIT_PREFIX = re.compile(r"^exit -?\d+: ")

# Files app.js fetches by URL at view time. They are string literals inside
# the script, not tags, so they are listed here rather than parsed; a test
# (tests/test_world_page.py) checks every `vendor/…` literal in app.js is
# covered, so this list cannot silently fall behind the code.
VENDOR_FILES = (
    "vendor/globe.gl.min.js",
    "vendor/topojson-client.min.js",
    "vendor/countries-110m.json",
    "vendor/earth/blue-marble-ng.webp",
    "vendor/earth/topology.webp",
)

# Redistribution keeps the licence text beside the code it covers.
LICENCE_FILES = (
    "vendor/LICENSE.globe.gl",
    "vendor/LICENSE.topojson-client",
    "vendor/LICENSE.world-atlas",
    "vendor/LICENSE.three-globe",
    "vendor/CREDITS.txt",
)


class WorldBundleError(RuntimeError):
    """The world bundle, or the page's own source, cannot make a front page."""


@dataclass(frozen=True)
class WorldSource:
    """What the template needs from ``world/index.html``."""

    styles: tuple[str, ...]
    scripts: tuple[str, ...]
    body_html: str
    body_attrs: dict[str, str] = field(default_factory=dict)

    def static_files(self) -> tuple[str, ...]:
        """Every committed file the page loads, relative to ``world/``."""
        return tuple(dict.fromkeys((*self.styles, *self.scripts, *VENDOR_FILES, *LICENCE_FILES)))


def _local(ref: str, *, what: str) -> str:
    parsed = urlsplit(ref)
    if parsed.scheme or parsed.netloc or ref.startswith("/") or ".." in Path(parsed.path).parts:
        raise WorldBundleError(
            f"world/index.html {what} {ref!r} is not a file inside world/; the front page "
            "loads nothing from a third party and nothing outside its own folder"
        )
    return parsed.path


def read_source(source_dir: Path = WORLD_SOURCE_DIR) -> WorldSource:
    """Lift the page's stylesheets, scripts and body out of ``world/index.html``.

    Fonts and preconnects are dropped: ``_base`` already loads the same font
    stylesheet (tests/test_world_page.py pins the two URLs equal). Any other
    stylesheet or script must be a local file, or this raises.
    """
    index = Path(source_dir) / "index.html"
    if not index.is_file():
        raise WorldBundleError(f"{index} is missing: there is no globe page to publish")
    soup = BeautifulSoup(index.read_text(encoding="utf-8"), "html.parser")
    if soup.head is None or soup.body is None:
        raise WorldBundleError(f"{index} has no <head> or no <body>")

    # data-standalone: a file or slot only the Mac standalone page uses (the intraday strip, whose
    # feed never runs beside the site). The front page drops it, so it never requests its data.
    for tag in soup.select("[data-standalone]"):
        tag.decompose()
    styles: list[str] = []
    for link in soup.head.select('link[rel="stylesheet"]'):
        href = str(link.get("href", ""))
        if href.startswith("https://fonts.googleapis.com/"):
            continue
        styles.append(_local(href, what="stylesheet"))
    scripts: list[str] = []
    for tag in soup.body.find_all("script"):
        src = tag.get("src")
        if not src:
            raise WorldBundleError(f"{index} has an inline <script>; the page's code lives in files")
        scripts.append(_local(str(src), what="script"))
        tag.decompose()
    if not styles or not scripts:
        raise WorldBundleError(f"{index} loads no stylesheet or no script")

    attrs = {str(k): " ".join(v) if isinstance(v, list) else str(v) for k, v in soup.body.attrs.items()}
    body_html = soup.body.decode_contents().strip()
    return WorldSource(tuple(styles), tuple(scripts), body_html, attrs)


def published_assets(source_dir: Path = WORLD_SOURCE_DIR) -> tuple[str, ...]:
    """The non-page files a published front page needs, as site-relative URLs."""
    files = read_source(source_dir).static_files()
    return tuple(WORLD_URL_PREFIX + f for f in (*files, WORLD_JSON, PUBLISHED_STATES))


def _public_reason(reason: str | None) -> str | None:
    """A recorded reason as the page may show it: no build-machine paths, no exit-code prefix."""
    if reason is None:
        return None
    return _ABS_PATH.sub(r"…/\1", _EXIT_PREFIX.sub("", reason))


def public_states(bundle: Path) -> dict:
    """The subset of ``edition.json`` published with the page (``PUBLISHED_STATES``)."""
    from analysis.futures.privacy import assert_no_client_records

    raw = json.loads((Path(bundle) / EDITION_JSON).read_text(encoding="utf-8"))
    read_edition(bundle)  # every field checked before any is published
    states = {
        "edition_date": raw["edition_date"],
        "session": raw["session"],
        "exporters": {
            name: {"state": run["state"], "reason": _public_reason(run["reason"])}
            for name, run in raw["exporters"].items()
        },
    }
    assert_no_client_records(states, where="world page exporter states")
    return states


def resolve_bundle(explicit: str | Path | None = None) -> Path:
    """The bundle directory: ``explicit``, else ``$MIRROR_WORLD_BUNDLE``, else ``world/out``."""
    if explicit:
        return Path(explicit)
    env = os.environ.get(BUNDLE_ENV, "").strip()
    return Path(env) if env else DEFAULT_BUNDLE_DIR


@dataclass(frozen=True)
class WorldEdition:
    """``edition.json`` (contract C1), checked field by field.

    ``session`` is the CBOT headline close's session the edition carries;
    C1 writes null when that leg had no close, and null stays null here.
    """

    edition_date: date
    generated_at: datetime
    session: date | None
    failed: tuple[str, ...]


def _edition_error(path: Path, what: str) -> WorldBundleError:
    return WorldBundleError(f"world bundle {path} is malformed: {what}")


def read_edition(bundle: Path) -> WorldEdition:
    """Parse ``DIR/edition.json``; raise on a missing file or any malformed C1 field."""
    path = Path(bundle) / EDITION_JSON
    if not path.is_file():
        raise WorldBundleError(
            f"world bundle {bundle} has no {EDITION_JSON}: without it the page cannot say "
            "which edition it shows, and the front page never publishes undated"
        )
    try:
        raw = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError) as exc:
        raise WorldBundleError(f"world bundle {path} is not readable JSON: {exc}") from exc
    if not isinstance(raw, dict):
        raise _edition_error(path, "not a JSON object")
    missing = [k for k in ("edition_date", "generated_at", "session", "exporters") if k not in raw]
    if missing:
        raise _edition_error(path, f"missing {', '.join(missing)}")
    try:
        edition_date = date.fromisoformat(str(raw["edition_date"]))
    except ValueError:
        raise _edition_error(path, f"edition_date {raw['edition_date']!r} is not a date") from None
    try:
        generated_at = datetime.fromisoformat(str(raw["generated_at"]))
    except ValueError:
        raise _edition_error(path, f"generated_at {raw['generated_at']!r} is not a timestamp") from None
    if generated_at.tzinfo is None:
        raise _edition_error(path, f"generated_at {raw['generated_at']!r} has no timezone")
    session = raw["session"]
    if session is not None:
        try:
            session = date.fromisoformat(str(session))
        except ValueError:
            raise _edition_error(path, f"session {raw['session']!r} is not a date or null") from None
    exporters = raw["exporters"]
    if not isinstance(exporters, dict) or not exporters:
        raise _edition_error(path, "exporters is not a non-empty object")
    for name, run in exporters.items():
        if not isinstance(run, dict) or not {"state", "reason", "seconds"} <= run.keys():
            raise _edition_error(path, f"exporter {name!r} lacks state, reason or seconds")
        if run["state"] not in EXPORTER_STATES:
            raise _edition_error(path, f"exporter {name!r} state {run['state']!r} is not ok or failed")
    if exporters.get("world", {}).get("state") != "ok":
        raise _edition_error(path, "the world exporter did not run ok, so world.json is not this edition's")
    failed = tuple(sorted(n for n, run in exporters.items() if run["state"] == "failed"))
    return WorldEdition(edition_date, generated_at.astimezone(timezone.utc), session, failed)


def check_bundle(bundle: Path) -> Path:
    """Return the bundle's ``data/`` dir, or raise if it cannot draw a dated globe."""
    world_json = Path(bundle) / WORLD_JSON
    if not world_json.is_file():
        raise WorldBundleError(
            f"world bundle {bundle} has no {WORLD_JSON}. Build one with "
            f"`python -m world.build --db PATH --out DIR`, pull one with "
            f"`python scripts/world_bundle.py pull --dir DIR`, then pass --world-bundle DIR "
            f"(or set {BUNDLE_ENV}). The front page is never published without its data."
        )
    try:
        parsed = json.loads(world_json.read_text(encoding="utf-8"))
    except (OSError, ValueError) as exc:
        raise WorldBundleError(f"world bundle {world_json} is not readable JSON: {exc}") from exc
    if not isinstance(parsed, dict) or not parsed:
        raise WorldBundleError(f"world bundle {world_json} is not a non-empty JSON object")
    read_edition(bundle)
    return world_json.parent


def publish(
    output_dir: Path,
    bundle: Path,
    *,
    source: WorldSource,
    source_dir: Path = WORLD_SOURCE_DIR,
) -> list[str]:
    """Copy the page's files and the bundle's data into ``<output>/world/``.

    The target is emptied first: a data file from an earlier bundle must not
    survive into this edition (C1: nothing is carried over). Returns the
    site-relative paths written.
    """
    data_dir = check_bundle(bundle)
    target = Path(output_dir) / WORLD_URL_PREFIX.rstrip("/")
    if target.exists():
        shutil.rmtree(target)
    written: list[str] = []
    for rel in source.static_files():
        src = Path(source_dir) / rel
        if not src.is_file():
            raise WorldBundleError(f"world/{rel} is loaded by the page but missing from the repo")
        dst = target / rel
        dst.parent.mkdir(parents=True, exist_ok=True)
        shutil.copy2(src, dst)
        written.append(WORLD_URL_PREFIX + rel)
    (target / "data").mkdir(parents=True, exist_ok=True)
    if (data_dir / Path(PUBLISHED_STATES).name).exists():
        raise WorldBundleError(
            f"world bundle {data_dir} holds {Path(PUBLISHED_STATES).name}, the name the page's "
            "exporter states are published under; refusing to let one hide the other"
        )
    for src in sorted(data_dir.iterdir()):
        if not src.is_file():
            # C1 writes flat files only; anything else is a bundle this code
            # does not understand, and skipping it would publish a partial one.
            raise WorldBundleError(f"world bundle {data_dir} holds a non-file entry: {src.name}")
        shutil.copy2(src, target / "data" / src.name)
        written.append(f"{WORLD_URL_PREFIX}data/{src.name}")
    (target / PUBLISHED_STATES).write_text(
        json.dumps(public_states(bundle), ensure_ascii=False, separators=(",", ":")), encoding="utf-8"
    )
    written.append(WORLD_URL_PREFIX + PUBLISHED_STATES)
    return written


def stamp_layer_health(output_dir: Path, view: dict) -> Path:
    """Replace the *published* ``world.json``'s ``layer_health`` with ``view`` (QA S5, 1 Dec 2026).

    The bundle is built hours before the site, from its own DB; its layer health is that run's.
    The scan grades the site run's rows. ``view`` is the scan's grading of those rows
    (``generate_site._scan_layer_health``), so the globe's line and the scan's masthead are one
    count. Only the copy under ``<output>/world/`` changes; the bundle is never written.
    """
    path = Path(output_dir) / WORLD_URL_PREFIX.rstrip("/") / WORLD_JSON
    if not path.is_file():
        raise WorldBundleError(f"{path} is not published: publish() the bundle before stamping it")
    payload = json.loads(path.read_text(encoding="utf-8"))
    if not isinstance(payload, dict):
        raise WorldBundleError(f"{path} is not a JSON object")
    payload["layer_health"] = view
    path.write_text(json.dumps(payload, ensure_ascii=False, separators=(",", ":")), encoding="utf-8")
    return path


__all__ = [
    "BUNDLE_ENV",
    "DEFAULT_BUNDLE_DIR",
    "EDITION_JSON",
    "LICENCE_FILES",
    "PUBLISHED_STATES",
    "VENDOR_FILES",
    "WORLD_JSON",
    "WORLD_URL_PREFIX",
    "WorldBundleError",
    "WorldEdition",
    "WorldSource",
    "check_bundle",
    "published_assets",
    "public_states",
    "publish",
    "read_edition",
    "read_source",
    "resolve_bundle",
    "stamp_layer_health",
]
