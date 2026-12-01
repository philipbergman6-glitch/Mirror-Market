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

A missing bundle is a hard failure (:class:`WorldBundleError`). The front page
is never a tombstone, and a globe with no data is a tombstone that looks like
a page.
"""

from __future__ import annotations

import json
import os
import shutil
from dataclasses import dataclass, field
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

# Files app.js fetches by URL at view time. They are string literals inside
# the script, not tags, so they are listed here rather than parsed; a test
# (tests/test_world_page.py) checks every `vendor/…` literal in app.js is
# covered, so this list cannot silently fall behind the code.
VENDOR_FILES = (
    "vendor/globe.gl.min.js",
    "vendor/topojson-client.min.js",
    "vendor/countries-110m.json",
    "vendor/earth/blue-marble.jpg",
    "vendor/earth/topology.png",
)

# Redistribution keeps the licence text beside the code it covers.
LICENCE_FILES = (
    "vendor/LICENSE.globe.gl",
    "vendor/LICENSE.topojson-client",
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
    return tuple(WORLD_URL_PREFIX + f for f in (*files, WORLD_JSON))


def resolve_bundle(explicit: str | Path | None = None) -> Path:
    """The bundle directory: ``explicit``, else ``$MIRROR_WORLD_BUNDLE``, else ``world/out``."""
    if explicit:
        return Path(explicit)
    env = os.environ.get(BUNDLE_ENV, "").strip()
    return Path(env) if env else DEFAULT_BUNDLE_DIR


def check_bundle(bundle: Path) -> Path:
    """Return the bundle's ``data/`` dir, or raise if it cannot draw a globe."""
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
    for src in sorted(data_dir.iterdir()):
        if not src.is_file():
            # C1 writes flat files only; anything else is a bundle this code
            # does not understand, and skipping it would publish a partial one.
            raise WorldBundleError(f"world bundle {data_dir} holds a non-file entry: {src.name}")
        shutil.copy2(src, target / "data" / src.name)
        written.append(f"{WORLD_URL_PREFIX}data/{src.name}")
    return written


__all__ = [
    "BUNDLE_ENV",
    "DEFAULT_BUNDLE_DIR",
    "LICENCE_FILES",
    "VENDOR_FILES",
    "WORLD_JSON",
    "WORLD_URL_PREFIX",
    "WorldBundleError",
    "WorldSource",
    "check_bundle",
    "published_assets",
    "publish",
    "read_source",
    "resolve_bundle",
]
