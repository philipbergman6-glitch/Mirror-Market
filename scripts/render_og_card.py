"""Render the share card (og:image, twitter:image) to app/assets/og-globe.png.

    python scripts/render_og_card.py [--chrome PATH] [--out PATH]

The card is a real-Earth render of the front page's globe (QA M15/M17
follow-up, 2026-12-02): scripts/og_card/card.html draws it with the same
vendored globe.gl, Blue Marble texture, relief map and country outlines the
page uses, beside the page's own headline. It carries no number and no date,
so it never goes stale, and the deploy does not have to re-render it: run this
again only when the card's design or the vendored Earth files change, and
commit the PNG. generate_site copies it with app/assets/; the promotion gate
lists it in PUBLISHED_ASSETS.

Headless Chrome with software WebGL (SwiftShader), the same flags the smoke
uses on a GPU-less runner. The output is checked before it is written: a PNG
of exactly 1200 x 630 that is not one flat colour (a blank WebGL canvas is the
failure this catches). Anything else exits non-zero and writes nothing.
"""

from __future__ import annotations

import argparse
import functools
import http.server
import shutil
import struct
import subprocess
import sys
import tempfile
import threading
import zlib
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
CARD = "scripts/og_card/card.html"
OUT = ROOT / "app" / "assets" / "og-globe.png"
WIDTH, HEIGHT = 1200, 630
BUDGET_MS = 20_000

sys.path.insert(0, str(ROOT))
from scripts.smoke_site import _chrome_binary  # noqa: E402


class CardError(RuntimeError):
    """The render is not a usable share card."""


def _serve(root: Path) -> tuple[http.server.ThreadingHTTPServer, str]:
    handler = functools.partial(_QuietHandler, directory=str(root))
    server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), handler)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    return server, f"http://127.0.0.1:{server.server_address[1]}/"


class _QuietHandler(http.server.SimpleHTTPRequestHandler):
    def log_message(self, format: str, *args: object) -> None:  # noqa: A002 - stdlib signature
        pass


def png_size(data: bytes) -> tuple[int, int]:
    if data[:8] != b"\x89PNG\r\n\x1a\n" or data[12:16] != b"IHDR":
        raise CardError("not a PNG")
    width, height = struct.unpack(">II", data[16:24])
    return width, height


def _rows(data: bytes) -> tuple[list[bytes], int]:
    """Raw scanlines (filter byte kept) of an 8-bit RGB/RGBA PNG, and its channel count: enough to see variety."""
    pos, idat, ihdr = 8, b"", None
    while pos < len(data):
        (length,) = struct.unpack(">I", data[pos : pos + 4])
        kind, body = data[pos + 4 : pos + 8], data[pos + 8 : pos + 8 + length]
        if kind == b"IHDR":
            ihdr = body
        elif kind == b"IDAT":
            idat += body
        pos += 12 + length
    if ihdr is None:
        raise CardError("PNG has no IHDR")
    width, height, depth, colour = struct.unpack(">IIBB", ihdr[:10])
    channels = {2: 3, 6: 4}.get(colour)
    if depth != 8 or channels is None:
        raise CardError(f"unexpected PNG format: depth {depth}, colour type {colour}")
    raw = zlib.decompress(idat)
    stride = 1 + width * channels
    return [raw[i * stride : (i + 1) * stride] for i in range(height)], channels


def check_card(data: bytes) -> None:
    """Hard-fail on anything that is not a drawn 1200 x 630 card."""
    size = png_size(data)
    if size != (WIDTH, HEIGHT):
        raise CardError(f"card is {size[0]}x{size[1]}, not {WIDTH}x{HEIGHT}")
    rows, channels = _rows(data)
    # The globe's band (right half, mid-height) must not be flat: SwiftShader failing leaves the canvas empty.
    band = {row[1 + channels * 700 : 1 + channels * 1100] for row in rows[250:380]}
    if len(band) < 50:
        raise CardError("the globe area is flat: WebGL drew nothing")


def render(chrome: str, out: Path) -> Path:
    server, base = _serve(ROOT)
    try:
        with tempfile.TemporaryDirectory() as tmp:
            shot = Path(tmp) / "card.png"
            flags = [
                chrome,
                "--headless=new",
                "--use-angle=swiftshader",
                "--enable-unsafe-swiftshader",
                "--no-sandbox",
                "--hide-scrollbars",
                "--force-device-scale-factor=1",
                "--run-all-compositor-stages-before-draw",
                f"--virtual-time-budget={BUDGET_MS}",
                f"--window-size={WIDTH},{HEIGHT}",
            ]
            # The card sets its title to "ready" once the globe, its textures and a drawn frame are in;
            # a render that never got there (a texture 404, a WebGL failure) is refused, not shipped.
            dom = subprocess.run([*flags, "--dump-dom", base + CARD], capture_output=True, text=True, timeout=120)
            if dom.returncode or "<title>ready</title>" not in dom.stdout:
                tail = dom.stderr.strip()[-400:]
                raise CardError(f"the card never reported ready (chrome exit {dom.returncode}): {tail}")
            shoot = [*flags, f"--screenshot={shot}", base + CARD]
            result = subprocess.run(shoot, capture_output=True, text=True, timeout=120)
            if result.returncode or not shot.is_file():
                raise CardError(f"chrome exit {result.returncode}: {result.stderr.strip()[-400:]}")
            data = shot.read_bytes()
            check_card(data)
            out.parent.mkdir(parents=True, exist_ok=True)
            out.write_bytes(data)
            return out
    finally:
        server.shutdown()


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("--chrome")
    parser.add_argument("--out", type=Path, default=OUT)
    args = parser.parse_args(argv)
    chrome = _chrome_binary(args.chrome) or shutil.which("chrome")
    if chrome is None:
        print("no Chrome found: pass --chrome", file=sys.stderr)
        return 2
    try:
        path = render(chrome, args.out)
    except CardError as exc:
        print(f"share card refused: {exc}", file=sys.stderr)
        return 1
    print(f"wrote {path} ({path.stat().st_size / 1024:.0f} KB)")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
