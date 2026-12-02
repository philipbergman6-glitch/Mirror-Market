"""The globe's daily cloud layer (#710): one NASA GIBS infrared composite, as a dated texture or withheld.

The real-Earth globe draws a cloud-free Blue Marble; this layer puts one day's satellite clouds over it.
The world build (mods/export_clouds.py) calls :func:`build_layer` once per edition. The page never
calls NASA: it draws the texture shipped in the bundle, or says why there is none.

Product: VIIRS on NOAA-20, Band I5 (11.45 µm) brightness temperature, GIBS' daily composites of the
night and day overpasses for one UTC day. Infrared sees clouds by their cold tops, by day and by
night, so there is no night-side gap. GIBS serves it colour-mapped; the published colormap turns each
pixel back into its temperature, and the temperature into cloud opacity (:data:`WARM_K` clear,
:data:`COLD_K` opaque). Cold ground (winter snow fields, ice caps) reads as cloud too: that is the
infrared picture, said on the page, not corrected here.

Nothing is carried over and nothing is patched. Any failure (fetch, HTTP status, a blank image where
GIBS has no data for the day, partial coverage, a colour the colormap does not name, a texture over
budget) raises :class:`CloudsWithheld` with the reason, and the page shows that reason instead.
"""
from __future__ import annotations

import io
import re
from collections.abc import Callable
from dataclasses import dataclass
from datetime import date, datetime, timedelta, timezone
from urllib.parse import urlencode

import numpy as np
from PIL import Image

#: (status, content type, body) for a URL, within `timeout` seconds. Raises on a transport failure.
Getter = Callable[[str, float], tuple[int, str, bytes]]

WMS = "https://gibs.earthdata.nasa.gov/wms/epsg4326/best/wms.cgi"
#: Night passes first; the day passes fill what the night composite does not reach.
PRODUCTS = ("VIIRS_NOAA20_Brightness_Temp_BandI5_Night", "VIIRS_NOAA20_Brightness_Temp_BandI5_Day")
COLORMAP_URL = "https://gibs.earthdata.nasa.gov/colormaps/v1.3/VIIRS_Brightness_Temp_BandI5.xml"
TIMEOUT_S = 60.0
#: Brightness temperature (K) at and above which a pixel draws clear, and at and below which opaque.
WARM_K = 265
COLD_K = 215
#: Share of 60S to 60N the night and day passes must cover together, or the layer is withheld (polar
#: night and polar day leave a cap of one or the other uncovered; that is not a gap in the band).
MIN_COVERAGE = 0.98
#: The texture's ceiling (compressed): #710's budget. Over it, the layer is withheld, never shrunk to fit.
MAX_BYTES = 3_000_000
#: WebP quality of the opacity texture (one grey channel: the page uses it as the alpha map).
WEBP_QUALITY = 80


class CloudsWithheld(Exception):
    """The cloud layer is not drawn this edition; `reason` says why, in words the page shows."""

    def __init__(self, reason: str):
        super().__init__(reason)
        self.reason = reason


def _get(get: Getter, url: str, what: str, *, png: bool = False) -> bytes:
    """The body at `url`, or :class:`CloudsWithheld`: transport failure, a non-200, a non-PNG image."""
    try:
        status, ctype, body = get(url, TIMEOUT_S)
    except Exception as exc:  # noqa: BLE001 — any transport failure withholds the layer, with its words
        raise CloudsWithheld(f"{what}: fetch failed ({type(exc).__name__}: {exc})") from exc
    if status != 200:
        raise CloudsWithheld(f"{what}: HTTP {status}")
    if png and not body.startswith(b"\x89PNG\r\n\x1a\n"):
        raise CloudsWithheld(f"{what}: the answer is not a PNG ({ctype or 'no content type'}, {len(body)} bytes)")
    return body


@dataclass(frozen=True)
class CloudLayer:
    """One day's cloud opacity as a WebP (grey: 0 clear, 255 opaque) and what the page says about it."""

    texture: bytes
    meta: dict


def target_day(now: datetime) -> date:
    """The last complete UTC day at `now`: GIBS' daily composite of today is still filling."""
    if now.tzinfo is None:
        raise ValueError("target_day needs an aware clock (a timezone), not a naive datetime")
    return now.astimezone(timezone.utc).date() - timedelta(days=1)


def http_get(url: str, timeout: float) -> tuple[int, str, bytes]:
    """The network adapter: one GET, no key, a generic client name."""
    import requests

    r = requests.get(url, timeout=timeout, headers={"User-Agent": "mirror-world-build/1.0"})
    return r.status_code, r.headers.get("Content-Type", ""), r.content


def _wms_url(product: str, day: date, width: int, height: int) -> str:
    return WMS + "?" + urlencode({
        "SERVICE": "WMS", "REQUEST": "GetMap", "VERSION": "1.3.0", "LAYERS": product, "STYLES": "",
        "CRS": "EPSG:4326", "BBOX": "-90,-180,90,180", "WIDTH": width, "HEIGHT": height,
        "FORMAT": "image/png", "TRANSPARENT": "TRUE", "TIME": day.isoformat(),
    })


def _colormap(xml: bytes) -> dict[int, float]:
    """Packed RGB -> brightness temperature (K, the entry's mid-value) from a GIBS v1.3 colormap."""
    lut = {}
    for m in re.finditer(rb'<ColorMapEntry rgb="(\d+),(\d+),(\d+)" transparent="false"[^>]*?'
                         rb'\bvalue="[\(\[]([\d.]+),([\d.]+)[\)\]]"', xml):
        r, g, b, lo, hi = m.groups()
        lut[(int(r) << 16) | (int(g) << 8) | int(b)] = (float(lo) + float(hi)) / 2
    if not lut:
        raise CloudsWithheld("the NASA GIBS colormap for Band I5 has no temperature entries")
    return lut


def _temperatures(body: bytes, lut: dict[int, float], what: str, size: tuple[int, int]) -> np.ndarray:
    """Per-pixel brightness temperature (K); NaN where GIBS drew no data (transparent).

    Every drawn pixel must be a colour the colormap names: a stray colour means the rendering is not
    the one this inverts, and a nearest-colour guess would invent a temperature.
    """
    try:
        im = Image.open(io.BytesIO(body))
        im.load()
    except Exception as exc:  # noqa: BLE001 — an undecodable image withholds the layer
        raise CloudsWithheld(f"{what}: the PNG does not decode ({type(exc).__name__}: {exc})") from exc
    if im.size != size:
        raise CloudsWithheld(f"{what}: GIBS sent {im.size[0]}x{im.size[1]}, asked for {size[0]}x{size[1]}")
    rgba = np.asarray(im.convert("RGBA")).astype(np.uint32)
    packed = (rgba[..., 0] << 16) | (rgba[..., 1] << 8) | rgba[..., 2]
    drawn = rgba[..., 3] > 0
    keys = np.fromiter(lut.keys(), dtype=np.uint32)
    vals = np.fromiter(lut.values(), dtype=np.float32)
    order = np.argsort(keys)
    keys, vals = keys[order], vals[order]
    idx = np.clip(np.searchsorted(keys, packed), 0, len(keys) - 1)
    unnamed = drawn & (keys[idx] != packed)
    if unnamed.any():
        n = int(unnamed.sum())
        raise CloudsWithheld(f"{what}: {n} pixel{'s' if n != 1 else ''} in colours the Band I5 colormap "
                             "does not name (GIBS rendering changed?)")
    temps = vals[idx]
    temps[~drawn] = np.nan
    return temps


def _label(day: date) -> str:
    return f"Clouds: NASA satellite, {day.day} {day.strftime('%b %Y')} UTC"


def build_layer(day: date, get: Getter, *, width: int = 4096, height: int = 2048,
                max_bytes: int = MAX_BYTES) -> CloudLayer:
    """One UTC day's cloud layer, or :class:`CloudsWithheld` with the reason."""
    lut = _colormap(_get(get, COLORMAP_URL, "the NASA GIBS colormap for Band I5"))
    temps = None
    for product in PRODUCTS:
        what = f"NASA GIBS {product} for {day.isoformat()}"
        t = _temperatures(_get(get, _wms_url(product, day, width, height), what, png=True), lut, what,
                          (width, height))
        temps = t if temps is None else np.where(np.isfinite(temps), temps, t)
    assert temps is not None
    seen = np.isfinite(temps)
    if not seen.any():
        raise CloudsWithheld(f"NASA GIBS has no imagery for {day.isoformat()} yet (every pixel blank)")
    band = seen[round(height * 30 / 180): round(height * 150 / 180)]
    coverage = float(band.mean())
    if coverage < MIN_COVERAGE:
        raise CloudsWithheld(f"NASA GIBS imagery for {day.isoformat()} covers {coverage:.0%} of 60S to 60N "
                             f"(the layer needs {MIN_COVERAGE:.0%})")
    opacity = np.nan_to_num(np.clip((WARM_K - temps) / (WARM_K - COLD_K), 0.0, 1.0), nan=0.0)
    buf = io.BytesIO()
    Image.fromarray((opacity * 255 + 0.5).astype(np.uint8), "L").save(buf, "WEBP", quality=WEBP_QUALITY, method=4)
    texture = buf.getvalue()
    if len(texture) > max_bytes:
        raise CloudsWithheld(f"the cloud texture for {day.isoformat()} is {len(texture):,} bytes, "
                             f"over the {max_bytes:,}-byte budget")
    meta = {
        "source": "NASA GIBS", "products": list(PRODUCTS), "valid_date": day.isoformat(),
        "label": _label(day), "width": width, "height": height, "bytes": len(texture),
        "warm_k": WARM_K, "cold_k": COLD_K, "coverage": round(coverage, 4),
    }
    return CloudLayer(texture, meta)
