"""The daily cloud layer (world/clouds.py, #710): GIBS imagery in, a dated texture or a withheld reason out.

Driven through `build_layer` with a fake HTTP getter standing in for NASA GIBS: no test touches the
network. The fake serves a three-entry colormap and small PNGs painted from it, so every expected
value below is read off the picture we painted, not recomputed the way the code computes it.
"""
from __future__ import annotations

import io
from datetime import date, datetime, timezone

import pytest
from PIL import Image

from world import clouds as C

DAY = date(2026, 12, 1)
W, H = 64, 32

# Three colormap entries: cold cloud top, mid, warm ground (values in K, GIBS colormap v1.3 shape).
COLD, MID, WARM = (10, 10, 60), (120, 90, 150), (250, 230, 200)
COLORMAP = f"""<?xml version="1.0" encoding="UTF-8"?>
<ColorMaps>
  <ColorMap title="No Data"><Entries>
    <ColorMapEntry rgb="0,0,0" transparent="true" sourceValue="[65527,65535]" nodata="true" ref="0"/>
  </Entries></ColorMap>
  <ColorMap title="Brightness Temperature" units="K"><Entries>
    <ColorMapEntry rgb="{COLD[0]},{COLD[1]},{COLD[2]}" transparent="false"
        sourceValue="(1,2]" value="(200.0,210.0]" ref="1"/>
    <ColorMapEntry rgb="{MID[0]},{MID[1]},{MID[2]}" transparent="false"
        sourceValue="(2,3]" value="(239.0,241.0]" ref="2"/>
    <ColorMapEntry rgb="{WARM[0]},{WARM[1]},{WARM[2]}" transparent="false"
        sourceValue="(3,4]" value="(290.0,300.0]" ref="3"/>
  </Entries></ColorMap>
</ColorMaps>"""


def png(fill=WARM, *, alpha=255, size=(W, H), paint=None) -> bytes:
    im = Image.new("RGBA", size, (*fill, alpha))
    if paint:
        paint(im)
    buf = io.BytesIO()
    im.save(buf, "PNG")
    return buf.getvalue()


def getter(night=None, day=None, colormap=COLORMAP, *, fail=None, log=None):
    """A stand-in for GIBS: (status, content type, body) per URL, or an exception for `fail` URLs."""
    night = png() if night is None else night
    day = png() if day is None else day

    def get(url: str, timeout: float):
        if log is not None:
            log.append((url, timeout))
        if fail and any(f in url for f in fail):
            raise fail[next(f for f in fail if f in url)]
        if "colormaps" in url:
            return colormap if isinstance(colormap, tuple) else (200, "text/xml", colormap.encode())
        body = night if "_Night" in url else day
        if isinstance(body, list):  # one answer per request, in order (the last one repeats)
            body = body.pop(0) if len(body) > 1 else body[0]
        if isinstance(body, Exception):
            raise body
        return body if isinstance(body, tuple) else (200, "image/png", body)

    return get


def layer(get, **kw):
    kw.setdefault("sleep", lambda s: None)
    return C.build_layer(DAY, get, width=W, height=H, **kw)


def withheld(get, **kw) -> str:
    with pytest.raises(C.CloudsWithheld) as e:
        layer(get, **kw)
    return e.value.reason


# ── a failed fetch withholds the layer, with the reason ──────────────────────────────────────────
def test_a_fetch_that_raises_withholds_the_layer_naming_the_product_the_date_and_the_error():
    reason = withheld(getter(fail={"_Night": TimeoutError("read timed out")}))
    assert "VIIRS_NOAA20_Brightness_Temp_BandI5_Night" in reason
    assert "2026-12-01" in reason
    assert "TimeoutError" in reason and "read timed out" in reason


# ── the layer: a dated texture whose opacity is the painted temperature ──────────────────────────
def thirds(im):
    """Left third cold cloud top (205 K), middle third 240 K, right third warm ground (295 K)."""
    im.paste((*COLD, 255), (0, 0, W // 3, H))
    im.paste((*MID, 255), (W // 3, 0, 2 * W // 3, H))


def opacity(texture: bytes) -> Image.Image:
    im = Image.open(io.BytesIO(texture))
    assert im.format == "WEBP"
    return im.convert("L")


def test_cold_cloud_tops_are_opaque_warm_ground_is_clear_and_240_k_is_half_way():
    out = layer(getter(night=png(paint=thirds)))
    op = opacity(out.texture)
    assert op.size == (W, H)
    assert op.getpixel((W // 6, H // 2)) >= 250                      # 205 K, colder than COLD_K 215
    assert op.getpixel((5 * W // 6, H // 2)) <= 5                    # 295 K, warmer than WARM_K 265
    assert abs(op.getpixel((W // 2, H // 2)) - 128) <= 8             # 240 K: (265 - 240) / (265 - 215)


def test_the_metadata_names_the_product_the_valid_day_and_the_label():
    out = layer(getter())
    m = out.meta
    assert m["valid_date"] == "2026-12-01"
    assert m["label"] == "Clouds: NASA satellite, 1 Dec 2026 UTC"
    assert m["products"] == list(C.PRODUCTS)
    assert m["source"] == "NASA GIBS"
    assert m["bytes"] == len(out.texture)
    assert m["width"] == W and m["height"] == H
    assert m["warm_k"] == 265 and m["cold_k"] == 215


def test_an_http_error_withholds_the_layer_with_the_status():
    reason = withheld(getter(day=(503, "text/html", b"<html>Service Unavailable</html>")))
    assert "VIIRS_NOAA20_Brightness_Temp_BandI5_Day" in reason and "HTTP 503" in reason


def test_a_body_that_is_not_a_png_withholds_the_layer():
    # GIBS answers some bad requests 200 with an XML ServiceException.
    reason = withheld(getter(night=(200, "application/vnd.ogc.se_xml", b"<ServiceExceptionReport/>")))
    assert "not a PNG" in reason and "application/vnd.ogc.se_xml" in reason


# GIBS' WMS fetches its own tiles behind each answer; when one of those fails it answers HTTP 200 with
# this XML (seen live 2 Dec 2026, five of six requests in a row).
SERVER_ERROR = (200, "text/xml; charset=UTF-8", b"""<?xml version='1.0' encoding="UTF-8" standalone="no" ?>
<ServiceExceptionReport version="1.3.0" xmlns="http://www.opengis.net/ogc">
<ServiceException>
msDrawMap(): Image handling error. Failed to draw layer named &#39;VIIRS_NOAA20_Brightness_Temp_BandI5_Night&#39;.
drawGDAL(): Unable to access file. GDALDatasetRasterIO() failed.
</ServiceException>
</ServiceExceptionReport>""")


def test_a_server_error_that_clears_on_a_later_try_still_draws_the_layer():
    waits: list[float] = []
    out = layer(getter(night=[SERVER_ERROR, SERVER_ERROR, png(COLD)]), sleep=waits.append)
    assert out.meta["valid_date"] == "2026-12-01"
    assert len(waits) == 2


def test_a_transport_failure_that_clears_on_a_later_try_still_draws_the_layer():
    waits: list[float] = []
    layer(getter(day=[ConnectionError("reset by peer"), png()]), sleep=waits.append)
    assert len(waits) == 1


def test_a_server_error_on_every_try_withholds_the_layer_with_nasas_words_and_the_tries():
    waits: list[float] = []
    reason = withheld(getter(night=[SERVER_ERROR]), sleep=waits.append)
    tries = len(C.RETRY_WAITS_S) + 1
    assert len(waits) == tries - 1
    assert "VIIRS_NOAA20_Brightness_Temp_BandI5_Night" in reason
    assert f"{tries} tries" in reason
    assert "msDrawMap(): Image handling error" in reason


@pytest.mark.parametrize("answer", [(404, "text/html", b"not found"), (200, "image/png", png(alpha=0))])
def test_a_definite_answer_is_not_retried(answer):
    log: list = []
    waits: list[float] = []
    with pytest.raises(C.CloudsWithheld):
        layer(getter(night=answer, day=answer, log=log), sleep=waits.append)
    assert waits == []
    assert sum("_Night" in u for u, _ in log) == 1


BLANK = png(alpha=0)  # what GIBS serves, HTTP 200, for a day it has no imagery for


def top_half(im):
    im.paste((0, 0, 0, 0), (0, H // 2, W, H))


def bottom_half(im):
    im.paste((0, 0, 0, 0), (0, 0, W, H // 2))


def test_a_blank_image_for_the_day_withholds_the_layer_never_drawing_an_empty_sky():
    reason = withheld(getter(night=BLANK, day=BLANK))
    assert "no imagery" in reason and "2026-12-01" in reason


def test_partial_coverage_withholds_the_layer_with_the_share_covered():
    reason = withheld(getter(night=png(paint=top_half), day=BLANK))
    assert "covers" in reason and "% of 60S to 60N" in reason


def test_the_day_passes_fill_what_the_night_passes_miss():
    out = layer(getter(night=png(COLD, paint=top_half), day=png(WARM, paint=bottom_half)))
    op = opacity(out.texture)
    assert op.getpixel((W // 2, H // 4)) >= 250       # night: cold cloud top
    assert op.getpixel((W // 2, 3 * H // 4)) <= 5     # day: warm ground
    assert out.meta["coverage"] == 1.0


def test_a_colour_the_colormap_does_not_name_withholds_the_layer_rather_than_guess_a_temperature():
    stray = png(paint=lambda im: im.putpixel((3, H // 2), (1, 2, 3, 255)))
    reason = withheld(getter(night=stray))
    assert "colormap" in reason and "1 pixel" in reason


def test_a_colormap_with_no_entries_withholds_the_layer():
    reason = withheld(getter(colormap=(200, "text/xml", b"<ColorMaps/>")))
    assert "colormap" in reason and "no temperature entries" in reason


def test_an_image_of_the_wrong_size_withholds_the_layer():
    reason = withheld(getter(night=png(size=(W // 2, H // 2))))
    assert f"{W // 2}x{H // 2}" in reason and f"{W}x{H}" in reason


def test_a_texture_over_budget_withholds_the_layer():
    reason = withheld(getter(night=png(paint=thirds)), max_bytes=10)
    assert "over the 10-byte budget" in reason


@pytest.mark.parametrize("now, day", [
    (datetime(2026, 12, 2, 6, 30, tzinfo=timezone.utc), date(2026, 12, 1)),   # the morning build
    (datetime(2026, 12, 2, 0, 5, tzinfo=timezone.utc), date(2026, 12, 1)),
    (datetime(2026, 12, 1, 23, 59, tzinfo=timezone.utc), date(2026, 11, 30)),
])
def test_the_edition_draws_the_last_complete_utc_day(now, day):
    assert C.target_day(now) == day


def test_a_naive_clock_is_refused():
    with pytest.raises(ValueError, match="timezone"):
        C.target_day(datetime(2026, 12, 2, 6, 30))


def test_every_request_failing_slowly_on_every_try_still_ends_inside_the_builds_step_timeout():
    from world import build
    worst = C.REQUESTS * ((len(C.RETRY_WAITS_S) + 1) * C.TIMEOUT_S + sum(C.RETRY_WAITS_S))
    assert worst < build.TIMEOUTS["clouds"]
