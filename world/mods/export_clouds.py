"""Mirror World mod: clouds. One UTC day's NASA satellite clouds for the real-Earth globe (#710).

Run from the Mirror-Market repo root (`python -m world.build` runs it as a step with its own timeout):
    .venv/bin/python world/mods/export_clouds.py

Writes data/clouds.webp (cloud opacity, one grey channel) and data/clouds.json (what it is: product,
valid day, label, coverage, thresholds). All the logic is world/clouds.py; this file only dates the
request and writes the two files.

Fetches from NASA GIBS (no key) even under --no-refresh: that flag freezes the edition DB, and this
step never opens it. If the imagery cannot be had, it exits 1 with the reason as its last line; the
build records it (edition.json), removes any half-written texture, and the page says
"Clouds withheld: <reason>" over the cloud-free Earth. Never an older day's image.
"""
from __future__ import annotations

import hashlib
import sys
from datetime import datetime, timezone
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent))
import _edition as E  # noqa: E402

from world import clouds  # noqa: E402


def main() -> None:
    now = datetime.now(timezone.utc)
    day = clouds.target_day(now)
    try:
        layer = clouds.build_layer(day, clouds.http_get)
    except clouds.CloudsWithheld as exc:
        print(exc.reason, file=sys.stderr)
        sys.exit(1)
    tex = E.DATA / "clouds.webp"
    tex.parent.mkdir(parents=True, exist_ok=True)
    tex.write_bytes(layer.texture)
    E.write("clouds", {
        **layer.meta,
        "texture": tex.name,
        "sha256": hashlib.sha256(layer.texture).hexdigest(),
        "retrieved_at": now.isoformat(timespec="seconds"),
        "method": (f"VIIRS (NOAA-20) Band I5 infrared brightness temperature, the night overpasses of "
                   f"{day.isoformat()} UTC filled by its day overpasses. Opaque at {layer.meta['cold_k']} K "
                   f"and colder, clear at {layer.meta['warm_k']} K and warmer. Cold ground (snow, ice) "
                   "reads as cloud: infrared sees temperature, not water."),
        "credit": "NASA EOSDIS GIBS / LANCE, VIIRS on NOAA-20",
    })
    print(f"clouds: {day.isoformat()} UTC, {layer.meta['bytes']:,} bytes, "
          f"{layer.meta['coverage']:.1%} of 60S to 60N covered", file=sys.stderr)


if __name__ == "__main__":
    main()
