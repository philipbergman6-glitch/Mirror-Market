"""Mirror World mod: cyclones. Active tropical cyclones and the soy ports they are graded against.

Run from the Mirror-Market repo root:
    .venv/bin/python <worktree>/mods/export_cyclones.py            # refresh Layers 34/35, export
    .venv/bin/python <worktree>/mods/export_cyclones.py --no-refresh
    .venv/bin/python <worktree>/mods/export_cyclones.py --fixture francine --out <file>
        (verification only: grades the repo's own Francine test seed, tests/cyclone_fixtures.py,
         in memory; the result is labelled fixture and is never committed as data/cyclones.json)

Every grade comes from analysis/hazards.py through app/block_builders._read_place_hazards
(the site's one read). This file only reads, labels and shapes. It never decides a state,
never measures a distance and never converts a unit: wind radii stay in the agencies'
nautical miles and winds in knots, as stored.
"""
from __future__ import annotations

import sqlite3
import sys
from datetime import datetime, timezone
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent))
import _edition as E  # noqa: E402
import pandas as pd  # noqa: E402

import config  # noqa: E402
from analysis import hazards  # noqa: E402
from app import block_builders as BB  # noqa: E402
from app.markets import load_markets  # noqa: E402
from pipeline import layer_rows  # noqa: E402

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from edition_views import ledger_legs, room_ports  # noqa: E402

LAYERS = ("cyclones_nhc", "cyclones_jtwc")
SOURCE_OF = {"cyclones_nhc": "NHC", "cyclones_jtwc": "JTWC"}

# ATCF basin prefix -> the basin's plain name. Labels only; the prefixes are config.CYCLONE_ID_PREFIXES.
BASIN_NAMES = {
    "al": "North Atlantic", "ep": "Eastern North Pacific", "cp": "Central North Pacific",
    "wp": "Western North Pacific", "io": "North Indian Ocean", "sh": "Southern Hemisphere",
}
assert set(BASIN_NAMES) == set(config.CYCLONE_ID_PREFIXES), "basin labels out of step with config"


def _arg(name: str) -> str | None:
    return sys.argv[sys.argv.index(name) + 1] if name in sys.argv else None


def _f(v):
    return None if v is None or (isinstance(v, float) and v != v) or pd.isna(v) else v


def _legs_for(place_id: str) -> list[dict]:
    """Ledger legs priced at this place (same lookup as analysis/briefing/sections/storms._legs_for)."""
    return [
        {"leg_id": leg_id, "label": str(config.LEDGER_LEGS[leg_id]["label"])}
        for leg_id, place_ids in config.LEG_PLACES.items() if place_id in place_ids
    ]


def main() -> None:
    fixture = _arg("--fixture")
    refreshed: dict[str, dict] = {}
    if not fixture and not E.NO_REFRESH:
        for key in LAYERS:
            try:
                refreshed[key] = {"ok": E.refresh(key)[key], "error": None}
            except Exception as exc:  # noqa: BLE001 — recorded and rendered as n/a, never hidden
                refreshed[key] = {"ok": False, "error": f"{type(exc).__name__}: {exc}"}

    if fixture:
        # Verification only: the repo's own test seeds (tests/cyclone_fixtures.py) in memory.
        from tests import cyclone_fixtures as CF
        conn = sqlite3.connect(":memory:")
        now = CF.seed_francine(conn)
        if fixture == "francine-jtwc-failed":
            conn.execute("UPDATE data_freshness SET status='failed' WHERE layer_name='cyclones_jtwc'")
        elif fixture != "francine":
            sys.exit(f"unknown fixture {fixture!r} (francine, francine-jtwc-failed)")
    else:
        now = datetime.now(timezone.utc)
        conn = sqlite3.connect(str(E.DB))

    graded, checked = BB._read_place_hazards(conn, now.date(), now)

    status = BB._frame(conn, "SELECT * FROM cyclone_source_status")
    storms = BB._frame(conn, "SELECT * FROM cyclone_storms")
    track = BB._frame(conn, "SELECT * FROM cyclone_track_points")
    # Capped to the rows this DB holds (pipeline.layer_rows, #775), the read BB._read_place_hazards makes.
    stamps = {key: layer_rows.read_stamps(conn, key) for key in LAYERS}
    fresh = {key: {"status": s.status, "last_success": s.last_success, "last_attempt": s.last_attempt}
             for key, s in stamps.items() if s is not None}
    layer_states = {k: (fresh.get(k) or {}).get("status") for k in LAYERS}
    current = hazards.current_storms(status, storms, layer_states, config.CYCLONE_BASINS)
    newest = hazards.newest_status(status)

    sources = []
    for key in LAYERS:
        s = SOURCE_OF[key]
        row = newest.get(s)
        sources.append({
            "source": s, "layer": key, "attribution": config.CYCLONE_ATTRIBUTION[s],
            "layer_status": layer_states.get(key), "last_success": (fresh.get(key) or {}).get("last_success"),
            "refresh": refreshed.get(key),
            "checked_at": checked.get(s), "checked_label": hazards.format_check_time(checked.get(s)),
            "storms_listed": int(row["storms_listed"]) if row is not None else None,
            "storms_parsed": int(row["storms_parsed"]) if row is not None else None,
            "products_absent": int(row["products_absent"]) if row is not None else None,
        })

    out_storms = []
    for _, s in current.iterrows():
        src = str(s["source"])
        prefix = str(s["basin_prefix"])
        rows = track[(track["source"] == src) & (track["storm_id"] == s["storm_id"])
                     & (track["issued_at"] == s["issued_at"])]
        pts = []
        for _, t in rows.sort_values("tau_h").iterrows():
            radii = {}
            for band in config.CYCLONE_RADII_KT:
                q = [_f(t.get(f"r{band}_{k}")) for k in hazards.QUADRANTS]
                if any(v is not None for v in q):
                    radii[str(band)] = q  # nm, NE SE SW NW, as published (None = not published)
            pts.append({"tau_h": int(t["tau_h"]), "lat": float(t["lat"]), "lon": float(t["lon"]),
                        "vmax_kt": int(t["vmax_kt"]), "forecast": bool(t["is_forecast"]), "radii_nm": radii})
        vmax = _f(s.get("vmax_kt"))
        age = hazards._advisory_age_h(s)
        hemi = hazards._storm_hemisphere(s, config.CYCLONE_BASINS)
        out_storms.append({
            "source": src, "storm_id": str(s["storm_id"]), "name": _f(s.get("name")),
            "basin_prefix": prefix, "basin": BASIN_NAMES[prefix],
            "class_label": hazards.storm_class_label(src, prefix, _f(s.get("classification")),
                                                     int(vmax) if vmax is not None else None),
            "vmax_kt": int(vmax) if vmax is not None else None,
            "advisory": _f(s.get("advisory")),
            "issued_at": str(s["issued_at"]), "issued_label": hazards.format_utc(str(s["issued_at"])),
            "synoptic_at": _f(s.get("synoptic_at")), "checked_at": str(s["checked_at"]),
            "advisory_age_h": age,
            "advisory_stale": age > config.CYCLONE_ADVISORY_MAX_AGE_HOURS[hemi],
            "lat": _f(s.get("lat")), "lon": _f(s.get("lon")), "max_tau_h": _f(s.get("max_tau_h")),
            "track_state": str(s["track_state"]), "attribution": str(s["attribution"]),
            "source_line": hazards.source_line(src), "track": pts,
        })

    places = []
    for place_id, raw in config.PLACES.items():
        p = graded.get(place_id)
        if p is None:
            continue  # inland (basin "none") or not active today: never assessed, so never drawn
        sentence = (hazards.flag_sentence(p) if p.state == "flag" else
                    hazards.watch_sentence(p) if p.state == "watch" else None)
        places.append({
            "place_id": place_id, "short": p.short, "name": raw["name"], "lat": raw["lat"], "lon": raw["lon"],
            "state": p.state, "severity": p.severity, "band_kt": p.band_kt, "reason": p.reason,
            "storm_name": p.storm_name, "storm_id": p.storm_id, "source": p.source,
            "sentence": sentence, "chip": hazards.chip_text(p) if p.state == "flag" else None,
            "checked_at": p.checked_at, "legs": _legs_for(place_id),
            "basin_reason": raw.get("basin_reason"),
        })

    legs = []
    for leg_id, place_ids in config.LEG_PLACES.items():
        lh = hazards.leg_hazard(place_ids, graded)
        if lh is None:
            continue
        legs.append({"leg_id": leg_id, "label": str(config.LEDGER_LEGS[leg_id]["label"]),
                     "state": lh.state, "severity": lh.severity, "partial": lh.partial, "text": lh.text})

    clear = [p["short"] for p in places if p["state"] == "clear"]
    threats = [p for p in places if p["state"] in ("flag", "watch")]
    # A room speaks for its market's own ports only (QA M12): the global clear_line above is the
    # globe's, never a room's. Keyed by market slug; world.json maps slug -> iso.
    rooms = {}
    for slug, market in load_markets(today=now.date()).items():
        room_legs = ledger_legs(market)
        priced = {pid for leg in room_legs for pid in leg["place_ids"]}
        rooms[slug] = room_ports(slug, room_legs, [p for p in places if p["place_id"] in priced])
    payload = {
        "kind": "forecast",
        "fixture": fixture,
        "graded_at": now.isoformat(timespec="seconds"),
        "sources": sources,
        "storms": out_storms,
        "places": places,
        "legs": legs,
        # block_builders._storm_rows §8.3 line 4: only when nothing is flagged or watched and a port is clear.
        "clear_line": f"No active storm threatens {', '.join(clear)}" if clear and not threats else None,
        "rooms": rooms,
        "lookahead_h": config.CYCLONE_LOOKAHEAD_HOURS,
        "check_max_age_h": config.CYCLONE_CHECK_MAX_AGE_HOURS,
        "method": BB.STORMS_METHOD_CAPTION,
        "geometry": {"nm_to_km": hazards.NM_TO_KM, "earth_radius_km": hazards.EARTH_RADIUS_KM},
    }
    if fixture:
        import json
        out = Path(_arg("--out") or sys.exit("--fixture needs --out <file>"))
        payload = E.plain({"generated_at": datetime.now(timezone.utc).isoformat(timespec="seconds"), **payload})
        out.write_text(json.dumps(payload, ensure_ascii=False))
        print(f"wrote fixture {out}", file=sys.stderr)
        return
    E.write("cyclones", payload)


if __name__ == "__main__":
    main()
