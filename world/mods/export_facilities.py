"""Mirror World mod exporter: facilities (the major players' plants and terminals, pinned from cited sources).

Run from the Mirror-Market repo root with the repo's venv:
    cd ~/Documents/Coding_Projects/Mirror-Market && .venv/bin/python <worktree>/mods/export_facilities.py

Input:  mods/facilities_register.yaml (hand-researched, one row per facility; see its header).
Output: data/facilities.json.

Nothing here fetches or geocodes. The register carries, per row, the page that names the facility and its place
(source_url + a verbatim snippet + the date it was checked) and the lookup that placed the city on the map
(coords_source + the place name it returned + a precision label). The exporter only validates and reshapes:
  - hard-fails on any row missing a source, a snippet, a check date, coordinates or the coordinates' source;
  - hard-fails on a player that is not a tier-1 ("major") player in data/world.json, an unknown type, an
    unknown country, coordinates out of range, or a geocode whose country does not match the row's country;
  - flags duplicates (same player, type and name; or same player and type at the same point);
  - withholds (never drops silently) a row whose check date is past the register's age budget.
No unit is converted: capacity is carried as the source's own verbatim phrase.
"""
from __future__ import annotations

import json
import re
import sys
import unicodedata
from collections import Counter, defaultdict
from datetime import date
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent))
import _edition as E  # noqa: E402
import yaml  # noqa: E402

REGISTER = E.BUILD / "mods" / "facilities_register.yaml"
WORLD = E.DATA / "world.json"
TYPES = {"terminal": "Export terminal", "crush": "Crush plant", "refinery": "Refinery"}
PRECISION = {"site", "port-level", "city-level"}
REQUIRED = ("player", "type", "name", "city", "country", "lat", "lon", "precision",
            "coords_source", "coords_match", "source_url", "snippet", "checked")


def _fail(errors: list[str]) -> None:
    if errors:
        raise SystemExit("facilities register invalid:\n  " + "\n  ".join(errors))


def _iso_date(v, where: str, errors: list[str]) -> date | None:
    try:
        return v if isinstance(v, date) else date.fromisoformat(str(v))
    except ValueError:
        errors.append(f"{where}: checked={v!r} is not an ISO date")
        return None


def _norm(s: str) -> str:
    s = unicodedata.normalize("NFKD", str(s)).encode("ascii", "ignore").decode()
    return re.sub(r"[^a-z0-9]+", " ", s.lower()).strip()


def main() -> None:
    reg = yaml.safe_load(REGISTER.read_text(encoding="utf-8"))
    world = json.loads(WORLD.read_text(encoding="utf-8"))
    meta, rows = reg.get("meta") or {}, reg.get("facilities")
    if not isinstance(rows, list) or not rows:
        raise SystemExit(f"{REGISTER}: no `facilities:` list")
    budget = meta.get("age_budget_days")
    if not isinstance(budget, int) or budget <= 0:
        raise SystemExit(f"{REGISTER}: meta.age_budget_days must be a positive integer")
    labels = meta.get("player_labels") or {}

    # Tier-1 players and the room(s) that list them.
    tier1: dict[str, list[str]] = defaultdict(list)
    for key, ps in (world.get("players") or {}).items():
        for p in ps:
            if p.get("tier") == 1:
                tier1[p["name"]].append(key)
    countries = world.get("countries") or {}
    today = date.today()

    errors: list[str] = []
    out, withheld, flags = [], [], []
    seen_name: dict[tuple, int] = {}
    seen_pt: dict[tuple, int] = {}
    ids = Counter()
    for i, r in enumerate(rows, 1):
        where = f"row {i} ({r.get('player', '?')} / {r.get('name', '?')})"
        missing = [k for k in REQUIRED if r.get(k) in (None, "")]
        if missing:
            errors.append(f"{where}: missing {', '.join(missing)}")
            continue
        if r["player"] not in tier1:
            errors.append(f"{where}: player is not a tier-1 player in data/world.json")
        if r["type"] not in TYPES:
            errors.append(f"{where}: type {r['type']!r} not in {sorted(TYPES)}")
        if r["precision"] not in PRECISION:
            errors.append(f"{where}: precision {r['precision']!r} not in {sorted(PRECISION)}")
        if r["country"] not in countries:
            errors.append(f"{where}: country {r['country']!r} not in data/world.json countries")
        for k in ("source_url", "coords_source"):
            if not re.match(r"^https?://", str(r[k])):
                errors.append(f"{where}: {k} is not a URL")
        try:
            lat, lon = float(r["lat"]), float(r["lon"])
        except (TypeError, ValueError):
            errors.append(f"{where}: lat/lon not numeric")
            continue
        if not (-90 <= lat <= 90 and -180 <= lon <= 180):
            errors.append(f"{where}: lat/lon out of range")
        cc = r.get("coords_country")
        if not cc or str(cc).upper() != r["country"]:
            errors.append(f"{where}: coords_country {cc!r} does not match country {r['country']!r}")
        checked = _iso_date(r["checked"], where, errors)
        if len(str(r["snippet"])) > 400:
            errors.append(f"{where}: snippet longer than 400 characters (quote, don't paste)")
        if checked is None:
            continue

        slug = _norm(r["name"]) or f"{_norm(labels.get(r['player'], r['player']))} {r['type']}"
        base = f"{r['country'].lower()}-{_norm(r['city'])}-{slug}".replace(" ", "-")[:72]
        ids[base] += 1
        fid = base if ids[base] == 1 else f"{base}-{ids[base]}"
        k_name = (r["player"], r["type"], " ".join(str(r["name"]).casefold().split()), r["country"])
        k_pt = (r["player"], r["type"], round(lat, 3), round(lon, 3))
        if k_name in seen_name:
            flags.append({"id": fid, "flag": "duplicate",
                          "detail": f"same player, type and name as row {seen_name[k_name]}"})
        if k_pt in seen_pt and r.get("precision") == "site":
            flags.append({"id": fid, "flag": "duplicate",
                          "detail": f"same player and type at the same site as row {seen_pt[k_pt]}"})
        seen_name.setdefault(k_name, i)
        seen_pt.setdefault(k_pt, i)

        age = (today - checked).days
        item = {
            "id": fid,
            "player": r["player"],
            "player_label": labels.get(r["player"], r["player"]),
            "player_rooms": tier1.get(r["player"], []),
            "type": r["type"],
            "type_label": TYPES.get(r["type"], r["type"]),
            "name": str(r["name"]),
            "city": str(r["city"]),
            "admin": r.get("admin"),
            "country": r["country"],
            "lat": round(lat, 4),
            "lon": round(lon, 4),
            "precision": r["precision"],
            "coords_source": r["coords_source"],
            "coords_match": r["coords_match"],
            "capacity": r.get("capacity") or None,
            "source_url": r["source_url"],
            "snippet": str(r["snippet"]).strip(),
            "checked": checked.isoformat(),
            "age_days": age,
            "status": r.get("status") or None,  # short, reader-facing (shown on the page)
            "register_note": r.get("note") or None,  # researcher's note for maintainers (not rendered)
        }
        if age > budget:
            withheld.append({"id": fid, "player": item["player"], "name": item["name"], "country": item["country"],
                             "reason": f"checked {checked.isoformat()}, {age} days ago, "
                                       f"past the {budget}-day budget for this register"})
            continue
        out.append(item)
    _fail(errors)

    for f in flags:
        print(f"FLAG {f['id']}: {f['detail']}", file=sys.stderr)
    by_country = dict(sorted(Counter(x["country"] for x in out).items()))
    by_type = dict(sorted(Counter(x["type"] for x in out).items()))
    checked_dates = sorted(x["checked"] for x in out)
    E.write("facilities", {
        "kind": "reference register",
        "kind_label": "cited location",
        "register": {
            "file": "mods/facilities_register.yaml",
            "rows": len(rows),
            "shown": len(out),
            "age_budget_days": budget,
            "checked_from": checked_dates[0] if checked_dates else None,
            "checked_to": checked_dates[-1] if checked_dates else None,
            "coords_method": meta.get("coords_method"),
            "scope": meta.get("scope"),
        },
        "types": TYPES,
        "by_country": by_country,
        "by_type": by_type,
        "facilities": out,
        "withheld": withheld,
        "flags": flags,
    })


if __name__ == "__main__":
    main()
