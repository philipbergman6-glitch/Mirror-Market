"""Views the world exporter adds to data/world.json. Pure shaping: no DB, no network, no imports from
the product, so world/tests can pin them without the exporter's side effects (it seeds a DB on import).

- `layer_health`: the scan masthead's layer count and late list, carried to the globe unchanged, so the
  two pages state one grading from one rule (`scripts/generate_html._build_masthead`).
- `currency_quote`: a currency block restated in one convention, home currency per USD (the market
  convention: "5.5576 BRL per USD"), with every move signed in that convention and its direction in
  words. The block's own `chg_N_pct` are USD per home; they keep their name and gain a label.
- `room_ports`: which graded ports a market's room may speak for, and the legs that put each port there.
- `country_regions`: the registry's regions (config.MARKETS[slug]["region"], the EU) as the globe's region rooms.

Hard-fails on a shape it does not understand; never pads a gap.
"""
from __future__ import annotations

from collections.abc import Iterable, Mapping
from typing import Any

# What a globe item may carry: the scan's Layer Freshness columns, nothing else (latency internals,
# key coverage and raw timestamps stay on the scan).
_ITEM_FIELDS = ("name", "number", "source", "cadence", "status", "age")
_LATE_FIELDS = ("name", "number", "source", "status", "age")


def layer_health(items: list[Mapping[str, Any]], masthead: Mapping[str, Any], *, read_at: str) -> dict[str, Any]:
    """The scan's own masthead grading of `items`, shaped for the globe.

    `items` and `masthead` must be one call of `_build_freshness_items` + `_build_masthead` (which
    demotes health-critical layers in place). A late layer the items do not list means they are not.
    """
    names = {i["name"] for i in items}
    for key in ("late_layers", "partial_layers"):
        stray = [i["name"] for i in masthead[key] if i["name"] not in names]
        if stray:
            raise ValueError(f"masthead {key} names {stray}, which the freshness items do not list")
    out_items = []
    for i in items:
        row = {k: i[k] for k in _ITEM_FIELDS}
        if i.get("private"):
            row["private"] = True
        out_items.append(row)
    return {
        "summary": f"{masthead['on_schedule_count']}/{masthead['total_layers']} layers on schedule",
        "on_schedule_count": masthead["on_schedule_count"],
        "total_layers": masthead["total_layers"],
        "partial_count": masthead["partial_count"],
        "critical_count": masthead["critical_count"],
        "late": [{k: i[k] for k in _LATE_FIELDS} for i in masthead["late_layers"]],
        "partial": [{k: i[k] for k in _LATE_FIELDS} for i in masthead["partial_layers"]],
        "items": out_items,
        "read_at": read_at,
        "rule": ("The scan masthead's own count (scripts/generate_html._build_masthead) on the same "
                 "data_freshness rows: on schedule = fresh, inside its cadence, or no publication due."),
    }


def _invert_move(pct: float | None) -> float | None:
    """A % move of USD-per-home restated as the % move of home-per-USD (the same two rates, inverted)."""
    if pct is None:
        return None
    return (1.0 / (1.0 + pct / 100.0) - 1.0) * 100.0


def _direction(home: str, home_per_usd_pct: float | None) -> str | None:
    if home_per_usd_pct is None:
        return None
    if home_per_usd_pct == 0:
        return "unchanged against USD"
    return f"{home} {'weaker' if home_per_usd_pct > 0 else 'stronger'} against USD"


# Why a snapshot feed's one-session move is not shipped (QA S2, #701). A once-a-day feed print sits
# near the London-day open, not at a fix, so the move between two of them can disagree in SIGN with
# the official fix: BRL 27 -> 30 Nov 2026 was 1.64 % stronger on Yahoo and 0.13 % weaker on BCB PTAX.
# Over five sessions the timing error is small against the move (PTAX -7.05 %, Yahoo -6.56 %).
SNAPSHOT_ONE_SESSION_WITHHELD = (
    "one-session move withheld: this rate is a once-a-day feed snapshot taken near the London open, "
    "not a fix, and the move between two snapshots can differ in sign from the official close"
)


def currency_quote(block: Mapping[str, Any], *, reference: str | None) -> dict[str, Any]:
    """`block` (an ok currency block's data) plus the home-per-USD quote and signed moves.

    `reference`: whose official fix the stored rate is (config.FX_REFERENCE_PAIRS[pair]: the ECB rate or
    the BCB PTAX closing rate), shipped as `rate_kind`; None when the rate is a feed snapshot (Yahoo),
    whose one-session move is withheld under every name.
    """
    if reference is not None and not reference.strip():
        raise ValueError(f"currency block {block.get('pair')!r}: a blank reference label names no fix")
    home = block.get("home_currency")
    if not home or not isinstance(home, str):
        raise ValueError(f"currency block {block.get('pair')!r} has no home_currency: no convention to state")
    out = dict(block)
    out["quote"] = f"{home} per USD"
    out["chg_convention"] = f"USD per {home}"
    out["rate_kind"] = "FX snapshot" if reference is None else reference
    for key, pct in block.items():
        if not (key.startswith("chg_") and key.endswith("_pct")):
            continue
        n = key[len("chg_"):-len("_pct")]
        if reference is None and n == "1":
            out[key] = None
            out[f"home_per_usd_chg_{n}_pct"] = None
            out[f"home_move_{n}"] = None
            out[f"chg_{n}_withheld"] = SNAPSHOT_ONE_SESSION_WITHHELD
            continue
        moved = _invert_move(pct)
        out[f"home_per_usd_chg_{n}_pct"] = moved
        out[f"home_move_{n}"] = _direction(home, moved)
        if pct is None:  # app/block_builders.currency_block: no stored rate N sessions back
            out[f"chg_{n}_withheld"] = f"the stored {block.get('pair')} series holds no rate {n} sessions back"
    return out


def country_regions(markets: Mapping[str, Any]) -> dict[str, dict[str, Any]]:
    """Every registry region (config.MARKETS[slug]["region"]) as world.json's `country_regions`.

    `markets`: app.markets.load_markets(); only `.region` is read. The globe builds its region rooms
    (#country=EU) from this, never from a member list of its own (invariant 5).
    """
    out: dict[str, dict[str, Any]] = {}
    for slug, market in markets.items():
        r = market.region
        if r is None:
            continue
        if r.code in out:
            raise ValueError(f"region {r.code} is declared by two markets: {out[r.code]['market']} and {slug}")
        out[r.code] = {"name": r.name, "home": r.home, "members": list(r.members), "market": slug}
    return out


def ledger_legs(market: Any) -> list[dict[str, Any]]:
    """A market's ledger legs as room_ports reads them, with the slug of the market each belongs to.

    `market` is an app.markets.Market; only its attributes are read (no product import here).
    """
    if market.ledger is None:
        return []
    return [{"leg_id": leg.leg_id, "label": leg.label, "owner": leg.market.slug, "place_ids": leg.place_ids}
            for leg in market.ledger.legs]


def room_ports(
    market_slug: str, legs: Iterable[Mapping[str, Any]], ports: Iterable[Mapping[str, Any]]
) -> dict[str, Any]:
    """Split a market's graded ports into the ones its own legs price and the ones linked legs bring in.

    `legs`: the market ledger's legs as {"leg_id", "label", "owner", "place_ids"} (owner = the slug of
    the market the leg belongs to). `ports`: the storm block's graded rows ({"place_id", "short",
    "state", "reason"}, plus "not_covered" rows). A port appears once, under "home" when any leg of
    this market's own prices it, else under "linked", with every leg that put it there.
    """
    legs = list(legs)
    out: dict[str, list[dict[str, Any]]] = {"home": [], "linked": []}
    for p in ports:
        serving = [leg for leg in legs if p["place_id"] in leg["place_ids"]]
        if not serving:
            raise ValueError(f"{market_slug}: port {p['place_id']} is graded but no ledger leg prices it")
        own = any(leg["owner"] == market_slug for leg in serving)
        out["home" if own else "linked"].append({
            "place_id": p["place_id"], "short": p["short"], "state": p["state"], "reason": p.get("reason"),
            "legs": [leg["label"] for leg in serving],
        })
    clear = [p["short"] for p in out["home"] if p["state"] == "clear"]
    threatened = [p for p in out["home"] + out["linked"] if p["state"] in ("flag", "watch")]
    uncovered = [p for p in out["home"] if p["state"] == "not_covered"]
    return {
        **out,
        # Only this market's own ports may be called clear for the room; a linked port is a linked port.
        "home_clear_line": f"No active storm threatens {', '.join(clear)}" if clear and not threatened else None,
        "home_not_covered": [{"short": p["short"], "reason": p["reason"]} for p in uncovered],
    }
