"""Mirror World exporter: the repo's public edition → data/world.json for the globe page.

Run from the Mirror-Market repo root with its venv:
    .venv/bin/python ~/Documents/Coding_Projects/scrollcraft/builds/mirror-world/export_world.py

What it does, in order:
1. Picks the edition DB. Under `python -m world.build` (MW_DB set) that is the DB at --db, used in
   place: it is already the build's working copy. On the Mac (no MW_DB) it copies the repo's
   local DB into this build's .cache/ first. The repo DB is never written either way.
2. Re-imports the committed history CSVs into that copy, so CSV-backed tables reach the
   newest committed run (the local DB alone stops at its last local pipeline run).
3. Calls the site's own builders (build_blocks, headline_ledger, headline_crush_board) —
   no second vocabulary: every number carries the envelope state/reason and price semantics.
4. Adds public flow tables, players YAML, map places, freshness.
5. Refuses to write if the payload contains client-record fields (assert_no_client_records).

Hard-fails on anything ambiguous; never pads a gap.
"""

from __future__ import annotations

import json
import os
import shutil
import sqlite3
import sys
from dataclasses import asdict, is_dataclass
from datetime import date, datetime, timezone
from pathlib import Path
from typing import Any

BUILD = Path(__file__).resolve().parent
REPO = Path.cwd()
if not (REPO / "config.py").exists() or not (REPO / "data" / "history").is_dir():
    sys.exit(f"run from the Mirror-Market repo root (cwd={REPO})")
sys.path.insert(0, str(REPO))

import config  # noqa: E402

if not os.environ.get("MW_DB"):  # the Mac build: copy the repo's local DB into .cache/ first
    CACHE = BUILD / ".cache"
    CACHE.mkdir(exist_ok=True)
    SRC_DB = Path(config.DB_PATH)
    if not SRC_DB.exists():
        sys.exit(f"no local DB at {SRC_DB}")
    shutil.copy2(SRC_DB, CACHE / "mirror_market.db")

# _edition points every connection seam at the edition DB BEFORE any module binds DB_PATH.
sys.path.insert(0, str(BUILD / "mods"))
import _edition as E  # noqa: E402

DB_COPY = E.DB

from pipeline.history import import_history  # noqa: E402
from pipeline.store import init_database  # noqa: E402

init_database()  # migrate the copy's schema to the current code before seeding

rows = import_history()
print(f"history import into copy: {rows} rows", file=sys.stderr)

# Refresh DB-only public tables INTO THE COPY with the pipeline's own layer code
# (settlement guard, cleaners and min-key floors unchanged). Never exports history.
REFRESH = ("prices", "currencies", "dce", "cot", "weather", "gtr_vessels", "comexstat",
           "us_processor_cash", "river_us", "river_ar", "ec_oilseeds")
if not E.NO_REFRESH:  # default ON: the copy is re-made from the stale local DB every run
    import main as _main  # noqa: E402

    for layer in _main._build_dict_layers(history_period="3mo"):
        if layer.key in REFRESH:
            ok = _main._run_dict_layer(layer)
            print(f"refresh {layer.key}: {'ok' if ok else 'NOT ok (see log)'}", file=sys.stderr)

import app.markets as _am  # noqa: E402

if hasattr(_am, "DB_PATH"):
    _am.DB_PATH = str(DB_COPY)

from analysis.futures.privacy import assert_no_client_records  # noqa: E402
from app.block_builders import (  # noqa: E402
    CHANGE_LOOKBACK_OBS,
    SiteContext,
    build_blocks,
    headline_crush_board,
    headline_ledger,
)
from app.markets import load_markets  # noqa: E402
from mirror_mcp.envelope import meta_for  # noqa: E402


def plain(o: Any) -> Any:
    """JSON-safe copy. Dates → ISO strings, dataclasses → dicts, NaN → None (a blank is never a zero)."""
    if is_dataclass(o) and not isinstance(o, type):
        return plain(asdict(o))
    if isinstance(o, dict):
        return {str(k): plain(v) for k, v in o.items()}
    if isinstance(o, (list, tuple, set)):
        return [plain(v) for v in o]
    if isinstance(o, (datetime, date)):
        return o.isoformat()
    if isinstance(o, float):
        return None if o != o else o
    if hasattr(o, "value") and hasattr(o, "name") and not isinstance(o, (str, int)):
        return plain(o.value)
    if hasattr(o, "item") and callable(o.item):  # numpy scalar
        return plain(o.item())
    if o is None or isinstance(o, (str, int, bool)):
        return o
    return str(o)


def shape_block(block_id: str, state: str, data: Any, market) -> Any:
    """World-only additions to a block's data, from the block's own fields (no second computation).

    - currency: restated home-per-USD with signed moves (edition_views.currency_quote).
    - weather: each region's 7-day rain says it is observed and trailing; the storm rows say which
      ports are this market's own and which a linked leg brings in (edition_views.room_ports).
    """
    if state != "ok" or not isinstance(data, dict):
        return data
    if block_id == "currency":
        # config.FX_REFERENCE_PAIRS: the pairs whose stored close is an official fix (ECB, BCB PTAX), with
        # whose; any other pair is a Yahoo snapshot.
        return currency_quote(data, reference=config.FX_REFERENCE_PAIRS.get(data["pair"]))
    if block_id == "weather":
        for r in data.get("regions") or []:
            if r.get("precip_7d_mm") is not None:
                # block_builders.weather_block sums `assessed.observed` (observed-only by contract), tail 7.
                # A day in those 7 with no rain reading adds nothing, so the label says "stored", not "7 days".
                r["precip_7d_basis"] = (f"observed rain to {r['as_of']}: the sum of the latest 7 stored "
                                        "observed days, no forecast day")
        storms = data.get("storms")
        if storms:
            storms["room"] = room_ports(market.slug, ledger_legs(market), storms["ports"])
    return data


def market_blocks(markets, ctx) -> dict[str, Any]:
    out: dict[str, Any] = {}
    for slug, market in markets.items():
        blocks = build_blocks(market, None, ctx, markets=markets)
        out[slug] = {
            "name": getattr(market, "name", slug),
            "venue": getattr(market, "venue", None),
            "blocks": {
                b.id: {
                    "state": b.state,
                    "reason": b.reason,
                    "kind": getattr(b, "kind", None),
                    "kind_label": getattr(b, "kind_label", None),
                    "meta": meta_for(getattr(b, "kind", None)),
                    "data": shape_block(b.id, b.state, plain(b.data), market),
                }
                for b in blocks
            },
        }
    return out


# ── Geography ────────────────────────────────────────────────────────────────
# Country centroids (approximate, for drawing arcs and pins only — never a port or plant
# location). iso2: (iso numeric as in world-atlas, display name, lat, lon)
COUNTRIES: dict[str, tuple[str, str, float, float]] = {
    "US": ("840", "United States", 39.5, -98.4), "BR": ("076", "Brazil", -12.0, -52.0),
    "AR": ("032", "Argentina", -34.5, -63.5), "CN": ("156", "China", 33.5, 108.0),
    "IN": ("356", "India", 22.5, 79.0), "ZA": ("710", "South Africa", -29.0, 25.0),
    "NG": ("566", "Nigeria", 9.6, 8.1), "PY": ("600", "Paraguay", -23.4, -58.4),
    "UY": ("858", "Uruguay", -32.8, -56.0), "BO": ("068", "Bolivia", -16.7, -64.6),
    "CA": ("124", "Canada", 56.0, -100.0), "MX": ("484", "Mexico", 23.6, -102.5),
    "NL": ("528", "Netherlands", 52.2, 5.5), "JP": ("392", "Japan", 36.5, 138.5),
    "VN": ("704", "Vietnam", 15.9, 105.8), "ET": ("231", "Ethiopia", 9.1, 40.5),
    "TR": ("792", "Turkey", 39.0, 35.2), "KR": ("410", "South Korea", 36.4, 127.9),
    "KE": ("404", "Kenya", 0.2, 37.9), "EG": ("818", "Egypt", 26.8, 30.8),
    "UG": ("800", "Uganda", 1.4, 32.3), "UA": ("804", "Ukraine", 49.0, 31.4),
    "TW": ("158", "Taiwan", 23.7, 121.0), "TH": ("764", "Thailand", 15.1, 101.0),
    "RU": ("643", "Russia", 60.0, 90.0), "ID": ("360", "Indonesia", -2.5, 117.0),
    "CO": ("170", "Colombia", 4.1, -72.9), "PE": ("604", "Peru", -9.2, -75.0),
    "MA": ("504", "Morocco", 31.8, -7.1), "DZ": ("012", "Algeria", 28.0, 2.6),
    "CL": ("152", "Chile", -35.7, -71.5), "TN": ("788", "Tunisia", 34.0, 9.5),
    "SA": ("682", "Saudi Arabia", 23.9, 45.1), "IT": ("380", "Italy", 42.8, 12.6),
    "IR": ("364", "Iran", 32.4, 53.7), "GT": ("320", "Guatemala", 15.8, -90.2),
    "GB": ("826", "United Kingdom", 54.0, -2.5), "FR": ("250", "France", 46.6, 2.4),
    "ES": ("724", "Spain", 40.2, -3.6), "EC": ("218", "Ecuador", -1.6, -78.4),
    "BE": ("056", "Belgium", 50.6, 4.6), "AE": ("784", "United Arab Emirates", 24.0, 54.2),
    "NO": ("578", "Norway", 61.0, 9.0), "DE": ("276", "Germany", 51.1, 10.4),
    "PK": ("586", "Pakistan", 30.2, 69.3), "BD": ("050", "Bangladesh", 23.7, 90.3),
    "MY": ("458", "Malaysia", 3.9, 102.0), "PH": ("608", "Philippines", 12.9, 122.0),
    "PT": ("620", "Portugal", 39.6, -8.0), "PL": ("616", "Poland", 52.1, 19.4),
    "SI": ("705", "Slovenia", 46.1, 14.8), "DK": ("208", "Denmark", 56.0, 9.5),
    "RO": ("642", "Romania", 45.9, 24.9), "IQ": ("368", "Iraq", 33.2, 43.7),
    "IL": ("376", "Israel", 31.0, 34.9), "GR": ("300", "Greece", 39.1, 22.0),
    "CH": ("756", "Switzerland", 46.8, 8.2), "LB": ("422", "Lebanon", 33.9, 35.9),
    "VE": ("862", "Venezuela", 7.1, -66.2), "CR": ("188", "Costa Rica", 9.9, -84.2),
    "PA": ("591", "Panama", 8.5, -80.1), "DO": ("214", "Dominican Rep.", 18.9, -70.5),
    "NP": ("524", "Nepal", 28.4, 84.1), "KH": ("116", "Cambodia", 12.6, 104.9),
    "LA": ("418", "Laos", 19.9, 102.5), "SG": ("702", "Singapore", 1.35, 103.8),
    "SN": ("686", "Senegal", 14.5, -14.5), "NI": ("558", "Nicaragua", 12.9, -85.2),
    "BB": ("052", "Barbados", 13.2, -59.5), "GD": ("308", "Grenada", 12.1, -61.7),
    "HK": ("344", "Hong Kong", 22.3, 114.2), "QA": ("634", "Qatar", 25.3, 51.2),
    "AU": ("036", "Australia", -25.3, 133.8), "MM": ("104", "Myanmar", 21.9, 95.9),
    "LK": ("144", "Sri Lanka", 7.9, 80.8), "JO": ("400", "Jordan", 31.2, 36.5),
    "OM": ("512", "Oman", 21.5, 55.9), "KW": ("414", "Kuwait", 29.3, 47.5),
    "LY": ("434", "Libya", 26.3, 17.2), "SY": ("760", "Syria", 35.0, 38.5),
    "IE": ("372", "Ireland", 53.2, -8.2), "FI": ("246", "Finland", 64.0, 26.0),
    "SE": ("752", "Sweden", 62.0, 15.0), "LT": ("440", "Lithuania", 55.2, 23.9),
    "LV": ("428", "Latvia", 56.9, 24.6), "EE": ("233", "Estonia", 58.6, 25.0),
    "HR": ("191", "Croatia", 45.1, 15.2), "BG": ("100", "Bulgaria", 42.7, 25.5),
    "HU": ("348", "Hungary", 47.2, 19.5), "AT": ("040", "Austria", 47.5, 14.5),
    "CZ": ("203", "Czechia", 49.8, 15.5), "SK": ("703", "Slovakia", 48.7, 19.7),
    "RS": ("688", "Serbia", 44.0, 21.0), "GE": ("268", "Georgia", 42.3, 43.4),
    "AZ": ("031", "Azerbaijan", 40.1, 47.6), "KZ": ("398", "Kazakhstan", 48.0, 67.0),
    "UZ": ("860", "Uzbekistan", 41.4, 64.6), "CU": ("192", "Cuba", 21.5, -79.5),
    "JM": ("388", "Jamaica", 18.1, -77.3), "HN": ("340", "Honduras", 15.2, -86.2),
    "SV": ("222", "El Salvador", 13.8, -88.9), "TZ": ("834", "Tanzania", -6.4, 34.9),
    "MZ": ("508", "Mozambique", -18.7, 35.5), "GH": ("288", "Ghana", 7.9, -1.0),
    "CI": ("384", "Côte d'Ivoire", 7.5, -5.5), "AO": ("024", "Angola", -11.2, 17.9),
    "ZW": ("716", "Zimbabwe", -19.0, 29.2), "ZM": ("894", "Zambia", -13.1, 27.8),
    "MW": ("454", "Malawi", -13.3, 34.3), "SD": ("729", "Sudan", 12.9, 30.2),
    "NZ": ("554", "New Zealand", -41.0, 174.0), "YE": ("887", "Yemen", 15.6, 48.5),
    "AL": ("008", "Albania", 41.2, 20.2), "MT": ("470", "Malta", 35.9, 14.4),
    "CY": ("196", "Cyprus", 35.1, 33.4), "BH": ("048", "Bahrain", 26.0, 50.6),
    "TT": ("780", "Trinidad and Tobago", 10.7, -61.2), "HT": ("332", "Haiti", 19.0, -72.3),
    "GY": ("328", "Guyana", 4.9, -58.9), "SR": ("740", "Suriname", 4.0, -56.0),
    "LR": ("430", "Liberia", 6.4, -9.4), "CM": ("120", "Cameroon", 5.7, 12.7),
    "CG": ("178", "Congo", -0.7, 15.2), "BZ": ("084", "Belize", 17.2, -88.7),
    "BS": ("044", "Bahamas", 24.7, -78.0), "IS": ("352", "Iceland", 64.9, -18.6),
    "SL": ("694", "Sierra Leone", 8.5, -11.8), "GM": ("270", "Gambia", 13.4, -15.4),
    "ME": ("499", "Montenegro", 42.7, 19.3), "LU": ("442", "Luxembourg", 49.8, 6.1),
}
# Every spelling the three flow sources use, mapped to iso2. Unmapped names are reported, never dropped.
ALIASES = {
    "CHINA": "CN", "MEXICO": "MX", "EGYPT": "EG", "JAPAN": "JP", "ALGERIA": "DZ", "ITALY": "IT",
    "INDONESIA": "ID", "INDNSIA": "ID", "VIETNAM": "VN", "GERMANY": "DE", "BANGLADESH": "BD",
    "BANGLADH": "BD", "TAIWAN": "TW", "TURKEY": "TR", "PAKISTAN": "PK", "PAKISTN": "PK",
    "PORTUGAL": "PT", "PORTUGL": "PT", "SPAIN": "ES", "MALAYSIA": "MY", "MALAYSA": "MY",
    "COLOMBIA": "CO", "COLOMB": "CO", "COSTA RICA": "CR", "C RICA": "CR", "UN KINGDOM": "GB",
    "U KING": "GB", "UNITED KINGDOM": "GB", "TUNISIA": "TN", "THAILAND": "TH", "THAILND": "TH",
    "NETHERLANDS": "NL", "NETHLDS": "NL", "SAUDI ARABIA": "SA", "S ARAB": "SA",
    "PHILIPPINES": "PH", "PHIL": "PH", "LEBANON": "LB", "NEPAL": "NP", "PANAMA": "PA",
    "DOMINICN REP": "DO", "DOM REP": "DO", "DOMINICAN REPUBLIC": "DO", "GRENADA": "GD",
    "KOREA REP": "KR", "KOR REP": "KR", "SOUTH KOREA": "KR", "CAMBODIA": "KH",
    "BARBADOS": "BB", "BARBADO": "BB", "VENEZUELA": "VE", "VENEZ": "VE", "SINGAPORE": "SG",
    "SINGAPR": "SG", "SENEGAL": "SN", "PERU": "PE", "NICARAGUA": "NI", "NICARAG": "NI",
    "LAOS": "LA", "IRAQ": "IQ", "FRANCE": "FR", "CANADA": "CA", "ISRAEL": "IL", "GREECE": "GR",
    "MOROCCO": "MA", "HG KONG": "HK", "HONG KONG": "HK", "QATAR": "QA", "IRAN": "IR",
    "RUSSIA": "RU", "POLAND": "PL", "SLOVENIA": "SI", "DENMARK": "DK", "ROMANIA": "RO",
    "NORWAY": "NO", "ARGENTINA": "AR", "BELGIUM": "BE", "CHILE": "CL", "SWITZERLAND": "CH",
    "INDIA": "IN", "UNITED STATES": "US", "PARAGUAY": "PY", "URUGUAY": "UY", "BOLIVIA": "BO",
    "ECUADOR": "EC", "GUATEMALA": "GT", "SOUTH AFRICA": "ZA", "NIGERIA": "NG", "KENYA": "KE",
    "AUSTRALIA": "AU", "MYANMAR": "MM", "SRI LANKA": "LK", "JORDAN": "JO", "OMAN": "OM",
    "KUWAIT": "KW", "LIBYA": "LY", "SYRIA": "SY", "IRELAND": "IE", "FINLAND": "FI",
    "SWEDEN": "SE", "LITHUANIA": "LT", "LATVIA": "LV", "ESTONIA": "EE", "CROATIA": "HR",
    "BULGARIA": "BG", "HUNGARY": "HU", "AUSTRIA": "AT", "CZECH REPUBLIC": "CZ", "CZECHIA": "CZ",
    "SLOVAKIA": "SK", "SERBIA": "RS", "GEORGIA": "GE", "AZERBAIJAN": "AZ", "KAZAKHSTAN": "KZ",
    "UZBEKISTAN": "UZ", "CUBA": "CU", "JAMAICA": "JM", "HONDURAS": "HN", "EL SALVADOR": "SV",
    "TANZANIA": "TZ", "MOZAMBIQUE": "MZ", "GHANA": "GH", "IVORY COAST": "CI", "ANGOLA": "AO",
    "ZIMBABWE": "ZW", "ZAMBIA": "ZM", "MALAWI": "MW", "SUDAN": "SD", "NEW ZEALAND": "NZ",
    "YEMEN": "YE", "ALBANIA": "AL", "MALTA": "MT", "CYPRUS": "CY", "BAHRAIN": "BH",
    "TRINIDAD AND TOBAGO": "TT", "HAITI": "HT", "UNITED ARAB EMIRATES": "AE", "UKRAINE": "UA",
    "EGYPT ARAB REP": "EG", "GUYANA": "GY", "SURINAME": "SR", "LIBERIA": "LR", "CAMEROON": "CM",
    "CONGO": "CG", "BELIZE": "BZ", "BAHAMAS": "BS", "ICELAND": "IS", "SIERRA LEONE": "SL", "GAMBIA": "GM",
    "MONTENEGRO": "ME", "LUXEMBOURG": "LU", "BAHREIN": "BH", "COTE D'IVORE": "CI", "AUSTRAL": "AU",
    "BURMA": "MM", "GUATMAL": "GT", "HONDURA": "HN", "N ZEAL": "NZ", "S LANKA": "LK", "SALVADR": "SV",
    "TRINID": "TT", "U AR EM": "AE", "ETHIOPIA": "ET", "UGANDA": "UG", "TURKIYE": "TR",
}
# US inspection regions → a real port-area point (lat, lon, label). Interior = rail/truck border crossings.
US_REGIONS = {
    "GULF": (29.94, -90.06, "Gulf (Mississippi R., Texas)"),
    "PACIFIC": (46.2, -123.4, "Pacific NW (Columbia R., Puget Sound)"),
    "ATLANTIC": (38.9, -76.4, "Atlantic"),
    "LAKES": (46.78, -92.1, "Great Lakes"),
    "INTERIOR": (31.5, -100.5, "Interior (rail/truck)"),
}


def iso_of(name: str, unmapped: dict[str, float], mt: float) -> str | None:
    key = " ".join(str(name).upper().replace(",", " ").split())
    iso = ALIASES.get(key)
    if iso is None or iso not in COUNTRIES:
        unmapped[str(name)] = unmapped.get(str(name), 0.0) + (mt or 0.0)
        return None
    return iso


def q(conn: sqlite3.Connection, sql: str, *args) -> list[dict[str, Any]]:
    conn.row_factory = sqlite3.Row
    return [dict(r) for r in conn.execute(sql, args)]


def flows(conn) -> dict[str, Any]:
    unmapped: dict[str, float] = {}
    us = []
    for r in q(conn, "SELECT week_ending, region, country, inspections_mt FROM inspection_destinations "
                     "WHERE commodity='Soybeans' AND country != 'SUBTOTAL' AND inspections_mt > 0 "
                     "ORDER BY week_ending"):
        iso = iso_of(r["country"], unmapped, r["inspections_mt"])
        if iso:
            us.append({"w": r["week_ending"], "from": r["region"], "to": iso, "mt": r["inspections_mt"]})
    ports = q(conn, "SELECT week_ending AS w, region, port_area, inspections_mt AS mt FROM inspection_port_flows "
                    "WHERE commodity='Soybeans' AND port_area != 'SUBTOTAL' ORDER BY week_ending")
    br = []
    for r in q(conn, "SELECT month_end, product, country, SUM(kg) AS kg FROM brazil_exports "
                     "WHERE product IN ('Soybeans','Soybean Meal','Soybean Oil') AND month_end >= '2026-01-01' "
                     "GROUP BY month_end, product, country HAVING SUM(kg) > 0 ORDER BY month_end"):
        iso = iso_of(r["country"], unmapped, r["kg"] / 1000)
        if iso:
            br.append({"m": r["month_end"], "p": r["product"], "to": iso, "mt": r["kg"] / 1000})
    br_states = q(conn, "SELECT state, product, SUM(kg)/1000.0 AS mt FROM brazil_exports WHERE month_end = "
                        "(SELECT MAX(month_end) FROM brazil_exports) AND product IN "
                        "('Soybeans','Soybean Meal','Soybean Oil') "
                        "GROUP BY state, product HAVING mt > 0 ORDER BY mt DESC")
    sales_week = conn.execute("SELECT MAX(week_ending) FROM export_sales WHERE commodity='Soybeans'").fetchone()[0]
    sales = []
    for r in q(conn, "SELECT commodity, country, net_sales, weekly_exports, accumulated_exports, outstanding_sales "
                     "FROM export_sales WHERE week_ending = ? AND commodity IN "
                     "('Soybeans','Soybean Meal','Soybean Oil')",
               sales_week):
        iso = iso_of(r["country"], unmapped, 0.0)
        sales.append({**r, "iso": iso})
    vessels = q(conn, "SELECT port_region, week_ending, loading, waiting_to_load, in_port, loaded_7day, due_10day "
                      "FROM port_vessel_activity ORDER BY week_ending DESC LIMIT 16")
    return {
        "us_weekly": us, "us_ports": ports, "br_monthly": br, "br_states_latest": br_states,
        "br_latest_month": conn.execute("SELECT MAX(month_end) FROM brazil_exports").fetchone()[0],
        "us_sales_week": sales_week, "us_sales": sales, "vessels": vessels,
        "unmapped": unmapped,  # never silently dropped: shown on the trust ledger
        "notes": {
            "us_weekly": ("USDA FGIS export inspections, soybeans, metric tonnes per week, by US port region "
                          "→ destination country"),
            "br_monthly": "Comex Stat (MDIC) customs exports, kg→t, by destination",
            "vessels": "USDA AMS GTR weekly vessel counts — counts only, no ship identities or positions",
            "arcs": "Arcs run between port regions / country centroids — they are trade lanes, not ship tracks",
        },
    }


def hedge(conn) -> dict[str, Any]:
    cot = q(conn, "SELECT commodity, Date AS d, commercial_net, noncommercial_net, noncommercial_long, "
                  "noncommercial_short, total_open_interest FROM cot WHERE commodity IN "
                  "('Soybeans','Soybean Oil','Soybean Meal') AND Date >= "
                  "date((SELECT MAX(Date) FROM cot), '-182 days') "
                  "ORDER BY Date")
    curve = q(conn, "SELECT commodity, contract_month, label, ticker, close, observation_date FROM forward_curve f "
                    "WHERE commodity IN ('Soybeans','Soybean Oil','Soybean Meal') AND observation_date = "
                    "(SELECT MAX(observation_date) FROM forward_curve g WHERE g.commodity = f.commodity) "
                    "ORDER BY commodity, contract_month")
    return {"cot": cot, "curve": curve,
            "notes": {"cot": "CFTC Commitments of Traders, futures-only, contracts; weekly (Tuesday positions)",
                      "curve": "CBOT named contracts, delayed close via Yahoo — not a settlement"}}


def players() -> dict[str, list[dict[str, Any]]]:
    import yaml
    out: dict[str, list[dict[str, Any]]] = {}
    for path in sorted((REPO / "data" / "reference" / "players").glob("*.yml")):
        for p in yaml.safe_load(path.read_text()) or []:
            iso = str(p.get("country") or "").upper()
            if iso in ("NO",) and p.get("country") is False:
                iso = "NO"
            out.setdefault(iso, []).append({
                "name": p.get("name"), "side": p.get("side"), "roles": p.get("roles") or [],
                "products": p.get("products") or [], "tier": p.get("tier"), "website": p.get("website"),
                "ownership": p.get("ownership"), "footprint": p.get("footprint"),
                "destinations": [d.get("code") for d in (p.get("destinations_structured") or [])
                                 if isinstance(d, dict)],
                "confidence": p.get("confidence"), "as_of": p.get("as_of"),
            })
    return out


# Why a layer row has no observed_at: only layers with the latency instrumentation record the date of
# the data they received (LATENCY.md); the rest record when they ran, not what date they hold.
OBSERVED_AT_NULL = "no data date is recorded for this layer, only when it ran"


def freshness() -> list[dict[str, Any]]:
    """Every public layer's data_freshness row, as stored in the edition DB.

    The same table the scan grades (scripts/generate_html._build_freshness_items reads it through
    `pipeline.query.read_freshness`), opened through the same connection seam. Reading the committed
    CSV here instead let the two pages grade different rows (QA S5, 1 Dec 2026). Read raw, not
    through read_freshness: that parser coerces a malformed stamp to NaT, which would ship as
    "never learned". A missing table raises.
    """
    from pipeline.connection import get_connection, managed_connection
    from pipeline.public_view import public_freshness

    with managed_connection(get_connection()) as fconn:
        fconn.row_factory = sqlite3.Row
        rows = [dict(r) for r in fconn.execute("SELECT * FROM data_freshness ORDER BY layer_name")]
    if not rows:
        raise RuntimeError("edition DB has no data_freshness rows: layer health would be invented")
    out = []
    for r in rows:
        r = {k: (v if v != "" else None) for k, v in r.items()}
        if r["layer_name"] in getattr(config, "PRIVATE_LAYERS", ()):
            continue
        pub = public_freshness(r["layer_name"], r)
        if pub is None:
            continue
        pub = plain(pub)
        if pub.get("observed_at") is None:
            pub["observed_note"] = OBSERVED_AT_NULL
        out.append(pub)
    return out


def layer_health_view(now: datetime) -> dict[str, Any]:
    """The scan masthead's count and late list on the same rows (edition_views.layer_health)."""
    from analysis.health import run_health_check
    from scripts.generate_html import _build_freshness_items, _build_masthead

    items = _build_freshness_items()
    masthead = _build_masthead(items, now, run_health_check())
    return layer_health(items, masthead, read_at=now.isoformat(timespec="seconds"))


# ── Stale-close guard: the rule and its reasons live in stale_close.py (tested in tests/) ──
from contract_roll import FUTURES_TABLES, measure_leg  # noqa: E402
from edition_views import country_regions, currency_quote, layer_health, ledger_legs, room_ports  # noqa: E402
from stale_close import stale_close_guard  # noqa: E402


def named_session_moves(payload: dict, markets, ctx, conn) -> None:
    """#701, invariant 8: a continuous futures leg's moves are struck on ONE named contract.

    Where the provider names no contract (CBOT `prices`, Dalian `dce_futures`: "contract not published"),
    the block's `chg_N_pct` subtracts two front-month prints, which are two contracts across a roll
    (Dalian Y2701 -> Y2705 on 27 Nov). contract_roll.measure_leg re-measures each lookback on the newer
    contract's own prior close, or withholds it with the reason, and names the contract (`session_move`).
    The prior prints and the USD conversion are the block's own inputs (SiteContext.series, the lookbacks
    CHANGE_LOOKBACK_OBS, Source.to_usd_mt at SiteContext.fx_on of each print's date). A leg whose block
    already names its contract (JSE) is the block's to judge, and a move the block withheld stays so."""
    for slug, m in markets.items():
        if m.price is None or m.price.table not in FUTURES_TABLES:
            continue
        pb = payload["markets"][slug]["blocks"].get("price") or {}
        if pb.get("state") != "ok":
            continue
        series = ctx.series(m.price)
        data = pb["data"]
        for leg in data["legs"]:
            if leg.get("contract") is not None:
                continue
            rows = series.get(leg["key"]) or []
            if not rows or str(rows[-1][0])[:10] != leg["as_of"]:
                raise RuntimeError(f"{slug}/{leg['key']}: series and price block disagree on the latest print")

            def to_usd(close: float, day: str, key: str = leg["key"], m=m) -> float | None:
                return m.price.to_usd_mt(close, key, ctx.fx_on(m.currency_pair, date.fromisoformat(day)).rate)

            for back in CHANGE_LOOKBACK_OBS:
                withheld = leg.get(f"chg_{back}_pct") is None and leg.get(f"home_chg_{back}_pct") is None
                if len(rows) <= back or withheld:
                    continue
                prior_day, prior_close = str(rows[-1 - back][0])[:10], rows[-1 - back][1]
                measure_leg(conn, m.price.table, leg, prior_day, prior_close, to_usd, back=back)
            hl = data.get("headline")
            if hl and hl.get("key") == leg["key"] and hl.get("as_of") == leg["as_of"]:
                hl.update({k: v for k, v in leg.items() if k.endswith("_pct") or k in ("move_notes", "session_move")})


def main() -> None:
    now = datetime.now(timezone.utc)
    markets = load_markets(today=now.date())
    ctx = SiteContext.open(today=now.date(), now=now)
    payload: dict[str, Any] = {"generated_at": now.isoformat(),
                               "edition_note": "Daily edition. Dates only: no time of day is stored."}
    payload["markets"] = market_blocks(markets, ctx)
    # Where the globe pins each market, and the rooms a region shares (EU): config.MARKETS, never a table here.
    for slug, m in markets.items():
        payload["markets"][slug]["iso"] = m.map_country
    payload["country_regions"] = country_regions(markets)
    for name, fn in (("ledger", headline_ledger), ("crush_board", headline_crush_board)):
        state, reason, data = fn(markets, ctx)
        payload[name] = {"state": state, "reason": reason, "data": plain(data)}
    conn = sqlite3.connect(f"file:{DB_COPY}?mode=ro", uri=True)
    payload["flows"] = flows(conn)
    payload["hedge"] = hedge(conn)
    payload["freshness"] = freshness()
    payload["layer_health"] = layer_health_view(now)
    named_session_moves(payload, markets, ctx, conn)
    for h in stale_close_guard(payload, conn):
        print(f"stale-close guard withheld {h}", file=sys.stderr)
    conn.close()
    payload["players"] = players()
    payload["countries"] = {k: {"n3": v[0], "name": v[1], "lat": v[2], "lon": v[3]} for k, v in COUNTRIES.items()}
    payload["us_regions"] = {k: {"lat": v[0], "lon": v[1], "label": v[2]} for k, v in US_REGIONS.items()}
    payload["places"] = plain(config.PLACES)
    payload["regions"] = plain(config.GROWING_REGIONS)
    payload = plain(payload)
    assert_no_client_records(payload, where="mirror-world export")
    if "--private" in json.dumps(payload):  # belt and braces: no workspace path may leak
        raise RuntimeError("export references a private path")
    E.DATA.mkdir(parents=True, exist_ok=True)
    out = E.DATA / "world.json"
    out.write_text(json.dumps(payload, ensure_ascii=False, separators=(",", ":")))
    print(f"wrote {out} ({out.stat().st_size // 1024} KB); unmapped destinations: "
          f"{payload['flows']['unmapped']}", file=sys.stderr)


if __name__ == "__main__":
    main()
