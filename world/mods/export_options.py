"""Mirror World mod exporter: options and volatility on the Hedge desk.

Run from the Mirror-Market repo root with the repo venv:
    cd ~/Documents/Coding_Projects/Mirror-Market && .venv/bin/python <worktree>/mods/export_options.py [--fetch]

--fetch       reads tonight's book into mods/options_raw/sessions/<session>/ (source URL + retrieval
              time kept beside every file), then builds. Only between the CBOT close and the next
              reopen (14:00 to 19:00 CT on Mon-Thu, Fri 14:00 to Sun 19:00); outside it, exit 3.
--fetch-only  the same read, no build (the evening launchd job, refresh/options_fetch.sh).
--books DIR   the option books live in DIR/sessions/<session>/ (default: mods/options_raw). The
              read stores there, the build reads from there; CI passes the books it pulled.
Without either, data/options.json is rebuilt from the stored books only (the morning refresh):
the newest stored session whose named contracts have a bar on that session in the edition DB.
A newer stored book that cannot be used (no bar yet, read outside its window, closes disagree)
is skipped with its reason in the payload and on stderr; no usable book at all is a hard fail.

Sources
  * Option book: TradingView's public scanner JSON (options/scan2), delayed bid/ask per strike
    for CBOT soybean (OZS, front three expiries), meal (OZM) and oil (OZL) options (front
    expiry), chosen from CME's product file each session so the rows roll by themselves. No settlement
    premium is published there, so the premium fed to the repo is the bid/ask mid, said so on the page.
  * Expiry dates and an independent delta check: CME Group's anonymous FTP product reference
    file (fprf/csv/cmeg.cbt.opt.prf.<date>.csv.zip): SeriesLastTrdDt, UndlyMMY, InstrmtPxDelta.
  * Underlying: the snapshot DB's contract_bars close for the named contract, same session.
  * Rate: FRED FEDFUNDS from the snapshot DB economic table (no key here, so not refreshed).

All option maths is the repo's: chain_from_csv -> value_chain (Black-76, bisection IV),
implied_volatility for the bid/ask IV band, black76_price for the one-day straddle.
"""
from __future__ import annotations

import csv
import hashlib
import io
import json
import math
import shutil
import sqlite3
import sys
import urllib.request
import zipfile
from calendar import month_abbr
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from zoneinfo import ZoneInfo

sys.path.insert(0, str(Path(__file__).parent))
import _edition as E  # noqa: E402

from analysis.futures.curve import BUSINESS_DAYS_PER_YEAR  # noqa: E402
from analysis.futures.domain import parse_symbol  # noqa: E402
from analysis.futures.options import (  # noqa: E402
    BLACK76_LIMITATIONS,
    DAYS_PER_YEAR,
    OptionRight,
    black76_price,
    chain_from_csv,
    implied_volatility,
    value_chain,
)
from pricing.semantics import PriceType  # noqa: E402


def _books_dir() -> Path:
    """--books DIR, else the Mac build's mods/options_raw. A named dir that is missing hard-fails."""
    if "--books" not in sys.argv:
        if E.OUT != E.BUILD:  # under world.build: the Mac's local books would be another run's state
            sys.exit("no --books: world.build passes the option books it pulled (--books DIR)")
        return E.BUILD / "mods" / "options_raw"
    i = sys.argv.index("--books")
    if i + 1 >= len(sys.argv) or sys.argv[i + 1].startswith("--"):
        sys.exit("--books needs a directory")
    d = Path(sys.argv[i + 1]).resolve()
    if not d.is_dir():
        sys.exit(f"--books {d} is not a directory")
    return d


RAW = _books_dir()
SESSIONS = RAW / "sessions"
CT = ZoneInfo("America/Chicago")

TV_URL = "https://scanner.tradingview.com/options/scan2?label-product=symbols-options"
TV_FUT_URL = "https://scanner.tradingview.com/futures/scan"
CME_PRF_URL = "ftp://ftp.cmegroup.com/fprf/csv/cmeg.cbt.opt.prf.{d}.csv.zip"
UA = "Mozilla/5.0 (mirror-world edition build)"

#: Rows shown: the next N expiries (standard and serial) per option root, as CME lists them.
ROOTS = {"OZS": ("Soybeans", "ZS", 3), "OZM": ("Soybean Meal", "ZM", 1), "OZL": ("Soybean Oil", "ZL", 1)}
MONTH_CODE = "FGHJKMNQUVXZ"
UNIT = {"Soybeans": "¢/bu", "Soybean Meal": "USD/st", "Soybean Oil": "¢/lb"}
#: The PRF columns kept on disk (the full file is the source; its sha256 is in the manifest).
PRF_KEEP = ["BizDt", "SeriesSym", "SeriesMMY", "SeriesLastTrdDt", "UndlyMMY", "ITCAlias",
            "InstrmtStrkPx", "InstrmtPutCall", "InstrmtPxDelta"]
TV_COLUMNS = ["root", "expiration", "strike", "option-type", "bid", "ask", "iv", "delta", "update_mode"]

#: A mid is read only where the book is two-sided and the spread is no wider than this share
#: of the mid. Wider quotes (a lone 13/30 on one strike) say nothing about where value sits.
MAX_REL_SPREAD = 0.25
#: The skew legs: the listed OTM strike whose repo delta is nearest 0.25, if within this.
DELTA_TOL = 0.05
#: The smile plots OTM options with |delta| at least this, so the far wings stay off the chart.
SMILE_MIN_ABS_DELTA = 0.05


# ---------------------------------------------------------------------------- fetch
def _post(url: str, body: dict) -> dict:
    req = urllib.request.Request(url, data=json.dumps(body).encode(), method="POST", headers={
        "Content-Type": "application/json", "User-Agent": UA, "Origin": "https://www.tradingview.com"})
    with urllib.request.urlopen(req, timeout=60) as r:
        out = json.load(r)
    if out.get("error"):
        raise RuntimeError(f"{url}: {out['error']}")
    return out


def _window(session: date) -> tuple[datetime, datetime]:
    """From this session's close to the next reopen, in CT.

    CBOT grains reopen at 19:00 CT the same day after a Mon-Thu session, Sunday 19:00 CT after a
    Friday one. 14:00 CT is safely after the 13:20 close. A holiday only makes the real gap
    longer, so this window is never too wide.
    """
    if session.weekday() > 4:
        raise SystemExit(f"session {session} is a weekend day")
    closes = datetime.combine(session, datetime.min.time(), CT).replace(hour=14)
    reopen_day = session + timedelta(days=2 if session.weekday() == 4 else 0)
    return closes, datetime.combine(reopen_day, datetime.min.time(), CT).replace(hour=19)


def session_for_read(now: datetime) -> date | None:
    """The session whose book is on the screen at `now`, or None while one is trading."""
    ct = now.astimezone(CT)
    d = ct.date()
    for back in range(0, 3):
        session = d - timedelta(days=back)
        if session.weekday() > 4:
            continue
        closes, opens = _window(session)
        if closes <= ct < opens:
            return session
    return None


def _series_from_prf(rows: list[dict], session: date) -> list[dict]:
    by: dict = {}
    for r in rows:
        if r["SeriesSym"] in ROOTS:
            by.setdefault((r["SeriesSym"], r["SeriesMMY"]), (r["SeriesLastTrdDt"], r["UndlyMMY"]))
    out = []
    for root, (commodity, fut, n) in ROOTS.items():
        live = sorted((exp, mmy, und) for (rt, mmy), (exp, und) in by.items()
                      if rt == root and date.fromisoformat(exp) > session)
        if len(live) < n:
            raise SystemExit(f"CME product file lists {len(live)} live {root} expiries after {session}, need {n}")
        for exp, mmy, und in live[:n]:
            code = MONTH_CODE[int(und[4:6]) - 1]
            out.append({"commodity": commodity, "root": root, "mmy": mmy, "expiry": exp,
                        "underlying": f"{fut}{code}{und[2:4]}", "tv": f"CBOT:{fut}{code}{und[:4]}"})
    return out


def fetch(now: datetime | None = None) -> Path:
    now = now or datetime.now(timezone.utc)
    session = session_for_read(now)
    if session is None:
        print(f"outside every close-to-reopen window at {now.astimezone(CT).isoformat()}: nothing read",
              file=sys.stderr)
        sys.exit(3)
    dest = SESSIONS / session.isoformat()
    if (dest / "manifest.json").exists():
        print(f"{session} book already stored in {dest}", file=sys.stderr)
        return dest
    tmp = SESSIONS / f".{session.isoformat()}.partial"
    shutil.rmtree(tmp, ignore_errors=True)
    tmp.mkdir(parents=True)
    stamp = lambda: datetime.now(timezone.utc).isoformat(timespec="seconds")  # noqa: E731

    # CME's product file for this session names the live expiries and their underlyings.
    prf_date = session.strftime("%Y%m%d")
    url = CME_PRF_URL.format(d=prf_date)
    with urllib.request.urlopen(url, timeout=180) as r:
        blob = r.read()
    prf_at = stamp()
    zf = zipfile.ZipFile(io.BytesIO(blob))
    inner = zf.namelist()[0]
    rows = [row for row in csv.DictReader(io.TextIOWrapper(zf.open(inner), encoding="utf-8"))
            if row["SeriesSym"] in ROOTS]
    series = _series_from_prf(rows, session)
    keep = {(x["root"], x["mmy"]) for x in series}
    prf_name = f"cme_prf_soycomplex_{prf_date}.csv"
    with open(tmp / prf_name, "w", newline="") as fh:
        w = csv.DictWriter(fh, fieldnames=PRF_KEEP, extrasaction="ignore")
        w.writeheader()
        w.writerows(r for r in rows if (r["SeriesSym"], r["SeriesMMY"]) in keep)
    files = {prf_name: {"source_url": url, "retrieved_at": prf_at, "inner_file": inner,
                        "zip_sha256": hashlib.sha256(blob).hexdigest(),
                        "note": "rows for the shown OZS/OZM/OZL series and columns PRF_KEEP only; "
                                "the full file is the source"}}

    for tv in sorted({x["tv"] for x in series}):
        body = {"columns": TV_COLUMNS, "filter": [{"left": "type", "operation": "equal", "right": "option"}],
                "ignore_unknown_fields": False, "index_filters": [{"name": "underlying_symbol", "values": [tv]}]}
        resp = _post(TV_URL, body)
        if not resp.get("symbols"):
            raise RuntimeError(f"TradingView returned no options for {tv}")
        name = f"tv_options_{tv.split(':')[1]}.json"
        at = stamp()
        (tmp / name).write_text(json.dumps({"source_url": TV_URL, "request_body": body, "retrieved_at": at,
                                            "response": resp}, separators=(",", ":")))
        files[name] = {"source_url": TV_URL, "retrieved_at": at, "rows": len(resp["symbols"])}
    fut_body = {"symbols": {"tickers": sorted({x["tv"] for x in series})}, "columns": ["close", "update_mode"]}
    resp = _post(TV_FUT_URL, fut_body)
    at = stamp()
    (tmp / "tv_futures.json").write_text(json.dumps({"source_url": TV_FUT_URL, "request_body": fut_body,
                                                     "retrieved_at": at, "response": resp}, indent=1))
    files["tv_futures.json"] = {"source_url": TV_FUT_URL, "retrieved_at": at}

    last = datetime.fromisoformat(at)
    if session_for_read(last) != session:
        raise SystemExit(f"the read ran past the {session} window (finished {last.isoformat()}); not stored")
    (tmp / "manifest.json").write_text(json.dumps({"session": session.isoformat(), "prf_file": prf_name,
                                                    "series": series, "files": files}, indent=1))
    tmp.rename(dest)
    print(f"stored the {session} book in {dest}", file=sys.stderr)
    return dest


# ---------------------------------------------------------------------------- build
def _db() -> sqlite3.Connection:
    return sqlite3.connect(f"file:{E.DB}?mode=ro", uri=True)


class Unusable(Exception):
    """A stored book that cannot make this edition, with the reason."""


def _close_on(con, ticker: str, session: date) -> float | None:
    row = con.execute("select Close from contract_bars where ticker=? and substr(Date,1,10)=?",
                      (ticker, session.isoformat())).fetchone()
    return float(row[0]) if row and row[0] is not None else None


def _last_bar(con, ticker: str) -> str | None:
    row = con.execute("select max(substr(Date,1,10)) from contract_bars where ticker=?", (ticker,)).fetchone()
    return row[0] if row else None


def _rate(con) -> dict:
    row = con.execute("select Date, value from economic where series_name='Fed Funds Rate' "
                      "order by Date desc limit 1").fetchone()
    if not row or row[1] is None:
        raise SystemExit("no Fed Funds Rate in the snapshot economic table")
    import config
    return {"series_name": "Fed Funds Rate", "fred_id": config.FRED_SERIES["Fed Funds Rate"],
            "observation_date": row[0], "percent": row[1], "rate": row[1] / 100.0,
            "note": ("FRED FEDFUNDS, a monthly average, read from the snapshot (no FRED key here, so not "
                     "refreshed). Fed to Black-76 as a continuous rate, as the repo's constant_discount_rate "
                     "limitation states.")}


def _read_guard(session: date, first: datetime, last: datetime) -> None:
    """Every file must be read after this session closed and before the next one opened."""
    closes, opens = _window(session)
    for t in (first, last):
        ct = t.astimezone(CT)
        if not (closes <= ct < opens):
            raise Unusable(f"book read at {ct.isoformat()} is outside the {session} close-to-reopen window")


def _prf(prf_path: Path) -> dict:
    out: dict = {}
    with open(prf_path, newline="") as fh:
        for r in csv.DictReader(fh):
            key = (r["SeriesSym"], r["SeriesMMY"])
            meta = out.setdefault(key, {"expiry": r["SeriesLastTrdDt"], "undly_mmy": r["UndlyMMY"],
                                        "biz_date": r["BizDt"], "delta": {}})
            if meta["expiry"] != r["SeriesLastTrdDt"] or meta["undly_mmy"] != r["UndlyMMY"]:
                raise SystemExit(f"CME PRF disagrees with itself on {key}")
            alias = r["ITCAlias"].split()  # e.g. "OZSF7 C1240", "OZLF7 C5950": strike digits, no point
            if len(alias) == 2 and alias[1][1:].isdigit():
                meta["delta"][(alias[1][0], int(alias[1][1:]))] = float(r["InstrmtPxDelta"])
    return out


def _book_rows(tv: dict, root: str, expiry: date) -> tuple[list[dict], dict]:
    want = int(expiry.strftime("%Y%m%d"))
    cols = tv["response"]["fields"]
    rows, dropped = [], {"one_sided_or_empty": 0, "spread_too_wide": 0}
    modes = set()
    for s in tv["response"]["symbols"]:
        f = dict(zip(cols, s["f"], strict=False))
        if f["root"] != root or f["expiration"] != want:
            continue
        modes.add(f["update_mode"])
        bid, ask = f["bid"], f["ask"]
        if bid is None or ask is None or bid <= 0 or ask < bid:
            dropped["one_sided_or_empty"] += 1
            continue
        mid = (bid + ask) / 2
        if (ask - bid) / mid > MAX_REL_SPREAD:
            dropped["spread_too_wide"] += 1
            continue
        rows.append({"symbol": s["s"], "right": f["option-type"], "strike": f["strike"], "bid": bid, "ask": ask,
                     "mid": mid, "tv_iv": f["iv"], "tv_delta": f["delta"]})
    return rows, {"dropped": dropped, "update_modes": sorted(m for m in modes if m)}


def _cme_delta(meta: dict, side: str, strike: float) -> float | None:
    """CME's alias drops the decimal point (C1240, C0360, C5950). Match the book's strike to it
    as a key only; no price is converted."""
    for n in (0, 1, 2):
        key = round(strike * 10 ** n)
        if abs(key - strike * 10 ** n) < 1e-6 and (side, key) in meta["delta"]:
            return meta["delta"][(side, key)]
    return None


def build_series(con, commodity, root, und, tv_sym, mmy, prf, session, retrieved_at, rate, book_dir) -> dict:
    label = month_abbr[int(mmy[4:])]
    base = {"commodity": commodity, "option_root": root, "option_month": label, "series_mmy": mmy,
            "underlying": und, "unit": UNIT[commodity]}
    meta = prf.get((root, mmy))
    if not meta:
        return {**base, "state": "withheld", "reason": f"CME's product file lists no {root} {mmy} series"}
    expiry = date.fromisoformat(meta["expiry"])
    spec = parse_symbol(und)
    if meta["undly_mmy"] != f"{spec.year}{spec.month:02d}":
        raise SystemExit(f"{root} {mmy} underlies {meta['undly_mmy']} per CME, not {und}")
    forward = _close_on(con, f"{und}.CBT", session)
    if forward is None:
        return {**base, "state": "withheld", "expiry": expiry.isoformat(),
                "reason": f"{und} has no bar on {session.isoformat()} (last {_last_bar(con, f'{und}.CBT')}), "
                          "so no same-session forward"}
    tv = json.loads((book_dir / f"tv_options_{tv_sym.split(':')[1]}.json").read_text())
    rows, book = _book_rows(tv, root, expiry)
    if len(rows) < 6:
        return {**base, "state": "withheld", "expiry": expiry.isoformat(),
                "reason": f"only {len(rows)} strikes with a usable two-sided quote"}

    # Hand the book to the repo through its own import seam.
    csv_path = book_dir / f"chain_{root}_{mmy}_{und}.csv"
    with open(csv_path, "w", newline="") as fh:
        w = csv.writer(fh)
        w.writerow(["right", "strike", "expiry", "premium", "implied_volatility", "bid", "ask", "quoted_at"])
        for r in rows:
            w.writerow([r["right"], r["strike"], expiry.isoformat(), repr(r["mid"]), "", r["bid"], r["ask"],
                        retrieved_at.isoformat()])
    chain = chain_from_csv(csv_path, underlying=und, observation_date=session,
                           source="TradingView delayed options book, bid/ask mid")
    valued = value_chain(chain, as_of=session, forward=forward, rate=rate["rate"])

    by = {}
    unvalued = []
    for v, r in zip(valued, rows, strict=False):
        if not v["valued"]:
            unvalued.append({"strike": r["strike"], "right": r["right"], "reason": v["reason"]})
            continue
        by[(r["right"], r["strike"])] = {**r, "iv": v["volatility"], "delta": v["greeks"]["delta"],
                                         "years": v["years"]}
    years = (expiry - session).days / DAYS_PER_YEAR

    # ATM: the listed strike nearest the forward where both call and put were valued.
    both = sorted({k for (_, k) in by if ("call", k) in by and ("put", k) in by}, key=lambda k: (abs(k - forward), k))
    if not both:
        return {**base, "state": "withheld", "expiry": expiry.isoformat(), "reason": "no strike valued on both sides"}
    k = both[0]
    c, p = by[("call", k)], by[("put", k)]
    band = {}
    for side, q in (("call", c), ("put", p)):
        right = OptionRight(side)
        band[side] = {"iv_bid": implied_volatility(q["bid"], forward, k, years, rate["rate"], right),
                      "iv_ask": implied_volatility(q["ask"], forward, k, years, rate["rate"], right)}
    # Put-call parity check: does the option quote set agree with the delayed close it is valued on?
    parity_forward = k + (c["mid"] - p["mid"]) * math.exp(rate["rate"] * years)

    # Smile: one vol per strike from both legs, on strikes where both were valued.
    # The quotes imply a forward a little off the close (parity_gap below). Valued against the
    # close, each leg's vol is off by about its own delta times that gap over vega, with
    # opposite signs for the call and the put. Weighting the call vol by the put's |delta| and
    # the put vol by the call's delta cancels that to first order at every strike (at the money
    # it is the plain mean). checks.blend_vs_parity_ref_max_pts measures what is left, against
    # the out-of-the-money leg re-solved by the repo at the parity forward.
    def blend(cq, pq):
        wc, wp = abs(pq["delta"]), abs(cq["delta"])
        return (wc * cq["iv"] + wp * pq["iv"]) / (wc + wp)

    smile = []
    for kk in sorted({k2 for (_, k2) in by if ("call", k2) in by and ("put", k2) in by}):
        cq, pq = by[("call", kk)], by[("put", kk)]
        otm = pq if kk < forward else cq
        if abs(otm["delta"]) < SMILE_MIN_ABS_DELTA:
            continue
        smile.append({"strike": kk, "right": otm["right"], "iv": blend(cq, pq),
                      "call_iv": cq["iv"], "put_iv": pq["iv"], "delta": otm["delta"],
                      "call_delta": cq["delta"], "put_delta": pq["delta"]})
    atm_iv = blend(c, p)

    # Reference for the blend: the out-of-the-money leg re-solved by the repo at the parity forward.
    ref_gaps = []
    for x in smile:
        q = by[("put" if x["strike"] < parity_forward else "call", x["strike"])]
        ref = implied_volatility(q["mid"], parity_forward, x["strike"], years, rate["rate"], OptionRight(q["right"]))
        if ref is not None:
            ref_gaps.append(abs(x["iv"] - ref) * 100)

    def nearest(side, target):
        cands = [x for x in smile if x["right"] == side]
        if not cands:
            return None
        best = min(cands, key=lambda x: abs(x["delta"] - target))
        return best if abs(best["delta"] - target) <= DELTA_TOL else None

    p25, c25 = nearest("put", -0.25), nearest("call", 0.25)
    skew = ({"state": "ok", "put": p25, "call": c25, "put_minus_call_vol_pts": (p25["iv"] - c25["iv"]) * 100}
            if p25 and c25 else
            {"state": "withheld", "reason": f"no listed OTM strike within {DELTA_TOL} of 25 delta on "
             + ("both sides" if not (p25 or c25) else ("the put side" if not p25 else "the call side"))})

    # One-day move: the repo's Black-76 value of an at-the-forward straddle with one calendar day to run.
    day = 1 / DAYS_PER_YEAR
    straddle = (black76_price(forward, forward, atm_iv, day, rate["rate"], OptionRight.CALL)
                + black76_price(forward, forward, atm_iv, day, rate["rate"], OptionRight.PUT))

    # One-day 1 sigma as a trader reads it: forward x ATM vol / sqrt(trading days per year), the
    # repo's business-day year (analysis.futures.curve.BUSINESS_DAYS_PER_YEAR).
    sigma_1d = forward * atm_iv / math.sqrt(BUSINESS_DAYS_PER_YEAR)

    # Independent check against CME's own settlement deltas (PRF InstrmtPxDelta), on the strikes
    # the page plots. Deep in-the-money mids are not compared: they are not plotted, and a wide
    # quote there moves the vol a lot for a small premium error.
    diffs = []
    for x in smile:
        cme = _cme_delta(meta, "C" if x["right"] == "call" else "P", x["strike"])
        if cme is not None:
            x["cme_delta"] = cme
            diffs.append(abs(x["delta"] - cme))
    diffs.sort()

    return {**base, "state": "ok", "expiry": expiry.isoformat(), "days_to_expiry": (expiry - session).days,
            "session": session.isoformat(), "forward": forward,
            "forward_kind": PriceType.DELAYED_CLOSE.label,
            "atm": {"strike": k, "iv": atm_iv, "call_iv": c["iv"], "put_iv": p["iv"], "band": band,
                    "call_mid": c["mid"], "put_mid": p["mid"]},
            "skew_25d": skew,
            "one_day_move": {"value": straddle, "unit": UNIT[commodity],
                             "usd_per_contract": spec.spec.value_usd(straddle),
                             "how": "Black-76 value of an at-the-forward straddle with one calendar day to run, "
                                    "at the ATM vol"},
            "one_day_sigma": {"value": sigma_1d, "unit": UNIT[commodity],
                              "usd_per_contract": spec.spec.value_usd(sigma_1d),
                              "trading_days": BUSINESS_DAYS_PER_YEAR,
                              "how": f"forward x ATM vol / sqrt({BUSINESS_DAYS_PER_YEAR})"},
            "smile": smile,
            "quote_set": {**book, "strikes_used": len(rows), "valued": len(by), "unvalued": unvalued},
            "checks": {
                "parity_forward": parity_forward, "parity_gap": parity_forward - forward,
                "cme_delta_max_abs_diff": diffs[-1] if diffs else None,
                "cme_delta_median_abs_diff": diffs[len(diffs) // 2] if diffs else None,
                "cme_delta_compared": len(diffs),
                "cme_delta_biz_date": meta["biz_date"],
                "tv_iv_at_atm": c["tv_iv"],
                "blend_vs_parity_ref_max_pts": max(ref_gaps) if ref_gaps else None,
                "blend_vs_parity_ref_compared": len(ref_gaps),
            }}


def build_session(con, book_dir: Path, rate: dict) -> dict:
    manifest = json.loads((book_dir / "manifest.json").read_text())
    session = date.fromisoformat(manifest["session"])
    series_meta = manifest["series"]
    front = next(x for x in series_meta if x["root"] == "OZS")
    if _close_on(con, f"{front['underlying']}.CBT", session) is None:
        raise Unusable(f"the edition DB has no {front['underlying']} bar on {session} yet "
                       f"(last {_last_bar(con, front['underlying'] + '.CBT')})")
    tv_times = [datetime.fromisoformat(v["retrieved_at"]) for n, v in manifest["files"].items()
                if n.startswith("tv_")]
    _read_guard(session, min(tv_times), max(tv_times))
    retrieved_at = max(t for n, v in manifest["files"].items() if n.startswith("tv_options_")
                       for t in [datetime.fromisoformat(v["retrieved_at"])])
    prf = _prf(book_dir / manifest["prf_file"])

    # The TradingView futures snapshot must agree with the DB close it is valued on.
    fut = json.loads((book_dir / "tv_futures.json").read_text())["response"]["data"]
    cross = {}
    for row in fut:
        und = row["s"].split(":")[1]
        und = und[:-4] + und[-2:]
        close = _close_on(con, f"{und}.CBT", session)
        if close is None:
            cross[und] = {"db_close": None, "tv_close": row["d"][0], "match": None}
            continue
        half_tick = parse_symbol(und).spec.tick_size / 2  # the stored bar is float32 noise around the tick
        cross[und] = {"db_close": close, "tv_close": row["d"][0], "match": abs(close - row["d"][0]) < half_tick}
        if not cross[und]["match"]:
            raise Unusable(f"{und}: TradingView close {row['d'][0]} != edition DB close {close} on {session}: "
                           "not one session")

    series = [build_series(con, x["commodity"], x["root"], x["underlying"], x["tv"], x["mmy"], prf=prf,
                           session=session, retrieved_at=retrieved_at, rate=rate, book_dir=book_dir)
              for x in series_meta]
    if not any(x["state"] == "ok" for x in series):
        raise Unusable(f"no expiry valued on {session}: " + "; ".join(x.get("reason", "") for x in series))
    limits = [lim.to_dict() for lim in BLACK76_LIMITATIONS if lim.id != "no_market_price"]
    return {
        "state": "ok",
        "session": session.isoformat(),
        "book_read_at": retrieved_at.isoformat(),
        "iv_kind": "model value",
        # Shown wherever a vol is None: implied_volatility returns None rather than invent one.
        "iv_none_reason": ("no implied vol: the premium is outside Black-76's arbitrage bounds "
                           "(below intrinsic value or above the forward), so the repo returns none"),
        "model": "black76",
        "premium_basis": "bid/ask mid of the delayed TradingView book, read after the session closed "
                         "and before the next opened",
        "series": series,
        "rate": rate,
        "futures_cross_check": cross,
        "limitations": limits,
        "limitations_omitted": {"no_market_price": "superseded here: this edition reads a public option book"},
        "sources": {
            "option_quotes": {"url": TV_URL, "retrieved_at": retrieved_at.isoformat()},
            "expiries_and_deltas": manifest["files"][manifest["prf_file"]],
            "underlying": "snapshot contract_bars (Yahoo delayed close)",
        },
        "settings": {"max_rel_spread": MAX_REL_SPREAD, "delta_tol": DELTA_TOL,
                     "smile_min_abs_delta": SMILE_MIN_ABS_DELTA},
    }


def main() -> None:
    if "--fetch" in sys.argv or "--fetch-only" in sys.argv:
        fetch()
        if "--fetch-only" in sys.argv:
            return
    books = sorted((p for p in SESSIONS.glob("????-??-??") if (p / "manifest.json").exists()), reverse=True)
    if not books:
        raise SystemExit(f"no stored option book under {SESSIONS}")
    con = _db()
    rate = _rate(con)
    skipped = []
    for book in books:
        try:
            payload = build_session(con, book, rate)
        except Unusable as e:
            print(f"options: {book.name} book not used: {e}", file=sys.stderr)
            skipped.append({"session": book.name, "reason": str(e)})
            continue
        payload["newer_books_not_used"] = skipped
        E.write("options", payload)
        return
    raise SystemExit("no stored option book is usable: " + "; ".join(f"{x['session']}: {x['reason']}" for x in skipped))


if __name__ == "__main__":
    main()
