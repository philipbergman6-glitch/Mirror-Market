"""Mirror World mod: intraday. A small local refresher for the delayed board strip.

Run from the Mirror-Market repo root with the repo venv (see mods/intraday.NOTES.md for nohup):
    cd ~/Documents/Coding_Projects/Mirror-Market && .venv/bin/python <worktree>/mods/intraday_feed.py [--once]

Every 5 minutes it pulls Yahoo's 15-minute bars (yfinance, the library the repo already uses) for
the strip's instruments, lays them over the edition's own stored daily closes (export_intraday.baseline,
read-only) and writes data/intraday.json atomically (temp file, then rename).

What it deliberately does NOT do:
  * write to any database (the edition DB is opened sqlite `mode=ro`);
  * apply the repo's settlement guard: these are unfinished intraday bars and are labelled so;
  * convert units: every price stays in the venue unit;
  * compute a change across contracts or across sources (same contract, same source only).
"""
from __future__ import annotations

import argparse
import json
import logging
import os
import re
import sys
import tempfile
import time
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from zoneinfo import ZoneInfo

sys.path.insert(0, str(Path(__file__).parent))
import _edition as E  # noqa: E402
import export_intraday as X  # noqa: E402  (imports _edition: cwd must be the repo root)
import yfinance as yf  # noqa: E402

from analysis.futures.privacy import assert_no_client_records  # noqa: E402

log = logging.getLogger("intraday_feed")
OUT = E.DATA / "intraday.json"
DELAY_LOG = E.BUILD / ".cache" / "intraday_delay.log"
EVERY_S = 300
INTERVAL = "15m"
BAR = timedelta(minutes=15)
FRESH = timedelta(minutes=45)  # a bar older than this while trading is not "now"
CT, LON, UTC = ZoneInfo("America/Chicago"), ZoneInfo("Europe/London"), timezone.utc
MON = {m: i + 1 for i, m in enumerate(X.MON)}


# ── venue clocks ─────────────────────────────────────────────────────────────
def cbot_scheduled_open(t: datetime) -> bool:
    """CBOT grain hours (CME Group): Sun-Fri 19:00-07:45 CT and Mon-Fri 08:30-13:20 CT.
    Holidays and early closes are NOT modelled; the page then says "no new bar" rather than guess."""
    c = t.astimezone(CT)
    wd, hm = c.weekday(), c.hour * 60 + c.minute  # Mon=0 .. Sun=6
    if hm >= 19 * 60:
        return wd in (6, 0, 1, 2, 3)
    if hm < 7 * 60 + 45:
        return wd in (0, 1, 2, 3, 4)
    return wd in (0, 1, 2, 3, 4) and 8 * 60 + 30 <= hm < 13 * 60 + 20


def fx_scheduled_open(t: datetime) -> bool:
    """Spot FX: roughly Sun 21:00 UTC to Fri 22:00 UTC (no venue, no settlement)."""
    u = t.astimezone(UTC)
    wd, h = u.weekday(), u.hour
    if wd == 5:
        return False
    if wd == 4:
        return h < 22
    if wd == 6:
        return h >= 21
    return True


def session_date(t: datetime, kind: str) -> date:
    """Trade date a bar belongs to. CBOT: the evening session (from 19:00 CT) is the next weekday's.
    FX: the London calendar day, as Layer 7 stores it (B20 #482)."""
    if kind == "fx":
        return t.astimezone(LON).date()
    c = t.astimezone(CT)
    d = c.date()
    if c.hour >= 17:
        d += timedelta(days=1)
        while d.weekday() >= 5:
            d += timedelta(days=1)
    return d


def contract_from_name(short_name: str | None) -> str | None:
    """Yahoo shortName 'Soybean Futures,Jan-2027' -> '2027-01-01'. None if it does not parse."""
    m = re.search(r"\b([A-Z][a-z]{2})-(\d{4})\s*$", short_name or "")
    if not m or m.group(1) not in MON:
        return None
    return f"{m.group(2)}-{MON[m.group(1)]:02d}-01"


def iso(t: datetime | None, tz=UTC) -> str | None:
    return t.astimezone(tz).isoformat(timespec="seconds") if t else None


# ── one instrument ───────────────────────────────────────────────────────────
def fetch(inst: dict, now: datetime) -> dict:
    is_fx = inst["kind"] == "fx"
    exch_tz = LON if is_fx else CT
    row = {k: inst[k] for k in ("key", "short", "label", "venue", "kind", "ticker", "unit", "edition_source")}
    row["exchange_tz"] = str(exch_tz)
    tk = yf.Ticker(inst["ticker"])
    df = tk.history(period="5d", interval=INTERVAL, prepost=True, auto_adjust=False)
    meta = tk.history_metadata or {}
    row["yahoo"] = {"exchange": meta.get("fullExchangeName") or meta.get("exchangeName"),
                    "instrument_type": meta.get("instrumentType"), "short_name": meta.get("shortName"),
                    "granularity": meta.get("dataGranularity")}
    df = df[df["Close"].notna()] if not df.empty else df
    if df.empty or meta.get("dataGranularity") != INTERVAL:
        rmt = meta.get("regularMarketTime")
        last_seen = datetime.fromtimestamp(rmt, UTC).date().isoformat() if rmt else "never"
        return {**row, "state": "no_bars",
                "reason": f"Yahoo returns no {INTERVAL} bars for {inst['ticker']} "
                          f"(instrument type {meta.get('instrumentType') or 'unknown'}, last quote time {last_seen})"}

    # The continuous =F series switches contract on Yahoo's roll, sometimes mid-session (ZC=F went Dec-26 to
    # Mar-27 inside the 27 Nov session), so its bars mix contracts. =F only names the contract; the bars, last
    # price and session range come from that named contract's own ticker (as stored in Layer 11 contract_bars).
    # If the named contract cannot be resolved or Yahoo has no bars for it, the session range is withheld.
    bars_ticker, range_reason = inst["ticker"], ""
    if not is_fx:
        month = contract_from_name(meta.get("shortName"))
        named = None
        if month:
            with X.ro() as c:
                hist = X.contract_history(c, inst, month)
            named = hist[0]["ticker"] if hist else None
        if named:
            tk2 = yf.Ticker(named)
            df2 = tk2.history(period="5d", interval=INTERVAL, prepost=True, auto_adjust=False)
            m2 = tk2.history_metadata or {}
            df2 = df2[df2["Close"].notna()] if not df2.empty else df2
            if (not df2.empty and m2.get("dataGranularity") == INTERVAL
                    and contract_from_name(m2.get("shortName")) == month):
                df, meta, bars_ticker = df2, m2, named
            else:
                range_reason = (f"no {INTERVAL} bars for the named contract {named}; "
                                f"{inst['ticker']} bars may mix contracts")
        else:
            range_reason = (f"contract behind {inst['ticker']} not resolved to a stored contract ticker; "
                            "its bars may mix contracts across a roll")
    row["bars_ticker"] = bars_ticker

    idx = [t.to_pydatetime().astimezone(UTC) for t in df.index]
    sess = [session_date(t, inst["kind"]) for t in idx]
    keep = sorted(set(sess))[-2:]  # last 2 sessions
    bars = [(t, s, o, h, lo, c) for t, s, o, h, lo, c in
            zip(idx, sess, df["Open"], df["High"], df["Low"], df["Close"], strict=False) if s in keep]
    t0, sd, *_ = bars[-1]
    last = float(bars[-1][5])
    cur = [b for b in bars if b[1] == sd]
    bar_end = t0 + BAR
    lt = meta.get("lastTrade") or {}
    lt_time = lt.get("Time").to_pydatetime().astimezone(UTC) if lt.get("Time") is not None else None
    if lt_time is None and meta.get("regularMarketTime"):  # FX metadata carries no lastTrade
        lt_time = datetime.fromtimestamp(meta["regularMarketTime"], UTC)
    as_at = lt_time if lt_time and t0 <= lt_time <= bar_end else min(bar_end, now)
    sched = fx_scheduled_open(now) if is_fx else cbot_scheduled_open(now) if inst["venue"] == "CBOT" else None
    fresh = now - as_at <= FRESH
    state = ("open" if fresh else
             "no_new_bar" if sched else
             "closed")
    reason = ("" if state != "no_new_bar" else
              "scheduled to trade, but Yahoo has no bar in the last 45 min (holiday, early close, halt or feed lag)")

    row.update({
        "state": state, "reason": reason, "scheduled_open": sched,
        "last": last, "as_at_utc": iso(as_at), "as_at_exchange": iso(as_at, exch_tz),
        "bar_start_utc": iso(t0), "bar_start_exchange": iso(t0, exch_tz), "bar_interval": INTERVAL,
        "last_trade_utc": iso(lt_time),
        "session": ({"date": sd.isoformat(), "open": float(cur[0][2]), "high": float(max(b[3] for b in cur)),
                     "low": float(min(b[4] for b in cur)), "bars": len(cur), "ticker": bars_ticker, "reason": ""}
                    if not range_reason else
                    {"date": sd.isoformat(), "open": None, "high": None, "low": None, "bars": len(cur),
                     "ticker": bars_ticker, "reason": range_reason}),
        "sessions_kept": [d.isoformat() for d in keep],
        # Measured feed delay: wall clock at fetch minus Yahoo's own last-trade time. Meaningful only while trading.
        "lag_s": {"quote": int((now - lt_time).total_seconds()) if lt_time and t0 <= lt_time <= bar_end else None,
                  "bar_end": int((now - bar_end).total_seconds())},
        "yahoo_delay_claim_min": meta.get("exchangeDataDelayedBy") if "exchangeDataDelayedBy" in meta else None,
    })
    return row


def fx_change(inst: dict, sd: date) -> dict:
    """FX: base is the newest stored daily close of the SAME source before this session."""
    out = {"base": None, "change": None, "change_reason": "", "contract": None}
    if not inst["same_source"]:
        out["change_reason"] = (f"no change shown: the edition's {inst['key']} is the {inst['edition_source']}, "
                                f"a different source from Yahoo {inst['ticker']}.")
        return out
    prior = [c for c in inst["closes"] if c["date"] < sd.isoformat()]
    if not prior:
        out["change_reason"] = "no change shown: no stored daily close before this session."
        return out
    out["base"] = {**prior[0], "source": inst["edition_source"], "is_edition_leg": True}
    return out


def futures_change(inst: dict, row: dict) -> dict:
    yahoo_month = contract_from_name(row["yahoo"].get("short_name"))
    leg = inst.get("leg") or {}
    con = {"yahoo_front": X.contract_label(yahoo_month), "yahoo_front_month": yahoo_month,
           "edition_leg": leg.get("contract"), "edition_leg_ticker": leg.get("ticker"),
           "edition_leg_state": leg.get("state"), "edition_leg_reason": leg.get("reason", "")}
    if not yahoo_month:
        return {"contract": {**con, "same_as_edition_leg": None}, "base": None, "change": None,
                "change_reason": f"no change shown: Yahoo did not name the contract behind {inst['ticker']} "
                                 f"(shortName {row['yahoo'].get('short_name')!r})."}
    con["same_as_edition_leg"] = leg.get("contract_month") == yahoo_month if leg.get("state") == "ok" else None
    with X.ro() as c:
        hist = X.contract_history(c, inst, yahoo_month)
    prior = [h for h in hist if h["date"] < row["session"]["date"]]
    if not prior:
        return {"contract": con, "base": None, "change": None,
                "change_reason": f"no change shown: no stored daily close for {con['yahoo_front']} "
                                 "before this session."}
    b = prior[0]
    edition_close = next((x for x in inst["closes"] if x["date"] == b["date"]), None)
    is_leg = (bool(con["same_as_edition_leg"]) and edition_close is not None
              and abs(edition_close["close"] - b["close"]) < 1e-6)
    base_leg = None  # which contract the edition's continuous close was on the base date (roll check)
    if edition_close is not None and not is_leg:
        with X.ro() as c:
            base_leg = X.leg_contract(c, inst, b["date"], edition_close["close"]).get("contract")
    return {"contract": con, "change": row["last"] - b["close"], "change_reason": "",
            "base": {"date": b["date"], "close": b["close"], "source": f"Layer 11 contract_bars {b['ticker']}",
                     "is_edition_leg": is_leg, "edition_leg_contract": base_leg,
                     "edition_close": edition_close["close"] if edition_close else None}}


def one(inst: dict, now: datetime) -> dict:
    try:
        row = fetch(inst, now)
    except Exception as exc:  # one instrument failing must not blank the others; it says why
        log.exception("%s failed", inst["ticker"])
        return {k: inst[k] for k in ("key", "short", "label", "venue", "kind", "ticker", "unit")} | {
            "state": "error", "reason": f"fetch failed: {type(exc).__name__}: {exc}"[:240]}
    if row.get("last") is None:
        return row
    if inst["kind"] == "fx":
        ch = fx_change(inst, date.fromisoformat(row["session"]["date"]))
        if ch["base"]:
            ch["change"] = row["last"] - ch["base"]["close"]
        row.update(ch)
    else:
        row.update(futures_change(inst, row))
    return row


# ── cycle ────────────────────────────────────────────────────────────────────
def write_atomic(payload: dict) -> None:
    payload = E.plain(payload)
    assert_no_client_records(payload, where="mirror-world intraday feed")
    body = json.dumps(payload, ensure_ascii=False, separators=(",", ":"))
    fd, tmp = tempfile.mkstemp(prefix=".intraday.", suffix=".json.tmp", dir=OUT.parent)
    try:
        with os.fdopen(fd, "w") as f:
            f.write(body)
            f.flush()
            os.fsync(f.fileno())
        os.chmod(tmp, 0o644)
        os.replace(tmp, OUT)
    except BaseException:
        Path(tmp).unlink(missing_ok=True)
        raise


def cycle() -> dict:
    base = X.baseline()  # re-read each cycle: picks up a refreshed edition DB without a restart
    now = datetime.now(UTC)
    rows = [one(i, now) for i in base["instruments"]]
    payload = {**base, "instruments": rows, "generated_at": now.isoformat(timespec="seconds"),
               "feed": {"state": "ok", "every_s": EVERY_S, "interval": INTERVAL, "stale_after_s": 1800,
                        "source": f"Yahoo Finance chart API via yfinance {yf.__version__} (unofficial)",
                        "script": "mods/intraday_feed.py"}}
    write_atomic(payload)
    DELAY_LOG.parent.mkdir(exist_ok=True)
    with DELAY_LOG.open("a") as f:
        f.write(json.dumps({"fetched_utc": payload["generated_at"], **{
            r["ticker"]: {"state": r["state"], "as_at": r.get("as_at_utc"), "lag_s": r.get("lag_s")}
            for r in rows}}) + "\n")
    log.info("wrote %s: %s", OUT.name, ", ".join(f"{r['short']}={r['state']}" for r in rows))
    return payload


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--once", action="store_true", help="one fetch, write, exit (exit 1 if every instrument failed)")
    args = ap.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    logging.getLogger("yfinance").setLevel(logging.CRITICAL)
    yf.set_tz_cache_location(str(E.BUILD / ".cache" / "yfinance"))  # yfinance's own cache, kept in this worktree
    if args.once:
        p = cycle()
        sys.exit(1 if all(r["state"] == "error" for r in p["instruments"]) else 0)
    while True:
        t = time.time()
        try:
            cycle()
        except Exception:  # keep running; the page shows "stale since" from generated_at
            log.exception("cycle failed; data/intraday.json left as it was")
        time.sleep(max(5.0, EVERY_S - (time.time() - t)))


if __name__ == "__main__":
    main()
