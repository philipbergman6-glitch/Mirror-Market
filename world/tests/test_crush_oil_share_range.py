"""#681: the CBOT oil-share range keeps the newest session when its volume is withheld.

A futures bar's volume is withheld (NULL) until Yahoo serves its final, which on
the newest session is nearly every capture. The range admits a session only on
trade proof; NULL proves nothing and stays (the #157 rule), zero proves no trade
and goes. Before the fix, ``(q.volume or 0) > 0`` read NULL as zero, so the range
ended a session before the headline share struck on the same closes.

Runs export_crush in its own interpreter from the repo root, as world.build runs
an exporter (_edition rebinds the DB seams at import); the provider is a double.
"""
from __future__ import annotations

import json
import os
import sqlite3
import subprocess
import sys
from pathlib import Path

REPO = Path(__file__).resolve().parents[2]
MODS = REPO / "world" / "mods"

PROBE = """
import json, sys
from datetime import date, timedelta
sys.path.insert(0, {mods!r})
import export_crush as X
from analysis.futures.domain import YFINANCE_DELAYED, ContractQuote, named_contract
from analysis.futures.providers import CurveObservation
from pricing.semantics import PriceType

NEWEST = date(2026, 12, 1)
PRICE = {{"Soybeans": 1271.0, "Soybean Meal": 363.4, "Soybean Oil": 51.2}}
SESSIONS = [NEWEST - timedelta(days=i) for i in range(40) if (NEWEST - timedelta(days=i)).weekday() < 5][:25]

def q(commodity, day, volume):
    return ContractQuote(contract=named_contract(commodity, 2027, 1), price=PRICE[commodity],
                         price_type=PriceType.DELAYED_CLOSE, observation_date=day,
                         provider=YFINANCE_DELAYED, volume=volume)

class P:
    provider = YFINANCE_DELAYED
    def curve(self, commodity, *, as_of):
        leg = q(commodity, NEWEST, None)
        return CurveObservation(commodity=commodity, legs=(leg,), observation_date=NEWEST,
                                fetched_date=NEWEST, coherent=True, coherence_note="")
    def quote(self, contract, *, as_of):
        return self.curve(contract.spec.name, as_of=as_of).leg(contract.symbol)
    def close_history(self, contract, *, as_of, sessions=500):
        out = []
        for day in sorted(SESSIONS):
            volume = None if day == NEWEST else (0.0 if day == SESSIONS[5] else 1000.0)
            out.append(q(contract.spec.name, day, volume))
        return tuple(out)
    def curve_history(self, commodity, *, as_of, sessions=60): return ()
    def continuous(self, commodity, *, as_of): return None
    def fx_rate(self, pair, *, on): return None
    def aggregate_open_interest(self, commodity, *, as_of): return None

X.EDITION = date(2026, 12, 2)
out = X.cbot_share(P())
print(json.dumps({{"state": out["state"], "session": out.get("session"), "range": out.get("range"),
                   "zero_day": SESSIONS[5].isoformat()}}))
"""


def test_the_range_ends_on_the_headline_session_when_its_volume_is_withheld(tmp_path):
    db = tmp_path / "e.db"
    sqlite3.connect(db).close()
    out = tmp_path / "out"
    (out / "data").mkdir(parents=True)
    (out / "data" / "world.json").write_text(json.dumps({"generated_at": "2026-12-02T06:30:00Z"}))
    env = {k: v for k, v in os.environ.items() if not k.startswith("MW_")}
    env.update(MW_DB=str(db), MW_OUT=str(out), MW_WORK=str(tmp_path / "work"))
    r = subprocess.run([sys.executable, "-c", PROBE.format(mods=str(MODS))], cwd=REPO, env=env,
                       capture_output=True, text=True, timeout=120)
    assert r.returncode == 0, r.stderr
    got = json.loads(r.stdout.splitlines()[-1])

    assert got["state"] == "ok" and got["session"] == "2026-12-01"
    rng = got["range"]
    assert rng is not None
    assert rng["end"] == "2026-12-01"  # the withheld-volume session stays
    assert rng["n"] == 24  # 25 sessions, less the one whose zero volume proves no trade
    assert got["zero_day"] not in {p[0] for p in rng["points"]}
