"""landed's freight age budget: past it the freight is withheld in its own scope, with its reason (#742).

3 Dec 2026 (world-edition run 47071811650): the newest World Perspectives "Grain Vessel Market
Indications" was 19 Nov. WP skipped 26 Nov (Thanksgiving) and posts Thursday's issue after the
09:00 UTC build, so on 4 Dec the issue was 15 days old against a 14-day budget. The exporter entered
no freight, wrote `expires_on: null`, and the build gate failed the whole mod as a malformed file.

Freight is one input. Past its budget every freight leg is n/a with the reason (issue date, URL, age,
budget); the EC FOB, the duty context and the independent freight checks still publish.

The exporter runs in its own interpreter, from the repo root. requests.get answers the dated WP PDF URL
for 19 Nov only, as WP's site did on 3 Dec; the EC block is the real 25 Nov file's soy row; every other
network or DB read is stubbed. Nothing opens the network.
"""
from __future__ import annotations

from pathlib import Path

import pytest
import yaml

from world.tests.landed_harness import MAIN, MODS, WP_19NOV, landed_env, run

OWN_REASON = {u["key"]: u["why"] for u in yaml.safe_load((MODS / "landed_register.yml").read_text())["unsourced"]}


@pytest.fixture
def env(tmp_path: Path) -> dict[str, str]:
    return landed_env(tmp_path)


def test_an_issue_on_the_last_day_of_its_budget_is_used(env):
    got = run("i = M.wp_issue(); print(json.dumps({'date': i['date'].isoformat(), "
              "'withheld': M.freight_withheld(i)}))", env, "2026-12-03")
    assert got == {"date": "2026-11-19", "withheld": None}


def test_past_its_budget_freight_is_withheld_with_the_reason_and_the_rest_publishes(env):
    # The Shanghai CDFI is unreachable here, so no route has a second source (see test_landed_freight_sources).
    landed = run(MAIN, env, "2026-12-04", cdfi=None)
    fr = landed["freight"]
    assert fr["state"] == "n/a"
    reason = fr["reason"]
    for part in ("2026-11-19", WP_19NOV, "15 days old", "14-day budget"):
        assert part in reason, reason
    assert fr["routes"] == [] and fr["expires_on"] is None  # no stale rate entered or shown as current
    # Every freight leg on every board is n/a with that reason; nothing is ranked.
    for board in landed["boards"]:
        assert board["ranked_count"] == 0 and board["winner"] is None
        for row in board["rows"]:
            leg = next(g for g in row["legs"] if g["component"] == "ocean_freight")
            assert leg["step"] is None and leg["source"] is None
            assert row["cfr_usd_mt"] is None
            # A route the register names as never published (Paranaguá, Ukraine to China) keeps that reason.
            own = OWN_REASON.get(f"ocean_freight:{row['origin']}:{board['destination']}")
            # US Gulf to China also names its second source's reason (the CDFI, #742), after WP's.
            want = own or (f"{reason}; second source: Shanghai CDFI unreachable (ConnectionError)"
                           if (row["origin"], board["destination"]) == ("us_gulf", "cn_north") else reason)
            assert leg["miss"]["why"] == want, (row["origin"], board["destination"], leg["miss"])
    assert reason in landed["board_window"]["why"]
    # Not freight-dependent: still published.
    assert landed["ec"]["by_origin"]["us_gulf"]["usd_t"] == 500.82
    assert landed["boards"][0]["rows"][0]["fob_leg"]["usd_mt"] is not None
    assert landed["duty_cn"]
    assert landed["freight_checks"]["usgc"] == {"state": "n/a", "reason": reason}
    assert landed["duty_paid"]["state"] == "n/a" and landed["duty_paid"]["reason"] == reason
