"""Stratum 7: the board crush and the DCE crush, recomputed from the displayed legs (AL9 #648, spec #639).

Tier 3, recompute. Each crush block prints a margin, three named legs in
USD/MT, the two product yields, the period it crushes and the one session its
legs were observed on. The verifier recomputes the margin from the legs as
displayed, with its **own** yield constants (invariant 7: it imports no product
code), and checks the block's identity:

* **One session (invariant 8).** The margin's "as of" date must be the session
  the caption says every leg was observed on, and each leg's own record (when
  there is one) must date its leg on that session too. Any other date is a
  metadata fail, material at any delta.
* **Named months as labelled.** Each leg's contract (``ZSF27``, ``B2705``)
  must be its product's contract, its month must be the month printed under
  it, and the period label ("Jan 2027 beans / Jan 2027 products", "May-27
  crush") must name those months. A mismatch is a metadata fail.
* **The yields shown are the definition.** A displayed yield that does not
  round to the verifier's own constant is a metadata fail: the margin is then
  a different number from the board crush it claims to be.

**Tolerance** (stated in each record): the propagated display rounding of
everything the recompute reads. The page prints the yields at 3 dp (0.183,
0.733), not as fractions, so the ticket's yield term applies: ±0.0005 × (oil +
meal USD/MT). To it are added each leg's own display rounding (half a unit at
its places, times its weight: 1 for beans, the yield for oil and meal) and the
margin's (half a unit at its places). The centre is the verifier's exact
11/60 and 44/60, so the delta itself carries no yield rounding.

**Verified** only when the recompute passes *and* every leg's own record
verified (result ``pass``). A recompute that passes with a leg whose record is
missing or not a pass reads :data:`record.RECOMPUTED`, "recomputed; legs not
yet verified", and says which legs. The leg records are the **committed
records for the same edition**: every record under the given records roots
whose ``page`` and ``page_sha256`` are this page's. In the census those roots
are this run's output (the ``dce`` and ``ams-zs`` checks run before this one)
and, in CI, the committed ``verification/records/`` tree, so a leg that
verified on an earlier run of the same edition (a DCE retry next morning, a
human stratum-1 sitting) counts. A leg's records are matched on its stratum,
series (scripted strata) and contract; per (stratum, series) the newest
stands, and every newest must be a pass.
"""

from __future__ import annotations

import hashlib
import re
from collections.abc import Callable, Sequence
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from bs4 import BeautifulSoup, Tag

from verify import ams, cme_sitting, dce, identity, page, record, tolerances
from verify.grade import Impact, grade_exact

SCRIPT = "verify/crush.py"
STRATUM = "7"
KIND = "recompute"
TRANSPORT = "same document, independent parser"
ROLES = ("bean", "oil", "meal")

# --- the verifier's own constants ---------------------------------------------
# CME Group, "Soybean Crush Reference Guide" (the board crush definition): one
# 60 lb bushel of soybeans crushes to 11 lb of soybean oil and 44 lb of 48%
# protein meal (the rest is hulls and waste). Per MT of beans that is 11/60 MT
# of oil and 44/60 MT of meal. Compared with the product's by a tripwire test.
LB_OIL_PER_BUSHEL = 11.0
LB_MEAL_PER_BUSHEL = 44.0
LB_PER_BUSHEL = 60.0
YIELDS: dict[str, float] = {"oil": LB_OIL_PER_BUSHEL / LB_PER_BUSHEL, "meal": LB_MEAL_PER_BUSHEL / LB_PER_BUSHEL}
YIELD_SOURCE = "CME board crush definition: 11 lb oil + 44 lb meal per 60 lb bushel"
SOURCE_IDENTITY = f"recomputed from the displayed legs: oil × 11/60 + meal × 44/60 − bean ({YIELD_SOURCE})"
SOURCE_VINTAGE = "not applicable: recomputed from the page's own legs"

_MONTHS = ("Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec")
_CBOT_CODES = "FGHJKMNQUVXZ"
_CBOT_CONTRACT = re.compile(rf"^(ZS|ZL|ZM)([{_CBOT_CODES}])(\d{{2}})$")
_CBOT_PRODUCT = {"ZS": "bean", "ZL": "oil", "ZM": "meal"}
_DCE_MONTH = re.compile(r"^[A-Za-z]{1,2}(\d{2})(\d{2})$")

_MARGIN = re.compile(r"^([+-]?\d[\d,]*(?:\.(\d+))?) USD/MT$")
_HOME_MARGIN = re.compile(r"^[A-Z]{3} -?\d[\d,]*/MT$")
_LEG_LABEL = re.compile(r"^(bean|oil|meal) — (\S+)$")
_LEG_VALUE = re.compile(r"^\$(-?\d[\d,]*(?:\.(\d+))?)$")
_YIELD = re.compile(r"\byield (\d+\.(\d+)) MT/MT\b")
_AS_OF = re.compile(r"\bas of (\d{4}-\d{2}-\d{2})\b")
_STRUCK = re.compile(r"\blegs struck at FX (\d{4}-\d{2}-\d{2})\b")
_OBSERVED = re.compile(r"\ball observed (\d{4}-\d{2}-\d{2})\b")
_MONTH_TOKEN = r"[A-Z][a-z]{2} \d{4}|[A-Z][a-z]{2}-\d{2}|\d{4}-\d{2}"
_SPLIT_PERIOD = re.compile(rf"^({_MONTH_TOKEN}) beans / ({_MONTH_TOKEN}) products$")
_ONE_PERIOD = re.compile(rf"^({_MONTH_TOKEN}) crush$")
_LEG_MONTH = re.compile(rf"^({_MONTH_TOKEN}) · ")

Month = tuple[int, int]


class SetupError(RuntimeError):
    """Nothing can be graded: the run itself is misconfigured."""


def _month(token: str) -> Month:
    """A displayed month: "2027-01", "May-27" or "Jan 2027"."""
    if m := re.fullmatch(r"(\d{4})-(\d{2})", token):
        year, month = int(m.group(1)), int(m.group(2))
    elif m := re.fullmatch(r"([A-Z][a-z]{2})-(\d{2})", token):
        year, month = 2000 + int(m.group(2)), _MONTHS.index(m.group(1)) + 1 if m.group(1) in _MONTHS else 0
    elif m := re.fullmatch(r"([A-Z][a-z]{2}) (\d{4})", token):
        year, month = int(m.group(2)), _MONTHS.index(m.group(1)) + 1 if m.group(1) in _MONTHS else 0
    else:
        month = 0
    if not 1 <= month <= 12:
        raise page.PageReadError(f"{token!r} is not a displayed month")
    return year, month


def _say_month(month: Month) -> str:
    return f"{_MONTHS[month[1] - 1]} {month[0]}"


def _cbot_contract(contract: str) -> tuple[str, Month]:
    match = _CBOT_CONTRACT.match(contract)
    if match is None:
        raise ValueError(f"{contract!r} is not a CBOT soybean-complex contract (ZS/ZL/ZM + month code + YY)")
    root, code, year = match.groups()
    return _CBOT_PRODUCT[root], (2000 + int(year), _CBOT_CODES.index(code) + 1)


def _dce_contract(contract: str) -> tuple[str, Month]:
    product = dce.VARIETIES[dce.variety_of_contract(contract)].product
    match = _DCE_MONTH.match(contract)
    if match is None:
        raise ValueError(f"{contract!r} is not <variety> + YYMM")
    month = int(match.group(2))
    if not 1 <= month <= 12:
        raise ValueError(f"{contract!r} names month {month:02d}")
    return product, (2000 + int(match.group(1)), month)


@dataclass(frozen=True)
class Venue:
    """One crush block the stratum grades, and where its legs' own records come from."""

    key: str
    page: str
    series: str
    contract: Callable[[str], tuple[str, Month]]
    # role -> the (stratum, series) a leg's own record is filed under; series
    # None where any series of that stratum naming the contract counts.
    leg_records: dict[str, tuple[tuple[str, str | None], ...]]


CBOT = Venue(
    key="cbot", page="markets/cbot.html", series="CBOT board crush margin", contract=_cbot_contract,
    leg_records={
        # The bean leg: AMS 3147's ZS futures price (1b, ams-zs) or the CME
        # Daily Bulletin (1, human). Oil and meal: the CME read alone. The
        # sitting files each crush leg under its own series (AL11 #651), so a
        # board close of the same contract on another session (the AMS 3511
        # cash panel's) is never read as this leg.
        "bean": ((ams.STRATUM_ZS, ams.SERIES_ZS_BEAN),
                 (cme_sitting.STRATUM, cme_sitting.SERIES_CRUSH_LEG.format(role="bean"))),
        "oil": ((cme_sitting.STRATUM, cme_sitting.SERIES_CRUSH_LEG.format(role="oil")),),
        "meal": ((cme_sitting.STRATUM, cme_sitting.SERIES_CRUSH_LEG.format(role="meal")),),
    },
)
DCE = Venue(
    key="dalian", page="markets/dalian.html", series="DCE crush margin", contract=_dce_contract,
    # verify/page.py names each crush leg "DCE crush <role> leg" (dce_closes, stratum 2).
    leg_records={role: (("2", f"DCE crush {role} leg"),) for role in ROLES},
)
VENUES: tuple[Venue, ...] = (CBOT, DCE)


# --- reading the block ------------------------------------------------------------

@dataclass(frozen=True)
class Leg:
    role: str
    contract: str
    text: str          # the USD/MT print as shown, "$1,264.8"
    value: float
    decimals: int
    month_text: str    # the month printed under the leg
    yield_text: str | None
    yield_value: float | None
    yield_decimals: int | None


@dataclass(frozen=True)
class Block:
    margin_text: str
    margin: float
    margin_decimals: int
    as_of: str
    fx_date: str | None
    period: str
    observed: str
    legs: dict[str, Leg]


def _only(parent: Tag, selector: str, what: str) -> Tag:
    found = parent.select(selector)
    if len(found) != 1:
        raise page.PageReadError(f"{what} shows {len(found)} {selector!r} elements, expected one")
    return found[0]


def _dates(pattern: re.Pattern[str], text: str, what: str, *, required: bool = True) -> str | None:
    found = sorted(set(pattern.findall(text)))
    if len(found) > 1 or (required and not found):
        raise page.PageReadError(f"{what} shows {len(found)} dates {found}, expected exactly one")
    return found[0] if found else None


def _read_margin(section: Tag) -> tuple[str, float, int, str, str | None, str]:
    cards = [card for card in section.select(".mc")
             if (label := card.select_one(".mc-label")) is not None and page.visible_text(label) == "Margin"]
    if len(cards) != 1:
        raise page.PageReadError(f"the crush block shows {len(cards)} 'Margin' cards, expected one")
    card = cards[0]
    shown = page.visible_text(_only(card, ".mc-val", "the margin card"))
    match = _MARGIN.match(shown)
    if match is None:
        raise page.PageReadError(f"the margin reads {shown!r}, not '<signed number> USD/MT'")
    text = match.group(1)
    value = float(text.replace(",", ""))
    text_all = page.visible_text(card)
    as_of = _dates(_AS_OF, text_all, "the margin's 'as of'")
    if as_of is None:
        raise page.PageReadError("the margin states no 'as of' date")
    fx_date = _dates(_STRUCK, text_all, "the margin's 'legs struck at FX'", required=False)
    periods = [t for d in card.select(".mc-delta") if not _HOME_MARGIN.match(t := page.visible_text(d))]
    if len(periods) != 1:
        raise page.PageReadError(f"the margin card names {len(periods)} crush periods {periods}, expected one")
    return text, value, len(match.group(2) or ""), as_of, fx_date, periods[0]


def _read_leg(card: Tag) -> Leg:
    label = page.visible_text(_only(card, ".mc-label", "a located crush leg"))
    named = _LEG_LABEL.match(label)
    if named is None:
        raise page.PageReadError(f"crush leg label {label!r} is not '<bean|oil|meal> — <contract>'")
    role, contract = named.groups()
    shown = page.visible_text(_only(card, ".mc-val", f"crush leg {label!r}"))
    value = _LEG_VALUE.match(shown)
    if value is None:
        raise page.PageReadError(f"crush leg {label!r} reads {shown!r}, not a '$' USD/MT print")
    text = page.visible_text(card)
    if "USD/MT" not in text:
        raise page.PageReadError(f"crush leg {label!r} states no USD/MT unit")
    yields = _YIELD.findall(text)
    if role == "bean" and yields:
        raise page.PageReadError(f"the bean leg shows a yield {yields}")
    if role != "bean" and len(yields) != 1:
        raise page.PageReadError(f"crush leg {label!r} shows {len(yields)} yields, expected one")
    months = [m.group(1) for d in card.select(".mc-delta") if (m := _LEG_MONTH.match(page.visible_text(d)))]
    if len(months) != 1:
        raise page.PageReadError(f"crush leg {label!r} prints {len(months)} contract months, expected one")
    yield_text = yields[0][0] if yields else None
    return Leg(
        role=role, contract=contract, text=shown, value=float(value.group(1).replace(",", "")),
        decimals=len(value.group(2) or ""), month_text=months[0], yield_text=yield_text,
        yield_value=float(yield_text) if yield_text else None,
        yield_decimals=len(yields[0][1]) if yields else None,
    )


def read_block(section: Tag) -> Block:
    """The crush block's margin, period, session and three legs, from visible text."""
    margin_text, margin, decimals, as_of, fx_date, period = _read_margin(section)
    cards = section.select("[data-verify-leg]")
    legs = {leg.role: leg for leg in (_read_leg(card) for card in cards)}
    if sorted(legs) != sorted(ROLES) or len(cards) != len(ROLES):
        raise page.PageReadError(f"the crush block locates legs {[c.get('data-verify-leg') for c in cards]}, "
                                 f"expected one each of {ROLES}")
    captions = " ".join(page.visible_text(c) for c in section.find_all(class_="caption", recursive=False))
    observed = _dates(_OBSERVED, captions, "the crush caption's 'all observed' session")
    if observed is None:
        raise page.PageReadError("the crush caption names no 'all observed' session")
    return Block(margin_text=margin_text, margin=margin, margin_decimals=decimals, as_of=as_of, fx_date=fx_date,
                 period=period, observed=observed, legs=legs)


# --- the leg records ------------------------------------------------------------

def _shown_number(text: Any) -> float | None:
    if not isinstance(text, str):
        return None
    try:
        return float(text.strip().lstrip("$+").replace(",", ""))
    except ValueError:
        return None


def records_of(roots: Sequence[Path], page_name: str, sha256: str) -> list[dict[str, Any]]:
    """Every committed record of this page in this edition (same page, same sha256)."""
    found = []
    for root in roots:
        if not root.is_dir():
            continue
        for path in sorted(root.rglob("*.jsonl")):
            if sha256 not in path.read_text(encoding="utf-8"):
                continue  # cheap skip: the committed tree grows weekly, most files are other editions
            for row in record.read(path):
                if row.get("page") == page_name and row.get("page_sha256") == sha256:
                    found.append(row)
    return found


@dataclass(frozen=True)
class LegStatus:
    verified: bool
    words: str                        # how the leg reads in the explanation
    metadata_problem: str | None      # a leg record dated off the crush's session (invariant 8), or one
                                      # that is itself a metadata fail: material at any delta, so the crush is too


def _leg_status(venue: Venue, leg: Leg, session: str, rows: list[dict[str, Any]]) -> LegStatus:
    name = f"{leg.role} {leg.contract}"
    newest: dict[tuple[str, str], dict[str, Any]] = {}
    for row in rows:
        for stratum, series in venue.leg_records[leg.role]:
            if row["stratum"] == stratum and (series is None or row["series"] == series) \
                    and row["contract_or_window"] == leg.contract:
                key = (row["stratum"], row["series"])
                if key not in newest or row["verified_at"] > newest[key]["verified_at"]:
                    newest[key] = row
    if not newest:
        sources = " or ".join(f"stratum {s}" for s, _ in venue.leg_records[leg.role])
        return LegStatus(False, f"{name}: no record of its own for this edition ({sources})", None)
    said, verified, problem = [], True, None
    for (stratum, _), row in sorted(newest.items()):
        if _shown_number(row["displayed_value"]) != leg.value:
            verified = False
            said.append(f"stratum {stratum} read {row['displayed_value']!r}, the crush reads {leg.text}")
            continue
        if not row["observation_date"]:
            # A record that dates nothing cannot say the leg printed on the crush's session.
            verified = False
            said.append(f"stratum {stratum} {row['result']}, but its record states no session")
            continue
        if row["observation_date"] != session:
            problem = (f"leg {name}: its own stratum-{stratum} record dates it {row['observation_date']}, "
                       f"the crush says {session}")
        elif row["result"] == "metadata fail":
            problem = f"leg {name}: its own stratum-{stratum} record is a metadata fail ({row['explanation']})"
        verified = verified and row["result"] == "pass"
        said.append(f"stratum {stratum} {row['result']}")
    return LegStatus(verified, f"{name}: {', '.join(said)}", problem)


# --- grading ----------------------------------------------------------------------

def _identity_problems(venue: Venue, block: Block) -> list[str]:
    problems = []
    if block.as_of != block.observed:
        problems.append(f"wrong session: the margin is dated {block.as_of}, but the caption says every leg was "
                        f"observed {block.observed} (invariant 8)")
    months: dict[str, Month] = {}
    for role in ROLES:
        leg = block.legs[role]
        try:
            product, month = venue.contract(leg.contract)
        except (ValueError, KeyError) as exc:
            problems.append(f"wrong contract: {exc}")
            continue
        if product != role:
            problems.append(f"wrong contract: the {role} leg names {leg.contract}, a {product} contract")
        shown = _month(leg.month_text)
        if shown != month:
            problems.append(f"wrong month: {leg.contract} is {_say_month(month)}, but the leg prints "
                            f"{leg.month_text}")
        months[role] = month
        if leg.yield_value is not None and leg.yield_decimals is not None:
            half = 0.5 * 10 ** -leg.yield_decimals
            if abs(leg.yield_value - YIELDS[role]) > half + 1e-12:
                problems.append(f"wrong yield: the {role} leg shows {leg.yield_text} MT/MT; the board crush "
                                f"definition is {YIELDS[role]:.6f} ({YIELD_SOURCE})")
    if split := _SPLIT_PERIOD.match(block.period):
        claimed = {"bean": _month(split.group(1)), "oil": _month(split.group(2)), "meal": _month(split.group(2))}
    elif one := _ONE_PERIOD.match(block.period):
        claimed = dict.fromkeys(ROLES, _month(one.group(1)))
    else:
        raise page.PageReadError(f"the crush period {block.period!r} is neither '<month> beans / <month> "
                                 "products' nor '<month> crush'")
    for role, month in months.items():
        if claimed[role] != month:
            problems.append(f"wrong month: the period reads {block.period!r}, but the {role} leg is "
                            f"{block.legs[role].contract} ({_say_month(month)})")
    return problems


@dataclass
class _Context:
    tolerances: tolerances.Tolerances
    block: dict[str, Any]
    verifier: str
    verified_at: str
    ledger_edition: str | None


def _base(ctx: _Context, venue: Venue, *, page_sha256: str | None, site_edition: str | None,
          **fields: Any) -> record.Record:
    defaults: dict[str, Any] = {
        "ledger_edition": ctx.ledger_edition, "site_edition": site_edition, "page": venue.page,
        "page_sha256": page_sha256, "stratum": STRATUM, "series": venue.series, "displayed_value": None,
        "displayed_unit": None, "observation_date": None, "contract_or_window": None, "fx_date": None,
        "event_class": "ordinary", "tier": ctx.block["tier"], "kind": KIND, "source_identity": SOURCE_IDENTITY,
        "source_url": None, "source_vintage": SOURCE_VINTAGE, "transport": TRANSPORT, "source_value": None,
        "source_unit": None, "conversion": None, "delta_native": None, "delta_usd_mt": None, "tolerance": None,
        "threshold": None, "band": None, "tolerance_version": ctx.tolerances.stamp, "result": "not checked",
        "material": None, "disposition": None, "explanation": None, "owner": None, "issue": None,
        "verifier": ctx.verifier, "verified_at": ctx.verified_at, "publisher": None, "cause": None,
    }
    defaults.update(fields)
    return record.Record(**defaults)


def _grade(ctx: _Context, venue: Venue, edition: Path, roots: Sequence[Path]) -> record.Record:
    path = edition / venue.page
    if not path.is_file():
        return _base(ctx, venue, page_sha256=None, site_edition=None, cause="page unreadable",
                     explanation=f"the edition has no {venue.page}")
    html = path.read_bytes()
    sha = hashlib.sha256(html).hexdigest()

    def say(site_edition: str | None = None, **fields: Any) -> record.Record:
        return _base(ctx, venue, page_sha256=sha, site_edition=site_edition, **fields)

    try:
        soup = BeautifulSoup(html.decode("utf-8"), "html.parser")
        site_edition = page.site_edition(soup)
    except (page.PageReadError, UnicodeDecodeError) as exc:
        return say(cause="page unreadable", explanation=f"page could not be read: {exc}")
    section = soup.select_one("section#block-crush")
    if section is None:
        return say(site_edition, cause="page unreadable",
                   explanation="page unreadable: the page has no block-crush section")
    # The block's own empty state (verify/page.py, #792); the cash panel's nested one never withholds the crush.
    try:
        empty = page.own_empty_state(section)
    except page.PageReadError as exc:
        return say(site_edition, cause="page unreadable", explanation=f"page unreadable: {exc}")
    if empty is not None:
        return say(site_edition, result="nothing to verify", explanation=empty.explanation)
    try:
        block = read_block(section)
        problems = _identity_problems(venue, block)
    except page.PageReadError as exc:
        return say(site_edition, cause="page unreadable", explanation=f"page unreadable: {exc}")

    legs = block.legs
    recomputed = legs["oil"].value * YIELDS["oil"] + legs["meal"].value * YIELDS["meal"] - legs["bean"].value
    delta = block.margin - recomputed
    yield_places = max(legs[r].yield_decimals or 0 for r in ("oil", "meal"))
    yield_term = 0.5 * 10 ** -yield_places * (legs["oil"].value + legs["meal"].value)
    weights = {"bean": 1.0, **YIELDS}
    leg_term = sum(0.5 * 10 ** -legs[r].decimals * weights[r] for r in ROLES)
    margin_term = 0.5 * 10 ** -block.margin_decimals
    allowance = yield_term + leg_term + margin_term
    # Stratum 7's threshold is one number for every derived number (owner
    # #477 Q1, bean-scale); the file's API keys it by product, so ask as beans.
    threshold = ctx.tolerances.threshold_usd_mt(ctx.block, "bean")
    grade = grade_exact(delta, allowance, [Impact(venue.series, delta, threshold)])

    rows = records_of(roots, venue.page, sha)
    statuses = [_leg_status(venue, legs[r], block.observed, rows) for r in ROLES]
    problems += [s.metadata_problem for s in statuses if s.metadata_problem]
    leg_words = "; ".join(s.words for s in statuses)

    fields: dict[str, Any] = {
        "displayed_value": block.margin_text, "displayed_unit": "USD/MT", "observation_date": block.as_of,
        "contract_or_window": " / ".join(legs[r].contract for r in ROLES), "fx_date": block.fx_date,
        "source_value": round(recomputed, 6), "source_unit": "USD/MT",
        "conversion": (f"oil {legs['oil'].text} × 11/60 + meal {legs['meal'].text} × 44/60 − bean "
                       f"{legs['bean'].text} = {recomputed:.4f} USD/MT ({YIELD_SOURCE}; the page shows the "
                       f"yields as {legs['oil'].yield_text} and {legs['meal'].yield_text})"),
        "delta_native": round(delta, 6), "delta_usd_mt": round(delta, 6),
        "tolerance": (f"±{allowance:.4f} USD/MT, the displayed rounding propagated: yields shown at "
                      f"{yield_places} dp, ±{0.5 * 10 ** -yield_places:g} × (oil + meal) = {yield_term:.4f}; "
                      f"legs ±half a unit at their places × (1 bean, 11/60 oil, 44/60 meal) = {leg_term:.4f}; "
                      f"margin ±{margin_term:g}"),
        "threshold": threshold,
    }
    if problems:
        return say(site_edition, **fields, result="metadata fail", material=True, disposition="unexplained",
                   explanation="; ".join(problems) + f". Legs: {leg_words}")
    if grade.result != "pass":
        return say(site_edition, **fields, result="discrepancy", material=grade.material,
                   disposition="unexplained",
                   explanation=(f"the displayed margin is {delta:+.4f} USD/MT off the legs' recompute, outside "
                                f"the propagated rounding; {'above' if grade.material else 'within'} the economic "
                                f"threshold. Legs: {leg_words}"))
    if all(s.verified for s in statuses):
        return say(site_edition, **fields, result="pass", material=False,
                   explanation=f"recompute inside the propagated rounding, and every leg verified: {leg_words}")
    return say(site_edition, **fields, result=record.RECOMPUTED, material=False,
               explanation=f"recompute inside the propagated rounding, but not every leg verified: {leg_words}")


def check(
    edition: Path,
    *,
    records: Sequence[Path],
    tolerances_path: Path,
    now: datetime,
    ledger_edition: str | None = None,
    venues: Sequence[Venue] = VENUES,
) -> list[record.Record]:
    """One stratum-7 record per crush block, graded against the leg records under ``records``."""
    try:
        tol = tolerances.load(tolerances_path)
        block = tol.stratum(STRATUM)
        tol.threshold_usd_mt(block, "bean")
    except (OSError, tolerances.ToleranceFileError) as exc:
        raise SetupError(f"tolerance file: {exc}") from exc
    if block["kind"] != KIND:
        raise SetupError(f"tolerance file grades stratum {STRATUM} as {block['kind']!r}; this check recomputes")
    try:
        verifier = identity.verifier_identity(SCRIPT)
    except identity.IdentityError as exc:
        raise SetupError(str(exc)) from exc
    ctx = _Context(
        tolerances=tol, block=block, verifier=verifier, ledger_edition=ledger_edition,
        verified_at=now.astimezone(timezone.utc).isoformat(timespec="seconds").replace("+00:00", "Z"),
    )
    return [_grade(ctx, venue, edition, records) for venue in venues]
