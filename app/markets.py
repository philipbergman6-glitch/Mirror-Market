"""Market registry — the typed view of ``config.MARKETS`` plus the tier rule.

M8 #150 put the registry *data* in ``config.py`` (every other cross-layer
catalog lives there, and a second config home invites two answers to "where is
this configured"). This module is the registry *behaviour*: it validates those
descriptors, hands them out as frozen dataclasses, derives every market URL,
and computes each market's tier from what the DB actually holds today.

The tier lives here rather than in ``config.py`` for one concrete reason: it
reads the database, and ``config`` is imported *by* ``pipeline`` — a DB probe
in config would invert that dependency.

The tier rule (M1 #143):

    page   daily local price leg AND >=3 of {ledger, crush, basis, weather}
    brief  a daily leg with less than that, OR no daily leg with >=2 blocks
    stub   no daily leg and fewer than 2 blocks

"Present" is never "the descriptor names a source" — it is "that source has an
observation inside its own recency budget". A market whose scraper has been
dark for a fortnight is not a page just because ``config.py`` says it has a
price table (M1 constraint 3). The ledger is not probed separately: it is
daily-only (M10 #151), so it is present exactly when a daily leg is.

The URL is derived from the slug and is stable across tier changes (M8
constraint 3) — a brief is different *contents* at the same address, never a
404 because a scraper broke.
"""

from __future__ import annotations

import logging
import os
import sqlite3
from dataclasses import dataclass, field
from datetime import date, datetime, timezone
from typing import Any

import config
from analysis.futures.crush import MonthTable
from analysis.futures.domain import UnknownContract, spec_for
from analysis.origins.crush import CONTRACT_BASIS_BY_DESCRIPTOR
from analysis.origins.domain import ShipmentWindow
from analysis.origins.sources import parse_ams_slot, parse_magyp_window
from analysis.spreads import CRUSH_MEAL_YIELD_MT, CRUSH_OIL_YIELD_MT
from analysis.thin_day import ThinDayRule, rule_from_spec
from app.contract_roll import NAMED_RECORDS, record_reads
from pipeline import reliability
from pipeline.connection import get_connection, managed_connection
from pipeline.units import home_per_mt_to_usd_mt, native_label, to_metric_tons
from pricing.semantics import (  # noqa: F401 — re-exported for the site layer
    QUOTE_KIND_PRICE_TYPE,
    PriceType,
    is_settlement_proven_source,
    price_type_for_quote_kind,
    quote_kind_label,
)

log = logging.getLogger(__name__)

# Where a market page is written, relative to docs/. Slug-derived, never
# hand-written, and unchanged by the tier.
MARKET_URL_TEMPLATE = "markets/{slug}.html"

# The currency every price on the site displays in (all prices are USD/MT). A
# market already quoting it needs no FX pair; any other market without one
# must say why (`currency_absent_reason`, enforced at load).
SITE_NUMERAIRE = "USD"

TIER_PAGE = "page"
TIER_BRIEF = "brief"
TIER_STUB = "stub"

# The four blocks the tier rule counts, in M1's order. Crucially NOT all nine:
# FX, S&D, News and Players exist on every page regardless, so counting them
# would make every market a page.
SUPPORTING_BLOCKS = ("ledger", "crush", "basis", "weather")

# Recency budget for a source whose layer has no entry in
# LAYER_MAX_DATA_AGE_DAYS. Two calendar weeks — long enough to clear a holiday
# week on any venue, short enough that a dead scraper demotes the page within
# one sprint rather than never.
DEFAULT_MAX_AGE_DAYS = 14

#: Layers graded on another layer's budget, because the two are the same venue,
#: provider and cadence. ``forward_curve`` has carried its own equal budget in
#: ``LAYER_MAX_DATA_AGE_DAYS`` since A3 #300 (keyed to observation_date, the
#: session the legs were struck on, never the contract_month column); the
#: mapping stays so this site and ``analysis.futures.providers._CURVE_AGE_LAYER``
#: grade the curve on one number, and so the CBOT crush block never falls back
#: to the 14-day default on named contracts.
_AGE_BUDGET_LAYER = {"forward_curve": "prices"}

# Crush yield factors per MT of beans, by named set. The board set is imported
# from analysis/spreads.py rather than restated: M7 #149 established that one
# crush engine serves every market and only the yields, FX and the kind-label
# vary, so there must be exactly one numeric home for these.
CRUSH_YIELD_SETS = {
    "soy_board": {"oil": CRUSH_OIL_YIELD_MT, "meal": CRUSH_MEAL_YIELD_MT},
}

# Every quote kind this stack carries. M3 #145 constraint 4: these are
# genuinely different animals and collapsing them into one "price" label is the
# easiest way to make the product dishonest, so the set is closed and a typo
# fails the build rather than shipping an unlabelled leg.
#
# Derived from `pricing.semantics` rather than restated, so a kind cannot exist
# on the site without a decision about what sort of number it is:
#
#   board              CBOT/DCE via yfinance and akshare — a *delayed daily
#                      close*, not the exchange's settlement. Neither provider
#                      publishes settlements and neither claims to, so nothing
#                      on this site may call one a settlement.
#   board_last_traded  traded, but the last print of the session (SAFEX via
#                      Grain SA, MATIF)
#   board_mtm          the exchange's own daily mark-to-market, from the
#                      file the venue publishes (JSE MTM, Layer 18b)
#   physical           cash/spot assessment (CEPEA, mandi)
#   administered       official minimum export value (Argentina, Ley 21.453)
#   weekly_assessment  weekly physical assessment (EC Oilseeds Observatory)
#   weekly_ask         weekly processor ask range (AMS 3511, Layer 30)
#   exchange_reference an exchange's daily reference price, no session or
#                      settlement behind it (AFEX Nigeria, Layer 36)
QUOTE_KINDS = frozenset(QUOTE_KIND_PRICE_TYPE)
# The kinds quoted off an exchange board: a continuous futures series, read
# against its named-contract record (config.CONTINUOUS_FUTURES, app.contract_roll).
CONTINUOUS_BOARD_KINDS = frozenset({"board", "board_last_traded", "board_mtm"})

CADENCES = frozenset({"daily", "weekly", "monthly"})

# How the stored number relates to USD/MT. Closed like QUOTE_KINDS, and for the
# same reason: a block builder that guessed would silently publish a price out
# by a factor of 36.7 (cents/bu) or by the exchange rate. The registry states
# it, `Source.to_usd_mt` applies it, and nothing else in the site converts.
#
#   native_exchange  the CBOT/CME native unit for that key — cents/bu, cents/lb
#                    or USD/short ton, per pipeline.units.CONVERSION_FACTORS
#   usd_per_bushel   USD per bushel (AMS 3147 prints flat CIF bids in $/bu)
#   home_per_mt      the market's home currency per MT — needs the FX leg
#   usd_per_mt       already USD/MT — no conversion at all
#   tonnes           a volume, not a price; never converted, never dual-quoted
#   observation      a non-price reading (a temperature) the tier probe only
#                    ever asks the date of
UNITS = frozenset({
    "native_exchange",
    "usd_per_bushel",
    "home_per_mt",
    "usd_per_mt",
    "tonnes",
    "observation",
})

# Units that are a price and therefore have a USD/MT rendering.
PRICE_UNITS = frozenset({"native_exchange", "usd_per_bushel", "home_per_mt", "usd_per_mt"})
# Whether trade connects a basis's two legs (M19 #222). This is not decoration:
# `open` means cargoes move between the two markets, so the spread is bounded
# by freight, quality, duty and FX and a trader can work it. `policy_blocked`
# means no such route exists — India's mandi bean prints +66% over CBOT because
# GM imports are banned behind a tariff wall, and nothing closes it (it reached
# ~2x in 2021). The distinction is closed and load-validated for the same
# reason QUOTE_KINDS is: rendering a policy spread with the same treatment as
# the Paranaguá port bid invites a trade that cannot be taken, and a missing label is
# exactly the failure that would never be noticed in review.
ARBITRAGE_KINDS = frozenset({"open", "policy_blocked"})

# How a venue names the shipment window each of its rows is priced for, and
# how many stored columns that name spans (B30 #504). A source that prints
# several windows per session declares its scheme, and every surface then reads
# one named window rather than a mean across them: averaging MAGyP's Oct-26,
# Nov–Apr and May–Sep bands published 483.0, a price nobody quoted. The parsers
# are the origins page's own, so a window reads the same on every surface.
WINDOW_SCHEMES: dict[str, int] = {
    "ams_delivery": 1,   # AMS 3147 delivery slot — Current, Oct, Nov¹, Nov²
    "magyp_months": 2,   # MAGyP ship_from / ship_to, YYYY-MM bounds
}

# M12 #161 decision 3: two selection rules, not one, and each ledger states the
# one it was built under. The sentences live here rather than in the registry
# so eight pages cannot end up with eight paraphrases of the same rule; the
# registry declares only which rule applies.
LEDGER_RULE_STATEMENTS = {
    # B33 #516: never "offer" or "arbitrage" — the rows include administered
    # minimums, delivered bids and assessments, and no price type here is a
    # firm offer (pricing.semantics). The Kind column names what each row is.
    "origin": (
        "Origin page — the same good priced at other origins. Each row is a "
        "dated price reference on its own delivery term and shipment window, "
        "and its Kind says what sort of price it is; a spread compares two rows "
        "only as far as those rows say, and is a price difference, not a trade."
    ),
    "destination": (
        "Destination page — what landed supply costs from the origins this "
        "market actually buys from. Not every origin: only the ones connected "
        "to this market by trade."
    ),
}

# Which descriptor sub-blocks a ledger leg may point at. `flows` is tonnage and
# `crush` is a derived margin — neither is a price a row can dual-quote.
LEDGER_LEG_BLOCKS = frozenset({"price", "basis"})


# ---------------------------------------------------------------------------
# Descriptor types
# ---------------------------------------------------------------------------
@dataclass(frozen=True)
class Source:
    """A pointer at rows in the DB — table, date column, key column, keys.

    Deliberately generic: the tier probe asks every source the same question
    ("what is your newest observation?"), so a new market needs a registry
    entry and no new probe code.
    """

    layer: str
    table: str
    date_column: str
    key_column: str
    keys: tuple[str, ...]
    value_column: str
    unit: str
    cadence: str = "daily"
    quote_kind: str | None = None
    headline_key: str | None = None
    reference: str | None = None
    label: str | None = None
    # Per-key annotations for block 01 (M13a #249) — a key string like
    # "DCE Soybean No.1" is precise but not self-explanatory, and the two DCE
    # beans are different animals (food vs crush). Validated against `keys`
    # at load; keys without one render bare. A tuple of pairs, not a dict:
    # Source is a cache key (SiteContext.cached) and must stay hashable.
    key_labels: tuple[tuple[str, str], ...] = ()

    def key_label(self, key: str) -> str | None:
        return dict(self.key_labels).get(key)
    # Basis sources only. See ARBITRAGE_KINDS; `caveat` is mandatory when the
    # arbitrage is blocked and rides onto the block with the number.
    arbitrage: str | None = None
    caveat: str | None = None
    # B30 #504: set where the venue prints several shipment windows per
    # session. Both or neither — `_source` refuses half a declaration.
    window_scheme: str | None = None
    window_columns: tuple[str, ...] = ()
    # #512: set where each window is quoted over a named contract of the
    # reference board, stored as a month number with no year — the low and
    # high leg's columns, in that order. Basis-only, windowed-only, both or
    # neither; `_source` refuses anything less.
    contract_board: str | None = None
    contract_columns: tuple[str, ...] = ()
    # #706: set where every row names the listed contract it is the price of
    # (the JSE MTM headline month). A move, a signal or a ledger change never
    # crosses a change in it: across a roll it is a calendar spread, withheld
    # with the roll named — B39 #540's loading-month rule, for a named month.
    contract_column: str | None = None
    # #621: a column the fetcher sets to 1 on a row read while the publisher
    # was still filling that day (MSAMB gains APMC lots through all of D+1).
    # Every read skips those rows, so the latest print is the last complete
    # day under its own date; the row stays stored. NULL proves nothing and
    # the row stays, as with a trade-proof column (`_proof_clause`).
    filling_column: str | None = None
    # #621 owner decision: why a filling day is not shown, in the publisher's
    # terms ("MSAMB fills through D+1"). Required with `filling_column`; the
    # ledger leg alone renders it.
    filling_reason: str | None = None
    # #370: the keys whose print is a median over a count of lots, and the
    # rule that labels a day with few of them. A tuple of (key, rule) pairs —
    # Source is a cache key and must stay hashable.
    thin_day: tuple[tuple[str, ThinDayRule], ...] = ()

    def thin_day_rule(self, key: str) -> ThinDayRule | None:
        return dict(self.thin_day).get(key)

    def parse_window(self, raw: tuple, session: date) -> ShipmentWindow | None:
        """One stored row's shipment window, or None where it is unreadable."""
        if self.window_scheme == "ams_delivery":
            return parse_ams_slot(raw[0], session)
        if self.window_scheme == "magyp_months":
            return parse_magyp_window(raw[0], raw[1])
        raise ValueError(f"{self.table} declares no shipment-window scheme")

    @property
    def max_age_days(self) -> int:
        """The layer's own recency budget — the same one the pipeline grades on."""
        layer = _AGE_BUDGET_LAYER.get(self.layer, self.layer)
        return config.LAYER_MAX_DATA_AGE_DAYS.get(layer, DEFAULT_MAX_AGE_DAYS)

    @property
    def is_price(self) -> bool:
        return self.unit in PRICE_UNITS

    @property
    def price_type(self) -> PriceType | None:
        """What sort of number this source publishes.

        ``None`` only where there is no price at all (a tonnage, a temperature).
        Every price leg has one, because `load_markets` refuses a price leg with
        no `quote_kind` and every `quote_kind` is classified.
        """
        if self.quote_kind is None:
            return None
        return price_type_for_quote_kind(self.quote_kind)

    @property
    def kind_label(self) -> str | None:
        """The chip a page shows. Names the animal, not just the venue."""
        return None if self.quote_kind is None else quote_kind_label(self.quote_kind)

    @property
    def price_caveat(self) -> str | None:
        """What a reader is owed beside this number."""
        price_type = self.price_type
        return None if price_type is None else price_type.caveat

    def quote_unit(self, key: str, home_currency: str) -> str:
        """What the venue's own number is quoted in — never inferred from the table.

        A price is only a price with its unit, and one table can hold three:
        CBOT's `prices` rows are cents/bu, cents/lb and USD/short ton at once.
        The registry states the unit; this turns it into a label and nothing
        here guesses. Note that a `usd_per_mt` venue quotes in USD whatever its
        market's home currency is (Argentina's FOB, the EC workbook) — #230.
        """
        if self.unit == "home_per_mt":
            return f"{home_currency}/MT"
        if self.unit == "usd_per_mt":
            return "USD/MT"
        if self.unit == "usd_per_bushel":
            return "USD/bu"
        if self.unit == "native_exchange":
            return native_label(key) or "native"
        return ""

    @property
    def has_native_quote(self) -> bool:
        """Whether the venue's own number is a *second* view of the USD/MT one.

        False when the venue publishes USD/MT itself: there is one observation
        in one unit, and printing it twice under two labels states a number
        that was never observed (#230 — Argentina's USD FOB read as ARS, wrong
        by three orders of magnitude). This is the rule the ledger already
        applies (`_ledger_row`'s `has_home_quote`); it lives here so the price
        block and the ledger cannot answer it differently.
        """
        return self.unit != "usd_per_mt"

    def to_usd_mt(self, value: float | None, key: str, fx: float | None) -> float | None:
        """Convert one stored number to USD/MT, or None when it cannot be.

        The single conversion site for the whole site. ``fx`` is USD per unit
        of home currency (the ``<CCY>/USD`` series' own convention — the stack
        multiplies, see analysis.soy_analytics._latest_aligned_usd) and is only
        consulted for ``home_per_mt``; passing it elsewhere is ignored rather
        than silently double-converting.
        """
        if value is None:
            return None
        if self.unit == "usd_per_mt":
            return float(value)
        if self.unit == "native_exchange":
            return to_metric_tons(float(value), key)
        if self.unit == "usd_per_bushel":
            # $/bu -> cents/bu, then the same bushels-per-MT factor the rest of
            # the stack uses, so there is one table of grain densities.
            return to_metric_tons(float(value) * 100.0, key)
        if self.unit == "home_per_mt":
            if not fx:
                return None
            return home_per_mt_to_usd_mt(value, fx)
        return None  # tonnes / observation — no USD/MT rendering exists


@dataclass(frozen=True)
class Crush:
    """Crush legs for one market. ``kind`` is rendered on the block, always.

    ``contracts`` says what the legs structurally *are* — a named delivery
    month, a continuous main-contract series, a physical assessment or an
    administered value. Required, never defaulted: the CBOT block was three
    provider front-month series rendered in the same shape as a contract you
    could place an order in, and no field on the descriptor said otherwise.
    """

    kind: str
    contracts: str
    yield_set: str
    table: str
    date_column: str
    key_column: str
    legs: dict[str, str]
    value_column: str
    unit: str
    provisional: bool = False
    #: Set where the table stores a delivery month per row (B29 #503): the
    #: margin is struck on one month by ``analysis.futures.crush``, never on
    #: whichever contract each leg's continuous series happened to hold.
    months: MonthTable | None = None
    #: #507: set where the table prints several shipment bands per session
    #: (MAGyP). The legs are then struck on one band all three share
    #: (``analysis.origins.crush.shared_crush_band``), never on each leg's
    #: mean across its own bands. Both or neither, as on ``Source``.
    window_scheme: str | None = None
    window_columns: tuple[str, ...] = ()

    @property
    def yields(self) -> dict[str, float]:
        return CRUSH_YIELD_SETS[self.yield_set]

    def as_source(self) -> Source:
        return Source(
            layer=_LAYER_BY_TABLE.get(self.table, self.table),
            table=self.table,
            date_column=self.date_column,
            key_column=self.key_column,
            keys=tuple(self.legs.values()),
            value_column=self.value_column,
            unit=self.unit,
            window_scheme=self.window_scheme,
            window_columns=self.window_columns,
        )


@dataclass(frozen=True)
class LedgerLeg:
    """One row of a propagation ledger (M12 #161).

    A leg is *not* a market. ``us_gulf:cif`` is the AMS CIF NOLA bid living on
    the CBOT market's ``basis`` descriptor and has no market key of its own, so
    the registry now carries two id spaces and this type is the bridge between
    them: it resolves a leg id to the owning market plus the one key inside
    that market's descriptor the row reads.

    Nothing about the *data* is restated here — table, date column, unit, FX
    pair and home currency all come from ``source`` and ``market``, which are
    the owner's own descriptor. A leg says only what the owner cannot: which
    key it is, what to call it, and how its print is proved.
    """

    leg_id: str
    market: Market
    block: str
    key: str
    label: str
    trade_proof_column: str | None
    expected_gap_days: int
    # The places that price this leg (``config.LEG_PLACES``, spec §4.3) — the
    # one route by which a hazard flag reaches a row. Builders read this, never
    # the config dict. Empty only with a ``LEG_PLACES_ABSENT_REASONS`` entry.
    place_ids: tuple[str, ...]

    @property
    def source(self) -> Source:
        return getattr(self.market, self.block)

    @property
    def href(self) -> str:
        """The leg's owning page — not always a page named after the leg.

        ``us_gulf:cif`` lands on the CBOT page, which is where the AMS bid is
        already explained (M12 decision 1).
        """
        return self.market.url


@dataclass(frozen=True)
class Ledger:
    """One market page's ledger: the pinned own leg plus its counterparts."""

    rule: str
    note: str
    legs: tuple[LedgerLeg, ...]
    reference_leg_ids: frozenset[str] = frozenset()

    @property
    def own(self) -> LedgerLeg:
        return self.legs[0]

    @property
    def counterparts(self) -> tuple[LedgerLeg, ...]:
        return self.legs[1:]

    @property
    def rule_statement(self) -> str:
        return LEDGER_RULE_STATEMENTS[self.rule]


@dataclass(frozen=True)
class Region:
    """Countries one market's room speaks for on the globe (``config.MARKETS[slug]["region"]``)."""

    code: str
    name: str
    home: str
    members: tuple[str, ...]


@dataclass(frozen=True)
class Market:
    """One market. The parameter every block builder takes (M8 constraint 1)."""

    slug: str
    name: str
    venue: str
    home_currency: str
    currency_pair: str | None
    price: Source | None
    crush: Crush | None
    basis: Source | None
    flows: Source | None
    weather_regions: tuple[str, ...]
    # region name → why this pin is on this page ("import origin", "rapeseed,
    # not soy", …). M14 #207: the role is a registry label, never a code path,
    # and it is what stops a rapeseed pin reading as a soy pin on the EU page.
    weather_roles: dict[str, str]
    psd_country: str | None
    players_country: str | None
    # Layers 27/28. A line inside block 06, not a block of its own: the nine
    # block ids are the contract, and only two of eight markets have a river
    # that prices their freight — a tenth block would be a permanent
    # unfillable blank on the other six. Empty is the ordinary case and needs
    # no absent reason for that reason; a *configured* gauge with no rows
    # still says so, which is the distinction M1 constraint 2 is about.
    river_gauges: tuple[str, ...] = ()
    # Layer 31 (#351). A key into config.CUSTOMS_EXPORTS — monthly customs
    # export flows rendered inside block 07. None is the ordinary case: only
    # an origin whose customs agency publishes open, CI-reachable monthly data
    # has one, so no absent reason is owed for its absence.
    customs_exports: str | None = None
    # Layer 38 (#707). A key into config.PORT_FLOWS — weekly shipments and
    # line-up by port, rendered in block 07 beside the customs exports. None
    # is the ordinary case, for the same reason as customs_exports.
    port_flows: str | None = None
    absent_reasons: dict[str, str] = field(default_factory=dict)
    # Wired in a second pass by `load_markets()` — a leg names another market,
    # so every market has to exist before any ledger can be resolved.
    ledger: Ledger | None = None
    # A ledger-less market's own daily leg, for the headline ledger only
    # (Layer 36, 2026-11-05): a one-leg ledger is a price block, not a ledger,
    # but the headline's rows are markets — a level and its move, no spread —
    # so a market with a daily leg and no counterpart set still prints there.
    # Declared as a leg id in config.MARKETS[slug]["headline_leg"], resolved
    # in the ledger pass; None means the headline row is a placeholder.
    headline_leg_id: str | None = None
    headline_leg: LedgerLeg | None = None
    region: Region | None = None

    @property
    def room_code(self) -> str:
        """The globe room this market's page links back to (``index.html#country=…``): its region, else its country."""
        return self.region.code if self.region else self.map_country

    @property
    def map_country(self) -> str:
        """ISO2 the globe pins this market to: the region's home, else its players' country."""
        country = self.region.home if self.region else self.players_country
        if not country:  # _market refuses this at load; a hand-built Market can still get here
            raise ValueError(f"market {self.slug!r} names no country to pin on the map")
        return country

    @property
    def url(self) -> str:
        return MARKET_URL_TEMPLATE.format(slug=self.slug)

    @property
    def quote_unit(self) -> str | None:
        """What this market's venue publishes its headline price in.

        The footer's disclosure. ``None`` when there is no price leg to
        describe — a stub has no quote unit, and saying it "quotes in ARS"
        would be an assertion about nothing (#230).
        """
        if self.price is None:
            return None
        key = self.price.headline_key or (self.price.keys[0] if self.price.keys else "")
        return self.price.quote_unit(key, self.home_currency) or None

    def absent_reason(self, block: str) -> str:
        """Why ``block`` has no source at all — never an empty string.

        M1 constraint 2 distinguishes "no source exists" from "our ingest is
        broken". This answers the first; the tier probe answers the second.
        """
        return self.absent_reasons.get(block, f"no {block} source is configured for {self.name}")


# Which freshness layer owns a table, for sources that reuse another layer's
# table (the crush legs point at the price table).
_LAYER_BY_TABLE = {
    "prices": "prices",
    "dce_futures": "dce",
    "dce_contract_bars": "dce",
    "argentina_fob": "magyp_fob",
    "brazil_spot_prices": "cepea",
    "india_domestic_prices": "india_domestic",
    "safex_prices": "safex",
    "jse_mtm_prices": "jse_mtm",
    "gulf_bids": "gulf_bids",
    "sagis_deliveries": "sagis",
}

# Tables a block reads beyond its own descriptor's, each with the layer that
# writes it. FX: every price, basis and crush builder converts through
# `SiteContext.fx_on(market.currency_pair, …)`. Named closes: Layer 11b, read
# through `analysis.futures.providers.close_history` wherever a leg strikes
# over a named CBOT contract's own close (#512, #352).
_FX_READS = {"currencies": "currencies"}
_NAMED_CLOSE_READS = {"contract_bars": "contract_bars"}


def block_reads(market: Market, block: str, markets: dict[str, Market]) -> dict[str, str]:
    """``{table: the layer that writes it}`` for every table ``block`` reads.

    Read off the descriptor by fixed rules that mirror the builders — the
    market's currency pair adds FX, a named-contract board or a cash leg adds
    Layer 11b, a front-month basis adds the reference board's price read — so
    the availability basket can be checked against them (B37 #534). The rules
    are held to the builders by tests that run each basket-grade block under
    a SQLite read recorder. Raises where the market has no source for the block.
    """
    fx = _FX_READS if market.currency_pair else {}
    if block == "currency":
        if not market.currency_pair:
            raise ValueError(f"{market.slug} has no currency pair")
        return dict(_FX_READS)
    if block == "price":
        if market.price is None:
            raise ValueError(f"{market.slug} has no price source")
        # #737/#738: a continuous futures leg's moves and chips are read against
        # its named-contract record (app.contract_roll).
        named = record_reads(market.price.table) if market.price.table in NAMED_RECORDS else {}
        return {market.price.table: market.price.layer, **fx, **named}
    if block == "basis":
        if market.basis is None:
            raise ValueError(f"{market.slug} has no basis source")
        if market.basis.contract_board is not None:
            board = _NAMED_CLOSE_READS
        elif market.basis.reference is None:
            raise ValueError(f"{market.slug} basis names no reference board")
        else:
            board = block_reads(markets[market.basis.reference], "price", markets)
        return {market.basis.table: market.basis.layer, **fx, **board}
    if block == "crush":
        if market.crush is None:
            raise ValueError(f"{market.slug} has no crush source")
        source = market.crush.as_source()
        reads = {source.table: source.layer, **fx}
        cash = config.CRUSH_CASH_LEGS.get(market.slug)
        if cash is not None:
            reads.update({cash["table"]: cash["layer"], **_NAMED_CLOSE_READS})
        return reads
    raise KeyError(f"block_reads derives no reads for block {block!r}")


# ---------------------------------------------------------------------------
# Loading and validation
# ---------------------------------------------------------------------------
def _source(raw: dict, *, slug: str, block: str) -> Source:
    missing = {"layer", "table", "date_column", "key_column", "keys", "value_column", "unit"} - raw.keys()
    if missing:
        raise ValueError(f"market {slug!r} {block} source missing key(s): {sorted(missing)}")
    keys = tuple(raw["keys"])
    if not keys:
        raise ValueError(f"market {slug!r} {block} source declares no keys")
    cadence = raw.get("cadence", "daily")
    if cadence not in CADENCES:
        raise ValueError(f"market {slug!r} {block} cadence {cadence!r} not in {sorted(CADENCES)}")
    quote_kind = raw.get("quote_kind")
    if quote_kind is not None and quote_kind not in QUOTE_KINDS:
        raise ValueError(
            f"market {slug!r} {block} quote_kind {quote_kind!r} not in {sorted(QUOTE_KINDS)}"
        )
    # Required on EVERY price leg, and enforced here rather than per consumer.
    # It was optional while block 01 was the only reader — one number, one
    # kind, stamped in the block header — so the basis legs shipped without
    # one; the ledger (M12 #161) then put those same descriptors in a shared
    # USD/MT column and had to demand it again in `_ledger_leg`, and block 04
    # prints its local leg beside the CBOT board with the same exposure. The
    # general shape: a descriptor reused by a second consumer may be missing
    # labels the first never needed, so the label belongs to the descriptor.
    # Volumes and observations have no kind and must not invent one.
    if quote_kind is None and raw["unit"] in PRICE_UNITS:
        raise ValueError(
            f"market {slug!r} {block} is a price leg (unit {raw['unit']!r}) and declares no "
            "quote_kind — a delayed board close, a physical bid and an administered "
            "minimum are different animals and every surface that renders one must be "
            "able to say which (M3 #145 constraint 4)"
        )
    # #737/#738: a source quoted off an exchange board is a continuous futures
    # series, and every move on one is read against its named-contract record
    # (app.contract_roll). A board table with no record would render a roll's
    # calendar-spread step as a market move (invariant 8), so it fails here.
    if quote_kind in CONTINUOUS_BOARD_KINDS and raw["table"] not in NAMED_RECORDS:
        raise ValueError(
            f"market {slug!r} {block} is quoted off an exchange board ({quote_kind!r}) on table "
            f"{raw['table']!r}, which declares no named-contract record in config.CONTINUOUS_FUTURES "
            f"(it holds {sorted(NAMED_RECORDS)}) — a roll on it could not be told from a move"
        )
    headline = raw.get("headline_key")
    if headline is not None and headline not in keys:
        raise ValueError(f"market {slug!r} {block} headline_key {headline!r} is not one of its keys")
    key_labels = dict(raw.get("key_labels") or {})
    unknown = set(key_labels) - set(keys)
    if unknown:
        raise ValueError(
            f"market {slug!r} {block} key_labels name keys that are not the source's: "
            f"{sorted(unknown)} — a mislabelled key would render an unlabelled row, silently"
        )
    if raw["unit"] not in UNITS:
        raise ValueError(f"market {slug!r} {block} unit {raw['unit']!r} not in {sorted(UNITS)}")
    arbitrage = raw.get("arbitrage")
    caveat = raw.get("caveat")
    if block == "basis":
        # Required, not defaulted: an omitted field would silently mean "open",
        # which is the reading that ships a policy spread as a workable basis.
        if arbitrage not in ARBITRAGE_KINDS:
            raise ValueError(
                f"market {slug!r} basis must declare arbitrage in {sorted(ARBITRAGE_KINDS)}, "
                f"got {arbitrage!r} — see ARBITRAGE_KINDS (M19 #222)"
            )
        if arbitrage == "policy_blocked" and not (caveat or "").strip():
            raise ValueError(
                f"market {slug!r} basis is arbitrage={arbitrage!r} and must carry a caveat "
                "saying why the spread cannot be worked (M19 #222)"
            )
    elif arbitrage is not None:
        raise ValueError(f"market {slug!r} {block} source declares arbitrage — basis-only")
    window_scheme, window_columns = _window_declaration(raw, slug=slug, block=block)
    contract_board = raw.get("contract_board")
    contract_columns = tuple(raw.get("contract_columns") or ())
    if contract_board is not None or contract_columns:
        if block != "basis":
            raise ValueError(f"market {slug!r} {block} source declares a contract board — basis-only")
        if contract_board is None or not contract_columns:
            raise ValueError(
                f"market {slug!r} basis contract_board and contract_columns are both or neither "
                "— a contract with no columns, or columns with no board, names no contract"
            )
        if len(contract_columns) != 2:
            raise ValueError(
                f"market {slug!r} basis contract_columns must name the low and high leg's "
                f"month columns, got {contract_columns!r} (#196: a range can span two contracts)"
            )
        if window_scheme is None:
            raise ValueError(
                f"market {slug!r} basis declares a contract board without a window_scheme — "
                "the contract is per shipment window, so the window must be named first"
            )
        try:
            spec_for(contract_board)
        except UnknownContract as exc:
            raise ValueError(
                f"market {slug!r} basis contract_board {contract_board!r} is not a known "
                f"contract spec ({exc})"
            ) from exc
    return Source(
        layer=raw["layer"],
        table=raw["table"],
        date_column=raw["date_column"],
        key_column=raw["key_column"],
        keys=keys,
        value_column=raw["value_column"],
        unit=raw["unit"],
        cadence=cadence,
        quote_kind=quote_kind,
        headline_key=headline,
        reference=raw.get("reference"),
        label=raw.get("label"),
        key_labels=tuple(sorted(key_labels.items())),
        arbitrage=arbitrage,
        caveat=caveat,
        window_scheme=window_scheme,
        window_columns=window_columns,
        contract_board=contract_board,
        contract_columns=contract_columns,
        contract_column=raw.get("contract_column"),
        filling_column=raw.get("filling_column"),
        filling_reason=_filling_reason(raw, slug=slug, block=block),
        thin_day=_thin_day(raw, keys, slug=slug, block=block),
    )


def _filling_reason(raw: dict, *, slug: str, block: str) -> str | None:
    """#621: a source that hides filling days must say why, or the ledger leg
    would show an older day with no reason — a gap that reads as an outage."""
    column, reason = raw.get("filling_column"), raw.get("filling_reason")
    if column is None and reason is not None:
        raise ValueError(f"market {slug!r} {block} declares a filling_reason with no filling_column")
    if column is not None and not (reason or "").strip():
        raise ValueError(
            f"market {slug!r} {block} declares filling_column {column!r} and no filling_reason "
            "— the ledger leg must be able to say why its newest stored day is not shown (#621)"
        )
    return reason


def _thin_day(raw: dict, keys: tuple[str, ...], *, slug: str, block: str) -> tuple[tuple[str, ThinDayRule], ...]:
    """#370: one thin-day rule over the keys it names, each a key of this source."""
    spec = raw.get("thin_day")
    if spec is None:
        return ()
    rule_keys = tuple(spec.get("keys") or ())
    unknown = set(rule_keys) - set(keys)
    if not rule_keys or unknown:
        raise ValueError(
            f"market {slug!r} {block} thin_day must name keys of this source, got "
            f"{list(rule_keys)!r} (unknown: {sorted(unknown)})"
        )
    try:
        rule = rule_from_spec(spec)
    except ValueError as exc:
        raise ValueError(f"market {slug!r} {block} {exc}") from exc
    return tuple((key, rule) for key in rule_keys)


def _window_declaration(
    raw: dict, *, slug: str, block: str
) -> tuple[str | None, tuple[str, ...]]:
    """A descriptor's ``window_scheme``/``window_columns`` — both or neither."""
    window_scheme = raw.get("window_scheme")
    window_columns = tuple(raw.get("window_columns") or ())
    if window_scheme is not None or window_columns:
        arity = WINDOW_SCHEMES.get(window_scheme or "")
        if arity is None:
            raise ValueError(
                f"market {slug!r} {block} window_scheme {window_scheme!r} not in "
                f"{sorted(WINDOW_SCHEMES)}"
            )
        if len(window_columns) != arity:
            raise ValueError(
                f"market {slug!r} {block} window_scheme {window_scheme!r} reads {arity} "
                f"column(s), got window_columns {window_columns!r} — a source that prints "
                "several windows per session and declares none is read as their mean (#504)"
            )
    return window_scheme, window_columns


def _crush(raw: dict, *, slug: str) -> Crush:
    missing = {
        "kind", "contracts", "yield_set", "table", "date_column", "key_column", "legs",
        "value_column", "unit",
    } - raw.keys()
    if missing:
        raise ValueError(f"market {slug!r} crush missing key(s): {sorted(missing)}")
    if raw["unit"] not in PRICE_UNITS:
        raise ValueError(
            f"market {slug!r} crush unit {raw['unit']!r} is not a price unit "
            f"({sorted(PRICE_UNITS)}) — a margin cannot be built from a volume"
        )
    if raw["yield_set"] not in CRUSH_YIELD_SETS:
        raise ValueError(
            f"market {slug!r} crush yield_set {raw['yield_set']!r} "
            f"not in {sorted(CRUSH_YIELD_SETS)}"
        )
    legs = dict(raw["legs"])
    if set(legs) != {"bean", "oil", "meal"}:
        raise ValueError(f"market {slug!r} crush legs must be exactly bean/oil/meal, got {sorted(legs)}")
    if raw["contracts"] not in CONTRACT_BASIS_BY_DESCRIPTOR:
        raise ValueError(
            f"market {slug!r} crush contracts {raw['contracts']!r} not in "
            f"{sorted(CONTRACT_BASIS_BY_DESCRIPTOR)}"
        )
    window_scheme, window_columns = _window_declaration(raw, slug=slug, block="crush")
    return Crush(
        kind=raw["kind"],
        contracts=raw["contracts"],
        yield_set=raw["yield_set"],
        table=raw["table"],
        date_column=raw["date_column"],
        key_column=raw["key_column"],
        legs=legs,
        value_column=raw["value_column"],
        unit=raw["unit"],
        provisional=bool(raw.get("provisional", False)),
        months=MonthTable.from_descriptor(raw),
        window_scheme=window_scheme,
        window_columns=window_columns,
    )


def _weather_roles(slug: str, entries) -> dict[str, str]:
    """``[(region, role), …]`` → ``{region: role}``, or hard-fail.

    M14 #207 made every weather pin carry the reason it is on its page. A pin
    with no role is the failure this rejects at load: Dalian's Mato Grosso pin
    reads as a Chinese region and Europe's pins read as soy unless the label
    says otherwise, and a silently-empty label would render exactly that.
    """
    roles: dict[str, str] = {}
    for entry in entries:
        if not isinstance(entry, (tuple, list)) or len(entry) != 2:
            raise ValueError(
                f"market {slug!r} weather_regions entry {entry!r} is not a "
                "(region, role) pair — M14 #207 requires a role label on every pin"
            )
        region, role = entry
        if not role or not str(role).strip():
            raise ValueError(
                f"market {slug!r} weather region {region!r} has an empty role label"
            )
        if region in roles:
            raise ValueError(f"market {slug!r} names weather region {region!r} twice")
        roles[region] = role
    return roles


def _market(slug: str, raw: dict) -> Market:
    missing = {"name", "venue", "home_currency", "weather_regions"} - raw.keys()
    if missing:
        raise ValueError(f"market {slug!r} missing key(s): {sorted(missing)}")

    reasons: dict[str, str] = {}
    for block in ("price", "crush", "basis", "weather", "flows", "currency"):
        reason = raw.get(f"{block}_absent_reason")
        if reason:
            reasons[block] = reason

    # A block behind a publish gate (`"publish_gate": {"flag": <config name>,
    # "absent_reason": ...}`) is withdrawn when its flag is False: the
    # descriptor becomes None and the reason is what the page says. The gate
    # is a descriptor field, not a slug test, so a withdrawal is one config
    # edit and no builder learns a market's name (invariant 5).
    raw = dict(raw)
    for block in ("price", "crush", "basis", "flows"):
        gate = (raw.get(block) or {}).get("publish_gate") if isinstance(raw.get(block), dict) else None
        if gate is None:
            continue
        missing_gate = {"flag", "absent_reason"} - set(gate)
        if missing_gate:
            raise ValueError(
                f"market {slug!r} {block} publish_gate missing {sorted(missing_gate)}"
            )
        if not hasattr(config, gate["flag"]):
            raise ValueError(
                f"market {slug!r} {block} publish_gate names config.{gate['flag']}, which does not exist"
            )
        block_raw = {k: v for k, v in raw[block].items() if k != "publish_gate"}
        if getattr(config, gate["flag"]):
            raw[block] = block_raw
        else:
            raw[block] = None
            reasons[block] = gate["absent_reason"]

    # A block that is None must say why, or the page renders a blank where
    # M1 constraint 2 requires a reason. Caught at load, not at render.
    for block in ("price", "crush", "basis"):
        if raw.get(block) is None and block not in reasons:
            raise ValueError(
                f"market {slug!r} has no {block} source and no {block}_absent_reason — "
                "every empty state must name its reason (M1 #143 constraint 2)"
            )
    if not raw["weather_regions"] and "weather" not in reasons:
        raise ValueError(f"market {slug!r} has no weather_regions and no weather_absent_reason")
    # No pair is only self-explanatory for a market already in the numeraire;
    # anywhere else block 05 must say why there is no rate, rather than
    # calling the home currency the site's numeraire (#230 sibling).
    if (
        not raw.get("currency_pair")
        and raw["home_currency"] != SITE_NUMERAIRE
        and "currency" not in reasons
    ):
        raise ValueError(
            f"market {slug!r} quotes in {raw['home_currency']} with no currency_pair and no "
            f"currency_absent_reason — only a {SITE_NUMERAIRE} market needs no rate"
        )

    weather_roles = _weather_roles(slug, raw["weather_regions"])
    unknown = set(weather_roles) - set(config.GROWING_REGIONS)
    if unknown:
        raise ValueError(f"market {slug!r} names weather region(s) not in GROWING_REGIONS: {sorted(unknown)}")

    unknown_gauges = set(raw.get("river_gauges") or ()) - set(config.RIVER_GAUGES)
    if unknown_gauges:
        raise ValueError(
            f"market {slug!r} names river gauge(s) not in RIVER_GAUGES: {sorted(unknown_gauges)}"
        )
    customs = raw.get("customs_exports")
    if customs is not None and customs not in config.CUSTOMS_EXPORTS:
        raise ValueError(
            f"market {slug!r} customs_exports {customs!r} is not in CUSTOMS_EXPORTS"
        )
    port_flows = raw.get("port_flows")
    if port_flows is not None and port_flows not in config.PORT_FLOWS:
        raise ValueError(f"market {slug!r} port_flows {port_flows!r} is not in PORT_FLOWS")
    if raw.get("currency_pair") and raw["currency_pair"] not in config.CURRENCY_TICKERS:
        raise ValueError(
            f"market {slug!r} currency_pair {raw['currency_pair']!r} is not in CURRENCY_TICKERS"
        )
    if raw.get("psd_country") and raw["psd_country"] not in config.PSD_TARGET_COUNTRIES:
        raise ValueError(
            f"market {slug!r} psd_country {raw['psd_country']!r} is not in PSD_TARGET_COUNTRIES"
        )

    region = _region(slug, raw.get("region"))
    if region is None and not raw.get("players_country"):
        raise ValueError(
            f"market {slug!r} names no country: set players_country, or a region with a home"
        )

    return Market(
        slug=slug,
        name=raw["name"],
        venue=raw["venue"],
        home_currency=raw["home_currency"],
        currency_pair=raw.get("currency_pair"),
        price=_source(raw["price"], slug=slug, block="price") if raw.get("price") else None,
        headline_leg_id=raw.get("headline_leg"),
        crush=_crush(raw["crush"], slug=slug) if raw.get("crush") else None,
        basis=_source(raw["basis"], slug=slug, block="basis") if raw.get("basis") else None,
        flows=_source(raw["flows"], slug=slug, block="flows") if raw.get("flows") else None,
        weather_regions=tuple(weather_roles),
        weather_roles=weather_roles,
        river_gauges=tuple(raw.get("river_gauges") or ()),
        customs_exports=customs,
        port_flows=port_flows,
        psd_country=raw.get("psd_country"),
        players_country=raw.get("players_country"),
        absent_reasons=reasons,
        region=region,
    )


def _iso2(value: object) -> bool:
    return isinstance(value, str) and len(value) == 2 and value.isascii() and value.isalpha() and value.isupper()


def _region(slug: str, raw: dict[str, Any] | None) -> Region | None:
    """``config.MARKETS[slug]["region"]``, checked field by field, or None when absent."""
    if raw is None:
        return None
    fields = {"code", "name", "home", "members"}
    if set(raw) != fields:
        raise ValueError(f"market {slug!r} region needs exactly {sorted(fields)}, got {sorted(raw)}")
    members = tuple(raw["members"])
    if not members or not all(_iso2(m) for m in members) or len(set(members)) != len(members):
        raise ValueError(f"market {slug!r} region members must be distinct ISO2 codes, got {members!r}")
    if not _iso2(raw["code"]) or raw["code"] in members:
        raise ValueError(f"market {slug!r} region code {raw['code']!r} must be an ISO2-shaped code no member uses")
    if raw["home"] not in members:
        raise ValueError(f"market {slug!r} region home {raw['home']!r} is not one of its members")
    if not isinstance(raw["name"], str) or not raw["name"].strip():
        raise ValueError(f"market {slug!r} region has no name")
    return Region(code=raw["code"], name=raw["name"], home=raw["home"], members=members)


def _leg_place_ids(leg_id: str) -> tuple[str, ...]:
    """The leg's declared places, or a hard-fail naming the missing entry.

    The full rule set is ``_validate_leg_places``, which runs after wiring;
    this guard exists so a leg missing from ``config.LEG_PLACES`` fails with
    the same statement here rather than as a bare ``KeyError``.
    """
    place_ids = config.LEG_PLACES.get(leg_id)
    if place_ids is None:
        raise ValueError(
            f"ledger leg {leg_id!r} has no config.LEG_PLACES entry — every ledger leg "
            "declares the places that price it, or an empty tuple with a reason (spec §4.3)"
        )
    return tuple(place_ids)


def _ledger_leg(leg_id: str, markets: dict[str, Market]) -> LedgerLeg:
    """Resolve one leg id against the market registry, or hard-fail.

    This is the load-time gate M12 #161 asked for. A leg id lives in a
    different id space from a market slug, so nothing else in the registry
    would catch a typo: an unresolvable leg would quietly render an empty row,
    which reads as "that market has not printed" — the ledger's most important
    statement, made by accident.
    """
    raw = config.LEDGER_LEGS.get(leg_id)
    if raw is None:
        raise ValueError(
            f"ledger leg {leg_id!r} is not in config.LEDGER_LEGS "
            f"(known: {sorted(config.LEDGER_LEGS)})"
        )
    missing = {"market", "block", "key", "label"} - raw.keys()
    if missing:
        raise ValueError(f"ledger leg {leg_id!r} missing key(s): {sorted(missing)}")

    market = markets.get(raw["market"])
    if market is None:
        raise ValueError(f"ledger leg {leg_id!r} names market {raw['market']!r}, which is not registered")
    if raw["block"] not in LEDGER_LEG_BLOCKS:
        raise ValueError(
            f"ledger leg {leg_id!r} names block {raw['block']!r}, not one of "
            f"{sorted(LEDGER_LEG_BLOCKS)} — a ledger row is a dual-quoted price"
        )
    source = getattr(market, raw["block"])
    if source is None:
        raise ValueError(
            f"ledger leg {leg_id!r} points at {raw['market']}.{raw['block']}, which has no source"
        )
    if raw["key"] not in source.keys:
        raise ValueError(
            f"ledger leg {leg_id!r} names key {raw['key']!r}, which is not one of "
            f"{raw['market']}.{raw['block']}'s keys {list(source.keys)}"
        )
    if source.quote_kind is None:
        raise ValueError(
            f"ledger leg {leg_id!r} reads {raw['market']}.{raw['block']}, which declares no "
            "quote_kind — a delayed board close, a physical bid and an administered minimum "
            "sit in one USD/MT column on this block and an unlabelled one reads as whatever "
            "its neighbours are (M3 #145 constraint 4)"
        )
    if source.cadence != "daily":
        raise ValueError(
            f"ledger leg {leg_id!r} reads a {source.cadence} source — the ledger is "
            "daily-only (M10 #151); a slower series belongs in a cadence-stamped "
            "context band, not a row that would read as an outage"
        )
    return LedgerLeg(
        leg_id=leg_id,
        market=market,
        block=raw["block"],
        key=raw["key"],
        label=raw["label"],
        trade_proof_column=raw.get("trade_proof_column"),
        expected_gap_days=int(
            raw.get("expected_gap_days", config.LEDGER_DEFAULT_EXPECTED_GAP_DAYS)
        ),
        place_ids=_leg_place_ids(leg_id),
    )


def _ledger(slug: str, raw: dict, markets: dict[str, Market]) -> Ledger:
    missing = {"rule", "legs", "note"} - raw.keys()
    if missing:
        raise ValueError(f"market {slug!r} ledger missing key(s): {sorted(missing)}")
    if raw["rule"] not in config.LEDGER_RULES:
        raise ValueError(
            f"market {slug!r} ledger rule {raw['rule']!r} not in {sorted(config.LEDGER_RULES)}"
        )
    if raw["rule"] not in LEDGER_RULE_STATEMENTS:
        raise ValueError(f"ledger rule {raw['rule']!r} has no statement in LEDGER_RULE_STATEMENTS")

    leg_ids = list(raw["legs"])
    if len(set(leg_ids)) != len(leg_ids):
        raise ValueError(f"market {slug!r} ledger repeats a leg: {leg_ids}")
    if len(leg_ids) < 2:
        raise ValueError(
            f"market {slug!r} ledger has {len(leg_ids)} leg(s) — a ledger with nothing "
            "to compare against is a price block, not a ledger"
        )

    legs = tuple(_ledger_leg(leg_id, markets) for leg_id in leg_ids)
    if legs[0].market.slug != slug:
        raise ValueError(
            f"market {slug!r} ledger pins {legs[0].leg_id!r}, which belongs to "
            f"{legs[0].market.slug!r} — the first leg is always the page's own (M12 #161)"
        )

    reference = frozenset(raw.get("reference_legs") or ())
    unknown = reference - set(leg_ids)
    if unknown:
        raise ValueError(f"market {slug!r} ledger names reference leg(s) not in its own set: {sorted(unknown)}")
    if legs[0].leg_id in reference:
        raise ValueError(f"market {slug!r} ledger marks its own pinned leg as a reference row")

    # M20 #236: rows render in declared order — nothing downstream re-seats a
    # reference row, so a yardstick declared among the peers would RENDER among
    # the peers. Reference legs must be declared last, at load, not fixed at
    # render.
    seen_reference = False
    for leg_id in leg_ids:
        if leg_id in reference:
            seen_reference = True
        elif seen_reference:
            raise ValueError(
                f"market {slug!r} ledger declares peer leg {leg_id!r} after a "
                "reference leg — reference rows are declared last (M20 #236: row "
                "position is role in the trade, and the ledger renders declared "
                "order without re-sorting)"
            )

    # M12 India: a ledger whose counterparts are all the page's own legs has no
    # foreign price in it at all, and under a rule that promises "the origins
    # this market buys from" that reads as a set someone forgot to finish. The
    # note is where the reason lives, so it is required rather than optional.
    if not raw["note"].strip():
        raise ValueError(f"market {slug!r} ledger has an empty note — every ledger states why these legs")
    if all(leg.market.slug == slug for leg in legs[1:]):
        log.info(
            "market %s ledger names no foreign leg — domestic-only by decision (M12 #161)", slug
        )

    return Ledger(rule=raw["rule"], note=raw["note"].strip(), legs=legs, reference_leg_ids=reference)


def _wire_ledgers(markets: dict[str, Market]) -> dict[str, Market]:
    """Second pass: resolve every ledger now that all markets exist.

    Create-then-wire, for the same reason issues get ids before they can
    reference each other — a leg names another market, so no ledger can be
    built during the first pass.
    """
    from dataclasses import replace

    unknown = set(config.LEDGERS) - set(markets)
    if unknown:
        raise ValueError(f"config.LEDGERS names unregistered market(s): {sorted(unknown)}")
    undeclared = set(markets) - set(config.LEDGERS)
    if undeclared:
        raise ValueError(
            f"market(s) {sorted(undeclared)} declare no ledger — every market must state its "
            "counterpart set or an explicit None with a LEDGER_ABSENT_REASONS entry (M12 #161)"
        )

    wired: dict[str, Market] = {}
    for slug, market in markets.items():
        raw = config.LEDGERS[slug]
        if raw is None:
            reason = (config.LEDGER_ABSENT_REASONS.get(slug) or "").strip()
            if not reason:
                raise ValueError(
                    f"market {slug!r} has no ledger and no LEDGER_ABSENT_REASONS entry — "
                    "every empty state must name its reason (M1 #143 constraint 2)"
                )
            headline_leg = None
            if market.headline_leg_id is not None:
                headline_leg = _ledger_leg(market.headline_leg_id, markets)
                if headline_leg.market.slug != slug:
                    raise ValueError(
                        f"market {slug!r} headline_leg {market.headline_leg_id!r} belongs to "
                        f"{headline_leg.market.slug!r} — the headline row is the market's own leg"
                    )
            elif market.price is not None and market.price.cadence == "daily":
                raise ValueError(
                    f"market {slug!r} has a daily price leg and no ledger but declares no "
                    "headline_leg — the headline would call a daily series out of cadence, "
                    "which is a false statement about its rhythm"
                )
            wired[slug] = replace(
                market,
                absent_reasons={**market.absent_reasons, "ledger": reason},
                headline_leg=headline_leg,
            )
            continue
        if market.headline_leg_id is not None:
            raise ValueError(
                f"market {slug!r} declares both a ledger and a headline_leg — the ledger's "
                "own leg is already the headline row"
            )
        wired[slug] = replace(market, ledger=_ledger(slug, raw, markets))
    return wired


def load_markets(*, today: date | None = None) -> dict[str, Market]:
    """Validate and return every registered market, in registry key order.

    Registry order IS nav order IS M2's ledger order — declared once in
    ``config.MARKETS`` and never re-sorted here.

    ``today`` (UTC date, default now) is the day the place registry's
    effective dates are judged on — every leg with places must have one active.
    """
    markets: dict[str, Market] = {}
    for slug, raw in config.MARKETS.items():
        if slug != slug.lower() or not slug.replace("_", "").isalnum():
            raise ValueError(f"market slug {slug!r} must be lowercase alphanumeric with underscores")
        markets[slug] = _market(slug, raw)
    wired = _wire_ledgers(markets)
    _validate_leg_places(today or datetime.now(timezone.utc).date())
    return wired


# ---------------------------------------------------------------------------
# Places — the leg → place map behind cyclone hazard flags (#374 spec §4)
# ---------------------------------------------------------------------------
PLACE_FIELDS = frozenset({"name", "short", "kind", "lat", "lon", "basin", "effective_from", "effective_to"})
PLACE_OPTIONAL_FIELDS = frozenset({"basin_reason"})
BASIN_FIELDS = frozenset({"layer", "source", "id_prefix", "hemisphere"})
NOT_EXPOSED_BASIN = "none"


def _validate_cyclone_basins() -> None:
    """A basin either has a source (layer, agency and id prefix) or has none of the three."""
    for basin, raw in config.CYCLONE_BASINS.items():
        if basin == NOT_EXPOSED_BASIN:
            raise ValueError(f"cyclone basin {basin!r} is reserved — it means 'not exposed', not a basin")
        if set(raw) != BASIN_FIELDS:
            raise ValueError(
                f"cyclone basin {basin!r} has fields {sorted(raw)}, expected exactly {sorted(BASIN_FIELDS)}"
            )
        if raw["hemisphere"] not in config.CYCLONE_ADVISORY_MAX_AGE_HOURS:
            raise ValueError(
                f"cyclone basin {basin!r} hemisphere {raw['hemisphere']!r} has no advisory age "
                f"budget in config.CYCLONE_ADVISORY_MAX_AGE_HOURS {sorted(config.CYCLONE_ADVISORY_MAX_AGE_HOURS)}"
            )
        sourced = [raw[k] is not None for k in ("layer", "source", "id_prefix")]
        if any(sourced) and not all(sourced):
            raise ValueError(
                f"cyclone basin {basin!r} declares half a source (layer={raw['layer']!r}, "
                f"source={raw['source']!r}, id_prefix={raw['id_prefix']!r}) — all three or none"
            )


def _place_date(place_id: str, field_name: str, value: object) -> date | None:
    if value is None:
        return None
    if not isinstance(value, str):
        raise ValueError(f"place {place_id!r} {field_name} must be None or an ISO date string, got {value!r}")
    try:
        return date.fromisoformat(value)
    except ValueError:
        raise ValueError(
            f"place {place_id!r} {field_name} {value!r} is not an ISO date (YYYY-MM-DD)"
        ) from None


def _validate_place(place_id: str, raw: dict) -> None:
    """Rule 5 — the §4.1 field rules, every message naming the place."""
    missing = PLACE_FIELDS - raw.keys()
    if missing:
        raise ValueError(f"place {place_id!r} missing field(s): {sorted(missing)}")
    extra = raw.keys() - PLACE_FIELDS - PLACE_OPTIONAL_FIELDS
    if extra:
        raise ValueError(f"place {place_id!r} has unknown field(s): {sorted(extra)}")
    for text_field in ("name", "short"):
        value = raw[text_field]
        if not isinstance(value, str) or not value.strip():
            raise ValueError(f"place {place_id!r} {text_field} must be a non-blank string, got {value!r}")
    if raw["kind"] not in config.PLACE_KINDS:
        raise ValueError(f"place {place_id!r} kind {raw['kind']!r} not in {list(config.PLACE_KINDS)}")
    for coord, bound in (("lat", 90.0), ("lon", 180.0)):
        value = raw[coord]
        if isinstance(value, bool) or not isinstance(value, (int, float)) or not -bound <= value <= bound:
            raise ValueError(f"place {place_id!r} {coord} {value!r} is not a number within ±{bound:g}")

    basin = raw["basin"]
    if basin != NOT_EXPOSED_BASIN and basin not in config.CYCLONE_BASINS:
        raise ValueError(
            f"place {place_id!r} basin {basin!r} is neither a config.CYCLONE_BASINS key "
            f"{sorted(config.CYCLONE_BASINS)} nor {NOT_EXPOSED_BASIN!r}"
        )
    needs_reason = basin == NOT_EXPOSED_BASIN or config.CYCLONE_BASINS[basin]["source"] is None
    reason = raw.get("basin_reason")
    has_reason = isinstance(reason, str) and bool(reason.strip())
    if needs_reason and not has_reason:
        raise ValueError(
            f"place {place_id!r} has basin {basin!r}, which no cyclone source covers — it needs "
            "a non-blank basin_reason, the sentence a reader sees instead of a flag"
        )
    if not needs_reason and "basin_reason" in raw:
        raise ValueError(
            f"place {place_id!r} has a covered basin {basin!r} and a basin_reason — a reason "
            "is only for 'none' or a basin with no source"
        )

    start = _place_date(place_id, "effective_from", raw["effective_from"])
    end = _place_date(place_id, "effective_to", raw["effective_to"])
    # Rule 6 — a window that closes before it opens is never active.
    if start is not None and end is not None and start > end:
        raise ValueError(f"place {place_id!r} effective_from {start} is after effective_to {end}")


def _place_is_active(place_id: str, day: date) -> bool:
    """Spec §4.1: active on ``day`` when ``(from is None or from <= day) and (to is None or day <= to)``.

    Both bounds inclusive; ``None`` is open-ended.
    """
    raw = config.PLACES[place_id]
    start = _place_date(place_id, "effective_from", raw["effective_from"])
    end = _place_date(place_id, "effective_to", raw["effective_to"])
    return (start is None or start <= day) and (end is None or day <= end)


def ledger_leg_id_for(market: str, block: str, key: str) -> str | None:
    """The one ``config.LEDGER_LEGS`` id reading ``market.block[key]``, or ``None``.

    The explicit seam from an origin leg (``config.ORIGIN_LEGS``, which names a
    ``(market, block, key)`` triple) to a ledger leg id (spec §7.3) — the
    origins page never builds a ledger row, so it cannot inherit a leg's
    places any other way. Two legs reading one triple is a registry error, not
    a choice to make here.
    """
    matches = [
        leg_id
        for leg_id, raw in config.LEDGER_LEGS.items()
        if (raw.get("market"), raw.get("block"), raw.get("key")) == (market, block, key)
    ]
    if len(matches) > 1:
        raise ValueError(f"ledger legs {sorted(matches)} all read {market}.{block}[{key!r}] — one triple, one leg")
    return matches[0] if matches else None


def _validate_leg_places(today: date) -> None:
    """Hard-fail on any inconsistency between ledger legs and the place registry.

    Same create-then-wire shape as the ledger gate: it runs after
    ``_wire_ledgers`` and every message names the offending id. A leg whose
    places are wrong would never fail loudly downstream — it would simply carry
    no flag, which on a hazard surface reads as "clear".
    """
    _validate_cyclone_basins()
    for place_id, raw in config.PLACES.items():
        _validate_place(place_id, raw)

    # Rule 1 — one entry per ledger leg, no more, no fewer.
    unknown_legs = set(config.LEG_PLACES) - set(config.LEDGER_LEGS)
    if unknown_legs:
        raise ValueError(f"config.LEG_PLACES names leg(s) not in config.LEDGER_LEGS: {sorted(unknown_legs)}")
    undeclared = set(config.LEDGER_LEGS) - set(config.LEG_PLACES)
    if undeclared:
        raise ValueError(
            f"ledger leg(s) {sorted(undeclared)} have no config.LEG_PLACES entry — every ledger "
            "leg declares the places that price it, or an empty tuple with a reason"
        )
    stale_reasons = set(config.LEG_PLACES_ABSENT_REASONS) - set(config.LEG_PLACES)
    if stale_reasons:
        raise ValueError(
            f"config.LEG_PLACES_ABSENT_REASONS names leg(s) not in config.LEG_PLACES: {sorted(stale_reasons)}"
        )

    for leg_id, place_ids in config.LEG_PLACES.items():
        # Rule 2 — every named place is registered, and named once.
        unknown_places = [p for p in place_ids if p not in config.PLACES]
        if unknown_places:
            raise ValueError(
                f"ledger leg {leg_id!r} names place(s) {unknown_places} not in config.PLACES "
                f"(known: {sorted(config.PLACES)})"
            )
        if len(set(place_ids)) != len(place_ids):
            raise ValueError(f"ledger leg {leg_id!r} names a place twice: {list(place_ids)}")

        # Rule 3 — an empty tuple is a statement and carries its reason.
        reason = (config.LEG_PLACES_ABSENT_REASONS.get(leg_id) or "").strip()
        if not place_ids and not reason:
            raise ValueError(
                f"ledger leg {leg_id!r} declares no places and has no non-blank "
                "LEG_PLACES_ABSENT_REASONS entry — an empty set must name its reason"
            )
        if place_ids and leg_id in config.LEG_PLACES_ABSENT_REASONS:
            raise ValueError(
                f"ledger leg {leg_id!r} declares places {list(place_ids)} AND a "
                "LEG_PLACES_ABSENT_REASONS entry — a leg has places or a reason, never both"
            )

    # Rule 4 — a place exists only where a rendered leg needs it.
    used = {place for place_ids in config.LEG_PLACES.values() for place in place_ids}
    orphans = set(config.PLACES) - used
    if orphans:
        raise ValueError(
            f"config.PLACES holds place(s) {sorted(orphans)} that no ledger leg names — a place "
            "exists only where a rendered leg needs it (spec §4.4 rule 4)"
        )

    # Rule 7 — a leg with places has at least one in force today. A registry
    # edit that closes a place with no successor would otherwise drop the leg
    # off every hazard surface without a word.
    for leg_id, place_ids in config.LEG_PLACES.items():
        if place_ids and not any(_place_is_active(p, today) for p in place_ids):
            raise ValueError(
                f"ledger leg {leg_id!r} names places {list(place_ids)}, none active on {today} — "
                "close a place only when its successor is entered"
            )

    # Rule 8 — a priced origin leg resolves to exactly one ledger leg, so the
    # origins page can carry that leg's places (spec §7.3). A declared-absent
    # origin has no price, so there is nothing for a flag to attach to.
    for origin, raw in config.ORIGIN_LEGS.items():
        if raw.get("absent_reason"):
            continue
        missing = {"market", "block", "key"} - raw.keys()
        if missing:
            raise ValueError(f"priced origin leg {origin!r} missing key(s) {sorted(missing)}")
        if ledger_leg_id_for(raw["market"], raw["block"], raw["key"]) is None:
            raise ValueError(
                f"priced origin leg {origin!r} reads {raw['market']}.{raw['block']}[{raw['key']!r}], "
                "which no config.LEDGER_LEGS entry reads — it would carry no hazard flag"
            )


# ---------------------------------------------------------------------------
# Tier — computed from the DB at generation time
# ---------------------------------------------------------------------------
@dataclass(frozen=True)
class TierResult:
    """A market's tier plus the evidence for it — printed on the page (M8)."""

    slug: str
    tier: str
    has_daily_leg: bool
    present: tuple[str, ...]
    notes: dict[str, str]

    @property
    def supporting_count(self) -> int:
        return len(self.present)


def _latest_observation(conn, source: Source) -> date | None:
    """Newest observation date across ``source``'s keys, or None.

    None covers all three "nothing there" cases — table absent (a schema this
    DB predates), key absent, or the column holding NULLs. The caller cannot
    tell them apart and does not need to: all three mean the block has no data.
    """
    placeholders = ",".join("?" for _ in source.keys)
    sql = (
        f"SELECT MAX({source.date_column}) FROM {source.table} "  # noqa: S608 — identifiers come from the registry
        f"WHERE {source.key_column} IN ({placeholders})"
    )
    try:
        row = conn.execute(sql, tuple(source.keys)).fetchone()
    except (sqlite3.OperationalError, sqlite3.DatabaseError) as exc:
        log.debug("tier probe: %s unavailable (%s)", source.table, exc)
        return None
    if not row or row[0] is None:
        return None
    try:
        return datetime.fromisoformat(str(row[0])[:19]).date()
    except ValueError:
        log.warning("tier probe: %s.%s holds unparseable %r", source.table, source.date_column, row[0])
        return None


def _ingest_status(conn, layer: str, *, unless_recovered: bool = False) -> str | None:
    """Describe an adverse latest ingest verdict as a printable clause.

    A block can be missing for two very different reasons, and the page
    prints the reason: **no source exists** for this market (nobody
    publishes an Indian soy crush; the JSE meal contract is cash-settled
    CBOT) versus **our ingest broke** (data.gov.in rate-limited us, #212).
    The first is a fact about the market and belongs on the page as such.
    The second is a fact about us, and printing it as the first libels the
    market for our own outage.

    Age alone cannot tell them apart — a rate-limited layer and a market
    with no source both surface as "no rows". ``data_freshness`` can: it
    records the classified run state with ``last_success`` held back.

    ``unless_recovered`` is for a reader that withholds stored rows on the
    verdict alone, rows or no rows (block 07's customs exports): it returns
    ``None`` when the latest run ``failed`` and a usable run already stored
    rows on the session it served (``pipeline.reliability.recovered_in_session``,
    #632 — owner option B on #518). Only ``failed``: it stores nothing, while a
    ``stale`` or ``incomplete`` run saved rows over the success's (and Comex
    Stat's save rewrites a product's window rather than upserting), so those
    keep withholding. A reader that only asks after finding no or stale rows
    (``_is_current``) keeps the plain verdict: the rows it judged are the
    evidence, whichever run wrote them.
    """
    try:
        row = conn.execute(
            "SELECT status, last_success, last_attempt FROM data_freshness "
            "WHERE layer_name = ?",
            (layer,),
        ).fetchone()
    except (sqlite3.OperationalError, sqlite3.DatabaseError) as exc:
        log.debug("tier probe: data_freshness unavailable (%s)", exc)
        return None
    if not row or row[0] not in {"failed", "stale", "incomplete"}:
        return None
    if unless_recovered and row[0] == "failed" and reliability.recovered_in_session(row[1], row[2]):
        return None
    state = {
        "failed": "failed upstream",
        "stale": "returned stale last-known-good data",
        "incomplete": "returned incomplete key coverage",
    }[row[0]]
    last_success = row[1]
    if last_success:
        verdict = f"our {layer} ingest {state}; last good run {str(last_success)[:10]}"
    else:
        verdict = f"our {layer} ingest {state}; no recorded successful run"
    # The why, where the source has a documented standing gate — only ever
    # beside an adverse verdict (see config.LAYER_STANDING_GATES).
    gate = config.LAYER_STANDING_GATES.get(layer)
    return f"{verdict} — {gate}" if gate else verdict


def _is_current(conn, source: Source | None, today: date) -> tuple[bool, str]:
    if source is None:
        return False, "no source configured"
    latest = _latest_observation(conn, source)
    ingest = _ingest_status(conn, source.layer)
    if latest is None:
        # Never blame the market for our own outage — see _ingest_status.
        return False, f"no rows — {ingest}" if ingest else "no rows"
    age = (today - latest).days
    budget = source.max_age_days
    if age > budget:
        stale = f"newest observation {latest.isoformat()} is {age}d old (budget {budget}d)"
        return False, f"{stale} — {ingest}" if ingest else stale
    return True, f"current to {latest.isoformat()}"


def _weather_source(market: Market) -> Source | None:
    if not market.weather_regions:
        return None
    return Source(
        layer="weather",
        table="weather",
        date_column="Date",
        key_column="region",
        keys=market.weather_regions,
        value_column="temp_max",
        unit="observation",
    )


def compute_tier(market: Market, conn, *, today: date | None = None) -> TierResult:
    """Grade one market against M1 #143's rule using live DB state."""
    today = today or datetime.now(timezone.utc).date()
    notes: dict[str, str] = {}

    has_daily_leg = False
    if market.price is not None and market.price.cadence == "daily":
        has_daily_leg, notes["price"] = _is_current(conn, market.price, today)
    elif market.price is not None:
        notes["price"] = f"{market.price.cadence} cadence — not a daily leg"
    else:
        notes["price"] = market.absent_reason("price")

    present: list[str] = []

    # The ledger is daily-only (M10 #151): present exactly when a daily leg is
    # AND the registry gives this market a counterpart set at all (M12 #161 —
    # Europe and Nigeria have none, and a block that cannot render is not a
    # block this market has).
    if has_daily_leg and market.ledger is not None:
        present.append("ledger")
        notes["ledger"] = f"daily leg present · {len(market.ledger.legs)} rows"
    elif market.ledger is None:
        notes["ledger"] = market.absent_reason("ledger")
    else:
        notes["ledger"] = "no daily leg — the ledger is daily-only (M10 #151)"

    for block, source in (
        ("crush", market.crush.as_source() if market.crush else None),
        ("basis", market.basis),
        ("weather", _weather_source(market)),
    ):
        if source is None:
            notes[block] = market.absent_reason(block)
            continue
        ok, notes[block] = _is_current(conn, source, today)
        if ok:
            present.append(block)

    count = len(present)
    if has_daily_leg and count >= 3:
        tier = TIER_PAGE
    elif has_daily_leg or count >= 2:
        tier = TIER_BRIEF
    else:
        tier = TIER_STUB

    return TierResult(
        slug=market.slug,
        tier=tier,
        has_daily_leg=has_daily_leg,
        present=tuple(present),
        notes=notes,
    )


def compute_tiers(
    markets: dict[str, Market] | None = None,
    *,
    today: date | None = None,
) -> dict[str, TierResult]:
    """Tier every market in one DB session, logging each verdict (M8)."""
    markets = markets if markets is not None else load_markets()

    if not os.path.exists(config.DB_PATH):
        # No DB at all (a fresh clone, or a docs-only CI job). Everything is a
        # stub with that stated as the reason — never a crash, and never a
        # silently full page.
        log.warning("No database at %s — every market tiers as a stub", config.DB_PATH)
        return {
            slug: TierResult(slug, TIER_STUB, False, (), {"db": "no database available"})
            for slug in markets
        }

    results: dict[str, TierResult] = {}
    with managed_connection(get_connection()) as conn:
        for slug, market in markets.items():
            results[slug] = compute_tier(market, conn, today=today)
            log.info(
                "market %-13s tier=%-5s daily_leg=%-5s supporting=%d %s",
                slug,
                results[slug].tier,
                results[slug].has_daily_leg,
                results[slug].supporting_count,
                list(results[slug].present),
            )
    return results


# ---------------------------------------------------------------------------
# Nav
# ---------------------------------------------------------------------------
def nav_items(
    tiers: dict[str, TierResult] | None = None,
    *,
    markets: dict[str, Market] | None = None,
    root: str = "",
) -> list[dict]:
    """The masthead market nav, in registry order.

    Every market appears in every tier — a brief and a stub still show, or the
    reader cannot tell the market exists (M8). Stubs are dimmed; pages and
    briefs render identically. The nav does not teach the three-tier system;
    the tier is printed on the page itself.
    """
    markets = markets if markets is not None else load_markets()
    return [
        {
            "slug": slug,
            "name": market.name,
            "href": f"{root}{market.url}",
            "tier": (tiers or {}).get(slug).tier if (tiers or {}).get(slug) else TIER_STUB,
        }
        for slug, market in markets.items()
    ]


def relative_root(output_relpath: str) -> str:
    """Prefix that gets a page at ``output_relpath`` back to ``docs/``.

    ``index.html`` -> ``""``; ``markets/cbot.html`` -> ``"../"``. Pages sit at
    two depths and the nav is identical on all of them, so the prefix has to be
    derived rather than hard-coded per template.
    """
    depth = output_relpath.replace("\\", "/").count("/")
    return "../" * depth


__all__ = [
    "ARBITRAGE_KINDS",
    "CRUSH_YIELD_SETS",
    "LEDGER_LEG_BLOCKS",
    "LEDGER_RULE_STATEMENTS",
    "MARKET_URL_TEMPLATE",
    "SUPPORTING_BLOCKS",
    "TIER_BRIEF",
    "TIER_PAGE",
    "TIER_STUB",
    "Crush",
    "Ledger",
    "LedgerLeg",
    "Market",
    "Source",
    "TierResult",
    "compute_tier",
    "compute_tiers",
    "ledger_leg_id_for",
    "load_markets",
    "nav_items",
    "relative_root",
]
