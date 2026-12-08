"""The latency vocabulary. Standard library only — no DB, no pandas.

Everything here answers one question in four parts: a number was observed
somewhere in the world at some instant, and became readable on a public page
at another. **Which parts of that interval did we cause, and which were
imposed on us?**

The decomposition
-----------------
Four intervals, three of them measured end to end and one of them declared:

``acquisition``  observation -> fetch completed
    Measured. It contains two things that cannot be separated by observing
    our own pipeline: the provider's own delay in publishing the datum, and
    our own wait before asking for it. Splitting it requires knowing when
    the provider *first* had the number, which needs polling the provider,
    not reading our database.

``processing``   fetch completed -> stored
    Measured, and entirely ours: clean, validate, write.

``publication``  stored -> publicly readable
    Measured, and entirely ours: analysis, site generation, deploy.

``provider_delay``  declared, per class, with its basis recorded
    The floor under ``acquisition``. It is a *claim about the provider*, in
    the same spirit as ``pricing.semantics.PROVEN_SETTLEMENT_SOURCES``: it
    is only as good as the basis string next to it, and it is never inferred
    from our own timings. Subtracting it from ``acquisition`` gives
    ``cadence_wait`` — the part of the staleness we chose by deciding how
    often to run.

That last subtraction is the point of the whole module. A trader looking at
a four-hour-old board price cannot tell whether Yahoo was slow or we simply
had not run yet, and those have completely different fixes: one is a
provider problem nothing in this repo can solve, the other is a cron line.

Why observation is an instant and not a date
--------------------------------------------
Almost every source here publishes a *date*, not a timestamp. Calling a
daily bar's age "0 days" the moment the date rolls over would understate it
by most of a day. So each layer declares the venue-local time at which its
observation for day D came into being — CBOT settlement, the end of the
London day an FX bar covers, an assessment's publication hour — and the age
is measured from that instant.

Where that hour is genuinely unknown, ``observation_close`` is ``None`` and
the layer is ``DAY`` granular: age is reported in whole days with the
uncertainty stated, never converted to a false hour. That is the same rule
the rest of this codebase applies to unknowns — absence never becomes an
assumption.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import date, datetime, time, timedelta
from enum import Enum
from zoneinfo import ZoneInfo

from config import (
    EXCHANGE_BAR_CLOSE_DAY_OFFSET,
    EXCHANGE_BAR_CLOSE_LOCAL,
    EXCHANGE_BAR_TIMEZONE,
    FX_SESSION_CLOSE_DAY_OFFSET,
    FX_SESSION_CLOSE_LOCAL,
    FX_SESSION_TIMEZONE,
    ICE_US_BAR_CLOSE_WEEKDAY_OFFSET,
    JSE_MTM_TIMEZONE,
)

# ---------------------------------------------------------------------------
# Stages
# ---------------------------------------------------------------------------


class Stage(str, Enum):
    """The six points a number passes on its way to a reader."""

    OBSERVATION = "observation"
    FETCH = "fetch"
    STORE = "store"
    ANALYSIS = "analysis"
    GENERATION = "generation"
    PUBLICATION = "publication"


class Granularity(str, Enum):
    """How precisely the observation instant is known."""

    SESSION_CLOSE = "session_close"  # a declared venue-local hour on the date
    DAY = "day"                      # the source publishes a date and nothing more


class Verdict(str, Enum):
    MEETS = "meets"
    BREACHES = "breaches"
    UNKNOWN = "unknown"  # a stamp is missing; never silently "meets"
    # The venue held no session since the bar we hold, by its own declared
    # calendar (latency.calendars). Nothing to be late for, and nothing to
    # pass: not MEETS, because no objective was met, and not BREACHES,
    # because the newest bar that exists is the one on the page (#399).
    CLOSED = "closed"


# ---------------------------------------------------------------------------
# Classes and their objectives
# ---------------------------------------------------------------------------


class LatencyClass(str, Enum):
    """The six things a reader treats differently.

    They are separated because their *acceptable* staleness differs by two
    orders of magnitude, not because their plumbing does. A weekly CFTC
    report four days old is on time; a board price four days old is an
    outage. ICE softs are board prices one weekday behind CBOT by the
    provider's rule (B48 #626), so they are judged on their own (#669).
    """

    BOARD_PRICE = "board_price"
    ICE_SOFTS = "ice_softs"
    PHYSICAL_ORIGIN = "physical_origin"
    FX = "fx"
    FUNDAMENTALS = "fundamentals"
    WEATHER = "weather"


@dataclass(frozen=True)
class LatencyObjective:
    """What "on time" means for one class.

    ``acquisition_target`` is what a reader feels: how old the number is by
    the time we have it. ``pipeline_target`` is the part we are wholly
    accountable for — fetch to publicly readable — and is the only one of
    the two that a code change can move without changing the schedule.
    """

    latency_class: LatencyClass
    acquisition_target: timedelta
    pipeline_target: timedelta
    basis: str

    @property
    def end_to_end_target(self) -> timedelta:
        return self.acquisition_target + self.pipeline_target


_PIPELINE_TARGET = timedelta(minutes=25)
"""One budget for fetch -> publicly readable, shared by every class.

The work after a fetch does not know or care what class the number belongs
to: the same clean, store, generate and deploy path carries all of them, and
the measured cost of it is dominated by a fixed site build (3.6 s for 13
pages) plus a Pages deploy. A per-class number here would be five copies of
one fact. 25 minutes is that measured cost with room for a deploy retry —
see LATENCY.md.
"""

BOARD_ACQUISITION_TARGET = timedelta(hours=12)
"""The board-price acquisition objective (owner decision on #622, 2026-11-25).

Named so the refresh slot's fire time and this target are checked against
each other by tests/test_refresh_slot.py rather than restated in prose.
"""

ICE_ACQUISITION_TARGET = BOARD_ACQUISITION_TARGET + timedelta(days=1)
"""The ICE CT/SB acquisition objective (#669): the board's, one weekday later.

For a bar whose next weekday follows it directly. A Friday bar's provider
floor runs over the weekend, and ``LayerMeasurement.acquisition_target``
adds that excess (48 h, +/-1 h on a clock-change Sunday) to it.
"""

OBJECTIVES: dict[LatencyClass, LatencyObjective] = {
    LatencyClass.BOARD_PRICE: LatencyObjective(
        latency_class=LatencyClass.BOARD_PRICE,
        acquisition_target=BOARD_ACQUISITION_TARGET,
        pipeline_target=_PIPELINE_TARGET,
        basis=(
            "Re-set 2026-11-25 by the owner's decision on #622 (Option A). Yahoo's "
            "CBOT/CME bar is final only at 00:00 New York the next day (B47), a "
            "9h45m floor after the 13:15 CT settlement. The board is fetched by a "
            "cron-job.org dispatch at 01:00 New York, Tue-Sat (the 'board' slot): "
            "10h45m after the settlement, plus a ~5 minute start and fetch, so a "
            "fetch lands ~10h50m after it. Twelve hours is that plus ~70 minutes for "
            "a queued Pages deploy or a delayed dispatch. 01:00, not 00:15, because "
            "the midnight finality was inferred from thin captures near the boundary; "
            "scripts/measure_cbot_bar_finality.py measures it, and only a week of "
            "evidence moves the slot (and this target) earlier. DCE shares the class: "
            "its 10:30 UTC dispatch is ~3h30m after the 15:00 CST close, well inside "
            "it; the DCE backstop's alarm no longer relies on a breach."
        ),
    ),
    LatencyClass.ICE_SOFTS: LatencyObjective(
        latency_class=LatencyClass.ICE_SOFTS,
        acquisition_target=ICE_ACQUISITION_TARGET,
        pipeline_target=_PIPELINE_TARGET,
        basis=(
            "Owner decision on #669, 2026-12-08: ICE cotton and sugar are judged one "
            "weekday behind CBOT. Under the ICE finality rule (B48 #626) Yahoo's ICE "
            "bar labelled D is final at 00:00 New York ending the next weekday, the "
            "midnight that also finishes CBOT's bar for that weekday, so the board "
            "slot's 01:00 New York dispatch (Tue-Sat) that fetches CBOT D fetches ICE "
            "D-1. The observation is the 14:20 New York close (Cotton No. 2; Sugar "
            "No. 11 closes 13:00 — ICE Futures U.S. Regular Trading Hours, September "
            "2026), so a Mon-Thu bar's floor is 33h40m and 36 h — the board's 12 h "
            "plus one weekday — is 02:20 New York, 2h20m past that midnight (the CBOT "
            "board gets 2h15m past its own). A Friday bar's floor runs over the "
            "weekend to Tuesday 00:00, and the weekend is added to the target: it is "
            "the provider's, not our schedule's."
        ),
    ),
    LatencyClass.FX: LatencyObjective(
        latency_class=LatencyClass.FX,
        acquisition_target=timedelta(hours=6),
        pipeline_target=_PIPELINE_TARGET,
        basis=(
            "Spot FX has no settlement; Yahoo's bar labelled D is the London day D, "
            "closing at London midnight — 23:00 UTC in BST, 00:00 UTC in GMT (B20 "
            "#482; it was first modelled as a 17:00 New York session). The daily "
            "build lands 20:00-24:00 UTC and the 20:07 UTC fast refresh 22:01-23:42 "
            "UTC, so both usually publish D-1 FX, correctly, because the guard drops "
            "the open bar. The 23:30 UTC catch-up lands 01:11-02:38 UTC, past the "
            "close in both seasons, giving 1h11m to 3h38m. Six hours is that "
            "envelope with room for scheduler drift, and it is a target a single "
            "daily build cannot meet — which is precisely why the fast path exists."
        ),
    ),
    LatencyClass.PHYSICAL_ORIGIN: LatencyObjective(
        latency_class=LatencyClass.PHYSICAL_ORIGIN,
        acquisition_target=timedelta(hours=8),
        pipeline_target=_PIPELINE_TARGET,
        basis=(
            "The physical legs publish across a wide band of the day — AMS report "
            "3147 around 18:48 UTC, Argentina MAGyP after ~15:05 UTC, CEPEA after "
            "21:01 UTC — and none of them publishes a timestamp we can read. Eight "
            "hours covers the spread between the earliest and the latest of them from "
            "one build, and CEPEA is the leg it is sized on."
        ),
    ),
    LatencyClass.FUNDAMENTALS: LatencyObjective(
        latency_class=LatencyClass.FUNDAMENTALS,
        acquisition_target=timedelta(hours=24),
        pipeline_target=_PIPELINE_TARGET,
        basis=(
            "Weekly and monthly releases. The trader-relevant question is not hours "
            "but 'did we pick up this week's report before the reader looked', so the "
            "target is one scheduled build cycle from release. Tightening it would "
            "buy nothing: a WASDE is no fresher for being fetched at noon than at "
            "midnight of its release day."
        ),
    ),
    LatencyClass.WEATHER: LatencyObjective(
        latency_class=LatencyClass.WEATHER,
        acquisition_target=timedelta(hours=12),
        pipeline_target=_PIPELINE_TARGET,
        basis=(
            "Open-Meteo returns observations *and* forecast rows, so the newest "
            "observation date is routinely in the future and the measured age is "
            "negative. Twelve hours bounds the observed half; the forecast half is "
            "not a latency question at all."
        ),
    ),
}


# ---------------------------------------------------------------------------
# Per-layer specifications
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class ObservationClock:
    """When a source's observation for day D actually came into being.

    ``None`` timezone/time is the honest state for a source that publishes a
    bare date: see ``Granularity.DAY``.
    """

    timezone: str | None = None
    close_local: tuple[int, int] | None = None
    # A key into latency.calendars, for venues whose holidays are declared.
    # None means no calendar: a closed day is indistinguishable from an
    # outage and reads as a breach, which is the honest default.
    venue: str | None = None
    # Calendar days after D on which D's observation closes: 1 for a bar
    # that runs to the local midnight ending D (Yahoo FX, B20 #482).
    close_day_offset: int = 0

    @property
    def granularity(self) -> Granularity:
        if self.timezone is None or self.close_local is None:
            return Granularity.DAY
        return Granularity.SESSION_CLOSE

    def instant(self, observed_on: date) -> datetime | None:
        """The observation instant for ``observed_on``, or None if day-granular."""
        if self.timezone is None or self.close_local is None:
            return None
        return datetime.combine(
            observed_on + timedelta(days=self.close_day_offset),
            time(*self.close_local),
            tzinfo=ZoneInfo(self.timezone),
        )

    def local_date(self, at: datetime) -> date | None:
        """``at`` as a venue-local calendar date, or None without a timezone."""
        if self.timezone is None:
            return None
        return at.astimezone(ZoneInfo(self.timezone)).date()

    def session_of(self, instant: datetime) -> date | None:
        """The session date D whose observation instant is ``instant``.

        The inverse of :meth:`instant`: the venue-local date, less the close
        day offset. Without it a bar closing at midnight would be read as
        the next day's session.
        """
        day = self.local_date(instant)
        if day is None:
            return None
        return day - timedelta(days=self.close_day_offset)

    def is_closure(self, day: date) -> bool | None:
        """True if ``day`` is a declared holiday; None if the calendar is unknown.

        Weekends are not closures: they need no calendar and every
        board-price schedule already runs around them.
        """
        if self.venue is None:
            return None
        from latency.calendars import venue_closures

        closures = venue_closures(self.venue, day.year)
        if closures is None:
            return None
        return day in closures

    def latest_completed_session(self, at: datetime) -> date | None:
        """The newest session whose close is at or before ``at``.

        None where it cannot be known: a day-granular clock, no venue
        calendar, or a calendar that does not cover the days walked. Walks
        back at most 45 days — longer than any declared closure plus its
        weekends — and raises past that, because a calendar claiming six
        weeks without a session is wrong, not quiet.
        """
        if self.timezone is None or self.close_local is None or self.venue is None:
            return None
        day = at.astimezone(ZoneInfo(self.timezone)).date()
        for _ in range(45):
            closed = self.is_closure(day)
            if closed is None:
                return None
            if day.weekday() < 5 and not closed:
                close = self.instant(day)
                assert close is not None
                if close <= at:
                    return day
            day -= timedelta(days=1)
        raise ValueError(
            f"no {self.venue} session found in the 45 days before {at.isoformat()}; "
            "the closure calendar is wrong"
        )


@dataclass(frozen=True)
class BarFinality:
    """When a provider's bar labelled D stops being unfinished.

    The settlement guard's own rule (``fetchers._settlement.SessionRule``
    ``.final_at``), restated from the same config constants because this
    module is stdlib-only; tests/test_latency_ice.py pins the two equal for
    every label of two years. ``close_local`` on the label moved
    ``close_weekday_offset`` weekdays forward, then ``close_day_offset``
    calendar days.
    """

    timezone: str
    close_local: tuple[int, int]
    close_day_offset: int
    close_weekday_offset: int = 0

    def final_at(self, label: date) -> datetime:
        day = label
        for _ in range(self.close_weekday_offset):
            day += timedelta(days=1)
            while day.weekday() >= 5:
                day += timedelta(days=1)
        day += timedelta(days=self.close_day_offset)
        return datetime.combine(day, time(*self.close_local), tzinfo=ZoneInfo(self.timezone))


@dataclass(frozen=True)
class LayerLatency:
    """One trader-critical layer's latency specification.

    ``finality`` is set where the provider's floor is not one constant: the
    declared ``provider_delay`` is then the floor of a bar whose next weekday
    follows it directly, and each measurement takes its own bar's floor from
    the rule (``LayerMeasurement.provider_floor``).
    """

    layer: str
    latency_class: LatencyClass
    clock: ObservationClock
    provider_delay: timedelta
    provider_delay_basis: str
    finality: BarFinality | None = None

    @property
    def objective(self) -> LatencyObjective:
        return OBJECTIVES[self.latency_class]


_CBOT = ObservationClock("America/Chicago", (13, 15), venue="cme")
# The same instant the settlement guard closes the bar at — read from config,
# never restated, so the age and the guard cannot disagree.
_FX_CLOSE = ObservationClock(
    FX_SESSION_TIMEZONE, FX_SESSION_CLOSE_LOCAL, close_day_offset=FX_SESSION_CLOSE_DAY_OFFSET
)

# FX. Yahoo publishes no service level for the London-day bar; the guard
# keeps it until London midnight (the clock above); whether Yahoo re-serves a
# changed close after it is what scripts/measure_fx_bar_finalisation.py
# measures (#502).
# The 30 minutes below is the *working* figure used to separate cadence wait
# from provider delay, and it is deliberately tight: understating the
# provider's share attributes the remainder to us, which is the direction
# that keeps us honest about our own schedule. (This basis once cited a
# 2026-08-19 03:45 UTC probe that "found the 2026-08-18 CBOT session
# complete". 03:45 UTC was 23:45 in New York, before Yahoo finishes the bar,
# so that probe read a live bar — B47 #622.)
_YAHOO_BASIS = (
    "Yahoo publishes no service level for the FX London-day bar. The guard "
    "keeps it until London midnight; 30 minutes after that is used as the "
    "working floor: understating the provider's share attributes the rest to "
    "us, which is the conservative direction for judging our own schedule."
)

# B47 (#622): Yahoo's futures bar labelled D is final only at 00:00 New York
# on D+1 — the instant the settlement guard (config.EXCHANGE_BAR_*) keeps it
# from. Measured, not a working figure: 855 soy values captured between the
# settlement and that midnight were later changed, and none captured after
# it. So the provider's share of a board price's age is the whole interval
# from the 13:15 CT settlement to that midnight. That is 9h45m in both
# seasons, because Chicago and New York change clocks on the same Sunday
# morning, after the Saturday-labelled bar has closed. tests/test_latency.py
# pins it against the guard's own rule for every day of a year.
_CBOT_PROVIDER_DELAY = timedelta(hours=9, minutes=45)
_YAHOO_FUTURES_BASIS = (
    "Yahoo's CBOT/CME daily bar labelled D carries the day session's last trade "
    "and then the overnight session's live trades until 00:00 America/New_York "
    "on D+1, when it becomes the settlement (B47 #622, measured over every "
    "committed contract_bars snapshot: no value read after that midnight was "
    "ever revised). The settlement guard keeps the bar until then, so 13:15 CT "
    "to New York midnight — 9h45m — is the provider's, not our schedule's."
)

# B48 (#626): Yahoo's ICE US bar labelled D is final at 00:00 New York ending
# the next weekday after D — the guard's ICE rule, read from the same config.
# The observation is the later of the two closes, 14:20 New York (Cotton No. 2;
# Sugar No. 11 closes 13:00, ICE Futures U.S. Regular Trading Hours, September
# 2026), so a sugar age is a lower bound by up to 80 minutes — the same
# direction as a day-granular clock. No ICE closure calendar is declared: an
# ICE holiday reads as a breach (latency.calendars, #399).
_ICE_CLOSE = ObservationClock("America/New_York", (14, 20))
_ICE_FINAL = BarFinality(
    EXCHANGE_BAR_TIMEZONE,
    EXCHANGE_BAR_CLOSE_LOCAL,
    EXCHANGE_BAR_CLOSE_DAY_OFFSET,
    ICE_US_BAR_CLOSE_WEEKDAY_OFFSET,
)
_ICE_PROVIDER_DELAY = timedelta(hours=33, minutes=40)
_YAHOO_ICE_BASIS = (
    "Yahoo's ICE US cotton/sugar bar labelled D is final only at 00:00 "
    "America/New_York ending the next weekday after D (B48 #626: 19 values "
    "served after New York midnight D+1 were later revised; none served after "
    "this cutoff). From the 14:20 New York close that is 33h40m for a Mon-Thu "
    "bar and the weekend more for a Friday bar (to Tuesday 00:00), all of it "
    "the provider's."
)

ICE_SOFTS = "ice_softs"
"""The ICE CT/SB latency entry (#669). Not a layer: it is carved out of the
CBOT board layers' ICE rows, whose own observed_at is the newest bar of any
ticker — always the CBOT session, one weekday newer than ICE's."""

ICE_SOFTS_COMMODITIES: tuple[str, ...] = ("Sugar", "Cotton")
"""The commodities the ICE entry is measured from: every Layer 1 commodity
the guard routes to the ICE rule (pinned by tests/test_latency_ice.py)."""

CBOT_BOARD_LAYERS: tuple[str, ...] = ("prices", "forward_curve")
"""The CBOT board: the layers the 'board' refresh slot fetches and gates on,
and whose session date the masthead states (owner decision on #622).
scripts/refresh_slot.py restates the tuple (its job runs before any install);
tests/test_refresh_slot.py pins the two equal."""

CBOT_BOARD_COMMODITIES: tuple[str, ...] = ("Soybeans", "Soybean Oil", "Soybean Meal")
"""Whose session the masthead's "CBOT session" names: the soy complex this
product is for. Not the layer's observed_at, which is the newest bar of any
of its ten tickers (cattle, sugar, palm…) and can be a session soy lacks."""

LAYER_LATENCIES: tuple[LayerLatency, ...] = (
    LayerLatency("prices", LatencyClass.BOARD_PRICE, _CBOT, _CBOT_PROVIDER_DELAY, _YAHOO_FUTURES_BASIS),
    LayerLatency(
        "forward_curve", LatencyClass.BOARD_PRICE, _CBOT, _CBOT_PROVIDER_DELAY, _YAHOO_FUTURES_BASIS
    ),
    LayerLatency(
        "dce", LatencyClass.BOARD_PRICE,
        ObservationClock("Asia/Shanghai", (15, 0), venue="dce"),
        timedelta(hours=2),
        "AKShare republishes the DCE/CZCE daily file after the 15:00 CST close; "
        "no publication timestamp is exposed, so two hours is a stated working "
        "assumption rather than a measurement.",
    ),
    LayerLatency(
        ICE_SOFTS, LatencyClass.ICE_SOFTS, _ICE_CLOSE, _ICE_PROVIDER_DELAY, _YAHOO_ICE_BASIS,
        finality=_ICE_FINAL,
    ),
    LayerLatency("currencies", LatencyClass.FX, _FX_CLOSE, timedelta(minutes=30), _YAHOO_BASIS),
    # Physical legs. Each hour below is the source's own observed publication
    # window as recorded in the deploy workflow's schedule reasoning; none of
    # these sources stamps a time on the datum itself.
    LayerLatency(
        "cepea", LatencyClass.PHYSICAL_ORIGIN,
        ObservationClock("America/Sao_Paulo", (18, 0)),
        timedelta(0),
        "CEPEA/ESALQ publishes day D's indicator after 21:01 UTC on D; Noticias "
        "Agricolas republishes it server-rendered within minutes. The publication "
        "hour IS the observation hour for an assessment, so there is no separable "
        "provider delay on top of it.",
    ),
    LayerLatency(
        "agrural", LatencyClass.PHYSICAL_ORIGIN,
        ObservationClock("America/Sao_Paulo", (15, 0)),
        timedelta(0),
        "AgRural posts the Paranagua port bid during the Brazilian afternoon; "
        "an assessment's publication is its observation.",
    ),
    LayerLatency(
        "gulf_bids", LatencyClass.PHYSICAL_ORIGIN,
        ObservationClock("America/Chicago", (13, 48)),
        timedelta(0),
        "AMS report 3147 lands ~18:48 UTC (13:48 CT), per the deploy workflow's "
        "own scheduling note. Published bids are the observation.",
    ),
    LayerLatency(
        "us_processor_cash", LatencyClass.PHYSICAL_ORIGIN, ObservationClock(),
        timedelta(0),
        "AMS 3511 collects processor asks Monday-Friday and publishes Friday "
        "afternoon; the row is keyed by that Friday. MARS stamps the publication "
        "with a time of day but not a zone, so no hour is claimed here.",
    ),
    LayerLatency(
        "sea_india", LatencyClass.PHYSICAL_ORIGIN, ObservationClock(),
        timedelta(days=1),
        "SEA's weekly comparative-rate sheet is dated by its 'as on' day and "
        "uploaded to its media library the same evening or up to three days "
        "later (Friday sheets often the next Monday); no time of day is printed.",
    ),
    LayerLatency(
        "magyp_fob", LatencyClass.PHYSICAL_ORIGIN,
        ObservationClock("America/Argentina/Buenos_Aires", (12, 5)),
        timedelta(0),
        "MAGyP's official FOB circular publishes after ~15:05 UTC (12:05 ART). An "
        "administered minimum is published, not observed and then published.",
    ),
    LayerLatency(
        "safex", LatencyClass.PHYSICAL_ORIGIN,
        ObservationClock("Africa/Johannesburg", (12, 0)),
        timedelta(hours=2),
        "SAFEX grain futures close 12:00 SAST; Grain SA's free table republishes "
        "the last traded price afterwards with no stated lag, so two hours is a "
        "working assumption. Note the stored number is a last trade, not a "
        "settlement (see LAYERS.md Layer 18).",
    ),
    LayerLatency(
        "jse_mtm", LatencyClass.PHYSICAL_ORIGIN,
        ObservationClock(JSE_MTM_TIMEZONE, (12, 0)),
        timedelta(hours=5),
        "SAFEX grain futures close 12:00 SAST and the MTM is struck at the close; "
        "the JSE's NEW DAYAGR.xls for 2026-12-01 was written ~16:27 SAST (file "
        "metadata, one observation), and the fetcher expects session D only from "
        "17:00 SAST, so five hours is the working provider delay (LAYERS.md 18b).",
    ),
    LayerLatency(
        "india_domestic", LatencyClass.PHYSICAL_ORIGIN,
        ObservationClock("Asia/Kolkata", (18, 0)),
        timedelta(hours=6),
        "Agmarknet arrivals are reported through the trading day; 18:00 IST is "
        "the working close of reporting. The fetcher stores a day only once it "
        "has ended in IST (MANDI_MIN_AGE_DAYS), so the earliest a row can be "
        "stored is midnight IST — six hours after the clock. Late uploads are "
        "folded in by the next run's month-long re-read, so the stored median "
        "can still firm up the day after.",
    ),
    LayerLatency(
        "conab_precos", LatencyClass.PHYSICAL_ORIGIN, ObservationClock(),
        timedelta(0),
        "CONAB's weekly farmgate file carries a week-ending date and no hour.",
    ),
    LayerLatency(
        "ec_oilseeds", LatencyClass.PHYSICAL_ORIGIN, ObservationClock(),
        timedelta(hours=24),
        "The EC observatory workbook is Wednesday-dated and published the "
        "following day; the workbook carries no time.",
    ),
    # Fundamentals and macro. All day-granular: a marketing-year or
    # week-ending key has no hour, and inventing one would be the false
    # precision this module exists to avoid.
    LayerLatency(
        "fred", LatencyClass.FUNDAMENTALS, ObservationClock(), timedelta(hours=24),
        "FRED's daily series carry a one-day publication lag against their "
        "observation date and no intraday timestamp.",
    ),
    LayerLatency(
        "cot", LatencyClass.FUNDAMENTALS, ObservationClock(), timedelta(days=3),
        "The CFTC releases Friday 15:30 ET reporting the previous Tuesday, so "
        "the observation is three days old at the moment it becomes available.",
    ),
    LayerLatency(
        "export_sales", LatencyClass.FUNDAMENTALS, ObservationClock(), timedelta(days=6),
        "FAS releases Thursday 08:30 ET for the week ending the previous "
        "Thursday.",
    ),
    LayerLatency(
        "crush_inspections", LatencyClass.FUNDAMENTALS, ObservationClock(), timedelta(days=4),
        "AMS publishes export inspections Monday for the week ending the "
        "previous Thursday.",
    ),
    LayerLatency(
        "gtr_ocean_freight", LatencyClass.FUNDAMENTALS, ObservationClock(), timedelta(days=14),
        "AMS publishes the Grain Transportation Report's ocean-freight table "
        "monthly, assessed by a broker for the prior period.",
    ),
    LayerLatency(
        "epa_rfs", LatencyClass.FUNDAMENTALS, ObservationClock(), timedelta(days=45),
        "EPA posts each production month's RIN generation around the middle "
        "of the next month and reloads its weekly RIN prices monthly, about "
        "four weeks behind the transfer week.",
    ),
    LayerLatency(
        "comexstat", LatencyClass.FUNDAMENTALS, ObservationClock(), timedelta(days=4),
        "MDIC releases a month's customs exports on a set calendar date early "
        "in the following month (2026: 4 Sep, 6 Oct, 6 Nov, 4 Dec), dated by "
        "month_end and carrying no time.",
    ),
    LayerLatency(
        "anec", LatencyClass.FUNDAMENTALS, ObservationClock(), timedelta(0),
        "ANEC's weekly report is dated by its newest window, the scheduled "
        "(line-up) week, which it posts mid-week before that week ends — so "
        "the age is negative on the day it lands. Cadence has been irregular "
        "since the 2026 site move (week 45 posted 2026-11-19; weeks 42-44 only "
        "in a compilation). No time of day is printed.",
    ),
    LayerLatency(
        "nass_fats_oils", LatencyClass.FUNDAMENTALS, ObservationClock(), timedelta(days=31),
        "NASS releases a month's Fats & Oils around the 1st of the month after "
        "next (15:00 ET, from its own calendar), dated by month_end and "
        "carrying no time.",
    ),
    LayerLatency(
        "gtr_vessels", LatencyClass.FUNDAMENTALS, ObservationClock(), timedelta(days=4),
        "The GTR vessel lineup is weekly, published for the week just ended.",
    ),
    LayerLatency(
        "weather", LatencyClass.WEATHER, ObservationClock(), timedelta(hours=6),
        "Open-Meteo reanalysis lands within hours of the observation day; the "
        "frame also carries forecast rows, whose age is negative by design.",
    ),
    LayerLatency(
        "river_us", LatencyClass.WEATHER, ObservationClock(), timedelta(hours=24),
        "NWPS republishes the USACE/USGS stage within the hour, but the stored "
        "value is a completed river day: the current day is a partial "
        "aggregate and is dropped, so the newest observation is D-1.",
    ),
    LayerLatency(
        "river_ar", LatencyClass.WEATHER, ObservationClock(), timedelta(hours=24),
        "INA publishes the Prefectura reading for 00:00 local during the "
        "morning of the same day; the probe on 2026-08-21 carried the series "
        "to 2026-08-20, so one day is the working assumption, not zero.",
    ),
    LayerLatency(
        "cyclones_nhc", LatencyClass.WEATHER, ObservationClock(), timedelta(hours=12),
        "The advisory in hand at the daily read; agencies re-issue every 6 h "
        "(12 h in the Southern Hemisphere).",
    ),
    LayerLatency(
        "cyclones_jtwc", LatencyClass.WEATHER, ObservationClock(), timedelta(hours=12),
        "The advisory in hand at the daily read; agencies re-issue every 6 h "
        "(12 h in the Southern Hemisphere).",
    ),
)

LATENCY_CLASS_BY_LAYER: dict[str, LatencyClass] = {
    spec.layer: spec.latency_class for spec in LAYER_LATENCIES
}

LAYER_LATENCY_BY_KEY: dict[str, LayerLatency] = {
    spec.layer: spec for spec in LAYER_LATENCIES
}

TRADER_CRITICAL_LAYERS: tuple[str, ...] = tuple(spec.layer for spec in LAYER_LATENCIES)


# ---------------------------------------------------------------------------
# Measurements
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class StageStamps:
    """The instants one layer's newest datum passed through.

    Every field is optional and a missing one yields ``Verdict.UNKNOWN``
    rather than a default. A latency computed against a fabricated stamp is
    worse than no latency at all: it reads as a measurement.
    """

    observed_at: datetime | None = None
    fetch_started_at: datetime | None = None
    fetch_completed_at: datetime | None = None
    stored_at: datetime | None = None
    generated_at: datetime | None = None
    published_at: datetime | None = None


def _delta(start: datetime | None, end: datetime | None) -> timedelta | None:
    if start is None or end is None:
        return None
    return end - start


@dataclass(frozen=True)
class LayerMeasurement:
    """One layer's measured chain, plus the verdict against its objective."""

    spec: LayerLatency
    stamps: StageStamps
    granularity: Granularity
    status: str = "success"

    @property
    def layer(self) -> str:
        return self.spec.layer

    @property
    def acquisition(self) -> timedelta | None:
        """Observation -> fetch completed. Provider delay plus our own wait."""
        return _delta(self.stamps.observed_at, self.stamps.fetch_completed_at)

    @property
    def fetch_duration(self) -> timedelta | None:
        return _delta(self.stamps.fetch_started_at, self.stamps.fetch_completed_at)

    @property
    def processing(self) -> timedelta | None:
        """Fetch completed -> stored. Ours."""
        return _delta(self.stamps.fetch_completed_at, self.stamps.stored_at)

    @property
    def publication(self) -> timedelta | None:
        """Stored -> publicly readable. Ours: analysis, generation, deploy."""
        return _delta(self.stamps.stored_at, self.stamps.published_at)

    @property
    def pipeline(self) -> timedelta | None:
        """Fetch completed -> publicly readable. The budget a code change moves."""
        return _delta(self.stamps.fetch_completed_at, self.stamps.published_at)

    @property
    def end_to_end(self) -> timedelta | None:
        return _delta(self.stamps.observed_at, self.stamps.published_at)

    @property
    def cadence_wait(self) -> timedelta | None:
        """The share of ``acquisition`` we chose, by deciding how often to run.

        ``acquisition`` minus the declared provider delay, floored at zero.
        A zero here does not prove the provider was the whole story — it
        means acquisition came in at or under the declared floor, so nothing
        is attributable to our schedule on the evidence available.
        """
        acquired = self.acquisition
        if acquired is None:
            return None
        remainder = acquired - self.provider_floor
        return max(remainder, timedelta(0))

    @property
    def provider_floor(self) -> timedelta:
        """The provider's share of this bar's acquisition.

        The declared ``provider_delay``, except under a ``finality`` rule,
        where it is this bar's own: its final instant less its observation.
        """
        finality, observed = self.spec.finality, self.stamps.observed_at
        if finality is None or observed is None:
            return self.spec.provider_delay
        session = self.spec.clock.session_of(observed)
        assert session is not None  # a finality rule needs a session clock
        return finality.final_at(session) - observed

    @property
    def acquisition_target(self) -> timedelta:
        """The objective's acquisition target for this bar.

        The class target is set against the declared floor; a bar whose own
        floor is longer (an ICE Friday bar, final on Tuesday) gets the
        difference added, because that time is the provider's.
        """
        return self.spec.objective.acquisition_target + (
            self.provider_floor - self.spec.provider_delay
        )

    def _verdict(self, measured: timedelta | None, target: timedelta) -> Verdict:
        if measured is None:
            return Verdict.UNKNOWN
        return Verdict.MEETS if measured <= target else Verdict.BREACHES

    @property
    def acquisition_verdict(self) -> Verdict:
        return self._verdict(self.acquisition, self.acquisition_target)

    @property
    def pipeline_verdict(self) -> Verdict:
        return self._verdict(self.pipeline, self.spec.objective.pipeline_target)

    @property
    def end_to_end_verdict(self) -> Verdict:
        return self._verdict(
            self.end_to_end, self.acquisition_target + self.spec.objective.pipeline_target
        )

    @property
    def venue_closed(self) -> bool:
        """The venue has held no session since the bar we hold, per its calendar.

        True only when all three hold: the clock has a declared calendar
        covering the days in question; the observed bar is the newest
        session that had closed by the time we fetched; and at least one
        declared closure day (a weekday holiday, not a weekend) lies between
        that session and the fetch. A weekend alone is not a closure here —
        every board-price schedule already runs around weekends, and a
        Monday fetch holding Friday's bar is a schedule question, not a
        holiday. False whenever any of that cannot be established: an
        unknown calendar never excuses a breach.
        """
        observed, fetched = self.stamps.observed_at, self.stamps.fetch_completed_at
        if observed is None or fetched is None:
            return False
        clock = self.spec.clock
        latest = clock.latest_completed_session(fetched)
        if latest is None:
            return False
        observed_on = clock.session_of(observed)
        fetched_on = clock.local_date(fetched)
        if observed_on != latest or fetched_on is None:
            return False
        day = observed_on + timedelta(days=1)
        while day <= fetched_on:
            closed = clock.is_closure(day)
            if closed is None:
                return False
            if closed and day.weekday() < 5:
                return True
            day += timedelta(days=1)
        return False

    @property
    def closure_basis(self) -> str | None:
        """Where the calendar behind a CLOSED verdict came from; None otherwise."""
        if not self.venue_closed:
            return None
        clock = self.spec.clock
        fetched = self.stamps.fetch_completed_at
        assert clock.venue is not None and fetched is not None
        from latency.calendars import closure_basis

        year = clock.local_date(fetched)
        assert year is not None
        return closure_basis(clock.venue, year.year)

    @property
    def verdict(self) -> Verdict:
        """The layer's overall standing — the worst of its parts.

        UNKNOWN outranks MEETS: a chain with a missing stamp has not been
        shown to meet anything. CLOSED replaces an acquisition breach only
        when the venue's own calendar says it held no session to be late
        for; a pipeline breach is ours and is never excused by a holiday.
        """
        acquisition, pipeline = self.acquisition_verdict, self.pipeline_verdict
        if pipeline is Verdict.BREACHES:
            return Verdict.BREACHES
        if acquisition is Verdict.BREACHES:
            if not self.venue_closed:
                return Verdict.BREACHES
            # The holiday excuses acquisition; it says nothing about our own
            # leg, so an unmeasured pipeline stays unmeasured.
            return Verdict.CLOSED if pipeline is Verdict.MEETS else Verdict.UNKNOWN
        if Verdict.UNKNOWN in (acquisition, pipeline):
            return Verdict.UNKNOWN
        return Verdict.MEETS


def _newest_session_at(clock: ObservationClock, at: datetime) -> date | None:
    """The newest session whose close is at or before ``at``.

    The venue calendar where one is declared; otherwise every weekday is
    taken as a session — which makes an undeclared holiday look like a missed
    bar, the conservative direction for anything that would excuse a breach.
    """
    if clock.venue is not None:
        return clock.latest_completed_session(at)
    if clock.timezone is None or clock.close_local is None:
        return None
    day = clock.local_date(at)
    assert day is not None
    for _ in range(7):
        close = clock.instant(day)
        if day.weekday() < 5 and close is not None and close <= at:
            return day
        day -= timedelta(days=1)
    return None


def started_after_objective(
    spec: LayerLatency, observed_at: datetime | None, fetch_started_at: datetime | None
) -> bool:
    """True when the fetch began after the acquisition objective had lapsed.

    That is a breach no run could have avoided once it started — GitHub's
    scheduler start delay, not the data and not our pipeline. Proven only
    when the held bar is the newest session as of the fetch start (a stale
    upstream bar is a data problem and stays a breach) and the clock has a
    session close to measure from. Any missing stamp means not proven.
    Under a ``finality`` rule "newest" is the newest bar the rule had made
    final, and the target is that bar's own (``acquisition_target``).
    """
    if observed_at is None or fetch_started_at is None:
        return False
    clock = spec.clock
    if clock.granularity is not Granularity.SESSION_CLOSE:
        return False
    newest: date | None
    if spec.finality is not None:
        # The newest bar the provider had made final, not the newest that had
        # closed: under the ICE rule the latter is never the one held (#669).
        newest = _newest_final_session(spec.finality, fetch_started_at)
    else:
        newest = _newest_session_at(clock, fetch_started_at)
    if newest is None or clock.session_of(observed_at) != newest:
        return False
    measured = LayerMeasurement(
        spec=spec, stamps=StageStamps(observed_at=observed_at), granularity=clock.granularity
    )
    return fetch_started_at - observed_at > measured.acquisition_target


def _newest_final_session(finality: BarFinality, at: datetime) -> date:
    """The newest weekday label whose bar the rule had made final by ``at``."""
    day = at.astimezone(ZoneInfo(finality.timezone)).date()
    while day.weekday() >= 5 or finality.final_at(day) > at:
        day -= timedelta(days=1)
    return day


def age_at(measurement: LayerMeasurement, now: datetime) -> timedelta | None:
    """How old the newest observation is *right now*, as a reader sees it.

    This is the number that belongs on a page. ``end_to_end`` describes the
    journey of one datum; this describes the staleness of what is currently
    on screen, which keeps growing after publication and is what a reader is
    actually deciding on.
    """
    if measurement.stamps.observed_at is None:
        return None
    return now - measurement.stamps.observed_at


def format_delta(value: timedelta | None) -> str:
    """Human-readable, sign-preserving. Negative is real: forecast rows."""
    if value is None:
        return "unknown"
    total = int(value.total_seconds())
    sign = "-" if total < 0 else ""
    total = abs(total)
    days, rem = divmod(total, 86_400)
    hours, rem = divmod(rem, 3_600)
    minutes = rem // 60
    if days:
        return f"{sign}{days}d {hours}h"
    if hours:
        return f"{sign}{hours}h {minutes}m"
    return f"{sign}{minutes}m"
