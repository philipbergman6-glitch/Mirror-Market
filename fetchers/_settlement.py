"""Settlement guard for yfinance daily bars.

yfinance emits a row for the *current* session the moment trading starts,
so a pipeline run that lands mid-session reads an unfinished bar as if it
were a close. It self-heals on the next run (``INSERT OR REPLACE``), but
the dashboard published on day D carries day D's partial print labelled as
day D's close — the number a trader actually reads.

This module drops that row until the venue has settled. It is applied at
``fetchers.yfinance.fetch_one``, the single choke point every yfinance
frame flows through (Layer 1 prices, Layer 7 currencies, Layer 11 forward
curve contracts).

The guard is deliberately time-based rather than value-based: there is no
field on a Yahoo bar that says "settled", and a heuristic on volume or
range would be the same class of silent guess the guard exists to remove.
A dropped bar is a visible gap plus a WARNING; a stored partial is a wrong
number that looks right.

Three rules, one shape
----------------------
A ``SessionRule`` answers exactly one question: **which session date is the
newest one that has finished?** Every row labelled after that answer is an
unfinished bar and is dropped. All three rules here are the same function
over a different (timezone, close-time, close-day, close-weekday) setting:

``EXCHANGE_SESSION``
    CME/CBOT futures. **Not the settlement time**: Yahoo's futures bar
    labelled D is finished at 00:00 ``America/New_York`` on D+1
    (``config.EXCHANGE_BAR_*``, B47 #622). Until then the row labelled D is
    live. From D's settlement to 19:00 CT it holds the day session's *last
    trade*. From 19:00 CT, when the overnight session opens trade date D+1,
    it holds those overnight trades, **folded into the row labelled D**:
    Yahoo serves no D+1 row before New York midnight, so there is no
    later-labelled row for the guard to drop. At New York midnight the D+1
    row appears and the D row becomes the settlement. Measured over every
    committed snapshot of ``data/history/contract_bars.csv``: no CBOT or CME
    value still served after New York midnight was ever changed, and 855 soy
    values captured before it were (worst +31.97 USD/MT, ZLZ26 2026-08-27).
    ICE US softs are unfinished before New York midnight too but not always
    final after it, so they have their own rule.

``ICE_US_SESSION``
    ICE US cotton and sugar. The same New York midnight, one **weekday**
    later: the bar labelled D is final at 00:00 ``America/New_York`` ending
    the next weekday after D (B48 #626). The New York-midnight rule is
    necessary here, not sufficient: 19 values Yahoo served after New York
    midnight on D+1 — Fridays revised by the Monday, a Monday bar revised at
    13:47-14:36 New York on the Tuesday — were later changed. None served
    after this cutoff ever was (``config.ICE_US_BAR_CLOSE_WEEKDAY_OFFSET``
    has the measurement). Weekdays, not ICE sessions: across an ICE holiday
    the rule is unmeasured. ``exchange_rule_for`` is where a ticker is
    matched to it.

``FX_SESSION``
    Spot FX. There is no settlement at all, and Yahoo's daily FX bar is a
    **London calendar day**: the bar labelled D runs 00:00 -> 23:59 London
    and is unfinished until London midnight ending D (B20 #482, measured
    from the chart API's own ``exchangeTimezoneName`` and
    ``currentTradingPeriod``). Its close therefore falls the day *after* its
    label, which is what ``close_day_offset`` expresses.

Volume is final later than the close
------------------------------------
A futures bar the guard keeps can still carry the **previous session's
volume** (#681): Yahoo serves D-1's volume on the newest bar until the next
weekday's session is over. ``withhold_unfinal_volume`` (also at
``fetch_one``, futures only) withholds a volume until ``VOLUME_FINAL`` and
withholds a young newest bar's volume equal to the prior bar's. The bar
itself stays.

Splitting them is not tidiness. The guard used to ask one question —
"has Chicago settled?" — and answer it for FX too, which is wrong in both
directions and was **measured wrong live on 2026-08-19 at 03:45 UTC**
(22:45 Chicago, 23:45 New York): ``BRL=X`` returned a bar labelled
2026-08-19 whose High equalled its Open and whose Low equalled its Close —
an FX day less than four hours old. Chicago local time was past 14:30, so
the old guard declared the session settled and stored that partial bar as
the day's FX close. Every ``home_per_mt`` leg on the site converts at "that
row's own date", so a wrong FX close is a wrong landed cost on every
physical origin, not merely a wrong FX cell.

The old rule also failed on the futures side for the same underlying
reason. It dropped rows *equal to* the Chicago local date, so once the
overnight session produced a bar labelled D+1 it compared unequal to D, and
survived. Asking for the newest finished session instead of the current
local date closed that hole with one comparison — but the exchange rule's
first clock, 14:30 Chicago ("after the latest settlement we pull"), assumed
the D+1 row exists from 19:00 CT. Before New York midnight it does not, so
that rule kept the last trade and then the live overnight print as D's
close for up to 8.5 hours every session (B47 #622, above).

The FX rule's first calendar was itself wrong (B20 #482). It assumed a
17:00 New York session; the bar is a London day, so from 17:00 New York to
London midnight — 21:00->23:00 UTC in summer, 22:00->00:00 UTC in winter —
the guard kept a bar with up to two hours still to run. Measured in the
stored freshness stamps: currencies stored at 21:21 UTC on 2026-10-07 and
22:06 UTC on 2026-10-15 both carried that day's London bar.
"""

from __future__ import annotations

import logging
from dataclasses import dataclass
from datetime import date, datetime, time, timedelta, timezone
from zoneinfo import ZoneInfo

import numpy as np
import pandas as pd

from config import (
    COMMODITY_TICKERS,
    EXCHANGE_BAR_CLOSE_DAY_OFFSET,
    EXCHANGE_BAR_CLOSE_LOCAL,
    EXCHANGE_BAR_TIMEZONE,
    EXCHANGE_BAR_VOLUME_CARRY_WEEKDAYS,
    EXCHANGE_BAR_VOLUME_WEEKDAY_OFFSET,
    FORWARD_CURVE_CONTRACTS,
    FX_SESSION_CLOSE_DAY_OFFSET,
    FX_SESSION_CLOSE_LOCAL,
    FX_SESSION_TIMEZONE,
    FX_SESSION_WEEKDAYS,
    ICE_US_BAR_CLOSE_WEEKDAY_OFFSET,
    ICE_US_YAHOO_EXCHANGE,
)

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class SessionRule:
    """When a venue's daily bar labelled D stops being an unfinished bar.

    ``name`` appears in the WARNING a dropped bar logs, so a reader can tell
    which rule made the call without opening this file.

    ``close_day_offset`` is how many calendar days after its label a bar
    closes: 0 for an exchange session that settles on its own trade date,
    1 for a bar that runs to the local midnight ending its label date.

    ``close_weekday_offset`` moves the label forward by that many weekdays
    (Monday-Friday) *before* ``close_day_offset`` applies: 1 with a day
    offset of 1 is "the midnight ending the next weekday" (ICE, B48 #626).

    ``session_weekdays`` is the set of label weekdays (Monday = 0) a real
    bar can carry, or ``None`` for no such rule. A row labelled any other
    weekday is not a session at all, finished or not — for FX it is Yahoo's
    weekend live row (B26 #496) — and is dropped whatever the clock says.
    """

    name: str
    timezone: str
    close_local: tuple[int, int]
    close_day_offset: int = 0
    session_weekdays: frozenset[int] | None = None
    close_weekday_offset: int = 0

    def __post_init__(self) -> None:
        if self.close_day_offset < 0:
            raise ValueError(
                f"{self.name}: close_day_offset must be >= 0, got {self.close_day_offset} "
                "— a bar cannot close before the day it is labelled with"
            )
        if self.close_weekday_offset < 0:
            raise ValueError(
                f"{self.name}: close_weekday_offset must be >= 0, got "
                f"{self.close_weekday_offset} — a bar cannot close before the day it is labelled with"
            )
        if self.session_weekdays is not None and (
            not self.session_weekdays or not self.session_weekdays <= frozenset(range(7))
        ):
            raise ValueError(
                f"{self.name}: session_weekdays must be a non-empty subset of 0-6 "
                f"(Monday = 0), got {sorted(self.session_weekdays)}"
            )

    @property
    def close_time(self) -> time:
        return time(*self.close_local)

    def local_now(self, now: datetime) -> datetime:
        return now.astimezone(ZoneInfo(self.timezone))

    def final_at(self, label: date) -> datetime:
        """The instant the bar labelled ``label`` stops being unfinished.

        ``close_local`` on ``label`` moved ``close_weekday_offset`` weekdays
        forward, then ``close_day_offset`` calendar days.
        """
        day = label
        for _ in range(self.close_weekday_offset):
            day += timedelta(days=1)
            while day.weekday() >= 5:
                day += timedelta(days=1)
        day += timedelta(days=self.close_day_offset)
        return datetime.combine(day, self.close_time, tzinfo=ZoneInfo(self.timezone))

    def last_settled_session(self, now: datetime) -> date:
        """The newest session date whose bar has finished at ``now``.

        The newest label whose :meth:`final_at` is at or before ``now``,
        found by walking back from the local date — ``final_at`` never
        decreases with the label, so the first label found is the newest.
        Calendar labels, not business days: a weekend or holiday label simply
        has no row to drop, so skipping them would buy nothing and would
        need a holiday calendar the guard has no business owning.
        """
        label = self.local_now(now).date()
        while self.final_at(label) > now:
            label -= timedelta(days=1)
        return label

    def is_session_day(self, label: date) -> bool:
        """Can a real bar carry this label date at all?"""
        return self.session_weekdays is None or label.weekday() in self.session_weekdays


# CME/CBOT futures. Not the settlement — the New York midnight after it,
# when Yahoo's bar labelled D stops carrying live trades (B47 #622; see
# config.EXCHANGE_BAR_TIMEZONE for the per-venue evidence).
EXCHANGE_SESSION = SessionRule(
    name="exchange bar final",
    timezone=EXCHANGE_BAR_TIMEZONE,
    close_local=EXCHANGE_BAR_CLOSE_LOCAL,
    close_day_offset=EXCHANGE_BAR_CLOSE_DAY_OFFSET,
)

# ICE US softs. The same New York midnight, one weekday later (B48 #626; see
# config.ICE_US_BAR_CLOSE_WEEKDAY_OFFSET for the measurement).
ICE_US_SESSION = SessionRule(
    name="ICE US bar final",
    timezone=EXCHANGE_BAR_TIMEZONE,
    close_local=EXCHANGE_BAR_CLOSE_LOCAL,
    close_day_offset=EXCHANGE_BAR_CLOSE_DAY_OFFSET,
    close_weekday_offset=ICE_US_BAR_CLOSE_WEEKDAY_OFFSET,
)

# Spot FX. Not a settlement — the London midnight that ends the London
# calendar day Yahoo labels the bar with (B20 #482), Monday-Friday only
# (B26 #496: a weekend label is the live row, never a London-day bar).
FX_SESSION = SessionRule(
    name="FX London day end",
    timezone=FX_SESSION_TIMEZONE,
    close_local=FX_SESSION_CLOSE_LOCAL,
    close_day_offset=FX_SESSION_CLOSE_DAY_OFFSET,
    session_weekdays=frozenset(FX_SESSION_WEEKDAYS),
)


# Futures bar *volume* (#681). Final later than the close: 00:00 New York
# ending the next weekday after the label (config has the measurement). The
# second rule bounds the carry backstop in ``withhold_unfinal_volume``.
VOLUME_FINAL = SessionRule(
    name="exchange bar volume final",
    timezone=EXCHANGE_BAR_TIMEZONE,
    close_local=EXCHANGE_BAR_CLOSE_LOCAL,
    close_day_offset=EXCHANGE_BAR_CLOSE_DAY_OFFSET,
    close_weekday_offset=EXCHANGE_BAR_VOLUME_WEEKDAY_OFFSET,
)
VOLUME_CARRY_WATCH = SessionRule(
    name="exchange bar volume carry watch",
    timezone=EXCHANGE_BAR_TIMEZONE,
    close_local=EXCHANGE_BAR_CLOSE_LOCAL,
    close_day_offset=EXCHANGE_BAR_CLOSE_DAY_OFFSET,
    close_weekday_offset=EXCHANGE_BAR_VOLUME_CARRY_WEEKDAYS,
)

# The rules whose bars are futures bars, so their volume is judged too. Spot
# FX has no exchange volume to carry.
FUTURES_RULES: frozenset[SessionRule] = frozenset({EXCHANGE_SESSION, ICE_US_SESSION})


def _ice_us_continuous_tickers() -> frozenset[str]:
    return frozenset(
        COMMODITY_TICKERS[commodity]
        for commodity, spec in FORWARD_CURVE_CONTRACTS.items()
        if spec["exchange"] == ICE_US_YAHOO_EXCHANGE and commodity in COMMODITY_TICKERS
    )


def exchange_rule_for(ticker: str) -> SessionRule:
    """The futures rule for a Yahoo ``ticker``: ICE US or the default.

    ICE US named contracts carry Yahoo's ``.NYB`` suffix; the continuous
    ticker (``CT=F``) is matched through the commodity's registry entry, so
    the venue lives in ``config.FORWARD_CURVE_CONTRACTS`` and nowhere here.
    Spot FX is not a futures venue — its callers pass ``FX_SESSION``.
    """
    if ticker.endswith(f".{ICE_US_YAHOO_EXCHANGE}") or ticker in _ice_us_continuous_tickers():
        return ICE_US_SESSION
    return EXCHANGE_SESSION


def _as_aware(now: datetime | None) -> datetime:
    now = now or datetime.now(timezone.utc)
    if now.tzinfo is None:
        now = now.replace(tzinfo=timezone.utc)
    return now


def session_is_finished(session: date, now: datetime | None = None) -> bool:
    """Is the *exchange* bar labelled ``session`` finished at ``now``?

    The one question the trusted CBOT path (``trust/cbot_benchmarks.py``)
    asks of a bar, answered by the same rule ``drop_unsettled_session``
    applies on the v1 path, so the two cannot disagree. It replaced
    ``session_is_settled(now)`` — "has today's session settled?" — which
    compared the clock with the 14:30 CT settlement cutoff and so passed the
    pre-final bars B47 (#622) measured.

    ``now`` defaults to the wall clock and may be naive (treated as UTC) or
    aware.
    """
    return session <= EXCHANGE_SESSION.last_settled_session(_as_aware(now))


def drop_unsettled_session(
    df: pd.DataFrame,
    label: str = "",
    now: datetime | None = None,
    rule: SessionRule = EXCHANGE_SESSION,
) -> pd.DataFrame:
    """Drop every row whose session has not finished at ``now``.

    Parameters
    ----------
    df : pd.DataFrame
        Daily OHLCV frame from yfinance, indexed by session date.
    label : str
        Ticker or commodity name — prefixes the warning log.
    now : datetime, optional
        Injectable clock for tests. Defaults to the current UTC time.
    rule : SessionRule
        Which venue clock decides. Defaults to the exchange settlement rule;
        ``fetchers.yfinance.fetch_currencies`` passes ``FX_SESSION``.

    Returns
    -------
    pd.DataFrame
        A copy without any unfinished session's row, or the input unchanged
        when every row is complete. The original is never mutated.
    """
    if df.empty or not isinstance(df.index, pd.DatetimeIndex):
        return df

    now = _as_aware(now)
    cutoff = pd.Timestamp(rule.last_settled_session(now))

    # A tz-aware index has its tz dropped, not converted: the label on a
    # daily bar is already the session date, and pipeline/store.py stores it
    # the same way (strftime on the value as given). Converting would shift
    # a UTC-midnight label back a day and drop the wrong row.
    index = df.index
    if index.tz is not None:
        index = index.tz_localize(None)
    labels = index.normalize()
    unsettled = labels > cutoff
    off_day = ~labels.map(lambda label: rule.is_session_day(label.date())).to_numpy(dtype=bool)
    if not unsettled.any() and not off_day.any():
        return df

    prefix = f"[{label}] " if label else ""
    if unsettled.any():
        logger.warning(
            "%sDropping %d unsettled bar(s) dated after %s — the newest finished "
            "session under the %s rule (%02d:%02d %s, label +%d weekday(s) +%d day(s)). "
            "Those sessions will appear on a later run.",
            prefix,
            int(unsettled.sum()),
            cutoff.date(),
            rule.name,
            rule.close_time.hour,
            rule.close_time.minute,
            rule.timezone,
            rule.close_weekday_offset,
            rule.close_day_offset,
        )
    stray = off_day & ~unsettled
    if stray.any():
        logger.warning(
            "%sDropping %d row(s) labelled %s — not a session day under the %s rule "
            "(weekdays %s, Monday = 0); a provider live row, never a finished bar.",
            prefix,
            int(stray.sum()),
            ", ".join(sorted({str(d.date()) for d in labels[stray]})),
            rule.name,
            sorted(rule.session_weekdays or ()),
        )
    return df.loc[~(unsettled | off_day)]


def withhold_unfinal_volume(
    df: pd.DataFrame,
    label: str = "",
    now: datetime | None = None,
) -> pd.DataFrame:
    """Withhold (NaN) every futures bar volume that is not final at ``now``.

    #681. Yahoo's close for the bar labelled D is final at New York midnight
    (``drop_unsettled_session``); its volume is not. From then until the next
    weekday's session is over the bar carries D-1's volume, and on a Sunday
    Friday's bar holds a partial. Two tests, both measured (``config``):

    * the clock: a volume is final from 00:00 New York ending the next
      weekday after its label (``VOLUME_FINAL``);
    * the carry backstop: while a bar is the newest in the frame and younger
      than ``VOLUME_CARRY_WATCH``, a volume equal to the prior bar's is
      withheld too. Across a holiday the next weekday is not a session, so
      the clock passes before Yahoo has replaced the carry.

    Only the volume is withheld; the bar and its close stay. NaN is "never
    learned" (invariant 2): a carried value is not this session's volume.
    Equal consecutive volumes further back are history, never judged here.
    The original frame is never mutated.
    """
    if df.empty or "Volume" not in df.columns or not isinstance(df.index, pd.DatetimeIndex):
        return df

    now = _as_aware(now)
    index = df.index
    if index.tz is not None:
        index = index.tz_localize(None)
    labels = index.normalize()
    volume = df["Volume"]
    present = volume.notna().to_numpy(dtype=bool)

    unfinal = (labels > pd.Timestamp(VOLUME_FINAL.last_settled_session(now))) & present
    carry = np.zeros(len(df), dtype=bool)
    if len(df) >= 2 and labels[-1] > pd.Timestamp(VOLUME_CARRY_WATCH.last_settled_session(now)):
        carry[-1] = bool(present[-1] and volume.iloc[-1] == volume.iloc[-2])
    withheld = unfinal | carry
    if not withheld.any():
        return df

    prefix = f"[{label}] " if label else ""
    reasons = []
    if unfinal.any():
        reasons.append(
            f"{int(unfinal.sum())} volume(s) on {', '.join(str(d.date()) for d in labels[unfinal])} "
            "read before 00:00 New York ending the next weekday, when Yahoo's bar volume is final"
        )
    only_carry = carry & ~unfinal
    if only_carry.any():
        reasons.append(
            f"the newest bar {labels[-1].date()} carries the prior bar's volume "
            f"{volume.iloc[-1]:,.0f} (a holiday or a late Yahoo update)"
        )
    logger.warning(
        "%sWithholding bar volume (#681): %s. The close is kept; the volume "
        "appears on a later run.",
        prefix,
        "; ".join(reasons),
    )
    out = df.copy()
    out.loc[withheld, "Volume"] = float("nan")
    return out
