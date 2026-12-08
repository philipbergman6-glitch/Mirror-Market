"""The only database-aware module in ``latency``.

It reads ``data_freshness`` — nothing else — and turns each trader-critical
layer's row into a ``LayerMeasurement``. Everything it needs is already
there because ``pipeline.store.save_freshness`` stamps it: this module runs
no per-layer SQL against the twenty-odd data tables, so adding a layer to
``latency.domain.LAYER_LATENCIES`` needs no query written for it.

The one judgement it makes is turning an observation *date* into an
observation *instant*, and it makes it by asking the layer's declared
``ObservationClock``. Where no venue hour is known the measurement stays
day-granular and the instant is the end of the observation day in UTC — the
latest moment the datum could have come into being, which is the choice
that under-states our staleness rather than over-stating it, and is flagged
as ``Granularity.DAY`` so no surface can quote it as an hour.
"""

from __future__ import annotations

import logging
from collections.abc import Mapping
from datetime import date, datetime, time, timedelta, timezone
from typing import Any

from latency.domain import (
    LAYER_LATENCIES,
    Granularity,
    LayerLatency,
    LayerMeasurement,
    StageStamps,
)

logger = logging.getLogger(__name__)


def _as_utc(value: Any) -> datetime | None:
    """Coerce a stored stamp to an aware UTC datetime, or None."""
    if value is None:
        return None
    # pandas NaT and numpy NaN both fail this, which is what we want.
    if value != value:  # noqa: PLR0124 — NaN/NaT check without importing pandas
        return None
    if isinstance(value, datetime):
        parsed = value
    elif isinstance(value, date):
        parsed = datetime.combine(value, time(0, 0))
    else:
        try:
            parsed = datetime.fromisoformat(str(value))
        except ValueError:
            return None
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    return parsed.astimezone(timezone.utc)


def _observation_instant(
    spec: LayerLatency, observed_at: Any
) -> tuple[datetime | None, Granularity]:
    """Resolve a stored observation date to the instant it came into being."""
    stamp = _as_utc(observed_at)
    if stamp is None:
        return None, spec.clock.granularity

    observed_on = stamp.date()
    instant = spec.clock.instant(observed_on)
    if instant is not None:
        return instant.astimezone(timezone.utc), Granularity.SESSION_CLOSE

    # Day-granular: no declared venue hour. End of the observation day in
    # UTC is the latest instant the datum could have existed, so ages
    # computed from it are lower bounds. Stating a lower bound is honest;
    # picking midnight (and inflating every age by a day) is not.
    end_of_day = datetime.combine(observed_on, time(23, 59, 59), tzinfo=timezone.utc)
    return end_of_day, Granularity.DAY


def measure_from_rows(
    rows: Mapping[str, Mapping[str, Any]],
    *,
    published_at: datetime | None = None,
    generated_at: datetime | None = None,
    specs: tuple[LayerLatency, ...] = LAYER_LATENCIES,
) -> list[LayerMeasurement]:
    """Build measurements from freshness rows keyed by layer name.

    Separated from the database read so the whole measurement is testable
    against literal rows, and so a caller holding an already-read frame
    (the site generator does) need not re-open the database.

    ``published_at`` is when the edition became publicly readable. It is a
    parameter rather than something looked up because nothing inside this
    process can know it: the deploy happens after generation, in CI. A run
    that does not know it yet passes ``generated_at`` alone, and the
    publication leg reports ``unknown`` rather than a guess.
    """
    measurements: list[LayerMeasurement] = []
    for spec in specs:
        row = rows.get(spec.layer)
        if row is None:
            measurements.append(
                LayerMeasurement(
                    spec=spec,
                    stamps=StageStamps(generated_at=generated_at, published_at=published_at),
                    granularity=spec.clock.granularity,
                    status="not-run",
                )
            )
            continue

        observed_instant, granularity = _observation_instant(spec, row.get("observed_at"))
        measurements.append(
            LayerMeasurement(
                spec=spec,
                stamps=StageStamps(
                    observed_at=observed_instant,
                    fetch_started_at=_as_utc(row.get("fetch_started_at")),
                    fetch_completed_at=_as_utc(row.get("fetch_completed_at")),
                    stored_at=_as_utc(row.get("stored_at")) or _as_utc(row.get("last_attempt")),
                    generated_at=generated_at,
                    published_at=published_at,
                ),
                granularity=granularity,
                status=str(row.get("status") or "success"),
            )
        )
    return measurements


def ice_softs_row(
    rows: Mapping[str, Mapping[str, Any]],
    stored: Mapping[str, Mapping[str, Any]],
) -> dict[str, Any] | None:
    """The ICE CT/SB entry's row, carved out of the CBOT board layers' rows (#669).

    The board layers' own ``observed_at`` is the newest bar of any ticker —
    the CBOT session, one weekday newer than ICE's (B48 #626) — so the
    observation is read from the ICE rows themselves: ``stored`` is
    ``pipeline.query.read_board_sessions(ICE_SOFTS_COMMODITIES)``. It is the
    **oldest** ICE leg, for the reason ``board_session`` takes the oldest:
    a curve one session behind the front month must not hide behind it. The
    fetch stamps and status are those of the board layer holding that leg
    (``prices`` on a tie). Any ICE leg never stored withholds the
    observation (invariant 2); no row for a board layer means the entry was
    not run.
    """
    from latency.domain import CBOT_BOARD_LAYERS, ICE_SOFTS_COMMODITIES

    if any(rows.get(layer) is None for layer in CBOT_BOARD_LAYERS):
        return None
    oldest: tuple[date, str] | None = None
    withheld = False
    for layer in CBOT_BOARD_LAYERS:
        by_commodity = stored.get(layer) or {}
        for commodity in ICE_SOFTS_COMMODITIES:
            raw = by_commodity.get(commodity)
            if raw is None or raw != raw:  # never learned, or NaN
                withheld = True
                continue
            session = date.fromisoformat(str(raw)[:10])
            if oldest is None or session < oldest[0]:
                oldest = (session, layer)
    source = CBOT_BOARD_LAYERS[0] if oldest is None else oldest[1]
    row = dict(rows[source])
    row["observed_at"] = None if withheld or oldest is None else oldest[0].isoformat()
    return row


def measure(
    *,
    published_at: datetime | None = None,
    generated_at: datetime | None = None,
    specs: tuple[LayerLatency, ...] = LAYER_LATENCIES,
) -> list[LayerMeasurement]:
    """Measure every trader-critical layer from the live database.

    The ICE CT/SB entry has no freshness row of its own: it is built from
    the board layers' rows and the stored ICE sessions (``ice_softs_row``).
    """
    from latency.domain import CBOT_BOARD_LAYERS, ICE_SOFTS, ICE_SOFTS_COMMODITIES
    from pipeline.query import read_board_sessions, read_freshness

    frame = read_freshness()
    rows: dict[str, Mapping[str, Any]] = {}
    if not frame.empty and "layer_name" in frame.columns:
        # to_dict("index") is typed as keyed by Hashable, so the layer names
        # are re-stated as str rather than asserted to be.
        rows = {
            str(layer): {str(column): value for column, value in values.items()}
            for layer, values in frame.set_index("layer_name").to_dict("index").items()
        }
    # Read the store only once a board layer has run: before that the entry is
    # not-run, and a database with no board rows need not hold their tables.
    if any(spec.layer == ICE_SOFTS for spec in specs) and all(
        layer in rows for layer in CBOT_BOARD_LAYERS
    ):
        ice = ice_softs_row(rows, read_board_sessions(ICE_SOFTS_COMMODITIES))
        if ice is not None:
            rows[ICE_SOFTS] = ice
    return measure_from_rows(
        rows, published_at=published_at, generated_at=generated_at, specs=specs
    )


def worst_observation_age(
    measurements: list[LayerMeasurement], now: datetime
) -> timedelta | None:
    """The staleness of the oldest board-price or FX leg on the page.

    The masthead needs one number, and the honest one is the worst of the
    legs a reader prices off *right now* — not an average, which a healthy
    weather layer would drag down, and not the newest, which would hide the
    dark leg that matters.
    """
    from latency.domain import LatencyClass, age_at

    ages = [
        age
        for m in measurements
        if m.spec.latency_class in (LatencyClass.BOARD_PRICE, LatencyClass.FX)
        and (age := age_at(m, now)) is not None
    ]
    return max(ages) if ages else None


def board_session(
    stored: Mapping[str, Mapping[str, Any]],
    measurements: list[LayerMeasurement] | None = None,
) -> date | None:
    """The CBOT board's session date on the page, or None to withhold it.

    The masthead states it beside the data age (owner decision on #622): an
    age alone cannot tell a buyer *which* close they are reading, and on this
    site an evening edition holds D-1 by design.

    ``stored`` is ``pipeline.query.read_board_sessions(CBOT_BOARD_COMMODITIES)``:
    the newest stored session per board layer and soy commodity. The answer
    is the **oldest** of them, for the same reason the age is the worst leg —
    a curve one session behind the front month must not hide behind it.
    Withheld (None) when any soy leg of any board layer has no stored
    session, or when a board layer's own measurement is unobserved this run
    (a failed fetch): a date that silently drops a leg names a session the
    page may not serve (review of #630). A wrong label is worse than none.
    """
    from latency.domain import CBOT_BOARD_COMMODITIES, CBOT_BOARD_LAYERS

    if measurements is not None:
        for m in measurements:
            if m.layer in CBOT_BOARD_LAYERS and m.stamps.observed_at is None:
                return None
    sessions: list[date] = []
    for layer in CBOT_BOARD_LAYERS:
        by_commodity = stored.get(layer) or {}
        for commodity in CBOT_BOARD_COMMODITIES:
            raw = by_commodity.get(commodity)
            if raw is None or raw != raw:  # never learned, or NaN
                return None
            sessions.append(date.fromisoformat(str(raw)[:10]))
    return min(sessions)
