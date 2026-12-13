"""Shared retry-backoff helper for fetchers.

Single source of truth for the wait-between-retries formula so every
fetcher applies the same exponential + jitter policy.

Formula: ``min(RETRY_DELAY * 2**(attempt-1), 30) + uniform(0, 1)``.
``attempt`` is 1-indexed so the first retry waits roughly the base
``RETRY_DELAY``, the second waits twice that, etc., capped at 30s
to avoid pathologically long sleeps on the third or later attempt.
The jitter prevents synchronised retry storms across the multi-layer
pipeline.
"""

from __future__ import annotations

import logging
import random
import time
from datetime import datetime, timezone
from email.utils import parsedate_to_datetime

from config import RETRY_DELAY

logger = logging.getLogger(__name__)

_MAX_DELAY_SECONDS = 30.0


def retry_sleep(attempt: int) -> None:
    """Sleep before the next retry. ``attempt`` is the just-failed attempt number (1-indexed)."""
    base = RETRY_DELAY * (2 ** max(attempt - 1, 0))
    delay = min(base, _MAX_DELAY_SECONDS) + random.uniform(0, 1)
    logger.debug("Backing off %.2fs before retry (attempt %d)", delay, attempt)
    time.sleep(delay)


def retry_after_seconds(exc: BaseException) -> float | None:
    """Seconds a 429 response asks the client to wait, from its Retry-After header.

    None when ``exc`` carries no 429 response or the response sends no Retry-After. Both header
    forms are read: delta-seconds and an HTTP-date (RFC 9110 §10.2.3). A header that is neither is
    logged and treated as absent — the caller's own backoff still applies, so nothing retries at once.
    """
    resp = getattr(exc, "response", None)
    if resp is None or getattr(resp, "status_code", None) != 429:
        return None
    raw = resp.headers.get("Retry-After")
    if raw is None:
        return None
    raw = raw.strip()
    if raw.isdigit():
        return float(raw)
    try:
        when = parsedate_to_datetime(raw)
    except (TypeError, ValueError):
        logger.warning("Unreadable Retry-After header %r on a 429; using the default backoff", raw)
        return None
    if when.tzinfo is None:
        when = when.replace(tzinfo=timezone.utc)
    return max((when - datetime.now(timezone.utc)).total_seconds(), 0.0)
