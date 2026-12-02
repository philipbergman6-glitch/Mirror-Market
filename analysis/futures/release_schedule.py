"""Publisher-announced dates; schedules, never observations.

WASDE and NOPA checked 2026-10-08; NASS Fats & Oils transcribed 2026-12-02
from NASS's release-calendar ICS (``config.NASS_FATS_OILS_CALENDAR_URL``),
which then carried calendar year 2026 only.

Renew from the linked publishers when exhausted. No extrapolation past the
published horizon; no claim that a scheduled report was actually released.
"""
from datetime import date

CHECKED_ON = date(2026, 10, 8)
WASDE_URL = (
    "https://www.usda.gov/about-usda/general-information/staff-offices/"
    "office-chief-economist/commodity-markets/wasde-report"
)
# NASS's human calendar page; the ICS behind it is config.NASS_FATS_OILS_CALENDAR_URL.
NASS_CALENDAR_URL = "https://www.nass.usda.gov/data-and-statistics/calendar/release-calendar"
# nopa.org left WordPress for Squarespace in 2026: the old wp-content/uploads
# link 404s, and the same PDF (same dates) is served from /s/ (checked
# 2026-12-02, #708).
NOPA_URL = "https://www.nopa.org/s/NOPA-ONLY-Crush-Reporting-Release-Dates-2026-FINAL.pdf"

PUBLISHED_DATES = {
    "wasde": tuple(
        date(year, month, day)
        for year, days in (
            (2026, (12, 10, 10, 9, 12, 11, 10, 12, 11, 9, 10, 10)),
            (2027, (12, 10, 10, 9, 12, 11, 9, 12, 10, 8, 10, 10)),
        )
        for month, day in enumerate(days, 1)
    ),
    "nopa": tuple(date(2026, month, day) for month, day in enumerate(
        (15, 17, 16, 15, 15, 15, 15, 17, 15, 15, 16, 15), 1
    )),
    # "Fats & Oils" events only — "Fats & Oils Annual Summary" is another report.
    "nass_crush": tuple(date(2026, month, day) for month, day in enumerate(
        (2, 2, 2, 1, 1, 1, 1, 3, 1, 1, 2, 1), 1
    )),
}

#: When each schedule was last read from its publisher.
SCHEDULE_CHECKED_ON = {
    "wasde": CHECKED_ON,
    "nopa": CHECKED_ON,
    "nass_crush": date(2026, 12, 2),
}
