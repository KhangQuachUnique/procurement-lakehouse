"""Reviewed coverage windows for the shadow V4 release."""

from datetime import date

START = date(2023, 1, 1)
NSO_LAST_YEAR = 2025
YTD = date(2026, 10, 31)


def period_end(year: int) -> date:
    if year == YTD.year:
        return YTD
    if not START.year <= year <= NSO_LAST_YEAR:
        raise ValueError("Unreviewed V4 year")
    return date(year, 12, 31)
