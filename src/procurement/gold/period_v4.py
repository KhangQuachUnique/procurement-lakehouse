"""Reviewed coverage windows for the shadow V4 release."""

from datetime import date

START = date(2022, 1, 1)
# Hệ thống đấu thầu mới chạy từ giữa tháng 9/2022, nên tháng đủ đầu tiên là 10/2022 và năm đủ
# đầu tiên là 2023. Không lấy kỳ thiếu làm gốc khi tính tăng trưởng so với năm trước.
FULL_MONTH = date(2022, 10, 1)
FULL_YEAR = 2023
# Mốc của các bản dashboard dán số sẵn trước 23/12/2026.
FROZEN_START = date(2023, 1, 1)
NSO_LAST_YEAR = 2025
YTD = date(2026, 10, 31)


def period_end(year: int) -> date:
    if year == YTD.year:
        return YTD
    if not START.year <= year <= NSO_LAST_YEAR:
        raise ValueError("Unreviewed V4 year")
    return date(year, 12, 31)
