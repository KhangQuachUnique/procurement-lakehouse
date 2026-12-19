"""Guard the Bronze inputs of both live and isolated V4 publications."""

from datetime import timedelta

from sqlalchemy import text

from procurement.gold.period_v4 import START, YTD

SOURCES = {
    "notice": "notify_contractor",
    "bid_opening": "bid_opening",
    "contractor_result": "contractor_result",
    "khlcnt": "khlcnt",
}


def check_coverage(commits, current, *, start=START, end=YTD):
    """Match every daily pointer used by the dashboard, including committed-empty days."""
    if start > end:
        raise ValueError("Invalid coverage window")
    for offset in range((end - start).days + 1):
        day = start + timedelta(days=offset)
        for name, raw in SOURCES.items():
            key = f"{name}/{day}"
            if not commits.get(key) or commits[key] != current.get((raw, day)):
                raise ValueError(f"Missing or stale Bronze input at {key}")


def check_current(conn, manifest, *, lock=False):
    rows = conn.execute(
        text(
            """
        SELECT resource,source_date,current_commit_id::text
        FROM bronze_meta.partitions
        WHERE source='muasamcong' AND source_date BETWEEN :start AND :end
    """
            + (" FOR SHARE" if lock else "")
        ),
        {"start": START, "end": YTD},
    )
    check_coverage(manifest["commits"], {(r, d): c for r, d, c in rows})
