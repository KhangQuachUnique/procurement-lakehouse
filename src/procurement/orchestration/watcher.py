"""Dagster wakes the watcher; WatchStore retains all procurement-specific state."""

from datetime import date
from pathlib import Path

from dagster import (
    AssetKey,
    AssetMaterialization,
    Config,
    Failure,
    MetadataValue,
    RetryPolicy,
    job,
    op,
)

from procurement.common.settings import settings
from procurement.jobs.lock import execution_lock
from procurement.orchestration.bronze import INGESTION_POOL
from procurement.storage.control import DayCommitUncertainError
from procurement.watcher import (
    due_days as read_due_days,
)
from procurement.watcher import (
    run_watch,
)


class WatcherConfig(Config):
    mode: str = "check"  # check | seed | both
    start_date: str = ""
    end_date: str = ""


def due_days():
    return read_due_days()


@op(
    name="run_bid_opening_watcher",
    required_resource_keys={"object_storage"},
    pool=INGESTION_POOL,
    retry_policy=RetryPolicy(max_retries=0),
)
def run_bid_opening_watcher(context, config: WatcherConfig):
    mode = config.mode.strip().lower() or "check"
    start = date.fromisoformat(config.start_date.strip()) if config.start_date.strip() else None
    end = date.fromisoformat(config.end_date.strip()) if config.end_date.strip() else None

    if mode not in {"seed", "check", "both"}:
        raise Failure("Expected seed, check or both", allow_retries=False)
    if start and end and start > end:
        raise Failure("Start date must not follow end date", allow_retries=False)
    try:
        with execution_lock(Path(settings.INGESTION_LOCK_DIR)):
            # A queued check can become redundant while waiting for the writer lock.
            if mode == "check" and not due_days():
                return {"skipped": "No closed dates are due"}
            report = run_watch(
                context.resources.object_storage,
                mode=mode,
                start=start,
                end=end,
                seed_before_check=False,
            )
        context.add_output_metadata({"report": MetadataValue.json(report)})
        for item in (report.get("check") or {}).get("days") or []:
            day_str = item.get("day")
            if item.get("status") == "error":
                context.log.warning(f"Metadata mở tài chính lỗi ngày {day_str}, sẽ thử lại sau.")
            if day_str and item.get("status") == "checked":
                context.log_event(
                    AssetMaterialization(
                        asset_key=AssetKey("bronze_bid_opening"),
                        partition=str(day_str),
                        metadata={
                            "source": "bid_opening_watcher",
                            "mode": mode,
                            "status": str(item.get("status", "checked")),
                        },
                    )
                )
        return report
    except DayCommitUncertainError as exc:
        raise Failure(
            "Reconcile the uncertain bid-opening commit before retrying",
            allow_retries=False,
        ) from exc


@job(
    name="bid_opening_watcher_job",
    description="Theo dõi mở thầu muộn theo thông báo. Chọn seed, check hoặc both.",
    tags={"dagster/max_retries": "0"},
)
def bid_opening_watcher_job():
    run_bid_opening_watcher()  # type: ignore[call-arg]
