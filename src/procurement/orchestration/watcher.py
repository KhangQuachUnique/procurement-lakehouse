"""Dagster wakes the watcher; WatchStore retains all procurement-specific state."""

from datetime import date
from pathlib import Path

from dagster import (
    AssetKey,
    AssetMaterialization,
    Config,
    DagsterRunStatus,
    DefaultScheduleStatus,
    DefaultSensorStatus,
    Failure,
    MetadataValue,
    RetryPolicy,
    RunRequest,
    RunsFilter,
    ScheduleDefinition,
    SkipReason,
    asset_sensor,
    job,
    op,
    sensor,
)

from procurement.common.settings import settings
from procurement.ingestion.engine.metadata import calculate_content_hash
from procurement.jobs.lock import execution_lock
from procurement.orchestration.bronze import INGESTION_POOL
from procurement.storage.control import DayCommitUncertainError
from procurement.watcher import (
    due_days as read_due_days,
)
from procurement.watcher import (
    namespace,
    run_watch,
)

ACTIVE = [
    DagsterRunStatus.NOT_STARTED,
    DagsterRunStatus.QUEUED,
    DagsterRunStatus.STARTING,
    DagsterRunStatus.STARTED,
    DagsterRunStatus.CANCELING,
]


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

    try:
        with execution_lock(Path(settings.INGESTION_LOCK_DIR)):
            if mode == "check":
                # Re-evaluate after queueing: another run may already have handled these dates.
                if not due_days():
                    return {"skipped": "No closed dates are due"}
                kwargs = {"mode": "check", "seed_before_check": False}
                if start is not None:
                    kwargs["start"] = start
                if end is not None:
                    kwargs["end"] = end
                report = run_watch(context.resources.object_storage, **kwargs)
            else:
                kwargs = {"mode": mode}
                if start is not None:
                    kwargs["start"] = start
                if end is not None:
                    kwargs["end"] = end
                report = run_watch(context.resources.object_storage, **kwargs)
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


@sensor(
    job=bid_opening_watcher_job,
    minimum_interval_seconds=60,
    default_status=DefaultSensorStatus.STOPPED,
)
def bid_opening_due_sensor(context):
    if context.instance.get_runs(
        filters=RunsFilter(
            job_name=getattr(bid_opening_watcher_job, "name", "bid_opening_watcher_job"),
            statuses=ACTIVE,
        ),
        limit=1,
    ):
        return SkipReason("A watcher run is already queued or running")
    rows = due_days()
    if not rows:
        return SkipReason("No closed dates are due; seed the watch store first if empty")
    # Same due state has one run; failed runs require explicit re-execution.
    # Successful checks advance next_check, allowing the next generation to run.
    return RunRequest(
        run_key=calculate_content_hash([namespace(), rows]),
        run_config={"ops": {"run_bid_opening_watcher": {"config": {"mode": "check"}}}},
    )


@asset_sensor(
    asset_key=AssetKey("bronze_notify_contractor"),
    job=bid_opening_watcher_job,
    minimum_interval_seconds=60,
    default_status=DefaultSensorStatus.STOPPED,
)
def bid_opening_seed_sensor(context, _event):
    # Asset sensors coalesce events. Full seed reconciles ALL committed dates,
    # so backfills with many materializations between ticks cannot lose a date.
    return RunRequest(
        run_key=context.cursor,
        run_config={"ops": {"run_bid_opening_watcher": {"config": {"mode": "seed"}}}},
    )


# Also reconciles CLI imports and commits whose later quality check failed.
bid_opening_seed_schedule = ScheduleDefinition(
    name="bid_opening_seed_daily",
    job=bid_opening_watcher_job,
    cron_schedule="0 9 * * *",
    execution_timezone="Asia/Ho_Chi_Minh",
    default_status=DefaultScheduleStatus.STOPPED,
    run_config={"ops": {"run_bid_opening_watcher": {"config": {"mode": "seed"}}}},
)
