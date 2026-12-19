"""Single Dagster graph for the three-bucket deployment. No connections at import."""

from datetime import timedelta

from dagster import (
    AssetKey,
    AssetSelection,
    AssetSpec,
    Definitions,
    RunRequest,
    ScheduleDefinition,
    define_asset_job,
    multiprocess_executor,
    schedule,
)
from sqlalchemy import text

from procurement.common.dates import VIETNAM_TZ
from procurement.orchestration.bronze import bronze_assets
from procurement.orchestration.layered import (
    NSO,
    STAR_VIEWS,
    build_gold_marts,
    daily_dates,
    settings,
    sync_silver_tables,
    transform_job,
    verify_release,
)
from procurement.orchestration.resources import object_storage
from procurement.orchestration.star import external, reconcile_star, star_job
from procurement.orchestration.watcher import bid_opening_watcher_job
from procurement.silver.runner import _create_pg_engine

zone = "Asia/Ho_Chi_Minh"

bronze_job = define_asset_job(
    "bronze_backfill_job",
    description="Nạp Bronze theo ngày. Chọn khoảng ngày trong Backfill để chạy bù.",
    selection=AssetSelection.groups("bronze"),
    executor_def=multiprocess_executor.configured({"max_concurrent": 1}),
    tags={"dagster/max_retries": "0"},
)


def committed_days():
    engine = _create_pg_engine(settings().app_database_url)
    try:
        with engine.connect() as conn:
            return set(
                conn.execute(
                    text("""
                SELECT resource,source_date FROM bronze_meta.partitions
                WHERE source='muasamcong' AND current_commit_id IS NOT NULL
            """)
                )
            )
    finally:
        engine.dispose()


@schedule(job=bronze_job, cron_schedule="0 8 * * *", execution_timezone=zone)
def bronze_daily_schedule(context):
    tick = context.scheduled_execution_time.astimezone(VIETNAM_TZ).date()
    for day, refresh in daily_dates(committed_days(), tick - timedelta(days=1)):
        yield RunRequest(
            run_key=f"bronze:{tick}:{day}",
            partition_key=str(day),
            run_config={
                "ops": {
                    asset.key.to_user_string(): {"config": {"refresh": refresh}}
                    for asset in bronze_assets
                    if asset.key.to_user_string() != "bronze_bid_opening"
                }
            },
        )


watcher = ScheduleDefinition(
    name="opening_daily",
    job=bid_opening_watcher_job,
    cron_schedule="0 9 * * *",
    execution_timezone=zone,
    run_config={"ops": {"run_bid_opening_watcher": {"config": {"mode": "both"}}}},
)
transform = ScheduleDefinition(
    name="layered_daily",
    job=transform_job,
    cron_schedule="0 10 * * *",
    execution_timezone=zone,
)
defs = Definitions(
    assets=[
        *bronze_assets,
        *external,
        *STAR_VIEWS,
        reconcile_star,
        AssetSpec(["bronze", "nso"], group_name="nso"),
        AssetSpec(NSO, deps=[AssetKey(["bronze", "nso"])], group_name="silver"),
        sync_silver_tables,
        build_gold_marts,
    ],
    jobs=[bronze_job, bid_opening_watcher_job, transform_job, verify_release, star_job],
    schedules=[bronze_daily_schedule, watcher, transform],
    resources={"object_storage": object_storage},
)
