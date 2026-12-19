"""Evaluate one scheduler tick without submitting crawl jobs."""

from datetime import datetime
from zoneinfo import ZoneInfo

from dagster import build_schedule_context, validate_run_config

from procurement.orchestration.definitions import defs

repo = defs.get_repository_def()
names = {job.name for job in repo.get_all_jobs()}
if names != {
    "__ASSET_JOB",
    "bronze_backfill_job",
    "sync_silver_gold",
    "verify_release",
    "verify_star_dashboard",
    "bid_opening_watcher_job",
}:
    raise ValueError("Unexpected jobs")
for definition in repo.schedule_defs:
    tick = datetime.now(ZoneInfo("Asia/Ho_Chi_Minh")).replace(
        hour=8, minute=0, second=0, microsecond=0
    )
    with build_schedule_context(scheduled_execution_time=tick, repository_def=repo) as ctx:
        requests = definition.evaluate_tick(ctx).run_requests or []
        if not requests:
            raise RuntimeError(f"No scheduled requests for {definition.name}")
        for request in requests:
            validate_run_config(repo.get_job(definition.job_name), run_config=request.run_config)
        print(definition.name, definition.cron_schedule, [r.partition_key for r in requests])
