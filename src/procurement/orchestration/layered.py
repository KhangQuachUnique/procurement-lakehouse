"""Dedicated Dagster code location for the three-bucket deployment."""

import json
import os
from datetime import date, timedelta
from pathlib import Path

from dagster import (
    AllPartitionMapping,
    AssetDep,
    AssetIn,
    AssetKey,
    AssetOut,
    AssetSelection,
    AssetSpec,
    DataVersion,
    Definitions,
    Nothing,
    Output,
    RunRequest,
    ScheduleDefinition,
    define_asset_job,
    in_process_executor,
    job,
    multi_asset,
    op,
    schedule,
)
from sqlalchemy import text
from sqlalchemy.engine import make_url

from procurement.gold.annual_v4 import INPUTS, PLAN_INPUTS, RESULT_INPUTS
from procurement.gold.control.releases import GoldReleaseStore
from procurement.gold.period_v4 import YTD
from procurement.orchestration.v4_shadow import _check_current
from procurement.silver.control import (
    ReceiptStore,
    plan_batches,
    resolve_bronze_date_bounds,
    resolve_bronze_manifests,
)
from procurement.silver.control.release import publish, read_manifest
from procurement.silver.resources.registry import CONTRACTOR_RESULT_V2_SHADOW, SPARK_RESOURCES
from procurement.silver.runner import _create_pg_engine, _run_one_batch
from procurement.spark.config import SparkSilverSettings
from procurement.spark.spark_session import build_spark_session
from procurement.storage.layers import LayerBuckets

FIRST = date(2022, 1, 1)
SPECS = {**SPARK_RESOURCES, "contractor_result": CONTRACTOR_RESULT_V2_SHADOW}


def settings():
    cfg = SparkSilverSettings.from_environment(namespace="vneps").model_copy(
        update={"iceberg_catalog_name": "silver"}
    )
    db = make_url(cfg.app_database_url)
    if (
        (db.host, db.port, db.database) != ("127.0.0.1", 35432, "procurement_green")
        or cfg.s3_bucket != "bronze"
        or os.environ.get("LAYERED_STORAGE") != "true"
        or cfg.iceberg_catalog_uri != "http://127.0.0.1:38181"
        or cfg.s3_endpoint != "http://127.0.0.1:38333"
    ):
        raise ValueError("Require isolated green services")
    return cfg


def sync_silver(spark, engine, cfg):
    receipts = ReceiptStore(engine)
    receipts.ensure_schema()
    commits = {}
    for name, spec in SPECS.items():
        resource = spec.bronze_resource
        bounds = resolve_bronze_date_bounds(engine, resource, since_date=FIRST)
        if not bounds or bounds[1] < YTD:
            raise ValueError(f"Missing Bronze coverage for {name}")
        end = bounds[1]
        days = resolve_bronze_manifests(engine, resource, FIRST, end)
        if any(
            f.bucket != "bronze" or not f.object_key.startswith("vneps/")
            for m in days.values()
            for f in m.files
        ):
            raise ValueError("Unexpected Bronze path")
        prior = receipts.list_processed("vneps", name, FIRST, end)
        batches, missing = plan_batches(
            resource=name,
            transform_version=spec.transform_version,
            manifests=days,
            published_receipts=prior,
            start_date=FIRST,
            end_date=end,
        )
        if missing:
            raise ValueError(f"Incomplete Bronze scope for {name}: {missing[0]}")
        for batch in batches:
            result = _run_one_batch(
                spark, settings=cfg, receipts=receipts, batch=batch, prior_receipts=prior
            )
            if (
                result.status not in ("PUBLISHED", "NO_OP")
                or result.raw_input_rows != batch.total_expected_records
            ):
                raise ValueError(result.error or f"Invalid batch {name}")
            print("SILVER", name, len(batch.days), result.status, result.raw_input_rows)
        commits.update({f"{name}/{day}": m.commit_id for day, m in days.items()})
    return publish(spark, engine, "vneps", commits)


def record(root, key, doc):
    target = root / f"{key}.json"
    tmp = target.with_suffix(".tmp")
    tmp.write_text(json.dumps(doc, sort_keys=True))
    tmp.replace(target)


def execute(layer, release=None):
    cfg = settings()
    root = Path(os.environ["V4_RELEASE_DIR"]).resolve(strict=True)
    engine = _create_pg_engine(cfg.app_database_url)
    try:
        with engine.begin() as conn:
            if not conn.scalar(text("SELECT pg_try_advisory_xact_lock(hashtext('layered/vneps'))")):
                raise RuntimeError("Another layered writer is active")
            spark = build_spark_session(cfg, layers=LayerBuckets())
            spark.sparkContext.setLogLevel("ERROR")
            try:
                if layer == "silver":
                    sid = sync_silver(spark, engine, cfg)
                    record(root, "silver", {"release": sid})
                    return sid, read_manifest(engine, "vneps", sid)["snapshots"]
                if layer != "gold" or not release:
                    raise ValueError("Explicit Silver release required")
                from procurement.gold.annual_v4 import run_v4

                manifest = read_manifest(engine, "vneps", release)
                nso = json.loads((root / "nso.json").read_text())["release"]
                _check_current(conn, manifest)
                bundle = root / "bundles" / f"{release}-{nso}.zip"
                result = run_v4(
                    spark,
                    engine,
                    namespace="mart",
                    snapshots=manifest["snapshots"],
                    cache=root / "cache",
                    nso_archive=root / "nso",
                    nso_release=nso,
                    end=YTD,
                    bundle=bundle,
                    silver_catalog="silver",
                    silver_namespace="vneps",
                    gold_catalog="gold",
                    before_publish=lambda: _check_current(conn, manifest, lock=True),
                )
                record(
                    root,
                    "gold",
                    {
                        "release": result.run_id,
                        "silver": release,
                        "nso": nso,
                        "bundle": bundle.name,
                        "pins": result.snapshots,
                    },
                )
                return result.run_id, result.snapshots
            finally:
                spark.stop()
    finally:
        engine.dispose()


# Keep one Spark session per layer. Asset edges describe lineage, not separate writes.
SOURCES: dict[str, set[AssetKey]] = {}
for spec in SPECS.values():
    for table in spec.iceberg_ddls:
        SOURCES.setdefault(table, set()).add(AssetKey("bronze_" + spec.bronze_resource))

SILVER = {name: AssetKey(["silver", name]) for name in SOURCES}
RELEASE = AssetKey(["silver", "release"])
NSO = AssetKey(["silver", "nso_observation"])
MARTS = ("v4_country_year", "v4_country_month", "v4_province_year", "v4_bidder_cohort")
GOLD = {name: AssetKey(["gold", name]) for name in MARTS}


@multi_asset(
    outs={
        **{name: AssetOut(key=key, dagster_type=Nothing) for name, key in SILVER.items()},
        "silver_release": AssetOut(key=RELEASE, dagster_type=str),
    },
    group_name="silver",
    deps=[
        AssetDep(key, partition_mapping=AllPartitionMapping())
        for key in sorted(set.union(*SOURCES.values()), key=str)
    ],
    internal_asset_deps={**SOURCES, "silver_release": set(SILVER.values())},
)
def sync_silver_tables():
    """Đồng bộ các commit Bronze đã xác minh, giữ Silver khi refresh rỗng."""
    sid, pins = execute("silver")
    for name in SILVER:
        snapshot = str(pins[name])
        yield Output(
            None,
            output_name=name,
            metadata={"snapshot_id": snapshot},
            data_version=DataVersion(snapshot),
        )
    yield Output(sid, output_name="silver_release", data_version=DataVersion(sid))


def _inputs(names):
    return {SILVER[name] for name in names} | {RELEASE}


@multi_asset(
    ins={"silver_release": AssetIn(key=RELEASE)},
    outs={
        **{
            name: AssetOut(key=key, dagster_type=Nothing, group_name="gold")
            for name, key in GOLD.items()
        },
        "dashboard_bundle": AssetOut(
            key=AssetKey(["bi", "superset_bundle"]), group_name="bi", dagster_type=str
        ),
    },
    deps=[NSO, *[SILVER[k] for k in sorted(set(INPUTS + PLAN_INPUTS + RESULT_INPUTS))]],
    internal_asset_deps={
        "v4_country_month": _inputs(INPUTS + PLAN_INPUTS + RESULT_INPUTS),
        "v4_country_year": _inputs(INPUTS + RESULT_INPUTS) | {NSO},
        "v4_province_year": _inputs(INPUTS + RESULT_INPUTS) | {NSO},
        "v4_bidder_cohort": _inputs(INPUTS),
        "dashboard_bundle": set(GOLD.values()),
    },
)
def build_gold_marts(silver_release: str):
    """Tính mart theo snapshot đã chốt. Tạo gói Superset, chưa đổi dashboard đang phục vụ."""
    gid, pins = execute("gold", silver_release)
    for name in GOLD:
        snapshot = str(pins["mart." + name])
        yield Output(
            None,
            output_name=name,
            metadata={"snapshot_id": snapshot},
            data_version=DataVersion(snapshot),
        )
    yield Output(
        gid,
        output_name="dashboard_bundle",
        metadata={"release": gid},
        data_version=DataVersion(gid),
    )


transform_job = define_asset_job(
    "sync_silver_gold",
    selection=AssetSelection.assets(sync_silver_tables, build_gold_marts),
    executor_def=in_process_executor,
    description="Đọc Bronze đã commit → đồng bộ Silver → tính Gold → tạo gói Superset.",
)


@op
def check_release_pins(context):
    root = Path(os.environ["V4_RELEASE_DIR"]).resolve(strict=True)
    candidate = json.loads((root / "gold.json").read_text())
    serving = json.loads((root / "serving.json").read_text())
    engine = _create_pg_engine(settings().app_database_url)
    try:
        active = GoldReleaseStore(engine).active("mart")
        if (
            not active
            or candidate["release"] != active.run_id
            or candidate["pins"] != active.snapshots
        ):
            raise ValueError("Gold release mismatch")
        manifest = read_manifest(engine, "vneps", candidate["silver"])
        with engine.connect() as conn:
            _check_current(conn, manifest)
        context.add_output_metadata(
            {
                "gold": active.run_id,
                "superset": serving["release"],
                "same_snapshots": serving["pins"] == active.snapshots,
            }
        )
    finally:
        engine.dispose()


@job(description="Chạy tay, chỉ đọc. Đối chiếu Silver, Gold và snapshot của bản Superset.")
def verify_release():
    check_release_pins()


def daily_dates(committed, yesterday):
    """Fill the oldest holes first. Resume the three-day refresh once caught up."""
    if yesterday < FIRST:
        return []
    missing = []
    day = FIRST
    while day <= yesterday and len(missing) < 3:
        if any((spec.bronze_resource, day) not in committed for spec in SPECS.values()):
            missing.append(day)
        day += timedelta(days=1)
    if missing and missing[0] < yesterday - timedelta(days=2):
        return [(d, False) for d in missing]
    return [
        (yesterday - timedelta(days=i), True)
        for i in (2, 1, 0)
        if yesterday - timedelta(days=i) >= FIRST
    ]


def live_definitions(assets, bronze_job, watch_job, storage):
    settings()
    zone = "Asia/Ho_Chi_Minh"

    @schedule(job=bronze_job, cron_schedule="0 8 * * *", execution_timezone=zone)
    def bronze_daily_schedule(context):
        engine = _create_pg_engine(settings().app_database_url)
        try:
            with engine.connect() as conn:
                committed = set(
                    conn.execute(
                        text("""SELECT resource,source_date FROM bronze_meta.partitions
                    WHERE source='muasamcong' AND current_commit_id IS NOT NULL""")
                    )
                )
        finally:
            engine.dispose()
        tick = context.scheduled_execution_time.date()
        for day, refresh in daily_dates(committed, tick - timedelta(days=1)):
            yield RunRequest(
                run_key=f"bronze:{tick}:{day}",
                partition_key=str(day),
                run_config={
                    "ops": {
                        a.key.to_user_string(): {"config": {"refresh": refresh}}
                        for a in assets
                        if a.key.to_user_string() != "bronze_bid_opening"
                    }
                },
            )

    watcher = ScheduleDefinition(
        name="opening_daily",
        job=watch_job,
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
    return Definitions(
        assets=[
            *assets,
            AssetSpec(["bronze", "nso"], group_name="nso"),
            AssetSpec(NSO, deps=[AssetKey(["bronze", "nso"])], group_name="silver"),
            sync_silver_tables,
            build_gold_marts,
        ],
        jobs=[bronze_job, watch_job, transform_job, verify_release],
        schedules=[bronze_daily_schedule, watcher, transform],
        resources={"object_storage": storage},
    )


def green_definitions():
    from procurement.orchestration.definitions import defs

    settings()
    return defs
