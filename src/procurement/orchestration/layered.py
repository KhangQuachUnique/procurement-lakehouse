"""Dedicated Dagster code location for the three-bucket deployment."""

import json
import os
from dataclasses import dataclass
from datetime import date, timedelta
from pathlib import Path

from dagster import (
    AllPartitionMapping,
    AssetDep,
    AssetKey,
    AssetOut,
    AssetSelection,
    AssetSpec,
    DataVersion,
    Nothing,
    Output,
    define_asset_job,
    in_process_executor,
    job,
    multi_asset,
    op,
    resource,
)
from sqlalchemy import text
from sqlalchemy.engine import make_url

from procurement.gold.annual_v4 import INPUTS, PLAN_INPUTS, RESULT_INPUTS
from procurement.gold.control.coverage import check_current
from procurement.gold.control.releases import GoldReleaseStore
from procurement.gold.period_v4 import YTD
from procurement.silver.control import (
    ReceiptStore,
    plan_batches,
    resolve_bronze_date_bounds,
    resolve_bronze_manifests,
)
from procurement.silver.control.release import publish, read_manifest
from procurement.silver.resources.registry import CONTRACTOR_RESULT_V2_SHADOW, SPARK_RESOURCES
from procurement.silver.runner import _create_pg_engine, _run_one_batch
from procurement.spark.colocated import pipeline_session
from procurement.spark.config import SparkSilverSettings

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
            spark = pipeline_session(cfg)
            print(
                "PIPELINE_SPARK",
                layer,
                spark.sparkContext.master,
                spark.sparkContext.applicationId,
                flush=True,
            )
            spark.sparkContext.setLogLevel("ERROR")
            try:
                if layer == "silver":
                    sid = sync_silver(spark, engine, cfg)
                    record(root, "silver", {"release": sid})
                    return sid, read_manifest(engine, "vneps", sid)["snapshots"]
                if layer != "gold" or not release:
                    raise ValueError("Explicit Silver release required")
                from procurement.bi.superset_v4 import export_v4
                from procurement.gold.star_serving import live_refresh

                manifest = read_manifest(engine, "vneps", release)
                nso = json.loads((root / "nso.json").read_text())["release"]
                check_current(conn, manifest)
                bundle = root / "bundles" / f"{release}-{nso}.zip"
                result, refs = live_refresh(
                    spark,
                    engine,
                    root,
                    manifest["snapshots"],
                    release,
                    nso,
                    lambda: check_current(conn, manifest, lock=True),
                    record,
                )
                tmp = bundle.with_suffix(".tmp")
                export_v4(tmp, result, "mart", default_year=YTD.year, catalog="gold")
                tmp.replace(bundle)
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
                return result.run_id, {
                    **result.snapshots,
                    **{"mart." + k: v for k, v in refs.items()},
                }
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


@dataclass
class SilverPin:
    release: str | None = None


@resource
def silver_pin():
    """Shared only by the two steps of one in-process sync_silver_gold run."""
    return SilverPin()


def silver_group(name):
    if name in {"silver_dq_issues", "silver_quarantine"}:
        return "silver_quality"
    prefix = name.split("_", 1)[0]
    return "silver_" + {"package": "plan", "award": "result"}.get(prefix, prefix)


NSO = AssetKey(["silver", "nso_observation"])
MARTS = ("v4_country_year", "v4_country_month", "v4_province_year", "v4_bidder_cohort")
GOLD = {name: AssetKey(["gold", name]) for name in MARTS}


@multi_asset(
    outs={
        name: AssetOut(key=key, dagster_type=Nothing, group_name=silver_group(name))
        for name, key in SILVER.items()
    },
    required_resource_keys={"silver_pin"},
    deps=[
        AssetDep(key, partition_mapping=AllPartitionMapping())
        for key in sorted(set.union(*SOURCES.values()), key=str)
    ],
    internal_asset_deps=SOURCES,
)
def sync_silver_tables(context):
    """Đồng bộ các commit Bronze đã xác minh, giữ Silver khi refresh rỗng."""
    sid, pins = execute("silver")
    context.resources.silver_pin.release = sid
    for name in SILVER:
        snapshot = str(pins[name])
        yield Output(
            None,
            output_name=name,
            metadata={"snapshot_id": snapshot, "silver_release": sid},
            data_version=DataVersion(snapshot),
        )


def _inputs(names):
    return {SILVER[name] for name in names}


STAR_SOURCES = {
    "dim_geography": set(),
    "fact_procurement_plan": _inputs(PLAN_INPUTS),
    "fact_tender_notice": _inputs(INPUTS),
    "fact_bidder_activity": _inputs(INPUTS),
    "fact_award": _inputs(RESULT_INPUTS),
    "fact_economic_indicator": {NSO},
}
LOOKUPS = {
    "dim_date": set(),
    "dim_sector": {"fact_award", "fact_tender_notice"},
    "dim_procurement_method": {"fact_award", "fact_tender_notice"},
    "vw_bidder_cohort": {"fact_bidder_activity"},
}


def mart_deps(keys):
    return {
        "v4_country_year": {keys[k] for k in STAR_SOURCES if k != "fact_procurement_plan"} | {NSO},
        "v4_country_month": {
            keys[k]
            for k in STAR_SOURCES
            if k.startswith("fact_") and k != "fact_economic_indicator"
        },
        "v4_province_year": {
            keys[k]
            for k in (
                "fact_award",
                "fact_tender_notice",
                "fact_economic_indicator",
                "dim_geography",
            )
        }
        | {NSO},
        "v4_bidder_cohort": {keys["fact_bidder_activity"]},
    }


STAR_KEYS = {k: AssetKey(["gold", k]) for k in STAR_SOURCES}
STAR_VIEWS = [
    AssetSpec(["gold", k], deps=[STAR_KEYS[n] for n in deps], group_name="gold_views")
    for k, deps in LOOKUPS.items()
]


@multi_asset(
    required_resource_keys={"silver_pin"},
    outs={
        **{
            name: AssetOut(
                key=key,
                dagster_type=Nothing,
                group_name="gold_mart"
                if name in GOLD
                else "gold_dimensions"
                if name.startswith("dim_")
                else "gold_facts",
            )
            for name, key in (STAR_KEYS | GOLD).items()
        },
        "dashboard_bundle": AssetOut(
            key=AssetKey(["bi", "superset_bundle"]), group_name="bi", dagster_type=str
        ),
    },
    deps=[NSO, *[SILVER[k] for k in sorted(set(INPUTS + PLAN_INPUTS + RESULT_INPUTS))]],
    internal_asset_deps={
        **STAR_SOURCES,
        **mart_deps(STAR_KEYS),
        "dashboard_bundle": set(GOLD.values()),
    },
)
def build_gold_marts(context):
    """Tính mart theo snapshot đã chốt. Tạo gói Superset, chưa đổi dashboard đang phục vụ."""
    silver_release = context.resources.silver_pin.release
    if not silver_release:
        raise ValueError("Run sync_silver_gold to pin Silver before Gold")
    gid, pins = execute("gold", silver_release)
    for name in (*STAR_KEYS, *GOLD):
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
        from procurement.gold.star_serving import dependencies

        manifest = read_manifest(engine, "vneps", candidate["silver"])
        star = json.loads((root / "star_live.json").read_text())
        if (
            "previous" in star
            or star["release"] != active.run_id
            or set(star["inputs"]) != set(STAR_KEYS)
            or star["dependencies"] != dependencies(manifest["snapshots"], candidate["nso"])
        ):
            raise ValueError("Incomplete star publication or stale source pins")
        with engine.connect() as conn:
            check_current(conn, manifest)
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
