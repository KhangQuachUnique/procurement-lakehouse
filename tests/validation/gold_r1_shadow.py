"""Compare the legacy and shared Gold bootstrap using the same shadow inputs."""

from __future__ import annotations

import argparse
import json
import os
from datetime import date
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F
from sqlalchemy.engine import make_url

from procurement.gold import runner
from procurement.gold.schema import GOLD_CORE_CONTRACTS, GOLD_MART_CONTRACTS
from procurement.gold.source import SILVER_INPUT_TABLES, read_silver_snapshot_ids
from procurement.spark.config import SparkSilverSettings
from procurement.spark.spark_session import build_spark_session
from procurement.spark.table_contract import validate_table

ROOT = Path(__file__).resolve().parents[2]
CATALOG = "gold_r1_local"
INPUTS = "pilot_silver"


def legacy_bootstrap(
    spark: SparkSession,
    *,
    catalog: str,
    core_namespace: str | None,
    gold_namespace: str,
    bootstrap: bool,
) -> None:
    """Use the frozen R0 declaration and the previous CREATE IF NOT EXISTS path."""
    assert bootstrap
    baseline = json.loads((ROOT / "docs/refactor/baseline_manifest.json").read_text())[
        "declarations"
    ]
    tiers = [(gold_namespace, "gold_mart", "mart")]
    if core_namespace:
        tiers.insert(0, (core_namespace, "gold_core", "core"))
    for namespace, group, profile_name in tiers:
        spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {catalog}.{namespace}")
        profile = baseline["profiles"][profile_name]
        props = ", ".join(
            f"'{key}'='{value}'" for key, value in profile.items() if key != "partition"
        )
        for name, spec in baseline[group].items():
            cols = ", ".join(spec["columns"])
            partition = spec.get("partition")
            partition_by = f" PARTITIONED BY ({partition})" if partition else ""
            spark.sql(
                f"CREATE TABLE IF NOT EXISTS {catalog}.{namespace}.{name} "
                f"({cols}) USING iceberg{partition_by} TBLPROPERTIES ({props})"
            )


def configure_local_catalog(spark: SparkSession, warehouse: Path) -> None:
    spark.conf.set(f"spark.sql.catalog.{CATALOG}", "org.apache.iceberg.spark.SparkCatalog")
    spark.conf.set(f"spark.sql.catalog.{CATALOG}.type", "hadoop")
    spark.conf.set(f"spark.sql.catalog.{CATALOG}.warehouse", warehouse.as_uri())


def collect_cohort(
    spark: SparkSession,
    *,
    catalog: str,
    snapshots: dict[str, int],
    start: date,
    end: date,
    results_per_month: int,
) -> dict[str, int]:
    """Use deterministic result anchors with their linked history from the pinned Silver cut."""

    def read(name: str) -> DataFrame:
        return (
            spark.read.format("iceberg")
            .option("snapshot-id", str(snapshots[name]))
            .load(f"{catalog}.silver_spark.{name}")
        )

    anchors = (
        read("result_revision")
        .where(F.col("public_date").between(start, end) & F.col("bid_id").isNotNull())
        .select("result_id", "bid_id", "package_no", "notify_no", "public_date", "revision_id")
        .withColumn("month", F.trunc("public_date", "month"))
        .withColumn(
            "rank",
            F.row_number().over(
                Window.partitionBy("month").orderBy(F.sha2("revision_id", 256), "revision_id")
            ),
        )
        .where(F.col("rank") <= results_per_month)
    )
    anchor_counts = {
        str(r["month"]): r["count"] for r in anchors.groupBy("month").count().collect()
    }
    expected_months = (end.year - start.year) * 12 + end.month - start.month + 1
    if len(anchor_counts) != expected_months:
        raise ValueError(f"Could not find source observations in all {expected_months} months")
    print(json.dumps({"result_anchors_by_month": anchor_counts}, sort_keys=True), flush=True)

    persisted: list[DataFrame] = []
    spark.sql(f"CREATE NAMESPACE {CATALOG}.{INPUTS}")
    try:
        runner._filter_silver_views_to_affected(
            spark,
            catalog=catalog,
            silver_namespace="silver_spark",
            snapshot_ids=snapshots,
            deltas={"result_revision": anchors},
            persisted=persisted,
        )
        counts = {}
        for name in SILVER_INPUT_TABLES:
            target = f"{CATALOG}.{INPUTS}.{name}"
            (
                spark.table(f"silver_{name}")
                .writeTo(target)
                .using("iceberg")
                .tableProperty("format-version", "2")
                .create()
            )
            counts[name] = spark.table(target).count()
            print(json.dumps({"input": name, "rows": counts[name]}), flush=True)
        return counts
    finally:
        for frame in persisted:
            frame.unpersist()


def compare_outputs(spark: SparkSession) -> dict[str, int]:
    counts = {}
    for tier, contracts in (("core", GOLD_CORE_CONTRACTS), ("mart", GOLD_MART_CONTRACTS)):
        for table in contracts:
            baseline = spark.table(f"{CATALOG}.legacy_{tier}.{table}")
            candidate = spark.table(f"{CATALOG}.shared_{tier}.{table}")
            if baseline.schema != candidate.schema:
                raise ValueError(f"Schema differs for {table}")
            # Core release_id changes per run. Both runs share an observation
            # date, so created_at and all other columns must still compare.
            baseline = baseline.drop("release_id")
            candidate = candidate.drop("release_id")
            if baseline.exceptAll(candidate).take(1) or candidate.exceptAll(baseline).take(1):
                raise ValueError(f"Multiset differs for {table}")
            counts[table] = candidate.count()
    return counts


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--start", required=True, type=date.fromisoformat)
    parser.add_argument("--end", required=True, type=date.fromisoformat)
    parser.add_argument("--results-per-month", type=int, default=4)
    parser.add_argument("--bundled-jars", action="store_true")
    args = parser.parse_args()
    if args.start > args.end or args.results_per_month < 1:
        parser.error("Choose a valid date range and a positive result sample size")

    source = SparkSilverSettings.from_environment(
        load_dotenv_file=True, spark_master="local[2]", spark_driver_memory="3g"
    )
    database = make_url(os.environ["GOLD_REPLAY_DATABASE_URL"])
    if (
        database.host not in {"127.0.0.1", "localhost"}
        or not database.port
        or database.port == (make_url(source.app_database_url).port or 5432)
        or source.iceberg_catalog_name == CATALOG
    ):
        parser.error("Choose an isolated PostgreSQL on a separate loopback port and local catalog")
    source = source.model_copy(
        update={"spark_use_bundled_jars": args.bundled_jars or source.spark_use_bundled_jars}
    )
    target = source.model_copy(
        update={
            "app_database_url": database.render_as_string(hide_password=False),
            "iceberg_catalog_name": CATALOG,
            "iceberg_namespace": INPUTS,
        }
    )
    baseline = json.loads((ROOT / "docs/refactor/runtime/runtime_catalog.json").read_text())[
        "tables"
    ]
    snapshots = {
        table: int(baseline["silver_spark"][table]["current-snapshot-id"])
        for table in SILVER_INPUT_TABLES
    }
    with TemporaryDirectory(prefix="procurement-gold-r1-") as warehouse:
        spark = build_spark_session(source)
        configure_local_catalog(spark, Path(warehouse))
        try:
            for namespace, contracts in (
                ("gold_spark_core", GOLD_CORE_CONTRACTS),
                ("gold_spark", GOLD_MART_CONTRACTS),
            ):
                for spec in contracts.values():
                    validate_table(
                        spark, catalog=source.iceberg_catalog_name, namespace=namespace, spec=spec
                    )
            print(json.dumps({"live_gold_contracts_validated": 27}), flush=True)
            counts = collect_cohort(
                spark,
                catalog=source.iceberg_catalog_name,
                snapshots=snapshots,
                start=args.start,
                end=args.end,
                results_per_month=args.results_per_month,
            )
            local_snapshots = read_silver_snapshot_ids(
                spark, catalog=CATALOG, silver_namespace=INPUTS
            )
            for label, prepare in (
                ("legacy", legacy_bootstrap),
                ("shared", runner._prepare_gold_outputs),
            ):
                with patch.object(runner, "_prepare_gold_outputs", prepare):
                    result = runner.run_spark_gold_rebuild(
                        event_start=args.start,
                        event_end=args.end,
                        observation_day=args.end,
                        core_namespace=f"{label}_core",
                        gold_namespace=f"{label}_mart",
                        settings=target,
                        spark=spark,
                    )
                if result["status"] != "PUBLISHED":
                    raise ValueError(f"{label} rebuild did not pass: {result}")
                print(
                    json.dumps(
                        {"run": label, "status": result["status"], "wall_s": result["wall_s"]}
                    ),
                    flush=True,
                )
                if local_snapshots != read_silver_snapshot_ids(
                    spark, catalog=CATALOG, silver_namespace=INPUTS
                ):
                    raise ValueError("The two rebuilds did not use the same shadow input snapshots")
            precise_counts = compare_outputs(spark)
            print(
                json.dumps(
                    {"shadow_input_rows": counts, "equal_tables": precise_counts}, sort_keys=True
                ),
                flush=True,
            )
        finally:
            spark.stop()


if __name__ == "__main__":
    main()
