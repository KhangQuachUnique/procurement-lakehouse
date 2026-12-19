"""Read pinned Silver snapshots and verify a KHLCNT replay in temporary Iceberg.

Run directly with the project's Spark extra. Set --jars to the pinned Iceberg
Spark runtime and AWS bundle, comma-separated. Read-only source endpoints and
credentials come from the Spark settings. This replay never opens a control DB.
"""

from __future__ import annotations

import argparse
import json
from datetime import date, timedelta
from pathlib import Path
from tempfile import TemporaryDirectory

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from procurement.silver.quality import SHARED_GOVERNANCE_DDLS
from procurement.silver.resources.registry import SPARK_RESOURCES
from procurement.spark.config import SparkSilverSettings
from procurement.spark.iceberg_writer import publish_wap_branch, stage_to_wap_branch
from procurement.spark.table_contract import prepare_tables, validate_table

SHADOW_CATALOG = "r1_local"
SHADOW_NAMESPACE = "silver_contract_replay"


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--manifest", required=True, type=Path)
    parser.add_argument("--jars", required=True)
    parser.add_argument("--start", required=True, type=date.fromisoformat)
    parser.add_argument("--end", required=True, type=date.fromisoformat)
    args = parser.parse_args()
    assert args.end >= args.start, "end must be on or after start"
    settings = SparkSilverSettings.from_environment(load_dotenv_file=True)
    source_catalog = settings.iceberg_catalog_name
    source_namespace = "silver_spark"
    if source_catalog == SHADOW_CATALOG:
        parser.error(f"{SHADOW_CATALOG} is reserved for the local warehouse")
    manifest_tables = json.loads(args.manifest.read_text())["tables"][source_namespace]
    source = f"spark.sql.catalog.{source_catalog}"
    shadow = f"spark.sql.catalog.{SHADOW_CATALOG}"
    with TemporaryDirectory(prefix="procurement-silver-r1-") as warehouse:
        spark = (
            SparkSession.builder.appName("procurement-silver-r1-replay")
            .master("local[2]")
            .config("spark.jars", args.jars)
            .config("spark.driver.memory", "3g")
            .config("spark.ui.enabled", "false")
            .config("spark.sql.shuffle.partitions", "12")
            .config("spark.sql.session.timeZone", "Asia/Ho_Chi_Minh")
            .config(
                "spark.sql.extensions",
                "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions",
            )
            .config(source, "org.apache.iceberg.spark.SparkCatalog")
            .config(f"{source}.type", "rest")
            .config(f"{source}.uri", settings.iceberg_catalog_uri)
            .config(f"{source}.warehouse", settings.iceberg_warehouse)
            .config(f"{source}.io-impl", "org.apache.iceberg.aws.s3.S3FileIO")
            .config(f"{source}.s3.endpoint", settings.s3_endpoint)
            .config(f"{source}.s3.path-style-access", "true")
            .config(f"{source}.s3.access-key-id", settings.s3_access_key)
            .config(f"{source}.s3.secret-access-key", settings.s3_secret_key)
            .config(f"{source}.client.region", settings.s3_region)
            .config(shadow, "org.apache.iceberg.spark.SparkCatalog")
            .config(f"{shadow}.type", "hadoop")
            .config(f"{shadow}.warehouse", Path(warehouse).as_uri())
            .config("spark.wap.enabled", "true")
            .getOrCreate()
        )
        try:
            specs = {
                table.name: table for spec in SPARK_RESOURCES.values() for table in spec.table_specs
            }
            assert specs.keys() == manifest_tables.keys()
            for spec in specs.values():
                validate_table(spark, catalog=source_catalog, namespace=source_namespace, spec=spec)
            print(json.dumps({"physical_contracts_validated": len(specs)}), flush=True)

            pilot = SPARK_RESOURCES["khlcnt"]
            shadow_args = {"catalog": SHADOW_CATALOG, "namespace": SHADOW_NAMESPACE}
            prepare_tables(spark, **shadow_args, specs=pilot.table_specs)
            inputs = {}
            for spec in pilot.table_specs:
                snapshot = manifest_tables[spec.name]["current-snapshot-id"]
                if snapshot is None:
                    raise ValueError(f"No pinned source snapshot for {spec.name}")
                df = (
                    spark.read.format("iceberg")
                    .option("snapshot-id", snapshot)
                    .load(f"{source_catalog}.{source_namespace}.{spec.name}")
                    .where(F.col("source_date").between(args.start, args.end))
                )
                if spec.name in SHARED_GOVERNANCE_DDLS:
                    df = df.where(F.col("resource") == pilot.name)
                inputs[spec.name] = df

            days = [args.start + timedelta(days=i) for i in range((args.end - args.start).days + 1)]
            stage_to_wap_branch(
                spark,
                **shadow_args,
                branch_name="replay",
                tables_df=inputs,
                target_dates=days,
                resource=pilot.name,
                resource_scoped_tables=set(SHARED_GOVERNANCE_DDLS),
            )
            snapshots = publish_wap_branch(
                spark,
                **shadow_args,
                branch_name="replay",
                table_names=list(inputs),
            )
            prepare_tables(spark, **shadow_args, specs=pilot.table_specs)
            for name, expected in inputs.items():
                observed = spark.table(f"{SHADOW_CATALOG}.{SHADOW_NAMESPACE}.{name}")
                planned = expected.count()
                rows = observed.count()
                if rows != planned:
                    raise AssertionError(f"{name}: expected {planned} rows, observed {rows}")
                if expected.exceptAll(observed).take(1) or observed.exceptAll(expected).take(1):
                    raise AssertionError(f"{name}: content differs from the pinned source")
                print(
                    json.dumps(
                        {
                            "table": name,
                            "rows": rows,
                            "source_snapshot": manifest_tables[name]["current-snapshot-id"],
                            "shadow_snapshot": str(snapshots.get(name)),
                            "multiset_equal": True,
                        }
                    ),
                    flush=True,
                )
        finally:
            spark.stop()


if __name__ == "__main__":
    main()
