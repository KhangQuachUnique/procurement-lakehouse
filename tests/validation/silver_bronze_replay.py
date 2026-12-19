"""Replay pinned Bronze commits through Silver with a local Iceberg and isolated PostgreSQL."""

from __future__ import annotations

import argparse
import hashlib
import json
import os
from datetime import date
from pathlib import Path
from tempfile import TemporaryDirectory
from uuid import uuid4

from sqlalchemy import event
from sqlalchemy.engine import make_url

from procurement.silver.control import ReceiptStore, plan_batches, resolve_bronze_manifests
from procurement.silver.resources.registry import get_spark_resource
from procurement.silver.runner import _create_pg_engine, _run_one_batch
from procurement.spark.config import SparkSilverSettings
from procurement.spark.spark_session import build_spark_session
from procurement.spark.table_contract import prepare_tables

CATALOG = "silver_r2_local"


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--resource", action="append", required=True)
    parser.add_argument("--start", required=True, type=date.fromisoformat)
    parser.add_argument("--end", required=True, type=date.fromisoformat)
    parser.add_argument("--bundled-jars", action="store_true")
    args = parser.parse_args()
    if args.start > args.end:
        parser.error("--start must be on or before --end")
    source = SparkSilverSettings.from_environment(
        load_dotenv_file=True, spark_master="local[2]", spark_driver_memory="3g"
    )
    sink_url = make_url(os.environ["SILVER_REPLAY_DATABASE_URL"])
    source_url = make_url(source.app_database_url)
    if sink_url.host not in {"127.0.0.1", "localhost"} or not sink_url.port:
        parser.error("An isolated PostgreSQL on an explicit loopback port is required")
    if sink_url.port == (source_url.port or 5432):
        parser.error("The replay PostgreSQL port must differ from the source port")
    settings = source.model_copy(
        update={
            "app_database_url": sink_url.render_as_string(hide_password=False),
            "iceberg_catalog_name": CATALOG,
            "iceberg_namespace": f"replay_{uuid4().hex[:10]}",
            "spark_use_bundled_jars": args.bundled_jars or source.spark_use_bundled_jars,
        }
    )
    source_engine = _create_pg_engine(source.app_database_url)
    sink_engine = _create_pg_engine(settings.app_database_url)

    @event.listens_for(source_engine, "begin")
    def _read_only(conn):
        conn.exec_driver_sql("SET TRANSACTION READ ONLY")

    try:
        receipts = ReceiptStore(sink_engine)
        receipts.ensure_schema()
        with TemporaryDirectory(prefix="procurement-silver-r2-") as warehouse:
            # Start with the source's Spark catalog configuration. The only target used below is local.
            spark = build_spark_session(
                source.model_copy(
                    update={"spark_use_bundled_jars": settings.spark_use_bundled_jars}
                )
            )
            spark.conf.set(f"spark.sql.catalog.{CATALOG}", "org.apache.iceberg.spark.SparkCatalog")
            spark.conf.set(f"spark.sql.catalog.{CATALOG}.type", "hadoop")
            spark.conf.set(f"spark.sql.catalog.{CATALOG}.warehouse", Path(warehouse).as_uri())
            try:
                for resource in args.resource:
                    spec = get_spark_resource(resource)
                    manifests = resolve_bronze_manifests(
                        source_engine, spec.bronze_resource, args.start, args.end
                    )
                    scope = {
                        "resource": spec.name,
                        "transform_version": spec.transform_version,
                        "manifests": manifests,
                        "start_date": args.start,
                        "end_date": args.end,
                    }
                    batches, missing = plan_batches(**scope, published_receipts={})
                    if not batches or missing:
                        raise ValueError(
                            f"Incomplete replay source coverage: {resource}, {len(missing)} missing days"
                        )
                    prepare_tables(
                        spark,
                        catalog=CATALOG,
                        namespace=settings.iceberg_namespace,
                        specs=spec.table_specs,
                    )
                    for batch in batches:
                        summary = _run_one_batch(
                            spark, settings=settings, receipts=receipts, batch=batch
                        )
                        if summary.status not in {"PUBLISHED", "NO_OP"}:
                            raise ValueError(
                                f"Shadow Silver batch failed: {resource} {batch.label} {summary.error}"
                            )
                        print(
                            json.dumps(
                                {
                                    "resource": resource,
                                    "month": batch.label,
                                    "status": summary.status,
                                    "raw_rows": summary.raw_input_rows,
                                    "wall_s": summary.wall_s,
                                }
                            ),
                            flush=True,
                        )
                    processed = receipts.list_processed(
                        settings.iceberg_namespace, spec.name, args.start, args.end
                    )
                    retry, missing = plan_batches(**scope, published_receipts=processed)
                    if retry or missing or set(processed) != set(manifests):
                        raise ValueError("Committed replay did not replan as no-op")
                    digest = hashlib.sha256(
                        json.dumps(
                            [(str(day), item.commit_id) for day, item in manifests.items()]
                        ).encode()
                    ).hexdigest()
                    print(
                        json.dumps(
                            {
                                "resource": resource,
                                "manifest_sha256": digest,
                                "published_days": sum(
                                    r.status == "PUBLISHED" for r in processed.values()
                                ),
                                "preserved_empty_days": sum(
                                    r.status == "SKIPPED_EMPTY" for r in processed.values()
                                ),
                                "bronze_rows": sum(m.expected_records for m in manifests.values()),
                                "valid_rows_retained": sum(
                                    r.metrics.get("retained_valid_rows", 0)
                                    for r in processed.values()
                                ),
                                "quarantine_rows_retained": sum(
                                    r.metrics.get("retained_quarantine_rows", 0)
                                    for r in processed.values()
                                ),
                                "deduplicated_rows": sum(
                                    r.metrics.get("deduplicated_valid_rows", 0)
                                    + r.metrics.get("deduplicated_quarantine_rows", 0)
                                    for r in processed.values()
                                ),
                                "retry_batches": len(retry),
                            }
                        ),
                        flush=True,
                    )
            finally:
                spark.stop()
    finally:
        sink_engine.dispose()
        source_engine.dispose()


if __name__ == "__main__":
    main()
