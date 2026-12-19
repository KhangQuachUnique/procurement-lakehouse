"""Replay committed bid openings into an isolated, temporary observation warehouse."""

from __future__ import annotations

import argparse
import hashlib
import json
from collections import Counter, defaultdict
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from tempfile import TemporaryDirectory
from zoneinfo import ZoneInfo

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from sqlalchemy import text

from procurement.silver.bronze_reader import read_bronze_parquet
from procurement.silver.control.manifest import BronzeFileSpec
from procurement.silver.runner import _create_pg_engine
from procurement.spark.config import SparkSilverSettings
from procurement.spark.spark_session import build_spark_session
from procurement.watcher.observations import OBSERVATIONS, append_observations, latest_observations

_CATALOG = "opening_pilot_local"
_NAMESPACE = "crawl_date"
_TARGET = f"{_CATALOG}.{_NAMESPACE}.{OBSERVATIONS.name}"
_VN = ZoneInfo("Asia/Ho_Chi_Minh")

_HISTORY = text("""
    SELECT p.source_date, c.id::text AS commit_id, c.record_count, c.file_count,
           f.table_name, f.bucket, f.object_key, f.row_count, f.sha256
    FROM bronze_meta.partitions p
    JOIN bronze_meta.commits c ON c.partition_id = p.id
    LEFT JOIN bronze_meta.commit_files f ON f.commit_id = c.id
    WHERE p.source = 'muasamcong' AND p.resource = 'bid_opening'
      AND p.source_date BETWEEN :start AND :end
    ORDER BY p.source_date, c.committed_at, c.id, f.file_number
""")


def _pin_inputs(db_url: str, start: date, end: date):
    engine = _create_pg_engine(db_url)
    try:
        with engine.begin() as conn:
            conn.execute(text("SET TRANSACTION READ ONLY"))
            rows = conn.execute(_HISTORY, {"start": start, "end": end}).mappings().all()
    finally:
        engine.dispose()
    if not rows:
        raise ValueError("No committed bid openings for the selected notice-date range")

    commits: dict[str, tuple[int, int]] = {}
    files_per_commit: Counter[str] = Counter()
    rows_per_commit: Counter[str] = Counter()
    files: dict[str, tuple[str, date, int, str | None]] = {}
    for row in rows:
        commit = row["commit_id"]
        commits[commit] = (row["file_count"], row["record_count"])
        if row["file_count"] == 0 and row["object_key"] is None:
            continue
        if row["table_name"] != "bid_opening_detail" or not row["bucket"] or not row["object_key"]:
            raise ValueError(f"Unexpected or incomplete bid opening file inventory for {commit}")
        file = BronzeFileSpec(
            row["table_name"], row["bucket"], row["object_key"], row["row_count"], row["sha256"]
        )
        if file.s3a_uri in files:
            raise ValueError(f"A bid opening Parquet file occurs twice in pinned commits: {commit}")
        files[file.s3a_uri] = (commit, row["source_date"], file.row_count, file.sha256)
        files_per_commit[commit] += 1
        rows_per_commit[commit] += file.row_count
    for commit, totals in commits.items():
        if totals != (files_per_commit[commit], rows_per_commit[commit]):
            raise ValueError(f"Bid opening commit has inconsistent file or row counts: {commit}")
    digest = hashlib.sha256(
        json.dumps([dict(row) for row in rows], default=str, sort_keys=True).encode()
    ).hexdigest()
    return commits, files, digest


def _read_pinned(spark: SparkSession, files: dict) -> DataFrame:
    source = (
        read_bronze_parquet(spark, list(files))
        .withColumn("ingested_at", F.col("ingested_at").cast("timestamp"))
        .withColumn("_file", F.input_file_name())
    )
    inventory = spark.createDataFrame(
        [(uri, commit, day) for uri, (commit, day, _, _) in files.items()],
        "_file STRING, source_commit_id STRING, _notice_day DATE",
    )
    captures = source.join(F.broadcast(inventory), "_file", "left").persist()
    try:
        actual = {row["_file"]: row["count"] for row in captures.groupBy("_file").count().collect()}
        expected = {uri: item[2] for uri, item in files.items() if item[2] > 0}
        if actual != expected:
            raise ValueError("Observed Parquet rows do not match the pinned file inventory")
        if captures.where(~F.col("source_date").eqNullSafe(F.col("_notice_day"))).take(1):
            raise ValueError("A Bronze row has a different notice date than its pinned file")
    except BaseException:
        captures.unpersist()
        raise
    return captures


def _reference(captures: DataFrame):
    """Independent chronology check over narrow lineage columns, without loading payloads."""
    timelines: dict[tuple[str, str | None], dict[int, tuple[str, date]]] = defaultdict(dict)
    for row in captures.select(
        "source_id", "source_version", F.unix_micros("ingested_at"), "content_hash", "source_date"
    ).toLocalIterator():
        source_id, version, epoch, content_hash, notice_day = row
        trace = timelines[(source_id, version)]
        if trace.setdefault(epoch, (content_hash, notice_day)) != (content_hash, notice_day):
            raise ValueError("Historical input contains competing captures at the same timestamp")
    epoch_start = datetime(1970, 1, 1, tzinfo=UTC)
    expected = set()
    for (source_id, version), timeline in timelines.items():
        previous = None
        for epoch, (content_hash, notice_day) in sorted(timeline.items()):
            if content_hash != previous:
                crawl_day = (epoch_start + timedelta(microseconds=epoch)).astimezone(_VN).date()
                expected.add((source_id, version, epoch, content_hash, notice_day, crawl_day))
            previous = content_hash
    return expected, len(timelines)


def _snapshot(spark: SparkSession) -> int | None:
    rows = spark.sql(f"SELECT snapshot_id FROM {_TARGET}.refs WHERE name = 'main'").take(1)
    return int(rows[0][0]) if rows else None


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--start", type=date.fromisoformat, required=True, help="First TBMT date")
    parser.add_argument("--end", type=date.fromisoformat, required=True, help="Last TBMT date")
    parser.add_argument(
        "--bundled-jars", action="store_true", help="Use Spark's preloaded Iceberg/S3 JARs"
    )
    args = parser.parse_args()
    if args.start > args.end:
        parser.error("--start must be on or before --end")
    settings = SparkSilverSettings.from_environment(
        load_dotenv_file=True, spark_master="local[2]", spark_driver_memory="3g"
    )
    if settings.iceberg_catalog_name == _CATALOG:
        parser.error(f"{_CATALOG} is reserved for temporary local output")
    if args.bundled_jars:
        settings = settings.model_copy(update={"spark_use_bundled_jars": True})
    commits, files, digest = _pin_inputs(settings.app_database_url, args.start, args.end)

    with TemporaryDirectory(prefix="procurement-opening-pilot-") as warehouse:
        spark = build_spark_session(settings)
        spark.conf.set(f"spark.sql.catalog.{_CATALOG}", "org.apache.iceberg.spark.SparkCatalog")
        spark.conf.set(f"spark.sql.catalog.{_CATALOG}.type", "hadoop")
        spark.conf.set(f"spark.sql.catalog.{_CATALOG}.warehouse", Path(warehouse).as_uri())
        try:
            captures = _read_pinned(spark, files)
            try:
                expected, versions = _reference(captures)
                scope = {"catalog": _CATALOG, "namespace": _NAMESPACE}
                inserted = append_observations(spark, captures, **scope)
                snapshot = _snapshot(spark)
                if append_observations(spark, captures, **scope) or _snapshot(spark) != snapshot:
                    raise ValueError("Repeating the pinned input changed the observation snapshot")
                observed = spark.table(_TARGET)
                actual = {
                    tuple(row)
                    for row in observed.select(
                        "source_id",
                        "source_version",
                        F.unix_micros("observed_at"),
                        "content_hash",
                        "notice_public_date",
                        "crawl_date",
                    ).toLocalIterator()
                }
                if (
                    actual != expected
                    or inserted != len(expected)
                    or observed.count() != len(expected)
                ):
                    raise ValueError("Shadow history differs from the independent timeline")
                if latest_observations(observed).count() != versions:
                    raise ValueError("Latest view has an unexpected number of notice versions")
                dates = [row[-1] for row in actual]
                print(
                    json.dumps(
                        {
                            "notice_window": [str(args.start), str(args.end)],
                            "capture_window": [str(min(dates)), str(max(dates))] if dates else [],
                            "capture_days": len(set(dates)),
                            "pinned_manifest_sha256": digest,
                            "bronze_commits": len(commits),
                            "empty_commits": sum(nrows == 0 for _, nrows in commits.values()),
                            "bronze_files": len(files),
                            "bronze_rows": sum(nrows for _, nrows in commits.values()),
                            "observation_changes": inserted,
                            "current_notice_versions": versions,
                            "retry_new_rows": 0,
                            "snapshot_unchanged_on_retry": True,
                            "independent_timeline_matches": True,
                        }
                    ),
                    flush=True,
                )
            finally:
                captures.unpersist()
        finally:
            spark.stop()


if __name__ == "__main__":
    main()
