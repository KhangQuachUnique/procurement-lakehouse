"""Native Spark Parquet reader for pinned Bronze S3A file lists."""

from __future__ import annotations

from datetime import date

from pyspark import StorageLevel
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T

from procurement.silver.control.manifest import BronzeDayManifest

BRONZE_CORE_COLUMNS = (
    "payload",
    "source_id",
    "source_version",
    "source_date",
    "run_id",
    "ingested_at",
    "content_hash",
)

EMPTY_BRONZE_SCHEMA = T.StructType(
    [
        T.StructField("payload", T.StringType(), True),
        T.StructField("source_id", T.StringType(), True),
        T.StructField("source_version", T.StringType(), True),
        T.StructField("source_date", T.DateType(), True),
        T.StructField("run_id", T.StringType(), True),
        T.StructField("ingested_at", T.TimestampType(), True),
        T.StructField("content_hash", T.StringType(), True),
    ]
)


def read_bronze_parquet(spark: SparkSession, s3a_uris: list[str]) -> DataFrame:
    """Read exact pinned Bronze Parquet files directly via S3A with column pruning."""
    if not s3a_uris:
        return spark.range(0).select(
            *[F.lit(None).cast(f.dataType).alias(f.name) for f in EMPTY_BRONZE_SCHEMA.fields]
        )

    raw_df = spark.read.parquet(*s3a_uris)
    available = set(raw_df.columns)
    select_exprs = [
        F.col(c) if c in available else F.lit(None).cast("string").alias(c)
        for c in BRONZE_CORE_COLUMNS
    ]
    return raw_df.select(*select_exprs).withColumn(
        "source_date", F.to_date(F.col("source_date").cast("string"))
    )


def read_bronze_tables_by_name(
    spark: SparkSession,
    uris_by_table: dict[str, list[str]],
    expected_tables: tuple[str, ...],
) -> dict[str, DataFrame]:
    """Read each Bronze table's pinned S3A Parquet files into a keyed dict of DataFrames."""
    return {tbl: read_bronze_parquet(spark, uris_by_table.get(tbl, [])) for tbl in expected_tables}


class BronzeInputError(ValueError):
    """Pinned Bronze metadata and data cannot be safely reconciled."""


def validate_manifests(
    days: tuple[BronzeDayManifest, ...], tables: tuple[str, ...]
) -> dict[str, dict[str, tuple[date, int]]]:
    inventory: dict[str, dict[str, tuple[date, int]]] = {table: {} for table in tables}
    seen_files: set[str] = set()
    seen_days: set[date] = set()
    for day in days:
        if day.source_date in seen_days:
            raise BronzeInputError(f"Multiple Bronze manifests for {day.source_date}")
        seen_days.add(day.source_date)
        if (
            day.expected_records < 0
            or day.expected_files not in (None, len(day.files))
            or sum(file.row_count for file in day.files) != day.expected_records
        ):
            raise BronzeInputError(
                f"Bronze commit {day.commit_id} has inconsistent file or row counts"
            )
        for file in day.files:
            uri = file.s3a_uri
            if (
                file.table_name not in inventory
                or uri in seen_files
                or not file.bucket
                or not file.object_key
                or file.row_count < 0
            ):
                raise BronzeInputError(
                    f"Invalid or duplicate file in Bronze commit {day.commit_id}"
                )
            seen_files.add(uri)
            inventory[file.table_name][uri] = (day.source_date, file.row_count)
    return inventory


def read_checked_bronze(
    spark: SparkSession, inventory: dict[str, dict[str, tuple[date, int]]]
) -> dict[str, DataFrame]:
    """Read each pinned file and check its row count, date and required lineage."""
    required = tuple(column for column in BRONZE_CORE_COLUMNS if column != "source_version")
    cached: dict[str, DataFrame] = {}
    try:
        for table, files in inventory.items():
            if not files:
                cached[table] = read_bronze_parquet(spark, [])
                continue
            raw = (
                spark.read.option("ignoreMissingFiles", "false")
                .option("ignoreCorruptFiles", "false")
                .option("mergeSchema", "true")
                .parquet(*files)
            )
            missing = sorted(set(required) - set(raw.columns))
            if missing:
                raise BronzeInputError(f"Missing required Bronze columns for {table}: {missing}")
            if "source_version" not in raw.columns:
                raw = raw.withColumn("source_version", F.lit(None).cast("string"))
            cached[table] = (
                raw.select(*BRONZE_CORE_COLUMNS, F.input_file_name().alias("_bronze_file"))
                .withColumn("source_date", F.col("source_date").cast("string").try_cast("date"))
                .persist(StorageLevel.DISK_ONLY)
            )
            invalid = F.lit(False)
            for column in required:
                invalid = invalid | F.col(column).isNull()
            counts = (
                cached[table]
                .groupBy("_bronze_file", "source_date")
                .agg(F.count("*").alias("n"), F.count_if(invalid).alias("invalid"))
                .collect()
            )
            if any(row["invalid"] for row in counts):
                raise BronzeInputError(f"Invalid required Bronze values in {table}")
            actual = {(row["_bronze_file"], row["source_date"]): row["n"] for row in counts}
            expected = {(uri, day): count for uri, (day, count) in files.items() if count}
            if actual != expected:
                raise BronzeInputError(
                    f"Bronze Parquet row counts or source dates mismatch for {table}"
                )
    except BaseException:
        for frame in cached.values():
            frame.unpersist()
        raise
    return cached
