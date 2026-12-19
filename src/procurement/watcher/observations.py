"""Pilot storage for append-only changes to observed bid openings."""

from __future__ import annotations

from collections.abc import Iterator
from contextlib import contextmanager

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from procurement.common.sql import identifier
from procurement.spark.table_contract import TableSpec, prepare_tables

OBSERVATIONS = TableSpec(
    name="opening_observation",
    columns_ddl="""
        observation_id STRING NOT NULL,
        source_id STRING NOT NULL,
        source_version STRING,
        observed_at TIMESTAMP NOT NULL,
        crawl_date DATE NOT NULL,
        notice_public_date DATE NOT NULL,
        source_commit_id STRING NOT NULL,
        source_run_id STRING NOT NULL,
        content_hash STRING NOT NULL,
        payload STRING NOT NULL
    """,
    partitions=(("identity", "crawl_date"),),
)

_IDENTITY = ("source_id", "source_version")
_REQUIRED = (
    "source_id",
    "ingested_at",
    "source_date",
    "source_commit_id",
    "run_id",
    "content_hash",
    "payload",
)
_MARKERS = ("observation_id", *_IDENTITY, "observed_at", "content_hash")


def latest_observations(observations: DataFrame) -> DataFrame:
    """Read the last observed payload for each exact notice version."""
    order = Window.partitionBy(*_IDENTITY).orderBy(F.col("observed_at").desc())
    return (
        observations.withColumn("_rank", F.row_number().over(order))
        .where("_rank = 1")
        .drop("_rank")
    )


@contextmanager
def _cached(df: DataFrame) -> Iterator[DataFrame]:
    df = df.persist()
    try:
        yield df
    finally:
        df.unpersist()


def append_observations(
    spark: SparkSession, captures: DataFrame, *, catalog: str, namespace: str
) -> int:
    """Append changed captures to a shadow table owned by a single writer."""
    if spark.conf.get("spark.sql.session.timeZone") != "Asia/Ho_Chi_Minh":
        raise ValueError("Opening observation writes require Asia/Ho_Chi_Minh session time")
    invalid = F.lit(False)
    for column in _REQUIRED:
        invalid = invalid | F.col(column).isNull()
    if captures.where(invalid | (F.length(F.trim("source_id")) == 0)).take(1):
        raise ValueError("Opening capture has missing lineage, identity, hash or payload")

    prepare_tables(spark, catalog=catalog, namespace=namespace, specs=(OBSERVATIONS,))
    target = f"{identifier(catalog)}.{identifier(namespace)}.{OBSERVATIONS.name}"
    incoming = captures.select(
        F.sha2(
            F.to_json(F.struct(*_IDENTITY, F.unix_micros("ingested_at").alias("epoch_us"))), 256
        ).alias("observation_id"),
        *_IDENTITY,
        F.col("ingested_at").alias("observed_at"),
        F.to_date("ingested_at").alias("crawl_date"),
        F.col("source_date").alias("notice_public_date"),
        "source_commit_id",
        F.col("run_id").alias("source_run_id"),
        "content_hash",
        "payload",
    )
    keys = incoming.select(*_IDENTITY).distinct().alias("i")
    existing = (
        spark.table(target)
        .alias("e")
        .join(
            keys,
            (F.col("e.source_id") == F.col("i.source_id"))
            & F.col("e.source_version").eqNullSafe(F.col("i.source_version")),
            "left_semi",
        )
    )
    markers = (
        incoming.select(*_MARKERS)
        .withColumn("_stored", F.lit(False))
        .unionByName(existing.select(*_MARKERS).withColumn("_stored", F.lit(True)))
    )
    # Work only on narrow identity/timestamp/hash columns until the final append.
    by_event = markers.groupBy(*_MARKERS[:-1]).agg(
        F.min("content_hash").alias("content_hash"),
        F.max("content_hash").alias("_max_hash"),
        F.bool_or("_stored").alias("_stored"),
    )
    stream = Window.partitionBy(*_IDENTITY)
    with _cached(by_event) as timeline:
        if timeline.where(F.col("content_hash") != F.col("_max_hash")).take(1):
            raise ValueError("Conflicting opening captures have the same identity and timestamp")

        changes = (
            timeline.withColumn(
                "_last_stored", F.max(F.when(F.col("_stored"), F.col("observed_at"))).over(stream)
            )
            .withColumn("_previous_hash", F.lag("content_hash").over(stream.orderBy("observed_at")))
            .where(~F.col("_stored") & ~F.col("content_hash").eqNullSafe(F.col("_previous_hash")))
            .select("observation_id", "observed_at", "_last_stored")
        )
        with _cached(changes) as additions:
            if additions.where(F.col("observed_at") < F.col("_last_stored")).take(1):
                raise ValueError(
                    "Late opening change precedes published history; rebuild the shadow"
                )
            count = additions.count()
            if count:
                pick_lineage = Window.partitionBy("observation_id").orderBy(
                    "source_commit_id", "source_run_id"
                )
                candidates = (
                    incoming.join(additions.select("observation_id"), "observation_id", "left_semi")
                    .withColumn("_rank", F.row_number().over(pick_lineage))
                    .where("_rank = 1")
                    .drop("_rank")
                )
                # Parquet reads mark fields nullable; required values were checked before writing.
                candidates.writeTo(target).option("check-nullability", "false").append()
    return count
