"""Deterministic Spark Window deduplication helpers."""

from __future__ import annotations

from pyspark.sql import Column, DataFrame, Window
from pyspark.sql import functions as F


def dedup_latest(
    df: DataFrame,
    partition_cols: list[str],
    order_cols: list[Column],
) -> DataFrame:
    """Keep exactly one deterministic winning row per partition key."""
    w = Window.partitionBy(*partition_cols).orderBy(*order_cols)
    return df.withColumn("_rn", F.row_number().over(w)).filter(F.col("_rn") == 1).drop("_rn")


def with_retained_counts(
    metrics: DataFrame, valid: tuple[DataFrame, ...], quarantine: DataFrame
) -> DataFrame:
    """Count rows retained by the revision and quarantine selectors, before the write."""
    valid_dates = valid[0].select("source_date")
    for frame in valid[1:]:
        valid_dates = valid_dates.unionByName(frame.select("source_date"))
    retained_valid = valid_dates.groupBy("source_date").agg(
        F.count("*").alias("retained_valid_rows")
    )
    retained_quarantine = quarantine.groupBy("source_date").agg(
        F.count("*").alias("retained_quarantine_rows")
    )
    return (
        metrics.join(retained_valid, "source_date", "left")
        .join(retained_quarantine, "source_date", "left")
        .na.fill(0, subset=["retained_valid_rows", "retained_quarantine_rows"])
    )
