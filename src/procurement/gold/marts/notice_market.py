"""M03/M08 counts of published TBMT. Cancellation does not undo publication."""

from datetime import date

from pyspark.sql import DataFrame
from pyspark.sql import functions as F


def notice_market_metrics(notices: DataFrame, *, coverage_start: date) -> DataFrame:
    published = F.col("first_publication_date")
    cutoff = F.col("as_of")
    eligible = F.col("is_notice_eligible") & published.between(F.lit(coverage_start), cutoff)
    return (
        notices.groupBy("release_id", "as_of")
        .agg(
            F.count_if(eligible).alias("cumulative_notice_count"),
            F.count_if(eligible & (published >= F.trunc(cutoff, "year"))).alias("observed_ytd"),
            F.count_if(eligible & F.col("first_published_at").isNull()).alias("date_only_count"),
        )
        .withColumn("coverage_start", F.lit(coverage_start))
        .withColumn(
            "ytd_notice_count",
            F.when(F.col("coverage_start") <= F.trunc(cutoff, "year"), F.col("observed_ytd")),
        )
        .drop("observed_ytd")
    )


def notice_market_daily(notices: DataFrame, *, coverage_start: date) -> DataFrame:
    """DM02. Keep cancelled publications and unknown bid fields in the denominator."""
    return (
        notices.where(
            F.col("is_notice_eligible")
            & F.col("first_publication_date").between(F.lit(coverage_start), F.col("as_of"))
        )
        .groupBy(
            "release_id", "as_of", "first_publication_date", "reporting_geography_key", "bid_field"
        )
        .agg(
            F.count("*").alias("notice_count"),
            F.count_if(F.col("first_published_at").isNull()).alias("date_only_count"),
        )
        .withColumn("coverage_start", F.lit(coverage_start))
    )
