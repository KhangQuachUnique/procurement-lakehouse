"""DM04 from F06 participation events already reduced across phases and lots."""

from datetime import date

from pyspark.sql import DataFrame
from pyspark.sql import functions as F


def bidder_activity_monthly(events: DataFrame, *, coverage_start: date) -> DataFrame:
    """Use actual opening dates. A cohort filtered by notice publication is insufficient."""
    state = F.col("award_match_state")
    return (
        events.where(
            F.col("participation_date").between(F.lit(coverage_start), F.col("as_of"))
            & F.col("bidder_key").isNotNull()
            & F.col("package_key").isNotNull()
            & F.col("round_key").isNotNull()
        )
        .groupBy(
            "release_id",
            "as_of",
            "bidder_key",
            F.trunc("participation_date", "month").alias("activity_month"),
        )
        .agg(
            F.count("*").alias("participations"),
            F.count_if(state == "WON").alias("wins"),
            F.count_if(state == "LOST").alias("losses"),
            F.count_if(state == "PENDING").alias("pending"),
            F.count_if(state.isNull() | ~state.isin("WON", "LOST", "PENDING")).alias("unknown"),
        )
        .withColumn("coverage_start", F.lit(coverage_start))
    )


def bidder_period_metrics(monthly: DataFrame) -> DataFrame:
    """B01 and B07–09 for the supplied observation window. Count each bidder once."""
    return monthly.groupBy("release_id", "as_of", "coverage_start").agg(
        F.count_distinct("bidder_key").alias("observed_bidders"),
        F.sum("participations").alias("participations"),
        F.sum("wins").alias("wins"),
        F.sum("losses").alias("losses"),
        F.sum("pending").alias("pending"),
        F.sum("unknown").alias("unknown"),
        F.try_divide(F.sum("wins"), F.sum("wins") + F.sum("losses")).alias("known_win_rate"),
    )
