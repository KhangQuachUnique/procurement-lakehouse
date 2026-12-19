"""DM03 and M06 from independent result publications, never from TBMT counts."""

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

RELEASE = ("release_id", "as_of", "coverage_start")
DAILY = (*RELEASE, "award_publication_date", "reporting_geography_key", "bid_field", "currency")


def award_market_daily(awards: DataFrame) -> DataFrame:
    return awards.groupBy(*DAILY).agg(
        F.count("*").alias("scope_rows"),
        F.count_if(F.col("award_state") == "AWARDED").alias("awarded_scopes"),
        F.count("award_amount_vnd").alias("priced_scopes"),
        F.sum("award_amount_vnd").alias("observed_award_vnd"),
    )


def award_market_metrics(daily: DataFrame) -> DataFrame:
    year_start = F.trunc("as_of", "year")
    in_year = F.col("award_publication_date").between(year_start, F.col("as_of"))
    return daily.groupBy(*RELEASE).agg(
        F.sum("observed_award_vnd").alias("observed_award_vnd"),
        F.sum("priced_scopes").alias("priced_scopes"),
        F.sum("awarded_scopes").alias("awarded_scopes"),
        F.when(
            F.col("coverage_start") <= year_start,
            F.sum(F.when(in_year, F.col("observed_award_vnd"))),
        ).alias("ytd_award_vnd"),
    )


def supplier_award_monthly(awards: DataFrame) -> DataFrame:
    """DM05. One win per awarded scope with a single recipient, never per member."""
    return (
        awards.where((F.col("award_state") == "AWARDED") & F.col("recipient_key").isNotNull())
        .groupBy(
            *RELEASE,
            F.trunc("award_publication_date", "month").alias("award_month"),
            "recipient_key",
        )
        .agg(
            F.count("*").alias("awarded_scopes"),
            F.count("award_amount_vnd").alias("priced_scopes"),
            F.sum("award_amount_vnd").alias("observed_award_vnd"),
        )
    )
