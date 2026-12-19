"""Shadow M01, observed M02 and M07 from the V4 one-row-per-plan fact."""

from datetime import date

from pyspark.sql import DataFrame
from pyspark.sql import functions as F


def plan_market_metrics(plans: DataFrame, *, coverage_start: date) -> DataFrame:
    """Call on the complete F01 cohort after any plan-level geography filter."""
    published = F.col("plan_publication_date")
    cutoff = F.col("as_of")
    in_scope = F.col("is_revision_resolved") & published.between(F.lit(coverage_start), cutoff)
    ytd = in_scope & (published >= F.trunc(cutoff, "year"))
    amount = F.col("observed_planned_package_amount_vnd")
    return (
        plans.groupBy("release_id", "as_of")
        .agg(
            F.count_if(in_scope).alias("cumulative_plan_count"),
            F.sum(F.when(in_scope, amount)).alias("observed_package_amount_vnd"),
            F.count_if(in_scope & amount.isNotNull()).alias("plans_with_observed_amount"),
            F.count_if(in_scope & (F.col("amount_coverage") == "COUNTS_MATCH")).alias(
                "plans_with_matching_counts_and_eligible_amounts"
            ),
            F.count_if(~F.col("is_revision_resolved")).alias("unresolved_revision_count"),
            F.count_if(ytd).alias("observed_ytd_count"),
        )
        .withColumn("coverage_start", F.lit(coverage_start))
        .withColumn(
            "ytd_plan_count",
            F.when(F.col("coverage_start") <= F.trunc(cutoff, "year"), F.col("observed_ytd_count")),
        )
        .drop("observed_ytd_count")
    )


def plan_market_daily(plans: DataFrame, *, coverage_start: date) -> DataFrame:
    """DM01. Observed linked package amounts are not authoritative plan budgets."""
    amount = F.col("observed_planned_package_amount_vnd")
    return (
        plans.where(
            F.col("is_revision_resolved")
            & F.col("plan_publication_date").between(F.lit(coverage_start), F.col("as_of"))
        )
        .groupBy("release_id", "as_of", "plan_publication_date", "reporting_geography_key")
        .agg(
            F.count("*").alias("plan_count"),
            F.count(amount).alias("plans_with_observed_amount"),
            F.count_if(F.col("amount_coverage") == "COUNTS_MATCH").alias(
                "plans_with_matching_counts"
            ),
            F.sum(amount).alias("observed_package_amount_vnd"),
        )
        .withColumn("coverage_start", F.lit(coverage_start))
    )
