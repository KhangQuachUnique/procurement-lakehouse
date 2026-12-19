"""V4 national periods. Only aggregated metrics cross the serving boundary."""

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

from procurement.gold.period_v4 import YTD

PINS = ["release_id", "as_of"]
YEAR = [*PINS, "observation_year"]
MONTH = [*PINS, "period"]
MONTHLY = "v4_country_month"
COHORT = "v4_bidder_cohort"


def concentration(awards: DataFrame, keys: list[str]) -> DataFrame:
    """One win per awarded scope. Null recipients enter only the coverage denominator."""
    recipients = awards.groupBy(*keys, "recipient").agg(F.sum("awarded_scopes").alias("wins"))
    ranked = recipients.withColumn("known", F.when(F.col("recipient").isNotNull(), F.col("wins")))
    order = Window.partitionBy(*keys).orderBy(F.desc_nulls_last("known"), "recipient")
    return (
        ranked.withColumn("pos", F.row_number().over(order))
        .groupBy(*keys)
        .agg(
            F.sum("wins").alias("all_scopes"),
            F.coalesce(F.sum("known"), F.lit(0)).alias("identified_scopes"),
            F.sum(F.when(F.col("pos") <= 10, F.col("known"))).alias("top_wins"),
            F.sum(F.pow("known", 2)).alias("squared_wins"),
        )
        .withColumn("cr10_pct", F.try_divide(F.col("top_wins") * 100.0, F.col("identified_scopes")))
        .withColumn(
            "hhi", F.try_divide(F.col("squared_wins") * 10000.0, F.pow("identified_scopes", 2))
        )
        .drop("top_wins", "squared_wins")
    )


def bidder_history(activity: DataFrame, years: tuple[int, ...]) -> tuple[DataFrame, DataFrame]:
    """A bidder is counted once per year. Prior-year absence is not an exit."""
    history = Window.partitionBy(*PINS, "bidder_key")
    years_active = (
        activity.withColumn("observation_year", F.year("activity_month"))
        .groupBy(*YEAR, "bidder_key")
        .agg(F.sum("participations").alias("visits"))
        .withColumn("first_year", F.min("observation_year").over(history))
        .withColumn("previous", F.lag("observation_year").over(history.orderBy("observation_year")))
    )
    y = F.col("observation_year")
    returning = F.col("previous") == y - 1
    summary = years_active.groupBy(*YEAR).agg(
        F.count("*").alias("active_n"),
        F.count_if(F.col("first_year") == y).alias("first_seen"),
        F.count_if(returning).alias("returning_bidders"),
        F.count_if(F.col("previous") < y - 1).alias("reactivated"),
        F.count_if(F.col("visits") == 1).alias("once_n"),
        F.count_if(F.col("visits").between(2, 5)).alias("two_five_n"),
        F.count_if(F.col("visits").between(6, 10)).alias("six_ten_n"),
        F.count_if(F.col("visits") >= 11).alias("frequent_n"),
    )
    prior = Window.partitionBy(*PINS).orderBy("observation_year")
    summary = (
        summary.withColumn(
            "prior_active", F.when(F.lag(y).over(prior) == y - 1, F.lag("active_n").over(prior))
        )
        .withColumn("not_returned", F.col("prior_active") - F.col("returning_bidders"))
        .withColumn(
            "return_pct", F.try_divide(F.col("returning_bidders") * 100.0, F.col("prior_active"))
        )
        .withColumn(
            "active_yoy",
            F.try_divide(
                (F.col("active_n") - F.col("prior_active")) * 100.0, F.col("prior_active")
            ),
        )
    )
    if YTD.year in years:
        # Count distinct identities again. A sum of monthly distinct counts is not YTD.
        previous = (
            activity.where(
                (F.year("activity_month") == YTD.year - 1)
                & (F.month("activity_month") <= YTD.month)
            )
            .groupBy(*PINS)
            .agg(F.count_distinct("bidder_key").alias("_prior_ytd"))
        )
        summary = (
            summary.join(previous, PINS, "left")
            .withColumn(
                "active_yoy",
                F.when(
                    y == YTD.year,
                    F.try_divide(
                        (F.col("active_n") - F.col("_prior_ytd")) * 100.0, F.col("_prior_ytd")
                    ),
                ).otherwise(F.col("active_yoy")),
            )
            .drop("_prior_ytd")
        )
    by_cohort = years_active.groupBy(*YEAR, "first_year").count()
    sizes = by_cohort.where(y == F.col("first_year")).select(
        *PINS, "first_year", F.col("count").alias("cohort_size")
    )
    grid = sizes.withColumn(
        "observation_year", F.explode(F.sequence("first_year", F.lit(max(years))))
    )
    cohort = (
        grid.join(by_cohort, [*YEAR, "first_year"], "left")
        .fillna({"count": 0})
        .withColumnRenamed("count", "active_in_cohort")
    )
    return summary, cohort


def trend_frames(inputs: dict[str, DataFrame], years: tuple[int, ...]):
    """Return one row per month, annual non-additive metrics and a triangular cohort matrix."""
    awards = inputs["award_months"].withColumn("observation_year", F.year("period"))
    activity = inputs["activity_months"]
    people, cohort = bidder_history(activity, years)
    annual = people.join(concentration(awards, YEAR), YEAR, "full")
    monthly = awards.groupBy(*MONTH).agg(
        F.sum("award_vnd").alias("award_vnd"), F.sum("priced_scopes").alias("priced_scopes")
    )
    bidders = (
        activity.withColumnRenamed("activity_month", "period")
        .groupBy(*MONTH)
        .agg(
            F.count_distinct("bidder_key").alias("active_month"),
            *[
                F.sum(k).alias(k)
                for k in ("participations", "wins", "losses", "pending", "unknown")
            ],
        )
    )
    notices = (
        inputs["lifecycle"]
        .groupBy(*MONTH)
        .agg(
            *[
                F.sum(k).alias(k)
                for k in (
                    "notices",
                    "opened",
                    "completed",
                    "successful",
                    "duration_total",
                    "duration_n",
                    "backlog",
                )
            ]
        )
    )
    for frame in (
        bidders,
        notices,
        inputs["competition_months"],
        inputs["price_months"],
        inputs["plan_months"],
        concentration(awards, MONTH),
    ):
        monthly = monthly.join(frame, MONTH, "full")
    monthly = monthly.withColumn("observation_year", F.year("period")).withColumn(
        "month_no", F.month("period")
    )
    prior = Window.partitionBy(*PINS, "month_no").orderBy("observation_year")
    for key in ("award_vnd", "notices", "plans"):
        prev = F.lag(key).over(prior)
        monthly = monthly.withColumn(
            key + "_yoy",
            F.when(
                (prev > 0)
                & (F.lag("observation_year").over(prior) == F.col("observation_year") - 1),
                F.try_divide((F.col(key) - prev) * 100.0, prev),
            ),
        )
    if YTD.year in years:
        monthly = with_ytd(monthly)
    return monthly, annual, cohort


def with_ytd(monthly: DataFrame) -> DataFrame:
    """Cumulative totals through the same month. Missing, zero and negative bases stay null."""
    running = (
        Window.partitionBy(*YEAR).orderBy("month_no").rowsBetween(Window.unboundedPreceding, 0)
    )
    prior = Window.partitionBy(*PINS, "month_no").orderBy("observation_year")
    keys = ("award_vnd", "plans", "notices")
    amounts = monthly.withColumns(
        {
            k + "_ytd": F.when(
                F.count(k).over(running) == F.col("month_no"), F.sum(k).over(running)
            )
            for k in keys
        }
    )
    ratios = {}
    for key in keys:
        amount = F.col(key + "_ytd")
        prev = F.lag(amount).over(prior)
        ratios[key + "_ytd_yoy"] = F.when(
            (F.lag("observation_year").over(prior) == F.col("observation_year") - 1) & (prev > 0),
            F.try_divide((amount - prev) * 100.0, prev),
        )
    return amounts.withColumns(ratios)
