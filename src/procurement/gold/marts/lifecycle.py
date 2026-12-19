"""V02, V03 and V05. Use complete pinned release inputs before applying period filters."""

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F


def notice_lifecycle_current(
    rounds: DataFrame, *, accepting_statuses: tuple[str, ...] = ()
) -> DataFrame:
    """V03. F04 supplies one candidate round per eligible notice. Cutoff is end-of-day."""
    c = F.col
    cutoff = c("as_of")
    close = F.to_date("close_at")
    opened = (c("opening_state") == "OPENED") & F.to_date("actual_open_at").between(
        c("first_publication_date"), cutoff
    )
    complete = c("result_complete") & c("award_publication_date").between(
        c("first_publication_date"), cutoff
    )
    cancelled = (c("cancellation_state") == "CANCELLED") | (c("lifecycle_state") == "CANCELLED")
    unclear = (c("lifecycle_state") == "CONFLICT") | (
        c("cancellation_state") == "UNDATED_CANCELLATION"
    )
    verified_status = (
        c("notice_status_raw").isin(*accepting_statuses) if accepting_statuses else F.lit(False)
    )
    state = (
        F.when(cancelled, "CANCELLED")
        .when(unclear, "UNKNOWN")
        .when(complete, "RESULT_COMPLETE")
        .when(opened & (c("result_link_state") == "NOT_OBSERVED"), "OPENED_NO_RESULT")
        .when(c("result_link_state") != "NOT_OBSERVED", "UNKNOWN")
        .when(
            (c("opening_state") != "NOT_OBSERVED") | (close < c("first_publication_date")),
            "UNKNOWN",
        )
        .when((close > cutoff) & verified_status, "ACCEPTING_BIDS")
        .when(close <= cutoff, "CLOSED_NO_OPEN_EVIDENCE")
        .otherwise("UNKNOWN")
    )
    sequence = (
        opened & complete & (F.to_date("actual_open_at") <= c("award_publication_date")) & ~unclear
    )
    waiting = opened & ~complete & ~cancelled & ~unclear
    months = (
        (F.year(cutoff) - F.year("first_publication_date")) * 12
        + F.month(cutoff)
        - F.month("first_publication_date")
    )
    return (
        rounds.select(
            "release_id",
            "as_of",
            "notice_business_key",
            "round_key",
            "package_key",
            "reporting_geography_key",
            "first_publication_date",
            "first_published_at",
            "latest_published_at",
            "bid_field",
            "close_at",
            "actual_open_at",
            "award_publication_date",
            "lifecycle_state",
            "cancellation_state",
            "opening_state",
            "result_link_state",
            "result_complete",
            state.alias("notice_state"),
            F.lit(bool(accepting_statuses)).alias("has_acceptance_mapping"),
            F.coalesce(opened, F.lit(False)).alias("verified_open"),
            F.coalesce(sequence, F.lit(False)).alias("opened_complete"),
            F.coalesce(sequence & c("successful_round"), F.lit(False)).alias("opened_successful"),
            F.when(sequence, F.datediff("award_publication_date", "first_publication_date")).alias(
                "duration_days"
            ),
            F.when(waiting, "OPENED_WAITING")
            .when(state == "ACCEPTING_BIDS", "ACCEPTING")
            .alias("backlog_type"),
        )
        .withColumn("backlog_months", F.when(c("backlog_type").isNotNull(), months))
        .withColumn(
            "backlog_bin",
            F.when(c("backlog_months") < 3, "0-2")
            .when(c("backlog_months") < 6, "3-5")
            .when(c("backlog_months") < 12, "6-11")
            .when(c("backlog_months") >= 12, "12+"),
        )
    )


def package_status_current(packages: DataFrame, lifecycle: DataFrame) -> DataFrame:
    """V02. Only exact F02 links. No round is inferred for results without a notice."""
    keys = ["release_id", "as_of", "package_key"]
    # Revisions of an old notice must not displace a later first publication.
    partition = Window.partitionBy(*keys)
    current = (
        lifecycle.where(F.col("package_key").isNotNull())
        .withColumn("last_day", F.max("first_publication_date").over(partition))
        .where(F.col("first_publication_date") == F.col("last_day"))
        .groupBy(*keys)
        .agg(
            F.count("*").alias("candidate_count"),
            F.min("round_key").alias("round_key"),
            F.min("notice_state").alias("notice_state"),
            F.bool_or("verified_open").alias("opened"),
            F.bool_and("has_acceptance_mapping").alias("has_acceptance_mapping"),
        )
    )
    unique = F.col("candidate_count") == 1
    return (
        packages.select(*keys, "package_geo")
        .join(current, keys, "left")
        .select(
            *keys,
            F.col("package_geo").alias("reporting_geography_key"),
            F.when(unique, F.col("round_key")).alias("round_key"),
            F.coalesce("candidate_count", F.lit(0)).alias("candidate_count"),
            F.when(unique, F.col("notice_state")).otherwise("UNKNOWN").alias("package_state"),
            F.when(
                unique & F.col("has_acceptance_mapping") & (F.col("notice_state") != "UNKNOWN"),
                F.col("notice_state") == "ACCEPTING_BIDS",
            ).alias("is_accepting_bids"),
            F.coalesce(
                unique & F.col("opened") & (F.col("notice_state") != "CANCELLED"), F.lit(False)
            ).alias("verified_current_open"),
        )
    )


def competition_round(competition: DataFrame) -> DataFrame:
    """V05. Preserve missing counts. Only eligible counts enter competition metrics."""
    count = F.when(F.col("competition_eligible"), F.col("bidder_count"))
    return (
        competition.where(F.col("package_key").isNotNull())
        .withColumn("opening_date", F.to_date("actual_open_at"))
        .withColumn("eligible_bidder_count", count)
        .withColumn(
            "bidder_bin",
            F.when(count == 0, "0")
            .when(count == 1, "1")
            .when(count == 2, "2")
            .when(count >= 3, "3+"),
        )
    )


def package_metrics(packages: DataFrame) -> DataFrame:
    """M04 stays null when no verified acceptance classification is available."""
    return packages.groupBy("release_id", "as_of").agg(
        F.count("*").alias("packages"),
        F.when(F.count("is_accepting_bids") > 0, F.count_if("is_accepting_bids")).alias(
            "accepting_packages"
        ),
        F.count("is_accepting_bids").alias("acceptance_classified"),
        F.count_if("verified_current_open").alias("opened_packages"),
        F.count_if(F.col("package_state") == "CANCELLED").alias("cancelled_packages"),
        F.count_if(F.col("package_state") == "UNKNOWN").alias("unknown_packages"),
    )


def lifecycle_metrics(cohort: DataFrame) -> DataFrame:
    """L01–07. Pass a first-publication cohort. Keep opened waiting visible without M04."""
    return cohort.groupBy("release_id", "as_of").agg(
        F.count("*").alias("notices"),
        F.count_if("verified_open").alias("opened"),
        F.count_if("opened_complete").alias("completed"),
        F.count_if("opened_successful").alias("successful"),
        F.count_if(F.col("backlog_type") == "OPENED_WAITING").alias("opened_waiting"),
        F.when(F.bool_and("has_acceptance_mapping"), F.count("backlog_type")).alias("backlog"),
        F.avg("duration_days").alias("mean_duration_days"),
        F.count("duration_days").alias("duration_count"),
        F.try_divide(F.count_if("opened_complete"), F.count("*")).alias("completion_rate"),
    )


def competition_metrics(rounds: DataFrame) -> DataFrame:
    """C01–04. Use exact eligible counts and expose coverage of successful rounds."""
    count = F.col("eligible_bidder_count")
    return rounds.groupBy("release_id", "as_of").agg(
        F.count_if("successful_round").alias("successful_rounds"),
        F.count(count).alias("eligible_rounds"),
        F.avg(count).alias("mean_bidders"),
        F.try_divide(F.count_if(count == 1), F.count(count)).alias("single_bidder_rate"),
        F.try_divide(F.count_if(count >= 3), F.count(count)).alias("three_plus_rate"),
    )
