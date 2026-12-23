"""E01/E02. Aggregate independent event populations before attaching NSO observations."""

from datetime import date

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from procurement.gold.period_v4 import FULL_MONTH, FULL_YEAR, YTD, period_end

KEYS = ("release_id", "as_of", "observation_year", "geography_key")


def _levels(frame: DataFrame, event: str) -> DataFrame:
    # National totals include multi-location and unallocated events exactly once.
    return frame.withColumn("observation_year", F.year(event)).withColumn(
        "geography_key", F.explode(F.array(F.lit("VN"), F.col("reporting_geography_key")))
    )


def annual_awards(awards: DataFrame) -> DataFrame:
    attribution = []
    if "geography_source" in awards.columns:
        recovered = F.col("geography_source") == "NOTICE"
        attribution = [
            F.count_if(recovered).alias("notice_location_lots"),
            F.sum(F.when(recovered, F.col("award_amount_vnd")).otherwise(0)).alias(
                "notice_location_vnd"
            ),
        ]
    won = F.col("award_state") == "AWARDED"
    return (
        _levels(awards, "award_publication_date")
        .groupBy(*KEYS)
        .agg(
            *attribution,
            F.count_distinct("award_publication_date").alias("publication_days"),
            F.count_distinct("result_id").alias("results"),
            F.count_if(won).alias("awarded_scopes"),
            F.count_distinct(F.when(won, F.col("package_key"))).alias("awarded_packages"),
            F.count_if(won & F.col("package_key").isNull()).alias("unlinked_scopes"),
            F.count("award_amount_vnd").alias("priced_scopes"),
            F.sum("award_amount_vnd").alias("award_vnd"),
        )
    )


def annual_competition(rounds: DataFrame) -> DataFrame:
    """V05. Keep successful rounds with unverified counts in the coverage denominator."""
    count = F.col("eligible_bidder_count")
    return (
        _levels(rounds.where("successful_round"), "opening_date")
        .groupBy(*KEYS)
        .agg(
            F.count("*").alias("successful_rounds"),
            F.count(count).alias("known_rounds"),
            F.avg(count).alias("mean_bidders"),
            F.try_divide(F.count_if(count == 1), F.count(count)).alias("single_bidder_rate"),
        )
    )


def annual_comparisons(comparisons: DataFrame, rounds: DataFrame) -> DataFrame:
    """V04. Attach geography once per package-round, then use a ratio of totals."""
    keys = ["release_id", "as_of", "package_key", "round_key"]
    located = comparisons.join(rounds.select(*keys, "reporting_geography_key"), keys, "left")
    return (
        _levels(located, "comparison_date")
        .groupBy(*KEYS)
        .agg(
            F.count("*").alias("comparable_rounds"),
            F.sum("baseline_vnd").alias("baseline_vnd"),
            F.sum("award_vnd").alias("matched_award_vnd"),
            F.try_divide(F.sum("difference_vnd"), F.sum("baseline_vnd")).alias("difference_rate"),
        )
    )


def enough_days(year, days):
    """Năm đủ phải có kết quả mỗi ngày. Năm hệ thống mới chạy phải đủ mỗi ngày từ tháng đủ đầu tiên."""
    if year < FULL_YEAR:
        return days >= (date(year, 12, 31) - FULL_MONTH).days + 1
    return days == period_end(year).timetuple().tm_yday


def annual_economy(
    awards: DataFrame,
    comparisons: DataFrame,
    competition: DataFrame,
    national: DataFrame,
    provinces: DataFrame,
    *,
    years: tuple[int, ...],
    boundary_version: str,
) -> tuple[DataFrame, DataFrame]:
    """Attach one pinned NSO release to one procurement cutoff after annual reduction.

    Supply only years with checked manifest coverage. Keep national totals independent
    of provincial coverage and preserve provinces with missing procurement indicators.
    """
    if not years or not boundary_version.strip():
        raise ValueError("Require reviewed years and boundary version")
    annual = awards.join(comparisons, list(KEYS), "full").join(competition, list(KEYS), "full")
    annual = annual.where(F.col("observation_year").isin(*years))
    # Check small annual frames only. Mixed releases would otherwise create competing rows.
    pins = annual.select("release_id", "as_of").distinct().limit(2).collect()
    if len(pins) != 1 or not pins[0].release_id or not pins[0].as_of:
        raise ValueError("Require one procurement release and cutoff")
    release, cutoff = pins[0]

    if cutoff < period_end(max(years)) or (YTD.year in years and cutoff != YTD):
        raise ValueError("Partial procurement year")
    macro_keys = ["geography_key", "observation_year"]
    national = national.where("geography_key='VN'").where(F.col("observation_year").isin(*years))
    provinces = provinces.where(F.col("boundary_version") == boundary_version).where(
        F.col("observation_year").isin(*years)
    )
    if YTD.year in years:
        # Build only the geography spine. No amounts, statuses or estimates carry forward.
        def with_ytd(frame):
            keys = ["release_id", "geography_key"]
            if "boundary_version" in frame.columns:
                keys.append("boundary_version")
            spine = frame.select(*keys).distinct().withColumn("observation_year", F.lit(YTD.year))
            return frame.unionByName(spine, allowMissingColumns=True)

        national = with_ytd(national)
        provinces = with_ytd(provinces)
    labels = national.select(*macro_keys, "release_id").unionByName(
        provinces.select(*macro_keys, "release_id")
    )
    nso_ids = labels.select("release_id").distinct().limit(2).collect()
    if len(nso_ids) != 1 or not nso_ids[0].release_id:
        raise ValueError("Require one NSO release")
    # A wrong boundary must not silently yield a full set of empty provincial metrics.
    local = annual.where("geography_key NOT IN ('VN','GEO_UNKNOWN','GEO_MULTI_UNALLOCATED')")
    if local.join(provinces, macro_keys, "left_anti").limit(1).count():
        raise ValueError("Procurement geography outside the NSO boundary")
    for frame in (annual, labels):
        if frame.groupBy(*macro_keys).count().where("count>1").limit(1).count():
            raise ValueError("Duplicate annual geography")
    national_rows = (
        annual.where("geography_key='VN'")
        .select("observation_year", "publication_days", "comparable_rounds", "known_rounds")
        .collect()
    )
    if {r.observation_year for r in national_rows} != set(years) or any(
        not enough_days(r.observation_year, r.publication_days)
        or r.comparable_rounds is None
        or r.known_rounds is None
        for r in national_rows
    ):
        raise ValueError("Incomplete annual procurement coverage")
    for frame in (national, provinces):
        if frame.select("observation_year").distinct().count() != len(set(years)):
            raise ValueError("Missing annual input")

    def attach(macro: DataFrame) -> DataFrame:
        return (
            macro.withColumnRenamed("release_id", "nso_release_id")
            .join(annual.drop("release_id", "as_of"), macro_keys, "left")
            .withColumn("release_id", F.lit(release))
            .withColumn("as_of", F.lit(cutoff))
        )

    return attach(national), attach(provinces)


def province_means(provinces: DataFrame) -> DataFrame:
    """P01/P10. Equal weight per province, with a denominator per observed measure."""
    estimates = []
    if "grdp_per_capita_estimate" in provinces.columns:
        estimates = [
            F.count("grdp_per_capita_estimate").alias("per_capita_n"),
            F.avg("grdp_per_capita_estimate").alias("per_capita_mean_estimate"),
        ]
    return provinces.groupBy(
        "release_id", "nso_release_id", "as_of", "boundary_version", "observation_year"
    ).agg(
        *estimates,
        F.count_distinct("geography_key").alias("provinces"),
        F.count("grdp_growth_pct").alias("growth_n"),
        F.count("unemployment_pct").alias("labour_n"),
        F.avg("grdp_growth_pct").alias("growth_mean_pct"),
        F.avg("unemployment_pct").alias("labour_mean_pct"),
    )


def province_pairs(
    provinces: DataFrame, *, x: str, y: str, lag: int = 0
) -> tuple[DataFrame, DataFrame]:
    """P11–13. Return cohort statistics and the exact province pairs used for quadrants."""
    if x not in {
        "award_vnd",
        "awarded_packages",
        "difference_rate",
        "mean_bidders",
        "single_bidder_rate",
    }:
        raise ValueError("Unsupported procurement measure")
    if y not in {"grdp_growth_pct", "unemployment_pct", "grdp_per_capita_estimate"} or lag not in (
        0,
        1,
    ):
        raise ValueError("Unsupported NSO measure or lag")
    by = ["release_id", "nso_release_id", "as_of", "boundary_version", "observation_year"]
    keys = [*by, "geography_key"]
    left = provinces.select(*keys, F.col(x).alias("x"))
    right = provinces.select(*keys, F.col(y).alias("y")).withColumn(
        "observation_year", F.col("observation_year") - lag
    )
    pairs = left.join(right, keys, "inner").dropna(subset=["x", "y"])
    measures = pairs.groupBy(*by).agg(
        F.count("*").alias("n"),
        F.median("x").alias("median_x"),
        F.median("y").alias("median_y"),
        F.when(
            (F.count("*") >= 3) & (F.min("x") < F.max("x")) & (F.min("y") < F.max("y")),
            # Spark evaluates corr before CASE and raises for a constant sample under ANSI.
            F.try_divide(F.covar_pop("x", "y"), F.stddev_pop("x") * F.stddev_pop("y")),
        ).alias("pearson_r"),
    )
    stats = (
        left.select(*by)
        .distinct()
        .join(measures, by, "left")
        .fillna({"n": 0})
        .withColumn("x_metric", F.lit(x))
        .withColumn("y_metric", F.lit(y))
        .withColumn("lag", F.lit(lag))
    )
    points = (
        pairs.join(stats, by)
        .withColumn(
            "high_x", F.when(F.col("pearson_r").isNotNull(), F.col("x") >= F.col("median_x"))
        )
        .withColumn(
            "high_y", F.when(F.col("pearson_r").isNotNull(), F.col("y") >= F.col("median_y"))
        )
    )
    return stats, points
