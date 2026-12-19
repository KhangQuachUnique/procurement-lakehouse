"""Dimensional shadow projections. No dependence on published dashboard aggregates."""

from datetime import date
from pathlib import Path

from pyspark import StorageLevel
from pyspark.sql import functions as F

from procurement.gold.core.plan import read_plan_market
from procurement.gold.core.result_v4 import RESULT_INPUTS, build_result_awards
from procurement.gold.period_v4 import NSO_LAST_YEAR, START, YTD
from procurement.gold.source import load_silver_views

TABLES = (
    "fact_procurement_plan",
    "fact_award",
    "fact_tender_notice",
    "fact_bidder_activity",
    "fact_economic_indicator",
    "dim_geography",
)


def result_population(spark, snapshots, g):
    load_silver_views(
        spark,
        catalog="silver",
        silver_namespace="vneps",
        tables=RESULT_INPUTS,
        snapshot_ids=snapshots,
        view_prefix="v4_",
    )
    return build_result_awards(
        spark,
        start=START,
        as_of=YTD,
        release_id=g["release"],
        boundary_version="VN_34",
        recover_locations=True,
    )


def build(spark, name, snapshots, g, *, archive=None):
    common = {
        "snapshots": snapshots,
        "as_of": YTD,
        "release_id": g["release"],
        "boundary_version": "VN_34",
        "catalog": "silver",
        "silver_namespace": "vneps",
    }
    if name == "fact_procurement_plan":
        plans = read_plan_market(spark, **common)[name]
        return plans.where(
            F.col("is_revision_resolved") & F.col("plan_publication_date").between(START, YTD)
        )
    if name == "fact_award":
        awards = result_population(spark, snapshots, g)
        return awards.where("award_state='AWARDED'").select(
            "release_id",
            "as_of",
            "result_id",
            "result_revision_id",
            "award_lot_id",
            "package_key",
            "notify_no",
            "bid_field",
            "bid_form",
            "award_publication_date",
            "reporting_geography_key",
            "geography_source",
            F.sha2("recipient_key", 256).alias("recipient_key"),
            "currency",
            "price_outlier",
            "award_amount_vnd",
        )
    if name == "dim_geography":
        return spark.createDataFrame(
            geographies(),
            "geography_key string, province_code string, geography_name string, region_name string, geography_level string",
        ).withColumn("boundary_version", F.lit("VN_34"))
    if name == "fact_economic_indicator":
        return economic(spark, g, archive=archive)
    if name not in ("fact_bidder_activity", "fact_tender_notice"):
        raise ValueError(name)
    return selection(spark, name, common)


def selection(spark, name, common):
    from procurement.gold.core.selection_v4 import read_cohort, selection_facts
    from procurement.gold.marts.bidder_activity import bidder_activity_monthly
    from procurement.gold.marts.lifecycle import competition_round, notice_lifecycle_current

    def stage(frame):
        # Avoid running submissions and lot-price scans together on a small local driver.
        return frame.localCheckpoint(eager=True, storageLevel=StorageLevel.DISK_ONLY)

    notices = stage(read_cohort(spark, start=date.min, **common))
    with selection_facts(notices, as_of=YTD) as frames:
        if name == "fact_bidder_activity":
            events = stage(frames["vw_package_participation"])
            result = bidder_activity_monthly(events, coverage_start=START).withColumn(
                "bidder_key", F.sha2("bidder_key", 256)
            )
        else:
            life = stage(notice_lifecycle_current(frames["fact_selection_round"]))
            competition = competition_round(frames["fact_bidding_competition"]).select(
                "round_key", "opening_date", "successful_round", "eligible_bidder_count"
            )
            prices = frames["vw_savings_package_round"].select(
                "round_key",
                "comparison_date",
                "baseline_vnd",
                F.col("award_vnd").alias("matched_award_vnd"),
                "difference_vnd",
                "difference_rate",
            )
            competition = stage(competition)
            prices = stage(prices)
            result = (
                life.join(
                    notices.select("notice_business_key", "bid_form"), "notice_business_key", "left"
                )
                .join(competition, "round_key", "left")
                .join(prices, "round_key", "left")
            )
        return stage(result)


# Nghị quyết 252/2025/QH15, áp dụng hồi tố trên địa giới VN_34.
REGIONS = {
    "Trung du và miền núi phía Bắc": "04 08 11 12 14 15 19 20 25",
    "Đồng bằng sông Hồng": "01 22 24 31 33 37",
    "Bắc Trung Bộ": "38 40 42 44 46",
    "Duyên hải Nam Trung Bộ và Tây Nguyên": "48 51 52 56 66 68",
    "Đông Nam Bộ": "75 79 80",
    "Đồng bằng sông Cửu Long": "82 86 91 92 96",
}


def geographies():
    from procurement.common.boundaries import VN34

    rows = [
        ("GEO_VN34_" + code, code, VN34[code][0], region, "PROVINCE")
        for region, codes in REGIONS.items()
        for code in codes.split()
    ]
    if len(rows) != len(VN34) or {row[1] for row in rows} != set(VN34):
        raise ValueError("Invalid VN34 coverage")
    return rows + [
        ("VN", None, "Việt Nam", None, "COUNTRY"),
        ("GEO_UNKNOWN", None, "Chưa xác định", None, "UNKNOWN"),
        ("GEO_MULTI_UNALLOCATED", None, "Đa địa bàn chưa phân bổ", None, "MULTI"),
    ]


def economic(spark, g, *, facts=None, archive=None):
    from procurement.gold.core.economy import (
        economic_indicators,
        national_macro,
        provincial_estimates,
    )

    if facts is None:
        facts = economic_indicators(spark, archive or Path("data/r6/nso"), g["nso"])
    national = national_macro(facts).where(
        (F.col("geography_key") == "VN")
        & F.col("observation_year").between(START.year, NSO_LAST_YEAR)
    )
    local = provincial_estimates(facts, first_year=START.year, last_year=NSO_LAST_YEAR)

    def metric(column, unit, status=None, method=None):
        return F.struct(
            F.lit(column).alias("indicator_code"),
            F.col(column).cast("decimal(38,10)").alias("indicator_value"),
            F.lit(unit).alias("unit_code"),
            F.col(status or column + "_status").alias("publication_status"),
            (F.col(method) if method else F.lit("DIRECT")).alias("calculation_method"),
        )

    def long(frame, metrics):
        return (
            frame.select(
                F.col("release_id").alias("nso_release_id"),
                "geography_key",
                "observation_year",
                F.explode(F.array(*metrics)).alias("m"),
            )
            .select("*", "m.*")
            .drop("m")
            .where("indicator_value IS NOT NULL")
        )

    country = long(
        national,
        [
            metric(c, "BILLION_VND")
            for c in (
                "public_investment_billion_vnd",
                "soe_other_billion_vnd",
                "budget_total_billion_vnd",
                "development_expenditure_billion_vnd",
            )
        ]
        + [metric("investment_gdp_pct", "PCT"), metric("icor", "RATIO")],
    )
    provinces = long(
        local,
        [
            metric("grdp_growth_pct", "PCT", method="growth_method"),
            metric(
                "grdp_per_capita_estimate", "UNKNOWN", "grdp_per_capita_status", "per_capita_method"
            ),
            metric("unemployment_pct", "PCT", method="unemployment_method"),
        ],
    )
    return (
        country.unionByName(provinces)
        .withColumn("release_id", F.lit(g["release"]))
        .withColumn("as_of", F.lit(YTD))
        .withColumn("year_start", F.make_date("observation_year", F.lit(1), F.lit(1)))
    )
