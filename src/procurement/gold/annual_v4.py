"""Pinned annual V4 reductions. Reuse only complete groups with unchanged dependencies."""

import hashlib
import json
from datetime import date
from pathlib import Path
from tempfile import mkdtemp

from pyspark.sql import functions as F

from procurement.gold.core.result_v4 import (
    RESULT_INPUTS,
    build_result_awards,
)
from procurement.gold.core.selection_v4 import INPUTS, read_cohort, selection_facts
from procurement.gold.marts.bidder_activity import bidder_activity_monthly
from procurement.gold.marts.economy import annual_awards, annual_comparisons, annual_competition
from procurement.gold.marts.lifecycle import competition_round, notice_lifecycle_current
from procurement.gold.period_v4 import NSO_LAST_YEAR, START, period_end
from procurement.gold.source import load_silver_views

PLAN_INPUTS = ("plan_revision", "package_revision", "package_location")
OUTPUTS = {
    "awards": ("awards", "award_months"),
    "rounds": ("competition", "prices", "competition_months", "price_months"),
    "plans": ("plan_months",),
    "dashboard": ("lifecycle", "bidders", "activity_months"),
}


def stage_key(mode, snapshots, catalog, end):
    names = {"awards": RESULT_INPUTS, "plans": PLAN_INPUTS}.get(mode, INPUTS)
    pins = {name: snapshots.get(name) for name in names}
    if mode not in OUTPUTS or not all(type(v) is int and v > 0 for v in pins.values()):
        raise ValueError("Missing V4 dependency snapshot")
    # Bump on changes to the reduced observations, including the boundary crosswalk.
    payload = ["annual-vn34-v3", mode, catalog, str(START), str(end), pins]
    return hashlib.sha256(json.dumps(payload, sort_keys=True).encode()).hexdigest()


def reduce_annual(
    spark,
    cache: Path,
    snapshots: dict[str, int],
    *,
    catalog="lake",
    end=date(2025, 12, 31),
    silver_namespace="silver_spark",
):
    """Private local cache. Atomically install a group after every output succeeded."""
    from procurement.common.sql import identifier

    if end != period_end(end.year):
        raise ValueError("Require a reviewed V4 cutoff")
    source = f"{identifier(catalog)}.{identifier(silver_namespace)}"
    keys = {m: stage_key(m, snapshots, source, end) for m in OUTPUTS}
    release = hashlib.sha256(json.dumps(keys, sort_keys=True).encode()).hexdigest()
    cache = cache.resolve()
    cache.mkdir(parents=True, exist_ok=True)
    frames = {}
    for mode, outputs in OUTPUTS.items():
        dest = cache / keys[mode]
        if not dest.exists():
            tmp = Path(mkdtemp(dir=cache, prefix=".stage-"))
            if mode == "awards":
                run_awards(
                    spark,
                    catalog,
                    snapshots,
                    tmp,
                    "VN_34",
                    keys[mode],
                    end,
                    mode,
                    True,
                    silver_namespace,
                )
            else:
                run_rounds(
                    spark, catalog, snapshots, tmp, "VN_34", keys[mode], end, mode, silver_namespace
                )
            # Spark treats percent escapes literally in local paths. Never install an empty stage.
            if not all(any((tmp / name).glob("*.parquet")) for name in outputs):
                raise ValueError(f"Incomplete annual stage {mode}")
            tmp.rename(dest)
        for name in outputs:
            frame = spark.read.parquet((dest / name).as_posix())
            pins = frame.select("as_of", "release_id").distinct().limit(2).collect()
            if len(pins) != 1 or tuple(pins[0]) != (end, keys[mode]):
                raise ValueError(f"Invalid cached release for {name}")
            frames[name] = frame.withColumn("release_id", F.lit(release))
    return frames


def run_rounds(
    spark, catalog, refs, target, boundary, release, end, mode, silver_namespace="silver_spark"
):
    if mode == "plans":
        from procurement.gold.core.plan import read_plan_market
        from procurement.gold.marts.plan_market import plan_market_daily

        plans = read_plan_market(
            spark,
            snapshots=refs,
            as_of=end,
            release_id=release,
            boundary_version=boundary,
            catalog=catalog,
            silver_namespace=silver_namespace,
        )
        daily = plan_market_daily(plans["fact_procurement_plan"], coverage_start=START)
        daily.groupBy(
            "release_id", "as_of", F.trunc("plan_publication_date", "month").alias("period")
        ).agg(
            F.sum("plan_count").alias("plans"),
            F.sum("plans_with_observed_amount").alias("priced_plans"),
            F.sum("observed_package_amount_vnd").alias("planned_vnd"),
        ).write.parquet((target / "plan_months").as_posix())
        return
    notices = read_cohort(
        spark,
        snapshots=refs,
        start=date.min,
        as_of=end,
        release_id=release,
        boundary_version=boundary,
        catalog=catalog,
        silver_namespace=silver_namespace,
    ).localCheckpoint(eager=True)
    with selection_facts(notices, as_of=end) as frames:
        if mode == "dashboard":
            lifecycle = notice_lifecycle_current(frames["fact_selection_round"])
            lifecycle.where(F.col("first_publication_date").between(START, end)).groupBy(
                "release_id",
                "as_of",
                F.year("first_publication_date").alias("observation_year"),
                F.trunc("first_publication_date", "month").alias("period"),
                "notice_state",
            ).agg(
                F.count("*").alias("notices"),
                F.count_if("verified_open").alias("opened"),
                F.count_if("opened_complete").alias("completed"),
                F.count_if("opened_successful").alias("successful"),
                F.count("backlog_type").alias("backlog"),
                F.sum("duration_days").alias("duration_total"),
                F.count("duration_days").alias("duration_n"),
            ).write.parquet((target / "lifecycle").as_posix())
            print("completed lifecycle", flush=True)
            events = frames["vw_package_participation"].localCheckpoint(eager=True)
            monthly = bidder_activity_monthly(events, coverage_start=START)
            monthly = monthly.withColumn("bidder_key", F.sha2("bidder_key", 256)).localCheckpoint(
                eager=True
            )
            monthly.write.parquet((target / "activity_months").as_posix())
            monthly.groupBy(
                "release_id", "as_of", F.year("activity_month").alias("observation_year")
            ).agg(
                F.count_distinct("bidder_key").alias("bidders"),
                *[
                    F.sum(key).alias(key)
                    for key in ("participations", "wins", "losses", "pending", "unknown")
                ],
            ).write.parquet((target / "bidders").as_posix())
            monthly.unpersist()
            events.unpersist()
            notices.unpersist()
            return
        competition = competition_round(frames["fact_bidding_competition"])
        competition = competition.where(competition.opening_date.between(START, end))
        competition = competition.select(
            "release_id",
            "as_of",
            "reporting_geography_key",
            "successful_round",
            "opening_date",
            "eligible_bidder_count",
        ).localCheckpoint(eager=True)
        known = F.col("eligible_bidder_count")
        competition.where("successful_round").groupBy(
            "release_id", "as_of", F.trunc("opening_date", "month").alias("period")
        ).agg(
            F.count("*").alias("successful_rounds"),
            F.count(known).alias("known_rounds"),
            F.sum(known).alias("total_bidders"),
            F.count_if(known == 1).alias("single_rounds"),
            F.count_if(known >= 3).alias("three_plus_rounds"),
        ).write.parquet((target / "competition_months").as_posix())
        annual_competition(competition).write.parquet((target / "competition").as_posix())
        competition.unpersist()
        print("completed competition")
        prices = frames["vw_savings_package_round"]
        prices = prices.where(prices.comparison_date.between(START, end))
        prices = prices.localCheckpoint(eager=True)
        prices.groupBy(
            "release_id", "as_of", F.trunc("comparison_date", "month").alias("period")
        ).agg(
            F.sum("baseline_vnd").alias("baseline_vnd"),
            F.sum("award_vnd").alias("matched_award_vnd"),
            F.count("*").alias("comparable_rounds"),
            F.median("difference_rate").alias("median_rate"),
            F.count_if(F.col("difference_rate") < 0).alias("over_budget"),
        ).write.parquet((target / "price_months").as_posix())
        annual_comparisons(prices, frames["fact_selection_round"]).write.parquet(
            (target / "prices").as_posix()
        )

        prices.unpersist()
    notices.unpersist()


def run_awards(
    spark,
    catalog,
    refs,
    target,
    boundary,
    release,
    end,
    mode,
    recover,
    silver_namespace="silver_spark",
):
    views = load_silver_views(
        spark,
        catalog=catalog,
        silver_namespace=silver_namespace,
        tables=RESULT_INPUTS,
        snapshot_ids={**refs},
        view_prefix="v4_",
    )
    # R0 predates Silver v2. These optional attributes do not enter P02/P03.
    results = views["result_revision"]
    for key, kind in (("notify_id", "string"), ("is_internet", "boolean"), ("bid_form", "string")):
        if key not in results.columns:
            results = results.withColumn(key, F.lit(None).cast(kind))
    results.createOrReplaceTempView("v4_result_revision")
    awards = build_result_awards(
        spark,
        start=START,
        as_of=end,
        release_id=release,
        boundary_version=boundary,
        recover_locations=recover,
    )
    if mode == "awards":
        awards = awards.select(
            "release_id",
            "as_of",
            "award_publication_date",
            "result_id",
            "award_state",
            "package_key",
            "reporting_geography_key",
            "award_amount_vnd",
            "recipient_key",
            "bid_field",
            *(["geography_source"] if "geography_source" in awards.columns else []),
        ).localCheckpoint(eager=True)
        awards.where("award_state='AWARDED'").groupBy(
            "release_id",
            "as_of",
            F.trunc("award_publication_date", "month").alias("period"),
            "reporting_geography_key",
            "bid_field",
            F.sha2("recipient_key", 256).alias("recipient"),
        ).agg(
            F.count("*").alias("awarded_scopes"),
            F.count("award_amount_vnd").alias("priced_scopes"),
            F.sum("award_amount_vnd").alias("award_vnd"),
        ).write.parquet((target / "award_months").as_posix())
    if mode == "locations":
        candidates = awards.where("geography_source='NOTICE'")
        candidates.selectExpr(
            "year(award_publication_date) year",
            "reporting_geography_key candidate_key",
            "award_amount_vnd",
        ).groupBy("year", "candidate_key").agg(
            F.count("*").alias("lots"), F.sum("award_amount_vnd").alias("amount")
        ).write.parquet((target / "locations").as_posix())
    else:
        annual_awards(awards).write.parquet((target / "awards").as_posix())
        awards.unpersist()


def build_annual_frames(inputs, facts, years):
    from procurement.gold.core.economy import national_macro, provincial_estimates
    from procurement.gold.marts.economy import annual_economy
    from procurement.gold.marts.serving_v4 import serving_frames
    from procurement.gold.marts.trends_v4 import COHORT, MONTHLY, YEAR, trend_frames

    national, local = annual_economy(
        inputs["awards"],
        inputs["prices"],
        inputs["competition"],
        national_macro(facts),
        provincial_estimates(
            facts, first_year=min(years), last_year=min(max(years), NSO_LAST_YEAR)
        ),
        years=years,
        boundary_version="VN_34",
    )
    monthly, stats, cohort = trend_frames(inputs, years)
    national = national.join(stats, YEAR, "full")
    output = serving_frames(national, local, inputs["bidders"], inputs["lifecycle"])
    nso = facts.select("release_id").distinct().limit(2).collect()
    if len(nso) != 1:
        raise ValueError("Require one NSO release")
    for key, frame in ((MONTHLY, monthly), (COHORT, cohort)):
        output[key] = frame.withColumn("nso_release_id", F.lit(nso[0].release_id))
    return output


def run_v4_shadow(spark, engine, *, namespace, **kwargs):
    if not namespace.startswith("shadow_"):
        raise ValueError("Require shadow namespace")
    return run_v4(spark, engine, namespace=namespace, **kwargs)


def run_v4(
    spark,
    engine,
    *,
    namespace: str,
    snapshots: dict[str, int],
    cache: Path,
    nso_archive: Path,
    nso_release: str,
    end: date,
    bundle: Path,
    silver_catalog: str = "lake",
    silver_namespace: str = "silver_spark",
    gold_catalog: str = "lake",
    before_publish=None,
):
    """Explicit annual publication. The caller supplies a reviewed snapshot set."""
    from procurement.bi.superset_v4 import export_v4
    from procurement.gold.core.economy import economic_indicators
    from procurement.gold.marts.serving_v4 import publish_annual

    green = (silver_catalog, silver_namespace, gold_catalog, namespace) == (
        "silver",
        "vneps",
        "gold",
        "mart",
    )
    if (not green and not namespace.startswith("shadow_")) or end != period_end(end.year):
        raise ValueError("Require reviewed years and namespace")
    years = tuple(range(START.year, end.year + 1))
    facts = economic_indicators(spark, nso_archive, nso_release)
    inputs = reduce_annual(
        spark, cache, snapshots, end=end, catalog=silver_catalog, silver_namespace=silver_namespace
    )
    frames = build_annual_frames(inputs, facts, years)
    release = publish_annual(
        spark,
        engine,
        frames,
        namespace=namespace,
        years=years,
        silver_snapshots=snapshots,
        catalog=gold_catalog,
        silver_namespace=silver_namespace,
        before_publish=before_publish,
    )
    export_v4(bundle, release, namespace, default_year=end.year, catalog=gold_catalog)
    return release
