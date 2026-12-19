"""R0 shadow Mart checks. Full pinned history for current state, period filters by event role."""

import argparse
import json
from datetime import date
from decimal import Decimal
from pathlib import Path

from procurement.gold.core.plan import read_plan_market
from procurement.gold.core.selection_v4 import INPUTS, read_cohort, selection_facts
from procurement.gold.marts.bidder_activity import bidder_activity_monthly, bidder_period_metrics
from procurement.gold.marts.lifecycle import (
    competition_round,
    notice_lifecycle_current,
    package_status_current,
)
from procurement.gold.marts.notice_market import notice_market_daily
from procurement.gold.marts.plan_market import plan_market_daily
from procurement.spark.config import SparkSilverSettings
from procurement.spark.spark_session import build_spark_session

START, END = date(2026, 5, 1), date(2026, 10, 31)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--activity", action="store_true", help="Run DM04 separately by actual opening date"
    )
    args = parser.parse_args()
    catalog = json.loads(Path("docs/refactor/runtime/runtime_catalog.json").read_text())
    refs = {
        k: int(catalog["tables"]["silver_spark"][k]["current-snapshot-id"])
        for k in (*INPUTS, "plan_revision", "package_location")
    }
    settings = SparkSilverSettings.from_environment(
        load_dotenv_file=True, spark_master="local[2]", spark_driver_memory="3g"
    ).model_copy(update={"spark_use_bundled_jars": True, "spark_shuffle_partitions": 64})
    spark = build_spark_session(settings)
    # Limit diagnostic SQL text for the shared selection DAG on a 3 GB local driver.
    spark.conf.set("spark.sql.maxPlanStringLength", 65536)
    inputs = {
        "snapshots": refs,
        "as_of": END,
        "release_id": "r4-marts-r0",
        "catalog": settings.iceberg_catalog_name,
    }

    def check(name, frame, keys, measures):
        frame.createOrReplaceTempView("_mart_check")
        row = spark.sql(
            f"SELECT count(*) n,count(distinct struct({keys})) keys,{measures} FROM _mart_check"
        ).first()
        print(json.dumps({name: row.asDict()}, default=str))
        assert row.n == row.keys > 0 and not row.asDict().get("invalid")
        return row

    try:
        print(json.dumps({"snapshots": refs}))
        if args.activity:
            notices = read_cohort(spark, start=date.min, **inputs)
            opened = spark.sql(
                """
                SELECT notify_no FROM v4_opening_revision
                WHERE date(actual_open_date) BETWEEN :start AND :cutoff
            """,
                args={"start": START, "cutoff": END},
            )
            candidates = notices.join(opened, "notify_no", "left_semi").localCheckpoint(eager=True)
            with selection_facts(candidates, as_of=END) as frames:
                events = (
                    frames["vw_package_participation"]
                    .where("participation_date>=date'2026-05-01'")
                    .localCheckpoint(eager=True)
                )
            base = check(
                "events",
                events,
                "package_key,round_key,bidder_key",
                """
                count(distinct bidder_key) bidders,count_if(award_match_state='WON') wins,
                count_if(award_match_state='LOST') losses""",
            )
            monthly = bidder_activity_monthly(events, coverage_start=START).cache()
            dm04 = check(
                "DM04",
                monthly,
                "bidder_key,activity_month",
                "count_if(participations<>wins+losses+pending+unknown) invalid",
            )
            # Independent R0 Trino query in gold_marts_r0_trino.sql.
            assert (base.n, base.bidders, dm04.n) == (123014, 36673, 63078)
            totals = bidder_period_metrics(monthly).first()
            print(json.dumps({"period": totals.asDict()}, default=str))
            assert (base.n, base.bidders, base.wins, base.losses) == (
                totals.participations,
                totals.observed_bidders,
                totals.wins,
                totals.losses,
            )
            monthly.unpersist()
            events.unpersist()
            return
        plans = read_plan_market(spark, **inputs)
        dm01 = check(
            "DM01",
            plan_market_daily(plans["fact_procurement_plan"], coverage_start=START),
            "plan_publication_date,reporting_geography_key",
            "sum(plan_count) plans,sum(observed_package_amount_vnd) amount",
        )
        assert dm01.plans == 262910 and dm01.amount == Decimal("2542776913336621.751800")
        notices = read_cohort(spark, start=date.min, **inputs)
        with selection_facts(notices, as_of=END) as frames:
            dm02 = check(
                "DM02",
                notice_market_daily(notices, coverage_start=START),
                "first_publication_date,reporting_geography_key,bid_field",
                "sum(notice_count) notices",
            )
            assert dm02.notices == 60194
            lifecycle = notice_lifecycle_current(frames["fact_selection_round"]).cache()
            cohort = lifecycle.where("first_publication_date>=date'2026-05-01'")
            v03 = check(
                "V03",
                cohort,
                "notice_business_key",
                """
               count_if(verified_open) opened,count_if(opened_complete) complete,
               count_if(opened_successful) successful,count(duration_days) durations,
               count(backlog_type) backlog,count_if(notice_state='UNKNOWN') unresolved,
               count_if(duration_days<0 OR (opened_successful AND NOT opened_complete)
               OR (opened_complete AND NOT verified_open) OR (backlog_type IS NOT NULL AND opened_complete)) invalid""",
            )
            assert v03.n == dm02.notices and v03.opened == 52703 and v03.successful == 42725
            v02 = check(
                "V02",
                package_status_current(plans["package_plan_link"], lifecycle),
                "package_key",
                """
                count_if(candidate_count=0) no_round,count_if(candidate_count>1) ambiguous,
                count_if(verified_current_open) opened,count_if(package_state='UNKNOWN') unresolved,
                count_if(package_state='CANCELLED') cancelled,count_if(package_state='RESULT_COMPLETE') complete,
                count_if(package_state='ACCEPTING_BIDS') accepting,
                count_if(verified_current_open AND package_state IN ('ACCEPTING_BIDS','CANCELLED')) invalid""",
            )
            assert v02.n == 3038636  # independent R0 Trino count
            competition = competition_round(frames["fact_bidding_competition"])
            v05 = check(
                "V05",
                competition.join(cohort.select("round_key"), "round_key"),
                "package_key,round_key",
                """
                count(eligible_bidder_count) eligible,count_if(eligible_bidder_count=1) single_bidder,
                count_if(eligible_bidder_count IS NOT NULL AND NOT competition_eligible) invalid""",
            )
            assert v05.eligible == 40092 and v05.single_bidder == 25547
            lifecycle.unpersist()
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
