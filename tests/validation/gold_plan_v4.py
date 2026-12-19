"""Read-only reconciliation of the R0 six-month KHLCNT source-date slice."""

import argparse
import json
from datetime import date
from pathlib import Path

from pyspark.sql import functions as F

from procurement.gold.core.plan import build_plan_market, read_plan_market
from procurement.gold.marts.plan_market import plan_market_metrics
from procurement.spark.config import SparkSilverSettings
from procurement.spark.spark_session import build_spark_session


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--full-history",
        action="store_true",
        help="Rank full history before filtering the six-month cohort",
    )
    args = parser.parse_args()
    catalog = json.loads(Path("docs/refactor/runtime/runtime_catalog.json").read_text())
    settings = SparkSilverSettings.from_environment(
        load_dotenv_file=True, spark_master="local[2]", spark_driver_memory="2g"
    ).model_copy(update={"spark_use_bundled_jars": True, "spark_shuffle_partitions": 24})
    spark = build_spark_session(settings)
    try:
        refs = {
            name: int(catalog["tables"]["silver_spark"][name]["current-snapshot-id"])
            for name in ("plan_revision", "package_revision", "package_location")
        }
        print(json.dumps(refs), flush=True)
        if args.full_history:
            frames = read_plan_market(
                spark,
                snapshots=refs,
                as_of=date(2026, 10, 31),
                release_id="r4-plan-history",
                catalog=settings.iceberg_catalog_name,
            )
            metrics = plan_market_metrics(
                frames["fact_procurement_plan"], coverage_start=date(2026, 5, 1)
            )
            print(metrics.toJSON().collect(), flush=True)
            return
        for name, snapshot in refs.items():
            frame = spark.read.option("snapshot-id", str(snapshot)).table(
                f"{settings.iceberg_catalog_name}.silver_spark.{name}"
            )
            frame.where(
                F.col("source_date").between(date(2026, 5, 1), date(2026, 10, 31))
            ).createOrReplaceTempView("v4_" + name)
        frames = build_plan_market(spark, as_of=date(2026, 10, 31), release_id="r4-plan-r0-slice")
        for name, frame in frames.items():
            frame.createOrReplaceTempView(name)
        plans = spark.sql("""
            SELECT count(*) plans, count(distinct plan_key) unique_plans,
                   sum(observed_package_count) linked, sum(eligible_package_count) eligible,
                   sum(observed_planned_package_amount_vnd) amount,
                   count_if(amount_coverage='COUNTS_MATCH') matched_counts,
                   count_if(reporting_geography_key='GEO_UNKNOWN') unknown_geo,
                   count_if(authoritative_plan_budget_vnd is not null) inferred_budget
            FROM fact_procurement_plan
        """).collect()[0]
        links = spark.sql("""
            SELECT count(*) packages, count(distinct package_key) unique_packages,
                   count(plan_key) linked, count(eligible_package_amount_vnd) eligible,
                   sum(eligible_package_amount_vnd) amount
            FROM package_plan_link
        """).collect()[0]
        print(json.dumps([plans.asDict(), links.asDict()], default=str), flush=True)
        assert plans.plans == plans.unique_plans > 0 and links.packages == links.unique_packages > 0
        assert not plans.inferred_budget
        assert all(plans[k] == links[k] for k in ("linked", "eligible", "amount"))
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
