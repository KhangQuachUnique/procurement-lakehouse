"""Read-only F03 check against the independent Trino totals for the R0 snapshot."""

import json
from datetime import date
from pathlib import Path

from pyspark.sql import functions as F

from procurement.gold.core.notice_v4 import NOTICE_INPUTS, read_notice_market
from procurement.gold.marts.notice_market import notice_market_metrics
from procurement.spark.config import SparkSilverSettings
from procurement.spark.spark_session import build_spark_session


def main():
    catalog = json.loads(Path("docs/refactor/runtime/runtime_catalog.json").read_text())
    settings = SparkSilverSettings.from_environment(
        load_dotenv_file=True, spark_master="local[2]", spark_driver_memory="2g"
    ).model_copy(update={"spark_use_bundled_jars": True, "spark_shuffle_partitions": 32})
    spark = build_spark_session(settings)
    try:
        refs = {
            name: int(catalog["tables"]["silver_spark"][name]["current-snapshot-id"])
            for name in NOTICE_INPUTS
        }
        print(json.dumps(refs), flush=True)
        start, end = date(2026, 5, 1), date(2026, 10, 31)
        facts = (
            read_notice_market(
                spark,
                snapshots=refs,
                as_of=end,
                release_id="r4-f03-r0",
                catalog=settings.iceberg_catalog_name,
            )
            .select(
                "release_id",
                "as_of",
                "notice_business_key",
                "source_family",
                "first_publication_date",
                "first_published_at",
                "is_notice_eligible",
                "eligibility_reason",
                "package_key",
                "reporting_geography_key",
                "current_version",
            )
            .cache()
        )
        cohort = facts.where(F.col("first_publication_date").between(start, end))
        groups = (
            cohort.groupBy("source_family", "eligibility_reason")
            .agg(
                F.count("*").alias("rows"),
                F.count_distinct("notice_business_key").alias("keys"),
                F.count_if(F.col("package_key").isNull()).alias("unresolved_package"),
                F.count_if(F.col("reporting_geography_key") == "GEO_UNKNOWN").alias("unknown_geo"),
                F.count_if(F.col("current_version") > 0).alias("amended"),
            )
            .collect()
        )
        print(json.dumps([r.asDict() for r in groups]), flush=True)
        result = notice_market_metrics(facts, coverage_start=start).collect()[0]
        print(json.dumps(result.asDict(), default=str), flush=True)
        assert all(r.rows == r.keys for r in groups)
        assert result.cumulative_notice_count == 60194 and result.date_only_count == 38
        assert result.ytd_notice_count is None
        eligible = [r for r in groups if r.eligibility_reason == "ELIGIBLE"]
        assert sum(r.unresolved_package for r in eligible) == 4462
        assert sum(r.unknown_geo for r in eligible) == 47
        assert sum(r.amended for r in eligible) == 5888
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
