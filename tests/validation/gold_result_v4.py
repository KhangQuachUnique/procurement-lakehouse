"""Read-only F05/DM03 validation on R0 plus the matching v2 Bronze projection."""

import json
import sys
from datetime import date
from pathlib import Path

from procurement.gold.core.result_v4 import RESULT_INPUTS, build_result_awards
from procurement.gold.marts.award_market import (
    award_market_daily,
    award_market_metrics,
    supplier_award_monthly,
)
from procurement.gold.source import load_silver_views
from procurement.spark.config import SparkSilverSettings
from procurement.spark.spark_session import build_spark_session


def main(target: Path):
    catalog = json.loads(Path("docs/refactor/runtime/runtime_catalog.json").read_text())
    refs = {
        k: int(catalog["tables"]["silver_spark"][k]["current-snapshot-id"]) for k in RESULT_INPUTS
    }
    settings = SparkSilverSettings.from_environment(
        load_dotenv_file=True, spark_master="local[2]", spark_driver_memory="3g"
    ).model_copy(update={"spark_use_bundled_jars": True, "spark_shuffle_partitions": 32})
    spark = build_spark_session(settings)
    try:
        views = load_silver_views(
            spark,
            catalog=settings.iceberg_catalog_name,
            tables=RESULT_INPUTS,
            snapshot_ids=refs,
            view_prefix="v4_",
        )
        extras = spark.read.parquet((target / "fields").as_uri())
        results = views["result_revision"].join(extras, ["revision_id", "content_hash"], "left")
        results.createOrReplaceTempView("v4_result_revision")
        coverage = spark.sql("""
            SELECT count(*) n,count(distinct revision_id) unique_rows,count(is_internet) flags,
                count_if(is_internet=false AND notify_id IS NULL) offline_without_id,
                count_if(is_internet=false AND notify_id IS NOT NULL) offline_with_id
            FROM v4_result_revision WHERE public_date BETWEEN date'2026-05-01' AND date'2026-10-31'
        """).first()
        print(coverage)
        assert coverage.n == coverage.unique_rows == coverage.flags == 425721
        assert coverage.offline_without_id == 362373 and coverage.offline_with_id == 1048
        awards = build_result_awards(
            spark, start=date(2026, 5, 1), as_of=date(2026, 10, 31), release_id="r4-result-vn34-r0"
        ).cache()
        awards.createOrReplaceTempView("_award")
        stats = spark.sql("""
            SELECT count(*) n,count(distinct struct(result_id,award_lot_id)) keys,
                count(distinct result_id) results,count_if(award_lot_id IS NULL) absent,
                count_if(package_key IS NULL) unlinked,count_if(price_outlier) outliers,
                count(award_amount_vnd) priced,sum(award_amount_vnd) amount,
                count_if(award_amount_vnd IS NOT NULL AND (award_state<>'AWARDED' OR currency<>'VND')) invalid
            FROM _award
        """).first()
        print(stats)
        print(awards.groupBy("award_state").count().collect())
        daily = award_market_daily(awards).cache()
        daily.createOrReplaceTempView("_daily")
        months = spark.sql("""
            SELECT month(award_publication_date) m,sum(scope_rows) n,sum(awarded_scopes) won,
                sum(priced_scopes) priced,sum(observed_award_vnd) amount FROM _daily GROUP BY 1 ORDER BY 1
        """).collect()
        geography = spark.sql("""
            SELECT count(distinct g.province_code) AS provinces,
                count_if(g.geography_key IS NULL) AS unmapped,
                sum(CASE WHEN g.province_code IS NOT NULL THEN d.observed_award_vnd END) allocated,
                sum(CASE WHEN g.province_code IS NULL THEN d.observed_award_vnd END) unallocated
            FROM _daily d LEFT JOIN _v4_reporting_geography g
              ON d.reporting_geography_key=g.geography_key
        """).first()
        print("VN_34", geography)
        assert geography.provinces == 34 and geography.unmapped == 0
        assert geography.allocated + geography.unallocated == stats.amount
        metrics = award_market_metrics(daily).first()
        print("daily", daily.count(), metrics)
        print(json.dumps([r.asDict() for r in months], default=str))
        expected = json.loads(Path("docs/refactor/runtime/r4_result_trino.json").read_text())
        assert [[r.m, r.n, r.won, r.priced, str(r.amount)] for r in months] == expected["months"]
        assert stats.results == 425721 and stats.absent == 927
        assert stats.n == stats.keys and stats.invalid == 0
        assert metrics.ytd_award_vnd is None and metrics.observed_award_vnd == stats.amount
        assert metrics.priced_scopes == stats.priced
        suppliers = supplier_award_monthly(awards)
        suppliers.createOrReplaceTempView("_suppliers")
        totals = spark.sql("""
            SELECT count(*) n,count(distinct struct(award_month,recipient_key)) keys,
                   count(distinct recipient_key) recipients,sum(awarded_scopes) wins,
                   sum(priced_scopes) priced,sum(observed_award_vnd) amount FROM _suppliers
        """).first()
        print("suppliers", totals)
        known = spark.sql("""
            SELECT count(*) wins,count(award_amount_vnd) priced,sum(award_amount_vnd) amount
            FROM _award WHERE award_state='AWARDED' AND recipient_key IS NOT NULL
        """).first()
        assert totals.n == totals.keys and totals.wins <= metrics.awarded_scopes
        assert (totals.wins, totals.priced, totals.amount) == tuple(known)
    finally:
        spark.stop()


if __name__ == "__main__":
    main(Path(sys.argv[1]).resolve())
