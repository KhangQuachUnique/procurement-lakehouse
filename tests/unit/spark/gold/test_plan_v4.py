"""Independent expectations for the V4 plan and package linkage contract."""

from datetime import date

from procurement.gold.core.plan import build_plan_market
from tests.unit.spark.gold import test_phase3a_demand_notice_award as phase3a

spark = phase3a.spark


def test_plan_observed_prices_are_not_budget_or_location_weighted(spark):
    spark.sql("""
        SELECT * FROM VALUES
        ('p1','a','A','N', date'2024-01-01', 999, 'VND', 3),
        ('p2','a','A','N', date'2024-02-01', 888, 'VND', 3),
        ('p3','b','B','N', date'2024-03-01', 777, 'USD', 1),
        ('p4','c','C','C', date'2024-04-01', 666, 'VND', 1),
        ('p5','d','D','D', date'2024-05-01', 555, 'VND', 1),
        ('p6','e','E','E', date'2025-01-01', 444, 'VND', 1)
        AS t(revision_id,entity_id,source_id,plan_no,public_date,total_investment,currency,bid_pack)
    """).selectExpr(
        "*",
        "public_date AS ingested_at",
        "'project' project_id",
        "'investor' investor_name",
        "'type' plan_type",
        "'status' status_raw",
    ).createOrReplaceTempView("v4_plan_revision")
    spark.sql("""
        SELECT * FROM VALUES
        ('r1','x','A','N', date'2024-02-02', 100, 'VND'),
        ('r2','x','A','N', date'2024-03-02', 120, ' vnd '),
        ('r3','y','A','N', date'2024-02-02', 80, 'VND'),
        ('r4','z','A','N', date'2024-02-02', 90, 'USD'),
        ('r5','q',NULL,'N', date'2024-03-02', 50, 'VND'),
        ('r6','w','B','N', date'2024-03-02', 0, 'VND'),
        ('r7','s','C','C', date'2024-04-02', 70, 'VND'),
        ('r8','t','missing','D', date'2024-05-02', 30, 'VND'),
        ('r9','x','B','N', date'2025-01-01', 900, 'VND')
        AS t(revision_id,entity_id,plan_id,plan_no,public_date,bid_price,currency)
    """).selectExpr("*", "public_date AS ingested_at").createOrReplaceTempView(
        "v4_package_revision"
    )
    spark.sql("""
        SELECT * FROM VALUES ('r2','HNI'),('r2','HNI'),('r3','HNI'),('r4','HNI'),
        ('r7','HNI'),('r7','HCM') AS t(revision_id,province_code)
    """).createOrReplaceTempView("v4_package_location")
    facts = build_plan_market(spark, as_of=date(2024, 12, 31), release_id="fixture")
    plans = facts["fact_procurement_plan"].collect()
    assert len(plans) == 4
    indexed = {r.plan_key: r for r in plans}
    a = indexed["PLAN:a"]
    assert a.plan_publication_date == date(2024, 1, 1)
    assert a.declared_total_investment_amount == 888
    assert a.authoritative_plan_budget_vnd is None
    assert (a.observed_package_count, a.eligible_package_count) == (3, 2)
    assert a.observed_planned_package_amount_vnd == 200
    assert a.amount_coverage == "PARTIAL"
    assert a.reporting_geography_key == "GEO_VN34_01"
    assert indexed["PLAN:b"].observed_planned_package_amount_vnd is None
    assert indexed["PLAN:c"].reporting_geography_key == "GEO_MULTI_UNALLOCATED"
    assert indexed["PLAN:d"].observed_package_count == 0
    packages = facts["package_plan_link"].collect()
    assert len(packages) == 7
    assert {r.package_key for r in packages if r.plan_key is None} == {"PKG:q", "PKG:t"}


def test_market_uses_first_publication_and_suppresses_partial_year(spark):
    from procurement.gold.marts.plan_market import plan_market_metrics

    plans = spark.sql("""
        SELECT 'fixture' release_id, date'2025-06-01' as_of, * FROM VALUES
        ('a',date'2024-03-01',true, 70,'COUNTS_MATCH'),
        ('b',date'2025-01-01',true, 20,'PARTIAL'),
        ('c',date'2025-02-01',true,NULL,'NO_LINKED_PACKAGES'),
        ('d',date'2025-04-01',false,NULL,'PLAN_TIE'),
        ('e',date'2025-07-01',true, 999,'COUNTS_MATCH')
        AS t(plan_key,plan_publication_date,is_revision_resolved,
             observed_planned_package_amount_vnd,amount_coverage)
    """)
    summary = plan_market_metrics(plans, coverage_start=date(2024, 1, 1)).first()
    assert summary.cumulative_plan_count == 3
    assert summary.observed_package_amount_vnd == 90
    assert summary.plans_with_observed_amount == 2
    assert summary.plans_with_matching_counts_and_eligible_amounts == 1
    assert summary.ytd_plan_count == 2
    partial = plan_market_metrics(plans, coverage_start=date(2025, 2, 1)).first()
    assert partial.ytd_plan_count is None and partial.observed_package_amount_vnd is None


def test_reader_requires_all_pins(spark):
    import pytest

    from procurement.gold.core.plan import read_plan_market

    with pytest.raises(ValueError, match="three Silver"):
        read_plan_market(
            spark, snapshots={"plan_revision": 1}, as_of=date(2025, 1, 1), release_id="fixture"
        )
