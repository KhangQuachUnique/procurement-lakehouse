"""Independent F03 expected values for amendments, family identity and event time."""

from datetime import date

import pytest

from procurement.gold.core.notice_v4 import build_notice_market, read_notice_market
from procurement.gold.marts.notice_market import notice_market_metrics
from tests.unit.spark.gold import test_phase3a_demand_notice_award as phase3a

spark = phase3a.spark


def test_notice_grain_and_first_publication(spark):
    spark.sql("""
        SELECT * FROM VALUES
          ('a0','standard','TBMT','A',NULL,'00','2024-12-31 22:00','2024-12-31 22:00','p'),
          ('a1','standard','TBMT','A',NULL,'01','2025-02-01 10:00','2024-12-31 22:00','p'),
          ('a2','standard','TBMT','A',NULL,'02','2025-08-01 10:00','2024-12-31 22:00','p'),
          ('b','vk_adb','TBMT','B',NULL,'00','2025-04-01 10:00','2025-04-01 10:01','p'),
          ('c','standard','TBMT','C',NULL,'01','2025-04-01 10:00',NULL,'q'),
          ('d','standard','TMT','D',NULL,'00','2025-03-01 10:00','2025-03-01 10:00','p'),
          ('e','reoffer','CGTTRG','A','R1','00','2025-03-01 10:00','2025-03-01 10:00','p'),
          ('f','reoffer','CGTTRG','A','R2','00','2025-03-01 10:00','2025-03-01 10:00','p'),
          ('h1','standard','TBMT','H',NULL,'00','2025-03-01 10:00','2025-03-01 10:00','p'),
          ('h2','standard','TBMT','H',NULL,'01','2025-03-02 10:00','2025-03-02 10:00','p'),
          ('i1','standard','TBMT','I',NULL,'00','2025-01-01 10:00',NULL,'p'),
          ('i2','vk_adb','TBMT','I',NULL,'00','2025-01-01 10:00',NULL,'p'),
          ('j','standard','TBMT','J',NULL,'00','2025-01-01 10:00','2025-01-02 10:00','p'),
          ('k1','standard','TBMT','K',NULL,'00','2025-01-01 10:00',NULL,'p'),
          ('k2','standard','TBMT','K',NULL,'00','2025-01-01 10:00',NULL,'q'),
          ('g','standard','TBMT','G',NULL,'00','2025-03-01 10:00',NULL,'p')
        AS t(revision_id,source_family,notification_type,notify_no,reoffer_no,source_version,pub,orig,package_id)
    """).selectExpr(
        "*",
        "'PK01' package_no",
        "'PL01' plan_no",
        "source_version notify_version",
        "source_version reoffer_version",
        "cast(pub as date) public_date",
        "cast(pub as timestamp) published_at",
        "cast(orig as timestamp) original_published_at",
        "cast(pub as timestamp) ingested_at",
        "timestamp'2025-07-01 10:00:00' bid_close_date",
        "timestamp'2025-07-02 10:00:00' bid_open_date",
        "case when revision_id='g' then timestamp'2025-04-01 10:00:00' end cancelled_at",
        "cast(null as date) cancel_decision_date",
        "cast(null as string) cancel_reason",
        "'ACTIVE' status_raw",
        "false is_multi_lot",
        "'HH' bid_field",
        "'M' bid_form",
        "'I' investor_code",
        "'P' procuring_entity_code",
        "100 bid_price",
        "'VND' currency",
    ).createOrReplaceTempView("v4_notice_revision")
    spark.sql("""SELECT * FROM VALUES ('a1','HNI'),('a1','HNI'),('b','HNI'),('b','HCM')
                 AS t(revision_id,province_code)""").createOrReplaceTempView("v4_notice_location")
    spark.sql("""SELECT * FROM VALUES ('p','X',date'2024-01-01'),('q','Y',date'2024-01-01'),
                 ('q','Z',date'2024-01-02') AS t(source_id,entity_id,public_date)""").createOrReplaceTempView(
        "v4_package_revision"
    )
    facts = build_notice_market(spark, as_of=date(2025, 6, 30), release_id="test").cache()
    try:
        rows = facts.collect()
        assert len(rows) == 12
        by_id = {r.revision_id: r for r in rows}
        assert by_id["h2"].eligibility_reason == "ORIGINAL_CONFLICT"
        assert by_id["i1"].eligibility_reason == by_id["i2"].eligibility_reason == "FAMILY_CONFLICT"
        assert by_id["j"].eligibility_reason == "DATE_CONFLICT"
        assert by_id["k2"].eligibility_reason == "REVISION_TIE"
        assert by_id["a1"].first_publication_date == date(2024, 12, 31)
        assert by_id["a1"].package_key == "PKG:X"
        assert by_id["a1"].reporting_geography_key == "GEO_VN34_01"
        assert by_id["b"].first_published_at is None and by_id["b"].is_notice_eligible
        assert by_id["b"].reporting_geography_key == "GEO_MULTI_UNALLOCATED"
        assert by_id["c"].package_key is None and not by_id["c"].is_notice_eligible
        assert by_id["c"].package_link_state == "AMBIGUOUS_ID"
        assert by_id["a1"].package_link_state == "EXACT_ID"
        assert by_id["g"].cancellation_state == "CANCELLED"
        assert by_id["e"].notice_business_key != by_id["f"].notice_business_key
        metrics = notice_market_metrics(facts, coverage_start=date(2024, 1, 1)).first()
        assert (metrics.cumulative_notice_count, metrics.ytd_notice_count) == (3, 2)
        partial = notice_market_metrics(facts, coverage_start=date(2025, 2, 1)).first()
        assert partial.ytd_notice_count is None
    finally:
        facts.unpersist()


def test_notice_reader_requires_pinned_children(spark):
    with pytest.raises(ValueError, match="snapshot"):
        read_notice_market(
            spark, snapshots={"notice_revision": 1}, as_of=date(2025, 1, 1), release_id="x"
        )
