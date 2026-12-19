"""F05 publication grain and M06 coverage guards."""

from datetime import date
from decimal import Decimal

from procurement.gold.core.result_v4 import build_result_awards
from procurement.gold.marts.award_market import (
    award_market_daily,
    award_market_metrics,
    supplier_award_monthly,
)
from procurement.silver.resources.contractor_result.schema import (
    CONTRACTOR_RESULT_ICEBERG_DDLS,
    RESULT_REVISION_V2_DDL,
)
from procurement.silver.resources.khlcnt.schema import KHLCNT_ICEBERG_DDLS
from tests.unit.spark.gold import test_phase3a_demand_notice_award as phase3a

spark = phase3a.spark
START = date(2026, 1, 1)
END = date(2026, 6, 30)


def test_award_market(spark):
    schemas = {
        **CONTRACTOR_RESULT_ICEBERG_DDLS,
        **KHLCNT_ICEBERG_DDLS,
        "result_revision": RESULT_REVISION_V2_DDL,
    }

    def view(name, rows):
        spark.createDataFrame(rows, schemas[name]).createOrReplaceTempView("v4_" + name)

    def result(key, version="1", **extra):
        return dict(
            result_id=key,
            revision_id=key + version,
            result_version=version,
            notify_no=key,
            public_date=END,
            status_raw="IS_PUBLISH",
            is_internet=False,
            bid_id="p",
            total_winning_price=Decimal(999),
            **extra,
        )

    view(
        "result_revision",
        [
            result("a"),
            result("a", "2"),
            dict(result("a", "3"), public_date=date(2026, 7, 1)),
            result("cancel"),
            dict(result("cancel", "2"), status_raw="CANCELED"),
            result("missing"),
            result("foreign"),
            result("dup"),
            result("high"),
            dict(result("x"), notify_no="shared"),
            dict(result("y"), notify_no="shared"),
            dict(result("orphan"), bid_id=None),
            dict(
                result("orphan"), bid_id=None, revision_id="reissued", public_date=date(2027, 1, 1)
            ),
            result("no_winner"),
        ],
    )
    lots = []
    winners = []
    for rev, no in [
        ("a1", "1"),
        ("a2", "1"),
        ("a2", "2"),
        ("cancel1", "1"),
        ("cancel2", "1"),
        ("foreign1", "1"),
        ("dup1", "1"),
        ("dup1", "2"),
        ("high1", "1"),
        ("x1", "1"),
        ("y1", "1"),
        ("orphan1", "1"),
        ("no_winner1", "1"),
    ]:
        key = rev + no
        lots.append(
            {
                "revision_id": rev,
                "award_lot_id": key,
                "source_lot_id": "same" if rev == "dup1" else key,
                "lot_no": no,
                "winning_price": Decimal(300 if rev == "high1" else 80),
                "lot_price": Decimal(100),
                "currency": "USD" if rev == "foreign1" else "VND",
            }
        )
        if rev != "no_winner1":
            winners.append(
                {"revision_id": rev, "award_lot_id": key, "bid_result": 1, "venture_code": "JV1"}
            )
    # Two different recipients on a USD scope must not be credited as a single supplier.
    winners.append(
        {
            "revision_id": "foreign1",
            "award_lot_id": "foreign11",
            "bid_result": 1,
            "venture_code": "JV2",
        }
    )
    view("award_lot", lots)
    view("award_contractor", [*winners, winners[1]])
    view(
        "package_revision",
        [
            {
                "entity_id": "P",
                "revision_id": "pr",
                "source_id": "p",
                "public_date": START,
                "source_date": START,
                "dq_status": "VALID",
                "bid_field": "HH",
            }
        ],
    )
    view("package_location", [])
    awards = build_result_awards(
        spark, start=START, as_of=END, release_id="test", recover_locations=False
    ).cache()
    try:
        rows = awards.collect()
        assert len(rows) == 12
        assert {r.result_revision_id for r in rows if r.award_amount_vnd} == {"a2", "orphan1"}
        assert all(r.recipient_key == "JV:JV1" for r in rows if r.award_amount_vnd)
        assert all(r.package_key is None for r in rows if r.result_id == "orphan")
        assert {r.award_state for r in rows} == {
            "CANCELLED",
            "NO_LOT",
            "AWARDED",
            "AMBIGUOUS_SCOPE",
            "RESULT_CONFLICT",
            "NO_WINNER_EVIDENCE",
        }
        (supplier,) = supplier_award_monthly(awards).collect()
        assert supplier.recipient_key == "JV:JV1" and supplier.awarded_scopes == 4
        assert supplier.priced_scopes == 3 and supplier.observed_award_vnd == Decimal(240)
        daily = award_market_daily(awards)
        metrics = award_market_metrics(daily).first()
        assert metrics.priced_scopes == 3
        assert metrics.observed_award_vnd == metrics.ytd_award_vnd == Decimal(240)
        partial = daily.selectExpr("* EXCEPT(coverage_start)", "date'2026-05-01' coverage_start")
        assert award_market_metrics(partial).first().ytd_award_vnd is None
    finally:
        awards.unpersist()

    # Same ID and version, later publication. Never count both years.
    later = build_result_awards(
        spark, start=START, as_of=date(2027, 1, 1), release_id="later", recover_locations=False
    )
    assert [r.result_revision_id for r in later.where("result_id='orphan'").collect()] == [
        "reissued"
    ]


def test_contract_revision_observed_twice(spark):
    from procurement.gold.source import contract_revisions

    source = spark.sql("""
        SELECT * FROM VALUES ('a',date'2025-01-05'), ('b',date'2025-01-05'), ('a',date'2025-01-01')
        AS t(revision_id,source_date)
    """)
    assert sorted(contract_revisions(source).collect()) == [
        ("a", date(2025, 1, 1)),
        ("b", date(2025, 1, 5)),
    ]
    assert source.count() == 3


def test_recover_notice_locations_never_replace_or_duplicate_awards(spark):
    from procurement.gold.core.result_v4 import recover_notice_locations

    awards = spark.sql("""
        SELECT 'r' release_id, date'2025-12-31' as_of, date'2025-06-01' award_publication_date,
        'p' package_no, 'k' plan_no, '01' notify_version, 'id' bid_id, 500 award_amount_vnd, * FROM VALUES
        ('ok', 'GEO_UNKNOWN', NULL), ('ambiguous','GEO_UNKNOWN',NULL),
        ('late','GEO_UNKNOWN',NULL), ('wrong','GEO_UNKNOWN',NULL),
        ('known','GEO_VN34_01',NULL), ('linked','GEO_UNKNOWN','pk'),
        ('multi','GEO_MULTI_UNALLOCATED',NULL),('cancel','GEO_UNKNOWN',NULL)
        AS t(notify_no,reporting_geography_key,package_key)
    """)
    notices = spark.sql("""
        SELECT 'r' release_id, date'2025-12-31' as_of, 'p' package_no, 'k' plan_no, 1 current_version,
        'GEO_VN34_52' reporting_geography_key,1 observed_revision_count,true is_notice_eligible,
        IF(notify_no='cancel','CANCELLED','NO_CANCELLATION_OBSERVED') cancellation_state,
        IF(notify_no='late',date'2025-06-02',date'2025-06-01') latest_published_at,
        IF(notify_no='wrong','other','id') source_package_id, notify_no FROM VALUES
        ('ok'),('ambiguous'),('ambiguous'),('late'),('wrong'),('known'),('linked'),('multi'),('cancel')
        AS t(notify_no)
    """)
    recovered = recover_notice_locations(awards, notices)
    rows = recovered.collect()
    assert len(rows) == 8 and sum(r.award_amount_vnd for r in rows) == 4000
    assert [
        (r.notify_no, r.original_geography_key, r.reporting_geography_key)
        for r in rows
        if r.geography_source == "NOTICE"
    ] == [("ok", "GEO_UNKNOWN", "GEO_VN34_52")]
    assert all(
        r.reporting_geography_key == r.original_geography_key for r in rows if r.notify_no != "ok"
    )
    # Notice cancellation changes only its own lot. Re-evaluate from original F05.
    changed = notices.where("notify_no!='ok'")
    full = recover_notice_locations(awards, changed)
    updated = recovered.where("notify_no!='ok'").unionByName(
        recover_notice_locations(awards.where("notify_no='ok'"), changed)
    )
    assert sorted(updated.collect()) == sorted(full.collect())
