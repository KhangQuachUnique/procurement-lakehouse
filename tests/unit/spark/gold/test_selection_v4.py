"""Synthetic F04–F08 expectations. One snapshot, many disjoint outcomes."""

from datetime import UTC, date, datetime
from decimal import Decimal

import pytest

from procurement.gold.core.selection_v4 import read_cohort, selection_facts
from procurement.silver.resources.bid_opening.schema import BID_OPENING_ICEBERG_DDLS
from procurement.silver.resources.contractor_result.schema import CONTRACTOR_RESULT_ICEBERG_DDLS
from procurement.silver.resources.notice.schema import NOTICE_ICEBERG_DDLS
from tests.unit.spark.gold import test_phase3a_demand_notice_award as phase3a

spark = phase3a.spark
CUTOFF = date(2026, 6, 30)
OPEN = datetime(2026, 6, 4, 8, tzinfo=UTC)
SCHEMAS = {**NOTICE_ICEBERG_DDLS, **BID_OPENING_ICEBERG_DDLS, **CONTRACTOR_RESULT_ICEBERG_DDLS}


def test_missing_child_pin_is_not_current():
    with pytest.raises(ValueError, match="snapshot"):
        read_cohort(
            None, snapshots={"notice_revision": 1}, start=CUTOFF, as_of=CUTOFF, release_id="a"
        )


def test_selection_scopes_and_bidder_evidence(spark):
    def silver(name, rows):
        spark.createDataFrame(rows, SCHEMAS[name]).createOrReplaceTempView("v4_" + name)

    notices = spark.sql("""
        SELECT 'standard' AS source_family,id AS notify_no,id AS notice_business_key,id AS revision_id,
          id AS source_package_id, concat('PKG:',id) AS package_key,0 AS current_version,
          date'2026-06-01' AS first_publication_date, timestamp'2026-06-01 10:00:00' AS latest_published_at,
          date'2026-06-30' AS as_of,'test' AS release_id,'GEO_HNI' AS reporting_geography_key,
          'NO_CANCELLATION_OBSERVED' AS cancellation_state,
          id IN ('lots','partial') AS is_multi_lot, cast(100 AS decimal(38,6)) AS notice_budget_amount,
          'VND' AS currency_key
        FROM VALUES ('lots'),('partial'),('parent'),('cancel'),('pending'),('zero'),
                    ('unknown'),('conflict'),('foreign'),('late'),('outlier'),('dup'),('future') AS t(id)
    """)
    history = notices.selectExpr(
        "revision_id",
        "first_publication_date public_date",
        "latest_published_at published_at",
        "latest_published_at ingested_at",
        "source_family",
        "notify_no",
        "source_package_id package_id",
        "'TBMT' notification_type",
        "notice_budget_amount bid_price",
        "currency_key currency",
        "is_multi_lot",
    )
    # A post-decision amendment cannot replace a valid prior price.
    later = history.where("notify_no='parent'").selectExpr(
        "* EXCEPT(revision_id,published_at,public_date,bid_price)",
        "'later' revision_id",
        "timestamp'2026-06-09 10:00:00' published_at",
        "date'2026-06-09' public_date",
        "900 bid_price",
    )
    history.unionByName(later).createOrReplaceTempView("v4_notice_revision")
    silver(
        "notice_lot",
        [
            {
                "lot_id": n + k,
                "revision_id": n,
                "lot_no": k,
                "source_date": CUTOFF,
                "ordinal": i,
                "lot_price": Decimal(50),
                "currency": "VND",
            }
            for n in ("lots", "partial")
            for i, k in enumerate(("a", "b"))
        ],
    )
    silver(
        "opening_revision",
        [
            {
                "revision_id": n,
                "notify_no": n,
                "notify_version": "00",
                "package_id": n,
                "public_date": date(2026, 6, 1),
                "actual_open_date": OPEN.replace(month=7) if n == "future" else OPEN,
                "total_bidders": count,
                "collection_status": "complete",
                "financial_open_date": OPEN,
            }
            for n, count in [
                ("lots", 2),
                ("future", 4),
                ("pending", 1),
                ("zero", 0),
                ("unknown", None),
                ("conflict", 2),
            ]
        ],
    )
    silver(
        "opening_phase",
        [
            {
                "revision_id": "zero",
                "phase": "single",
                "submission_shape": "list",
                "reported_contractor_count": 0,
            }
        ],
    )
    submissions = [
        ("lots", "1", "X", "technical", "J"),
        ("lots", "2", "Y", "financial", "J"),
        ("lots", "3", "B", "single", None),
        ("pending", "4", "C", "single", None),
        ("conflict", "5", "D", "single", None),
    ]
    silver(
        "opening_submission",
        [
            {
                "revision_id": n,
                "submission_id": s,
                "phase": phase,
                "contractor_code": code,
                "venture_code": venture,
            }
            for n, s, code, phase, venture in submissions
        ],
    )
    silver(
        "opening_lot_submission",
        [
            {"revision_id": "lots", "submission_id": s, "phase": phase, "lot_no": k}
            for _, s, _, phase, _ in submissions[:3]
            for k in ("a", "b")
        ],
    )
    results = ["lots", "partial", "parent", "cancel", "foreign", "late", "outlier", "dup"]
    silver(
        "result_revision",
        [
            {
                "revision_id": n,
                "notify_no": n,
                "notify_version": "00",
                "result_id": n,
                "result_version": "01",
                "bid_id": n,
                "public_date": date(2026, 6, 10),
                "decision_date": date(2026, 6, 1 if n == "late" else 8),
                "total_winning_price": Decimal(999 if n == "lots" else 70),
                "currency": "VND",
                "status_raw": "CANCELED" if n == "cancel" else "IS_PUBLISH",
            }
            for n in results
        ],
    )
    items = [
        ("lots", "a", 60),
        ("lots", "b", 55),
        ("partial", "a", 30),
        ("cancel", "x", 70),
        ("foreign", "x", 70),
        ("late", "x", 70),
        ("outlier", "x", 500),
        ("dup", "1", 55),
        ("dup", "2", 45),
    ]
    silver(
        "award_lot",
        [
            {
                "revision_id": n,
                "award_lot_id": n + k,
                "lot_no": k,
                "winning_price": Decimal(v),
                "currency": "USD" if n == "foreign" else "VND",
            }
            for n, k, v in items
        ],
    )
    silver(
        "award_contractor",
        [
            {
                "revision_id": n,
                "award_lot_id": n + k if k else None,
                "bid_result": 1,
                "contractor_code": "X",
                "is_consortium": n == "lots",
                "venture_code": "J" if n == "lots" else None,
            }
            for n, k, _ in [*items, ("parent", None, 70)]
        ],
    )
    with selection_facts(notices, as_of=CUTOFF) as frames:
        rounds = {r.notify_no: r for r in frames["fact_selection_round"].collect()}
        assert len(rounds) == 13
        assert rounds["future"].opening_state == "NOT_OBSERVED"
        assert not rounds["dup"].result_complete
        assert rounds["lots"].lifecycle_days == 9 and rounds["lots"].successful_round
        assert not rounds["partial"].result_complete
        assert rounds["parent"].lifecycle_state == "RESULT_WITHOUT_OPEN"
        assert rounds["cancel"].lifecycle_days is None
        awards = frames["fact_award"].collect()
        assert sum(a.award_amount_vnd for a in awards if a.result_id == "lots") == 115
        assert all(
            a.award_amount_vnd is None
            for a in awards
            if a.result_id in ("cancel", "foreign", "outlier", "dup")
        )
        by_result = {r.result_id: r for r in awards}
        assert by_result["dup"].award_state == "AMBIGUOUS_SCOPE"
        assert by_result["outlier"].price_outlier
        assert by_result["parent"].award_key == "RND:parent:PACKAGE"
        events = frames["vw_package_participation"].collect()
        assert {e.bidder_key: e.award_match_state for e in events} == {
            "JV:J": "WON",
            "ORG:B": "LOST",
            "ORG:C": "PENDING",
            "ORG:D": "PENDING",
        }
        assert len(events) == 4
        assert frames["fact_bid_submission"].count() == 6
        counts = {c.package_key: c for c in frames["fact_bidding_competition"].collect()}
        assert counts["PKG:lots"].bidder_count == 2 and counts["PKG:lots"].competition_eligible
        assert counts["PKG:zero"].bidder_count == 0
        assert counts["PKG:unknown"].bidder_count is None
        assert counts["PKG:conflict"].count_state == "COUNT_CONFLICT"
        savings = {s.package_key: s for s in frames["vw_savings_package_round"].collect()}
        assert set(savings) == {"PKG:lots", "PKG:parent"}
        assert savings["PKG:lots"].difference_vnd == -15
        assert savings["PKG:parent"].difference_vnd == 30
