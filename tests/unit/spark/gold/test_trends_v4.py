"""Exact national scopes, left-censored cohorts and missing periods."""

import pytest

from procurement.gold.marts.trends_v4 import YEAR, bidder_history, concentration
from tests.unit.spark.gold import test_phase3a_demand_notice_award as phase3a

spark = phase3a.spark


def test_concentration_reduces_repeated_recipients_before_ranking(spark):
    data = spark.sql("""
        SELECT 'one' release_id,date'2025-12-31' as_of,* FROM VALUES
        (2023,'a',2),(2023,'a',1),(2023,'b',1),(2023,NULL,6),
        (2024,NULL,1)
        AS v(observation_year,recipient,awarded_scopes)
    """)
    first, missing = concentration(data, YEAR).orderBy("observation_year").collect()
    assert (first.all_scopes, first.identified_scopes, first.hhi, first.cr10_pct) == (
        10,
        4,
        6250,
        100,
    )
    assert missing.identified_scopes == 0 and missing.hhi is None and missing.cr10_pct is None
    equal = spark.range(11).selectExpr("2025 observation_year", "id recipient", "1 awarded_scopes")
    (r,) = concentration(equal, ["observation_year"]).collect()
    assert r.cr10_pct == pytest.approx(1000 / 11) and r.hhi == pytest.approx(10000 / 11)


def test_reactivation_missing_cohort_and_multiple_months(spark):
    activity = spark.sql("""
        SELECT 'one' release_id,date'2025-12-31' as_of,* FROM VALUES
        ('a',date'2023-01-01',1),('a',date'2023-02-01',2),('b',date'2024-01-01',3),
        ('a',date'2025-01-01',6),('b',date'2025-02-01',1),('c',date'2025-03-01',15)
        AS v(bidder_key,activity_month,participations)
    """)
    summary, cohort = bidder_history(activity, (2023, 2024, 2025))
    first, middle, last = summary.orderBy("observation_year").collect()
    assert first.return_pct is None and first.active_n == first.two_five_n == 1
    assert middle.not_returned == 1 and middle.return_pct == 0
    assert (last.first_seen, last.reactivated, last.returning_bidders, last.active_n) == (
        1,
        1,
        1,
        3,
    )
    assert last.return_pct == 100 and last.frequent_n == 1
    rows = {(r.first_year, r.observation_year): r.active_in_cohort for r in cohort.collect()}
    assert len(rows) == 6 and rows[2023, 2024] == 0 and rows[2023, 2025] == 1


def test_ytd_previous_october_excludes_later_months(spark):
    from procurement.gold.marts.trends_v4 import with_ytd

    monthly = spark.sql("""
        SELECT 'r' release_id, date'2026-10-31' as_of, observation_year, month_no,
               IF(observation_year=2026,20,IF(month_no>10,1000,10)) award_vnd,
               IF(observation_year=2026,1,0) plans,1 notices
        FROM (VALUES(2025),(2026)) t(observation_year)
        LATERAL VIEW explode(sequence(1,IF(observation_year=2026,10,12))) m AS month_no
    """)
    row = with_ytd(monthly).where("observation_year=2026 AND month_no=10").first()
    assert row.award_vnd_ytd == 200 and row.award_vnd_ytd_yoy == 100
    assert row.plans_ytd_yoy is None and row.notices_ytd_yoy == 0
    missing = monthly.where("observation_year!=2025 OR month_no!=5")
    row = with_ytd(missing).where("observation_year=2026 AND month_no=10").first()
    assert row.award_vnd_ytd_yoy is None
