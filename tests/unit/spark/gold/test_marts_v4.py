"""Independent expectations for V4 Mart dates, states, grains and denominators."""

from datetime import date

from procurement.gold.marts.bidder_activity import bidder_activity_monthly, bidder_period_metrics
from procurement.gold.marts.lifecycle import (
    competition_metrics,
    competition_round,
    lifecycle_metrics,
    notice_lifecycle_current,
    package_metrics,
    package_status_current,
)
from procurement.gold.marts.notice_market import notice_market_daily
from procurement.gold.marts.plan_market import plan_market_daily
from tests.unit.spark.gold import test_phase3a_demand_notice_award as phase3a

spark = phase3a.spark
START = date(2026, 5, 1)


def test_daily_filters_and_unknown_buckets(spark):
    data = spark.sql("""
        SELECT 'r' release_id,date'2026-10-31' as_of,'GEO_UNKNOWN' reporting_geography_key,
            d plan_publication_date,d first_publication_date,cast(null AS timestamp) first_published_at,
            valid is_revision_resolved,valid is_notice_eligible,amount observed_planned_package_amount_vnd,
            'PARTIAL' amount_coverage,field bid_field
        FROM VALUES (date'2026-04-30',true,100,'X'),(date'2026-05-01',true,NULL,'X'),
          (date'2026-05-01',true,NULL,NULL),(date'2026-05-01',false,100,'X'),
          (date'2026-11-01',true,100,'X') AS t(d,valid,amount,field)
    """)
    (plan,) = plan_market_daily(data, coverage_start=START).collect()
    assert plan.plan_count == 2 and plan.observed_package_amount_vnd is None
    notices = notice_market_daily(data, coverage_start=START).collect()
    assert {r.bid_field for r in notices} == {"X", None}
    assert all(r.notice_count == r.date_only_count == 1 for r in notices)


def test_bidder_months_and_pending_denominator(spark):
    events = spark.sql("""
        SELECT 'r' release_id,date'2026-10-31' as_of,'p' package_key,* FROM VALUES
          ('a','1',date'2026-04-30','WON'),('a','2',date'2026-05-01','WON'),
          ('a','3',date'2026-05-01','LOST'),('a','4',date'2026-06-01','UNKNOWN'),
          ('b','5',date'2026-06-02','PENDING'),('b','6',date'2026-11-01','WON'),
          (NULL,'7',date'2026-06-01','WON')
          AS t(bidder_key,round_key,participation_date,award_match_state)
    """)
    monthly = bidder_activity_monthly(events, coverage_start=START)
    assert monthly.count() == 3
    totals = bidder_period_metrics(monthly).first()
    assert (totals.observed_bidders, totals.participations, totals.known_win_rate) == (2, 4, 0.5)
    assert totals.pending == totals.unknown == 1
    assert bidder_period_metrics(monthly.where("bidder_key='b'")).first().known_win_rate is None


def test_lifecycle_and_current_round(spark):
    rounds = spark.sql("""
        SELECT 'r' release_id,date'2026-10-31' as_of,id notice_business_key,id round_key,p package_key,
              'GEO_UNKNOWN' reporting_geography_key,d first_publication_date,cast(d as timestamp) first_published_at,
              cast(d as timestamp) latest_published_at,'HH' bid_field,'ACTIVE' notice_status_raw,
              timestamp'2026-11-01 12:00' close_at,
              CASE WHEN is_open THEN timestamp'2026-10-10 12:00' END actual_open_at,
              CASE WHEN done THEN date'2026-10-11' END award_publication_date,
              state lifecycle_state,IF(state='CANCELLED','CANCELLED','NO_CANCELLATION_OBSERVED') cancellation_state,
              IF(is_open,'OPENED','NOT_OBSERVED') opening_state,IF(done,'MATCHED','NOT_OBSERVED') result_link_state,
              done result_complete,done successful_round
        FROM VALUES ('a','p1',date'2026-04-01',true,true,'SUCCESS'),
                    ('b','p1',date'2026-10-01',false,false,'UNKNOWN'),
                    ('c','p2',date'2026-10-01',true,false,'CANCELLED'),
                    ('d','p3',date'2026-07-31',true,false,'OPENED'),
                    ('e','p4',date'2026-09-01',false,true,'RESULT_WITHOUT_OPEN'),
                    ('f','p5',date'2026-10-01',true,true,'SUCCESS'),
                    ('g','p5',date'2026-10-01',false,false,'UNKNOWN')
        AS t(id,p,d,is_open,done,state)
    """)
    assert notice_lifecycle_current(rounds).where("notice_state='ACCEPTING_BIDS'").count() == 0
    lifecycle = notice_lifecycle_current(rounds, accepting_statuses=("ACTIVE",))
    summary = lifecycle_metrics(lifecycle).first()
    assert summary.notices == 7 and summary.completed == summary.successful == 2
    assert summary.backlog == 3
    notices = {r.round_key: r for r in lifecycle.collect()}
    assert notices["a"].opened_successful and notices["a"].duration_days == 193
    assert notices["b"].backlog_type == "ACCEPTING"
    assert notices["c"].backlog_type is None
    assert notices["d"].backlog_bin == "3-5"
    assert not notices["e"].opened_complete and notices["e"].duration_days is None
    packages = spark.sql("""
        SELECT 'r' release_id,date'2026-10-31' as_of,id package_key,'GEO_UNKNOWN' package_geo
        FROM VALUES ('p1'),('p2'),('p3'),('p4'),('p5'),('p6') AS t(id)
    """)
    conservative = notice_lifecycle_current(rounds)
    assert lifecycle_metrics(conservative).first().backlog is None
    assert (
        package_metrics(package_status_current(packages, conservative)).first().accepting_packages
        is None
    )
    assert (
        package_metrics(package_status_current(packages, lifecycle)).first().accepting_packages == 1
    )
    states = {r.package_key: r for r in package_status_current(packages, lifecycle).collect()}
    assert len(states) == 6
    assert states["p1"].package_state == "ACCEPTING_BIDS" and not states["p1"].verified_current_open
    assert states["p2"].package_state == "CANCELLED" and not states["p2"].verified_current_open
    assert states["p3"].package_state == "OPENED_NO_RESULT" and states["p3"].verified_current_open
    assert (
        states["p4"].package_state == "RESULT_COMPLETE" and not states["p4"].verified_current_open
    )
    assert states["p5"].candidate_count == 2 and states["p5"].round_key is None
    assert states["p6"].candidate_count == 0 and states["p6"].package_state == "UNKNOWN"


def test_competition_zero_and_unknown(spark):
    data = spark.sql("""
        SELECT 'r' release_id,date'2026-10-31' as_of,true successful_round,timestamp'2026-05-01 11:00' actual_open_at,* FROM VALUES
        ('a',0,true),('b',1,true),('c',NULL,false),('d',1,false),(NULL,1,false)
        AS t(package_key,bidder_count,competition_eligible)
    """)
    assert {r.package_key: r.bidder_bin for r in competition_round(data).collect()} == {
        "a": "0",
        "b": "1",
        "c": None,
        "d": None,
    }
    totals = competition_metrics(competition_round(data)).first()
    assert totals.eligible_rounds == 2 and totals.mean_bidders == totals.single_bidder_rate == 0.5
    assert totals.three_plus_rate == 0
