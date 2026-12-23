from datetime import date

import pytest

from procurement.gold.star_tables import (
    METHODS,
    bidder_monthly,
    code_keys,
    drop_partial_base,
    lookup,
    plan_dates,
)
from procurement.spark.config import SparkSilverSettings, _detect_java_home
from procurement.spark.spark_session import build_spark_session


@pytest.fixture(scope="module")
def spark():
    cfg = SparkSilverSettings(
        app_database_url="postgresql://test:test@localhost/test",
        spark_master="local[2]",
        spark_driver_memory="1g",
        spark_shuffle_partitions=2,
        java_home=_detect_java_home(),
    )
    session = build_spark_session(cfg, local_unit_test=True)
    yield session
    session.stop()


def test_blank_codes_become_unknown_and_new_codes_keep_their_code(spark):
    frame = spark.createDataFrame(
        [("HH", "DTRR"), (" ", "DTRR"), (None, "CDT")], "bid_field string, bid_form string"
    )
    clean = code_keys(frame)
    assert sorted(r.sector_key for r in clean.collect()) == ["HH", "UNKNOWN", "UNKNOWN"]
    names = {
        r.method_key: r.method_name for r in lookup(spark, [clean], "method_key", METHODS).collect()
    }
    assert names == {k: METHODS[k] for k in ("DTRR", "CDT", "UNKNOWN")}
    sectors = lookup(spark, [clean], "sector_key", {"UNKNOWN": "Chưa xác định"}).collect()
    assert {r.sector_key: r.sector_name for r in sectors} == {
        "HH": "HH",
        "UNKNOWN": "Chưa xác định",
    }


def test_plan_date_requires_matching_plan_number_and_never_multiplies_notices(spark):
    notices = spark.createDataFrame(
        [("n1", "PKG:a"), ("n2", "PKG:b"), ("n3", None), ("n4", "PKG:c")],
        "notice string, package_key string",
    )
    day = date(2024, 1, 2)
    packages = spark.createDataFrame(
        [("a", "1", "P1", day), ("b", "1", "P9", day), ("c", " ", "P1", day)],
        "entity_id string, plan_id string, plan_no string, public_date date",
    )
    plans = spark.createDataFrame(
        [("1", "P1", day), ("", "P1", day)],
        "source_id string, plan_no string, public_date date",
    )
    rows = {
        r.notice: r.plan_publication_date for r in plan_dates(notices, packages, plans).collect()
    }
    assert rows == {"n1": day, "n2": None, "n3": None, "n4": None}


def test_bidder_activity_by_province_adds_up_to_the_country(spark):
    d = date(2024, 3, 9)
    events = spark.createDataFrame(
        [
            ("r", d, "b", "p1", "r1", d, "WON"),
            ("r", d, "b", "p2", "r2", d, "LOST"),
            ("r", d, "b", "p3", "r3", d, "PENDING"),
            ("r", d, "b", None, "r3", d, "WON"),
        ],
        "release_id string, as_of date, bidder_key string, package_key string, round_key string,"
        "participation_date date, award_match_state string",
    )
    places = spark.createDataFrame(
        [("r1", "HN"), ("r2", "HN"), ("r3", "HP")],
        "round_key string, reporting_geography_key string",
    )
    rows = bidder_monthly(
        {"vw_package_participation": events, "fact_selection_round": places}
    ).collect()
    got = {r.reporting_geography_key: (r.participations, r.wins, r.losses, r.pending) for r in rows}
    assert got == {"HN": (2, 1, 1, 0), "HP": (1, 0, 0, 1)}
    assert {r.activity_month for r in rows} == {date(2024, 3, 1)}
    assert all(len(r.bidder_key) == 64 for r in rows)


def test_growth_needs_a_complete_base_period(spark):
    rows = [
        (2023, date(2023, 9, 1), 9.0, 9.0),
        (2023, date(2023, 10, 1), 9.0, 9.0),
        (2024, date(2024, 1, 1), 9.0, 9.0),
    ]
    frame = spark.createDataFrame(
        rows, "observation_year int, period date, a_yoy double, a_ytd_yoy double"
    )
    monthly = {
        r.period: (r.a_yoy, r.a_ytd_yoy) for r in drop_partial_base(frame, "period").collect()
    }
    assert list(monthly.values()) == [(None, None), (9.0, None), (9.0, 9.0)]
    yearly = drop_partial_base(frame, "observation_year").collect()
    assert [r.a_yoy for r in yearly] == [None, None, 9.0]
