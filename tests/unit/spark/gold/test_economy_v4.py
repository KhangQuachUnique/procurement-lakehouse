"""Annual attribution and paired-sample regression cases."""

import pytest

from procurement.gold.marts.economy import annual_awards, annual_economy, province_pairs
from tests.unit.spark.gold import test_phase3a_demand_notice_award as phase3a

spark = phase3a.spark


def test_national_includes_unallocated_and_repeated_packages_once(spark):
    awards = spark.sql("""
        SELECT 'r' release_id,date'2024-12-31' as_of,* FROM VALUES
          ('p1','r1',date'2024-01-01','GEO_HNI','AWARDED',10),
          ('p1','r2',date'2024-07-01','GEO_HNI','AWARDED',20),
          ('p2','r3',date'2024-07-01','GEO_MULTI_UNALLOCATED','AWARDED',30),
          (NULL,'r4',date'2024-07-01','GEO_UNKNOWN','AWARDED',40),
          ('p3','r5',date'2024-07-01','GEO_HNI','CANCELLED',NULL)
        AS t(package_key,result_id,award_publication_date,reporting_geography_key,award_state,award_amount_vnd)
    """)
    rows = {r.geography_key: r for r in annual_awards(awards).collect()}
    assert rows["VN"].award_vnd == 100 and rows["VN"].awarded_packages == 2
    assert rows["VN"].unlinked_scopes == 1
    assert rows["GEO_HNI"].award_vnd == 30 and rows["GEO_HNI"].awarded_packages == 1


def test_partial_year_and_mixed_release_are_rejected(spark):
    frame = spark.sql("""
        SELECT 'r' release_id,date'2024-12-31' as_of,2024 observation_year,'VN' geography_key
    """)
    awards = frame.selectExpr("*", "365 publication_days")
    prices = frame.selectExpr("*", "1 comparable_rounds")
    competition = frame.selectExpr("*", "1 known_rounds")
    country = spark.sql("SELECT 'n' release_id,2024 observation_year,'VN' geography_key")
    geo = spark.sql(
        "SELECT 'n' release_id,2024 observation_year,'GEO_HNI' geography_key,'v1' boundary_version"
    )

    def build(inputs, macro=geo):
        return annual_economy(
            inputs, prices, competition, country, macro, years=(2024,), boundary_version="v1"
        )

    with pytest.raises(ValueError, match="Incomplete"):
        build(awards)
    with pytest.raises(ValueError, match="one procurement"):
        build(awards.selectExpr("* EXCEPT(release_id)", "'r2' release_id"))
    with pytest.raises(ValueError, match="Duplicate"):
        build(awards, geo.unionByName(geo))


def test_pairs_use_same_boundary_and_suppress_constant_or_small_samples(spark):
    provinces = spark.sql("""
        SELECT 'r' release_id,'n' nso_release_id,date'2024-12-31' as_of,* FROM VALUES
           ('v1',2023,'a',1,10),('v1',2023,'b',2,20),('v1',2023,'c',3,30),('v1',2023,'d',99,NULL),
           ('v1',2024,'a',1,11),('v1',2024,'b',1,22),('v1',2024,'e',1,33),
           ('v2',2024,'c',3,33)
        AS t(boundary_version,observation_year,geography_key,award_vnd,grdp_growth_pct)
    """)
    stats, points = province_pairs(provinces, x="award_vnd", y="grdp_growth_pct")
    rows = {(r.observation_year, r.boundary_version): r for r in stats.collect()}
    assert rows[2023, "v1"].n == 3 and rows[2023, "v1"].pearson_r == pytest.approx(1)
    assert rows[2024, "v1"].pearson_r is None and rows[2024, "v2"].pearson_r is None
    tie = points.where("observation_year=2023 AND geography_key='b'").first()
    assert tie.high_x and tie.high_y
    lag, _ = province_pairs(provinces, x="award_vnd", y="grdp_growth_pct", lag=1)
    row = lag.where("observation_year=2023").first()
    assert row.n == 2 and row.pearson_r is None
    with pytest.raises(ValueError, match="Unsupported"):
        province_pairs(provinces, x="award_vnd", y="grdp_per_capita")


def test_growth_uses_rolling_weights_and_population_for_income(spark, monkeypatch):
    from decimal import Decimal

    from procurement.gold.core import economy
    from procurement.silver.nso.supplements import ANCHOR

    monkeypatch.setattr(economy, "VN34", {"52": ("Gia Lai", ("52", "64"))})
    data = [
        (ANCHOR, "52", 2020, 100),
        (ANCHOR, "64", 2020, 300),
        ("V03.10", "52", 2021, 200),
        ("V03.10", "64", 2021, 100),
        ("V03.10", "52", 2022, 110),
        ("V03.10", "64", 2022, 100),
        ("V02.01", "52", 2022, 3),
        ("V02.01", "64", 2022, 1),
        ("V03.12", "52", 2022, 80),
        ("V03.12", "64", 2022, 40),
        ("PL.V02.31", "52", 2022, 0),
    ]
    frame = spark.createDataFrame(data, ["dataset_code", "geo_code", "year", "amount"]).selectExpr(
        "*",
        "cast(amount as decimal(24,6)) value",
        "'r' release_id",
        "'UNMARKED' publication_status",
        "'PROVINCE' geo_level",
    )

    def build(df):
        return economy.provincial_estimates(df, first_year=2022, last_year=2022)

    row = build(frame).first()
    assert row.grdp_growth_pct == Decimal(4)
    assert row.grdp_per_capita_estimate == Decimal(70)
    assert row.unemployment_pct == 0
    with pytest.raises(ValueError, match="Missing"):
        build(frame.where("year<>2021"))
    with pytest.raises(ValueError, match="Duplicate"):
        build(frame.union(frame))
