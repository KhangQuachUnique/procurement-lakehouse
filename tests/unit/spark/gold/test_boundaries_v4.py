"""One-way reporting projection, including revisions with mixed legacy/current locations."""

import pytest

from procurement.common.boundaries import TARGET_BY_GSO, VN34
from procurement.gold.core.geography import (
    VIETNAM_63_PROVINCES,
    register_reporting_geography,
    reporting_location_sql,
)
from tests.unit.spark.gold import test_phase3a_demand_notice_award as phase3a

spark = phase3a.spark


def test_boundary_partition():
    assert len(VN34) == 34
    assert sum(len(members) == 1 for _, members in VN34.values()) == 11
    assert sum(len(members) for _, members in VN34.values()) == 63
    assert set(TARGET_BY_GSO) == {p.gso_code for p in VIETNAM_63_PROVINCES}
    assert all(TARGET_BY_GSO[code] == code for code in VN34)


def test_mixed_codes_and_multilocation(spark):
    spark.sql("""
        SELECT * FROM VALUES ('hcm','711'),('hcm','717'),('hcm','79'),('hcm','701'),
          ('tay','801'),('tay','80'),('tay','72'),('tay','709'),
          ('dt','82'),('dt','87'),('bn','24'),('bn','223'),('hue','411'),('hue','46'),
          ('multi','101'),('multi','79'),('national','824'),('missing','01'),('missing','999'),
          ('bad','INVALID'),('foreign','825'),('absent',NULL)
        AS t(revision_id, province_code)
    """).createOrReplaceTempView("vn34_test_locations")
    register_reporting_geography(spark, "VN_34")
    view = spark.sql(reporting_location_sql("vn34_test_locations"))
    assert {row.revision_id: row.geo for row in view.collect()} == {
        "hcm": "GEO_VN34_79",
        "tay": "GEO_VN34_80",
        "dt": "GEO_VN34_82",
        "bn": "GEO_VN34_24",
        "hue": "GEO_VN34_46",
        "multi": "GEO_MULTI_UNALLOCATED",
        "national": "GEO_MULTI_UNALLOCATED",
        "missing": "GEO_UNKNOWN",
        "bad": "GEO_UNKNOWN",
        "foreign": "GEO_UNKNOWN",
        "absent": "GEO_UNKNOWN",
    }
    labels = spark.table("_v4_reporting_geography").collect()
    assert len(labels) == len({r.geography_key for r in labels}) == 36
    assert {r.province_code: r.province_name for r in labels if r.province_code}["80"] == "Tây Ninh"
    register_reporting_geography(spark, "VN_63")
    assert (
        spark.sql(reporting_location_sql("vn34_test_locations"))
        .where("revision_id='hcm'")
        .first()
        .geo
        == "GEO_MULTI_UNALLOCATED"
    )
    with pytest.raises(ValueError, match="Unsupported"):
        register_reporting_geography(spark, "unknown")


@pytest.mark.parametrize(("source", "target"), [("80", "80"), ("46", "46"), ("01", "04")])
def test_nso_direct_mapping_rejects_merged_or_incompatible_sources(source, target):
    from procurement.gold.core.economy import ProvinceMapping, provincial_macro

    mapping = ProvinceMapping("V02.63", source, "GEO_VN34_" + target, "VN_34", 2023, 2024, "test")
    with pytest.raises(ValueError, match="Only unchanged"):
        provincial_macro(None, [mapping])
