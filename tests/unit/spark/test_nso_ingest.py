from __future__ import annotations

from decimal import Decimal

import pytest

from tests.unit.spark.r0 import test_r0_iceberg_regressions as r0
from tests.unit.spark.r0.test_r0_iceberg_regressions import CATALOG

spark = r0.spark
pytestmark = pytest.mark.integration


def test_nso_requires_shadow(tmp_path, spark):
    from procurement.silver.nso.release import create_release

    with pytest.raises(ValueError, match="shadow_ namespace"):
        create_release(spark, tmp_path / "missing", tmp_path, catalog=CATALOG, namespace="silver")


def test_nso_release_and_gold(tmp_path, spark):
    import os
    from dataclasses import replace
    from pathlib import Path
    from zipfile import ZipFile

    from procurement.gold.core.economy import (
        ProvinceMapping,
        economic_indicators,
        national_macro,
        provincial_macro,
    )
    from procurement.silver.nso.release import create_release

    if not (source := os.environ.get("NSO_DATASETS_ZIP")):
        pytest.skip("Set NSO_DATASETS_ZIP to the reviewed NSO bundle")
    scope = {"catalog": CATALOG, "namespace": "shadow_nso_release"}
    archive = tmp_path / "archive"
    first = create_release(spark, Path(source), archive, **scope)
    assert first["status"] == "PUBLISHED"
    assert create_release(spark, Path(source), archive, **scope) == {**first, "status": "NO_OP"}
    table = f"{CATALOG}.shadow_nso_release.nso_observation"
    assert spark.table(table).columns == [
        "dataset_code",
        "year",
        "geo_code",
        "geo_level",
        "indicator_code",
        "breakdown_code",
        "value",
        "unit_code",
        "price_basis",
        "base_year",
        "publication_status",
    ]
    empty = tmp_path / "empty.zip"
    with ZipFile(empty, "w"):
        pass
    with pytest.raises(ValueError, match="exactly one"):
        create_release(spark, empty, archive, **scope)
    assert (
        spark.sql(f"SELECT snapshot_id FROM {table}.refs WHERE name='main'").first()[0]
        == first["snapshot"]
    )
    assert spark.table(table).count() == 2328
    grdp = spark.table(table).where("dataset_code = 'V03.10'")
    assert grdp.select("geo_code", "year").distinct().count() == 552
    assert grdp.where("geo_level = 'PROVINCE'").count() == 504
    assert grdp.where("geo_level = 'REGION'").count() == 48
    hanoi = grdp.where("geo_code = '01' AND year = 2024").first()
    assert hanoi.publication_status == "PROVISIONAL"
    assert hanoi.value - 100 == Decimal("6.54")
    assert grdp.where("year = 2025 AND publication_status = 'ESTIMATE'").count() == 69

    per_capita = spark.table(table).where("dataset_code = 'V03.12'")
    assert per_capita.where("unit_code = 'UNKNOWN' AND price_basis = 'UNKNOWN'").count() == 552
    labour = spark.table(table).where("dataset_code = 'V02.63'")
    assert labour.where("geo_level = 'COUNTRY'").count() == 8
    national = labour.where("geo_code = 'VN' AND year = 2025").first()
    assert national.value == Decimal("2.21") and national.publication_status == "PROVISIONAL"
    assert labour.where("geo_code = 'NSO_HUE'").count() == 8

    assert len(list((archive / "raw").glob("*.xlsx"))) == 6
    facts = economic_indicators(spark, archive, str(first["release"]))
    assert facts.count() == 2328
    assert facts.where("value IS NULL").count() == 84
    assert facts.where("dataset_code = 'V03.12' AND canonical_value IS NOT NULL").count() == 0
    national = national_macro(facts)
    assert national.count() == 20
    assert national.where("observation_year = 2006").count() == 0
    assert national.where("observation_year = 2024").first().icor == Decimal("5.79")
    row = national.where("observation_year = 2025").first()
    assert row.budget_total_billion_vnd == 3312560
    assert row.development_expenditure_billion_vnd == 1039053
    assert row.public_investment_billion_vnd == 850687
    assert row.soe_other_billion_vnd == 382891
    assert row.budget_total_billion_vnd_status == "ESTIMATE"
    assert row.public_investment_billion_vnd_status == "PROVISIONAL"
    assert row.icor == Decimal("5.15")

    hanoi = ProvinceMapping("V03.10", "01", "GEO_HNI", "fixture", 2024, 2024, "fixture")
    with pytest.raises(ValueError, match="Ambiguous"):
        provincial_macro(facts, [hanoi, hanoi])
    with pytest.raises(ValueError, match="crosswalk"):
        provincial_macro(facts, [])
    province = provincial_macro(facts, [hanoi, replace(hanoi, dataset="V02.63")]).collect()
    assert len(province) == 1
    assert province[0].grdp_growth_pct == Decimal("6.54")
    assert province[0].unemployment_pct == Decimal("1.77")

    # Change a single workbook while retaining the original release.
    import io

    revised = tmp_path / "revision.zip"
    with ZipFile(source) as bundle, ZipFile(revised, "w") as out:
        for name in bundle.namelist():
            data = bundle.read(name)
            if name == "V04.02.xlsx":
                buf = io.BytesIO()
                with ZipFile(io.BytesIO(data)) as book, ZipFile(buf, "w") as edited:
                    for member in book.namelist():
                        content = book.read(member)
                        if member.startswith("xl/worksheets/"):
                            content = content.replace(b">5.15<", b">5.25<")
                        edited.writestr(member, content)
                data = buf.getvalue()
            out.writestr(name, data)
    second = create_release(spark, revised, archive, **scope)
    assert second["snapshot"] != first["snapshot"]
    assert spark.table(table).count() == 2328
    for version, icor in [(second, "5.25"), (first, "5.15")]:
        selected = economic_indicators(spark, archive, str(version["release"]))
        assert national_macro(selected).where("observation_year = 2025").first().icor == Decimal(
            icor
        )
    manifest = archive / "releases" / f"{second['release']}.json"
    manifest.write_bytes(b"corrupt")
    with pytest.raises(ValueError, match="manifest checksum"):
        economic_indicators(spark, archive, str(second["release"]))
    from hashlib import sha256

    with ZipFile(source) as bundle:
        digest = sha256(bundle.read("V03.16.xlsx")).hexdigest()
    (archive / "raw" / f"{digest}.xlsx").write_bytes(b"corrupt")
    with pytest.raises(ValueError, match="checksum"):
        economic_indicators(spark, archive, str(first["release"]))


def test_shadow_snapshot_overwrite_and_retry_without_external_zip(tmp_path, spark, monkeypatch):
    from procurement.silver.nso import ingest
    from procurement.silver.nso.parser import parse_v0402
    from tests.unit.silver.test_nso import workbook_fixture

    scope = {"catalog": CATALOG, "namespace": "shadow_nso_fixture"}
    table = f"{CATALOG}.shadow_nso_fixture.nso_observation"
    monkeypatch.setattr(ingest, "_COUNTS", {"V04.02": (4, 2)})
    rows = parse_v0402(workbook_fixture())
    first, status = ingest.refresh_snapshot(spark, rows, "a", **scope)
    assert status == "PUBLISHED"
    assert ingest.refresh_snapshot(spark, rows, "a", **scope) == (first, "NO_OP")
    for invalid in [[], rows[:2]]:
        with pytest.raises(ValueError, match="Refusing"):
            ingest.refresh_snapshot(spark, invalid, "b", **scope)
    assert ingest.refresh_snapshot(spark, rows, "a", **scope) == (first, "NO_OP")
    revised = parse_v0402(workbook_fixture(amount="39.25"))
    with pytest.raises(ValueError, match="differs"):
        ingest.refresh_snapshot(spark, revised, "a", **scope)
    second, status = ingest.refresh_snapshot(spark, revised, "b", **scope)
    assert second != first and status == "PUBLISHED"
    ingest.check_snapshot(spark.table(table), revised)
    ingest.check_snapshot(spark.read.option("snapshot-id", str(first)).table(table), rows)
