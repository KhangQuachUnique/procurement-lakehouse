"""Annual R0 with the baseline or extended NSO release. Only the isolated test Iceberg catalog is writable."""

import json
import os
from decimal import Decimal
from itertools import product
from pathlib import Path
from statistics import correlation, median

import pytest
from pyspark.sql import functions as F

from procurement.gold.core.economy import (
    economic_indicators,
    national_macro,
    provincial_estimates,
    workbook_provinces,
)
from procurement.gold.marts.economy import annual_economy, province_means, province_pairs
from procurement.silver.nso.release import create_release
from tests.unit.spark.r0 import test_r0_iceberg_regressions as r0

spark = r0.spark
pytestmark = pytest.mark.integration
BOUNDARY = os.environ.get("ANNUAL_BOUNDARY", "VN_63")


def test_annual_r0(spark, tmp_path):
    if not (root := os.environ.get("ANNUAL_INPUTS")) or not (
        bundle := os.environ.get("NSO_DATASETS_ZIP")
    ):
        pytest.skip("Set ANNUAL_INPUTS and NSO_DATASETS_ZIP")
    anchor = os.environ.get("NSO_ANCHOR_CSV")
    extended = bool(anchor) and BOUNDARY == "VN_34"
    years = (2023, 2024, 2025) if extended else (2023, 2024)
    archive = tmp_path / "archive"
    manifest = create_release(
        spark,
        Path(bundle),
        archive,
        catalog=r0.CATALOG,
        namespace="shadow_annual",
        anchor=Path(anchor) if extended and anchor else None,
    )
    if extended:
        retry = create_release(
            spark,
            Path(bundle),
            archive,
            catalog=r0.CATALOG,
            namespace="shadow_annual",
            anchor=Path(str(anchor)),
        )
        assert retry["status"] == "NO_OP" and retry["release"] == manifest["release"]
        with pytest.raises(ValueError, match="scope changed"):
            create_release(
                spark, Path(bundle), archive, catalog=r0.CATALOG, namespace="shadow_annual"
            )
    facts = economic_indicators(spark, archive, str(manifest["release"])).localCheckpoint(
        eager=True
    )
    modern = BOUNDARY == "VN_34"
    geography_count = 34 if modern else 63
    direct_count = 11 if modern and not extended else geography_count
    national = national_macro(facts).localCheckpoint(eager=True)
    provinces = (
        provincial_estimates(facts, first_year=2023, last_year=2025)
        if extended
        else workbook_provinces(facts, first_year=2023, last_year=2024, boundary_version=BOUNDARY)
    ).localCheckpoint(eager=True)
    awards, prices, competition = [
        spark.read.parquet((Path(root) / name).as_uri())
        for name in ("awards", "prices", "competition")
    ]
    country, geo = annual_economy(
        awards,
        prices,
        competition,
        national,
        provinces,
        years=years,
        boundary_version=BOUNDARY,
    )
    geo = geo.localCheckpoint(eager=True)
    assert (
        geo.count()
        == geo.select("observation_year", "geography_key").distinct().count()
        == len(years) * geography_count
    )
    expected = {
        2023: (359282, 621239, Decimal("571150356162513.012200")),
        2024: (521066, 840499, Decimal("645307272034998.860500")),
    }
    if extended:
        expected[2025] = (541683, 938157, Decimal("823310531102962.586100"))
    report = {}
    for row in country.collect():
        y = row.observation_year
        assert (row.results, row.priced_scopes, row.award_vnd) == expected[y]
        assert row.publication_days == (366 if y == 2024 else 365)
        assert row.baseline_vnd > 0 and row.known_rounds > 0
        assert float(row.difference_rate) == pytest.approx(
            float((row.baseline_vnd - row.matched_award_vnd) / row.baseline_vnd), abs=1e-6
        )
        regions = geo.where(F.col("observation_year") == y)
        stats = regions.agg(
            F.count("grdp_growth_pct").alias("growth_n"),
            F.count("unemployment_pct").alias("labour_n"),
            F.avg("grdp_growth_pct").alias("growth_mean_pct"),
            F.avg("unemployment_pct").alias("labour_mean_pct"),
            F.sum("award_vnd").alias("attributed_vnd"),
            F.count("mean_bidders").alias("competition_n"),
            F.count("difference_rate").alias("comparison_n"),
        ).first()
        means = province_means(regions).first()
        assert means is not None and stats is not None
        if extended:
            assert means.per_capita_n == 34 and means.per_capita_mean_estimate > 0
        assert means.provinces == geography_count
        assert stats.growth_n == means.growth_n == direct_count
        assert stats.labour_n == means.labour_n == direct_count
        assert stats.growth_mean_pct == means.growth_mean_pct
        assert stats.labour_mean_pct == means.labour_mean_pct
        unallocated = (
            awards.where(
                (F.col("observation_year") == y)
                & F.col("geography_key").isin("GEO_UNKNOWN", "GEO_MULTI_UNALLOCATED")
            )
            .agg(F.sum("award_vnd"))
            .first()[0]
        )
        assert stats.attributed_vnd + unallocated == row.award_vnd
        report[y] = {**row.asDict(), **stats.asDict(), "unallocated_vnd": unallocated}
    assert set(report) == set(expected)
    print("ANNUAL", json.dumps(report, default=str))
    rows = {(r.observation_year, r.geography_key): r for r in geo.collect()}
    assert rows[2024, "GEO_VN34_01" if modern else "GEO_HNI"].grdp_growth_pct == Decimal("6.54")
    assert rows[2024, "GEO_VN34_46" if modern else "GEO_TTH"].unemployment_pct is not None
    if extended:
        assert abs(rows[2024, "GEO_VN34_52"].grdp_growth_pct - Decimal("5.29494")) < Decimal(
            "0.00001"
        )
        assert abs(
            rows[2024, "GEO_VN34_52"].grdp_per_capita_estimate - Decimal("75.62693")
        ) < Decimal("0.00001")
        assert rows[2024, "GEO_VN34_52"].unemployment_pct == Decimal("1.28")
        for row in rows.values():
            assert row.anchor_year == 2020 and row.grdp_per_capita_estimate > 0
            assert row.growth_method == ("DIRECT" if row.predecessor_count == 1 else "ESTIMATED")
            assert row.unemployment_method == "DIRECT" and row.per_capita_price_basis == "UNKNOWN"
        _check_shadow_serving(spark, geo)
        print("PROVINCES", json.dumps([row.asDict() for row in rows.values()], default=str))
    elif modern:
        for row in rows.values():
            assert (row.grdp_growth_pct is None) == (row.predecessor_count > 1)
            assert (row.unemployment_pct is None) == (row.predecessor_count > 1)
    procurement = (
        "award_vnd",
        "awarded_packages",
        "difference_rate",
        "mean_bidders",
        "single_bidder_rate",
    )
    measures = ["grdp_growth_pct", "unemployment_pct"]
    if extended:
        measures.append("grdp_per_capita_estimate")
    for x_name, y_name, lag in product(procurement, measures, (0, 1)):
        stats, points = province_pairs(geo, x=x_name, y=y_name, lag=lag)
        checked = stats.collect()
        assert len(checked) == len(years)
        print("PAIR", json.dumps([r.asDict() for r in checked], default=str))
        for s in checked:
            year = s.observation_year
            sample = [
                (float(r[x_name]), float(rows[y + lag, k][y_name]))
                for (y, k), r in rows.items()
                if y == year
                and (y + lag, k) in rows
                and rows[y + lag, k][y_name] is not None
                and r[x_name] is not None
            ]
            assert s.n == len(sample)
            if not sample:
                assert s.pearson_r is None
                continue
            x, y = zip(*sample, strict=True)
            assert s.pearson_r == pytest.approx(correlation(x, y))
            assert s.median_x == pytest.approx(median(x)) and s.median_y == pytest.approx(median(y))
        assert points.where("high_x IS NULL OR high_y IS NULL").count() == 0


def _check_shadow_serving(spark, geo):
    """Replay a year append and select the earlier pinned Iceberg snapshot for rollback."""
    table = f"{r0.CATALOG}.shadow_annual.e02"
    before = geo.where("observation_year < 2025")
    after = geo.where("observation_year = 2025")
    before.writeTo(table).using("iceberg").partitionedBy("observation_year").create()

    def head():
        return spark.sql(f"SELECT snapshot_id FROM {table}.refs WHERE name='main'").collect()[0][0]

    def pinned(snapshot):
        return spark.read.option("snapshot-id", str(snapshot)).table(table)

    def values(frame):
        return frame.select(*geo.columns).orderBy("observation_year", "geography_key").collect()

    previous = head()
    after.writeTo(table).overwritePartitions()
    current = head()
    assert previous != current
    assert values(pinned(current)) == values(geo)
    # A repeated year refresh must not duplicate any observations.
    after.writeTo(table).overwritePartitions()
    assert values(pinned(head())) == values(geo)
    assert values(pinned(previous)) == values(before)
    print(
        "SERVING",
        json.dumps(
            {"previous": previous, "current": current, "retry": head(), "rollback_rows": 68}
        ),
    )
