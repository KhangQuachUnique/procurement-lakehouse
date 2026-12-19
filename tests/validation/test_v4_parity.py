"""R5.1. Real R5 reductions held fixed, plan revisions controlled on temporary Iceberg."""

import json
import os
from collections import Counter
from datetime import date
from pathlib import Path

import pytest
from pyspark.sql import functions as F

from procurement.gold import annual_v4 as annual
from procurement.gold.core.economy import economic_indicators
from procurement.gold.marts.serving_v4 import MONTHLY, _checked_rows
from procurement.silver.nso.release import create_release
from tests.unit.spark.r0 import test_r0_iceberg_regressions as r0

spark = r0.spark
pytestmark = pytest.mark.integration
YEARS = (2023, 2024, 2025)
CAT = r0.CATALOG
NS = f"{CAT}.silver_spark"


def test_plan_change_matches_independent_rebuild(spark, tmp_path, monkeypatch):
    if not os.getenv("ANNUAL_INPUTS"):
        pytest.skip("Set ANNUAL_INPUTS to the four R5 reduction groups")
    root = Path(os.environ["ANNUAL_INPUTS"])
    baseline = json.loads(Path("docs/refactor/runtime/r5_complete.json").read_text())
    archive = tmp_path / "archive"
    manifest = create_release(
        spark,
        Path(os.environ["NSO_DATASETS_ZIP"]),
        archive,
        catalog=CAT,
        namespace="shadow_r51",
        anchor=Path(os.environ["NSO_ANCHOR_CSV"]),
    )
    facts = economic_indicators(spark, archive, str(manifest["release"])).localCheckpoint(
        eager=True
    )
    assert spark.conf.get(f"spark.sql.catalog.{CAT}.type") == "hadoop"
    spark.sql(f"CREATE NAMESPACE {NS}")
    # One plan per month plus two extra plans in December. Move one to January
    # and withdraw the other. The linked packages must not contribute twice.
    plans = spark.sql("""
    SELECT CAST(id AS STRING) revision_id, CAST(id AS STRING) entity_id,
           CAST(id AS STRING) source_id, CAST(id AS STRING) plan_no,
           add_months(date'2023-01-01', IF(id<36,cast(id as int),23)) public_date,
           timestamp'2025-01-01' ingested_at, 'p' project_id,'i' investor_name,
           't' plan_type,'s' status_raw,1000 total_investment,'VND' currency,1 bid_pack
    FROM range(38)
    """)
    packages = plans.selectExpr(
        "revision_id",
        "entity_id",
        "source_id plan_id",
        "plan_no",
        "public_date",
        "ingested_at",
        "currency",
        "1000+cast(entity_id as int) bid_price",
    )
    refs = baseline["silver_snapshots"].copy()

    def pin(name):
        refs[name] = spark.sql(
            f"SELECT snapshot_id FROM {NS}.{name}.refs WHERE name='main'"
        ).first()[0]

    for name, frame in zip(
        annual.PLAN_INPUTS,
        (plans, packages, plans.selectExpr("revision_id", "'HNI' province_code")),
        strict=True,
    ):
        frame.writeTo(f"{NS}.{name}").using("iceberg").create()
        pin(name)
    real_rounds = annual.run_rounds
    calls = []

    def stage(session, catalog, pins, target, boundary, release, end, mode, *args):
        calls.append(mode)
        if mode == "plans":
            return real_rounds(session, catalog, pins, target, boundary, release, end, mode)
        for name in annual.OUTPUTS[mode]:
            data = session.read.parquet((root / name).as_uri())
            assert [tuple(r) for r in data.select("as_of", "release_id").distinct().collect()] == [
                (end, "r4-annual-r0-2025-vn34-notice-v1")
            ]
            data.withColumn("release_id", F.lit(release)).write.parquet((target / name).as_uri())

    monkeypatch.setattr(annual, "run_rounds", stage)
    monkeypatch.setattr(annual, "run_awards", stage)

    def compute(cache, expected):
        calls.clear()
        inputs = annual.reduce_annual(spark, tmp_path / cache, refs, catalog=CAT)
        assert calls == expected
        frames = annual.build_annual_frames(inputs, facts, YEARS)
        return _checked_rows(frames, YEARS)

    before = compute("inc", list(annual.OUTPUTS))
    print("A_OK", flush=True)
    revised = plans.where("entity_id <> '37'").withColumn(
        "public_date",
        F.when(F.col("entity_id") == "36", F.lit(date(2025, 1, 1))).otherwise(F.col("public_date")),
    )
    revised.writeTo(f"{NS}.plan_revision").overwrite(F.lit(True))
    pin("plan_revision")
    incremental = compute("inc", ["plans"])
    print("B_INCREMENTAL_OK", flush=True)
    full = compute("full", list(annual.OUTPUTS))
    for name, batch in full.items():
        assert batch[0].__fields__ == incremental[name][0].__fields__
        assert Counter(batch) == Counter(incremental[name]), name

    def amounts(rows):
        return {r.period: (r.plans, r.planned_vnd) for r in rows[MONTHLY]}

    a, b = amounts(before), amounts(full)
    delta = {str(k): [b[k][0] - v[0], int(b[k][1] - v[1])] for k, v in a.items() if b[k] != v}
    assert delta == {"2024-12-01": [-2, -2073], "2025-01-01": [1, 1036]}
    calls.clear()
    annual.reduce_annual(spark, tmp_path / "inc", refs, catalog=CAT)
    assert not calls
    print(
        "PARITY_OK",
        json.dumps(
            {"counts": {k: len(v) for k, v in full.items()}, "delta": delta, "retry_stages": calls}
        ),
        flush=True,
    )
