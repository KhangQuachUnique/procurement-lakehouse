"""Manual validation and packaging only. Never selected by the scheduled live job."""

import os
from pathlib import Path

from dagster import (
    AssetKey,
    AssetOut,
    AssetSelection,
    AssetSpec,
    DataVersion,
    Definitions,
    Nothing,
    Output,
    define_asset_job,
    in_process_executor,
    multi_asset,
)
from sqlalchemy import text

from procurement.bi import superset_dashboard as ui
from procurement.bi.market_explorer import build_files
from procurement.gold.annual_v4 import INPUTS, PLAN_INPUTS, RESULT_INPUTS
from procurement.gold.star_serving import BI, STAR, refresh
from procurement.orchestration.layered import NSO, SILVER, record, settings
from procurement.silver.runner import _create_pg_engine
from procurement.spark.spark_session import build_spark_session
from procurement.storage.layers import LayerBuckets

MARTS = ("v4_country_year", "v4_country_month", "v4_province_year", "v4_bidder_cohort")


def _inputs(names):
    return {SILVER[name] for name in names}


SOURCES = {
    "dim_geography": set(),
    "fact_procurement_plan": _inputs(PLAN_INPUTS),
    "fact_tender_notice": _inputs(INPUTS),
    "fact_bidder_activity": _inputs(INPUTS),
    "fact_award": _inputs(RESULT_INPUTS),
    "fact_economic_indicator": {NSO},
}
LOOKUPS = {
    "dim_date": set(),
    "dim_sector": {"fact_award", "fact_tender_notice"},
    "dim_procurement_method": {"fact_award", "fact_tender_notice"},
    "vw_bidder_cohort": {"fact_bidder_activity"},
}


def mart_deps(keys):
    return {
        "v4_country_year": {keys[k] for k in SOURCES if k != "fact_procurement_plan"} | {NSO},
        "v4_country_month": {
            keys[k] for k in SOURCES if k.startswith("fact_") and k != "fact_economic_indicator"
        },
        "v4_province_year": {
            keys[k]
            for k in (
                "fact_award",
                "fact_tender_notice",
                "fact_economic_indicator",
                "dim_geography",
            )
        }
        | {NSO},
        "v4_bidder_cohort": {keys["fact_bidder_activity"]},
    }


KEYS = {k: AssetKey([STAR, k]) for k in SOURCES | LOOKUPS}
external = [
    AssetSpec(KEYS[k], deps=[KEYS[n] for n in deps], group_name=STAR) for k, deps in LOOKUPS.items()
]
OUT = {n: AssetKey([BI, n]) for n in MARTS}
BUNDLE = AssetKey([BI, "superset_explorer"])
DEPS = mart_deps(KEYS)


def run():
    root = Path(os.environ["V4_RELEASE_DIR"]).resolve(strict=True)
    cfg = settings()
    engine = _create_pg_engine(cfg.app_database_url)
    try:
        with engine.begin() as conn:
            if not conn.scalar(text("SELECT pg_try_advisory_xact_lock(hashtext('layered/vneps'))")):
                raise RuntimeError("Another layered writer is active")
            spark = build_spark_session(cfg, layers=LayerBuckets())
            try:
                spark.sparkContext.setLogLevel("ERROR")
                refs, dependencies, result = refresh(spark, engine, root)
            finally:
                spark.stop()
            bundle = root / "bundles" / f"shadow-history-{result.run_id}.zip"
            tmp = bundle.with_suffix(".tmp")
            ui._write_bundle(tmp, build_files(result, namespace=BI))
            tmp.replace(bundle)
            record(
                root,
                BI,
                {
                    "release": result.run_id,
                    "pins": result.snapshots,
                    "inputs": refs,
                    "dependencies": dependencies,
                    "bundle": bundle.name,
                },
            )
            return refs, result, bundle
    finally:
        engine.dispose()


@multi_asset(
    outs={
        **{
            name: AssetOut(key=KEYS[name], dagster_type=Nothing, group_name=STAR)
            for name in SOURCES
        },
        **{name: AssetOut(key=k, dagster_type=Nothing, group_name=BI) for name, k in OUT.items()},
        "explorer": AssetOut(key=BUNDLE, dagster_type=str, group_name=BI),
    },
    deps=sorted(set.union(*SOURCES.values()), key=str),
    internal_asset_deps={**SOURCES, **DEPS, "explorer": set(OUT.values())},
)
def reconcile_star():
    """Đối soát dữ liệu hình sao với bản Gold ứng viên và đóng gói Superset riêng."""
    refs, result, bundle = run()
    for name in SOURCES:
        sid = str(refs[name])
        yield Output(
            None, output_name=name, metadata={"snapshot": sid}, data_version=DataVersion(sid)
        )
    for name in MARTS:
        sid = str(result.snapshots[f"{BI}.{name}"])
        yield Output(
            None, output_name=name, metadata={"snapshot": sid}, data_version=DataVersion(sid)
        )
    yield Output(
        result.run_id,
        output_name="explorer",
        metadata={"bundle": str(bundle)},
        data_version=DataVersion(result.run_id),
    )


star_job = define_asset_job(
    "verify_star_dashboard",
    selection=AssetSelection.assets(reconcile_star),
    executor_def=in_process_executor,
)


# Load this location explicitly for shadow validation only.
defs = Definitions(assets=[*external, reconcile_star], jobs=[star_job])
