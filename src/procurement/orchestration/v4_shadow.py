"""Manual shadow job. Deployment settings and writable directories belong to the operator."""

import os
import re
from pathlib import Path

from dagster import Config, job, op
from sqlalchemy import text
from sqlalchemy.engine import make_url

from procurement.common.sql import identifier
from procurement.gold.control.coverage import check_current
from procurement.gold.period_v4 import YTD
from procurement.silver.control.release import read_manifest


class ShadowConfig(Config):
    silver_release: str
    nso_release: str
    silver_namespace: str = "shadow_vneps"
    gold_namespace: str = "shadow_v4_ytd"


def execute(config: ShadowConfig) -> str:
    from procurement.gold.annual_v4 import run_v4_shadow
    from procurement.silver.runner import _create_pg_engine
    from procurement.spark.config import SparkSilverSettings
    from procurement.spark.spark_session import build_spark_session
    from procurement.storage.layers import LayerBuckets

    for ns in (config.silver_namespace, config.gold_namespace):
        if not identifier(ns).startswith("shadow_"):
            raise ValueError("Require shadow namespaces")
    if not all(
        re.fullmatch("[0-9a-f]{64}", key) for key in (config.silver_release, config.nso_release)
    ):
        raise ValueError("Require explicit Silver and NSO release IDs")
    cfg = SparkSilverSettings.from_environment(namespace=config.silver_namespace)
    db = make_url(cfg.app_database_url).database or ""
    if not db.endswith("_shadow") or cfg.s3_bucket != "bronze":
        raise ValueError("Use the shadow database and layered storage")
    root = Path(os.environ["V4_SHADOW_DIR"]).resolve(strict=True)
    engine = _create_pg_engine(cfg.app_database_url)
    try:
        with engine.begin() as conn:
            if not conn.scalar(
                text("SELECT pg_try_advisory_xact_lock(hashtext(:key))"),
                {"key": "v4/" + config.gold_namespace},
            ):
                raise RuntimeError("V4 publication already running")
            manifest = read_manifest(engine, config.silver_namespace, config.silver_release)
            check_current(conn, manifest)
            spark = build_spark_session(cfg, layers=LayerBuckets())
            try:
                dest = root / config.gold_namespace
                dest.mkdir(exist_ok=True)
                result = run_v4_shadow(
                    spark,
                    engine,
                    namespace=config.gold_namespace,
                    snapshots=manifest["snapshots"],
                    cache=dest / "cache",
                    nso_archive=root / "nso",
                    nso_release=config.nso_release,
                    end=YTD,
                    bundle=dest / f"{config.silver_release}-{config.nso_release}.zip",
                    silver_catalog="silver",
                    silver_namespace=config.silver_namespace,
                    gold_catalog="gold",
                    before_publish=lambda: check_current(conn, manifest, lock=True),
                )
                return result.run_id
            finally:
                spark.stop()
    finally:
        engine.dispose()


@op
def publish_v4_shadow(config: ShadowConfig) -> str:
    return execute(config)


@job
def gold_v4_shadow_job():
    publish_v4_shadow()
