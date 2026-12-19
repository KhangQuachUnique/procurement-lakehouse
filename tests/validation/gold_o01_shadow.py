"""Exercise Gold manifest publication with disposable REST, PostgreSQL and Trino."""

from __future__ import annotations

import json
import os
from collections import Counter
from contextlib import contextmanager
from datetime import date
from pathlib import Path
from unittest.mock import patch
from urllib.parse import urlparse
from urllib.request import Request, urlopen

from pyspark.sql import functions as F
from sqlalchemy import text
from sqlalchemy.engine import make_url
from sqlalchemy.exc import OperationalError

from procurement.bi.superset_dashboard import main as bundle_cli
from procurement.gold import runner
from procurement.gold.control.releases import GoldRelease, GoldReleaseStore, ReleaseConflict
from procurement.gold.control.watermarks import GoldWatermarkStore
from procurement.gold.source import SILVER_INPUT_TABLES
from procurement.silver.runner import _create_pg_engine
from procurement.spark.config import SparkSilverSettings
from procurement.spark.spark_session import build_spark_session
from tests.unit.spark.gold.test_phase3b_savings_duration_competition import (
    _register_full_silver_fixtures,
)

CORE = "shadow_o01_core"
MART = "shadow_o01_mart"
SILVER = "shadow_o01_silver"
CATALOG = "lake"


def trino_query(endpoint: str, sql: str) -> list[list[int]]:
    request = Request(
        f"{endpoint}/v1/statement", sql.encode(), {"X-Trino-User": "shadow_o01"}
    )
    rows = []
    while True:
        with urlopen(request, timeout=40) as response:
            result = json.load(response)
        if "error" in result:
            raise RuntimeError(f"Trino query failed: {result['error']['message']}")
        rows.extend(result.get("data", []))
        if "nextUri" not in result:
            return rows
        request = Request(result["nextUri"])


def award_totals(endpoint: str, release: GoldRelease) -> list[list[int]]:
    core = release.trino_relation(CATALOG, CORE, "fact_award")
    mart = release.trino_relation(CATALOG, MART, "fact_award_daily")
    return trino_query(endpoint, f"""
        SELECT (SELECT CAST(SUM(award_amount) AS BIGINT) FROM {core}),
               (SELECT CAST(SUM(award_amount_sum) AS BIGINT) FROM {mart})
    """)


class InjectedFailure(RuntimeError):
    pass


class LoseCommitAck:
    def __init__(self, engine):
        self.engine = engine

    @contextmanager
    def begin(self):
        with self.engine.begin() as conn:
            yield conn
        raise OperationalError("COMMIT", {}, RuntimeError("lost acknowledgement"))

    def connect(self):
        return self.engine.connect()


def main() -> None:
    database = os.environ["O01_DATABASE_URL"]
    rest = os.environ["O01_ICEBERG_URI"]
    s3 = os.environ["O01_S3_ENDPOINT"]
    trino = os.environ["O01_TRINO_URI"]
    if {make_url(database).host, *(urlparse(url).hostname for url in (rest, s3, trino))} != {"127.0.0.1"}:
        raise ValueError("Use disposable loopback endpoints for all O01 services")
    settings = SparkSilverSettings(
        app_database_url=database,
        iceberg_catalog_uri=rest,
        s3_endpoint=s3,
        s3_access_key=os.environ["O01_S3_ACCESS_KEY"],
        s3_secret_key=os.environ["O01_S3_SECRET_KEY"],
        spark_master="local[2]",
        spark_driver_memory="3g",
        spark_shuffle_partitions=4,
        spark_use_bundled_jars=True,
    )
    spark = build_spark_session(settings)
    engine = _create_pg_engine(database)
    releases = GoldReleaseStore(engine)
    try:
        _register_full_silver_fixtures(spark)
        spark.sql(f"CREATE NAMESPACE {CATALOG}.{SILVER}")
        for name in SILVER_INPUT_TABLES:
            spark.table(f"silver_{name}").writeTo(
                f"{CATALOG}.{SILVER}.{name}"
            ).using("iceberg").tableProperty("format-version", "2").create()
        run = {
            "event_start": date(2025, 1, 1), "event_end": date(2025, 12, 31),
            "observation_day": date(2025, 12, 31), "silver_namespace": SILVER,
            "core_namespace": CORE, "gold_namespace": MART,
            "spark": spark, "settings": settings, "publish_manifest": True,
        }
        first = runner.run_spark_gold_incremental(**run)
        old = releases.active(MART)
        assert old and old.run_id == first["run_id"] and len(old.snapshots) == 27 and old.fingerprint
        with patch.object(runner, "_prepare_gold_outputs", side_effect=InjectedFailure):
            assert runner.run_spark_gold_incremental(**run)["status"] == "NO_OP"
            for changed_run, changed_version in (
                ({**run, "observation_day": date(2026, 1, 1)}, runner._GOLD_MODEL_VERSION),
                (run, "alternate-test-model"),
            ):
                with patch.object(runner, "_GOLD_MODEL_VERSION", changed_version):
                    try:
                        runner.run_spark_gold_incremental(**changed_run)
                    except InjectedFailure:
                        pass
                    else:
                        raise AssertionError("The changed fingerprint must attempt a rebuild")
        assert releases.active(MART) == old
        old_amounts = [[2_750_000_000, 2_750_000_000]]
        assert award_totals(trino, old) == old_amounts
        print("First manifest has 27 snapshots and Trino reads the same award amount in both tiers", flush=True)

        bundle_dir = os.getenv("O01_BUNDLE_DIR")
        if bundle_dir:
            with patch.dict(os.environ, {"APP_DATABASE_URL": database}):
                assert bundle_cli([
                    "--output", str(Path(bundle_dir) / "old.zip"), "--gold-namespace", MART,
                    "--pin-active-release",
                ]) == 0

        lots = f"{CATALOG}.{SILVER}.award_lot"
        spark.table(lots).withColumn(
            "winning_price",
            F.when(F.col("award_lot_id") == "lot_1", F.lit(850_000_000))
            .otherwise(F.col("winning_price")).cast("decimal(38,6)"),
        ).writeTo(lots).overwrite(F.lit(True))
        stage = runner._stage_full_replace_wap

        def fail_after_first_mart(*args, table_dfs, **kwargs):
            stage(*args, table_dfs={"fact_award_daily": table_dfs["fact_award_daily"]}, **kwargs)
            visible = releases.active(MART)
            assert visible == old and award_totals(trino, visible) == old_amounts
            raise InjectedFailure("Mart stage interrupted after first table")

        with patch.object(runner, "_stage_full_replace_wap", fail_after_first_mart):
            try:
                runner.run_spark_gold_incremental(**run)
            except InjectedFailure:
                pass
            else:
                raise AssertionError("Expected the staged Mart failure")
        assert releases.active(MART) == old
        watermark = GoldWatermarkStore(engine).get_latest_published_watermarks(
            gold_namespace=MART, silver_namespace=SILVER
        )
        assert watermark and watermark["run_id"] == old.run_id
        print("Trino and watermark stayed on the first release after interrupted Mart staging", flush=True)

        publish = GoldReleaseStore.publish

        def publish_with_lost_ack(self, namespace, candidate, **kwargs):
            visible = releases.active(MART)
            assert visible == old and award_totals(trino, visible) == old_amounts
            lost_ack_store = GoldReleaseStore(LoseCommitAck(engine))
            publish(lost_ack_store, namespace, candidate, **kwargs)

        with patch.object(GoldReleaseStore, "publish", publish_with_lost_ack):
            second = runner.run_spark_gold_incremental(**run)
        new = releases.active(MART)
        assert new and new.run_id == second["run_id"] and new.fingerprint != old.fingerprint
        assert award_totals(trino, new) == [[2_650_000_000, 2_650_000_000]]
        assert award_totals(trino, old) == old_amounts
        print("Commit ACK loss resolved; fresh Trino reader sees new release and pinned reader sees old", flush=True)

        if bundle_dir:
            with patch.dict(os.environ, {"APP_DATABASE_URL": database}):
                assert bundle_cli([
                    "--output", str(Path(bundle_dir) / "new.zip"), "--gold-namespace", MART,
                    "--pin-active-release",
                ]) == 0

        assert runner.run_spark_gold_rebuild(**{
            **run, "core_namespace": "shadow_full_core", "gold_namespace": "shadow_full_mart",
            "publish_manifest": False,
        })["status"] == "PUBLISHED"
        for name, snapshot in new.snapshots.items():
            namespace, table = name.split(".")
            rebuilt = "shadow_full_core" if namespace == CORE else "shadow_full_mart"
            pinned = spark.read.format("iceberg").option(
                "snapshot-id", str(snapshot),
            ).load(f"{CATALOG}.{name}")
            fresh = spark.table(f"{CATALOG}.{rebuilt}.{table}")
            assert Counter(pinned.drop("release_id").collect()) == Counter(
                fresh.drop("release_id").collect()
            ), name
        print("Manifest incremental fallback and independent rebuild matched all 27 tables", flush=True)

        releases.rollback(spark, catalog=CATALOG, namespace=MART, target=old.run_id, expected=new)
        restored = releases.active(MART)
        assert restored and restored.run_id == old.run_id and restored.generation > new.generation
        assert award_totals(trino, restored) == old_amounts
        try:
            releases.rollback(spark, catalog=CATALOG, namespace=MART, target=new.run_id, expected=old)
        except ReleaseConflict:
            pass
        else:
            raise AssertionError("A stale generation must lose even after rollback to the same run ID")

        # Simulate two writers that both staged against the old pointer generation.
        with engine.begin() as conn:
            conn.execute(text("""
                INSERT INTO gold_spark_meta.runs
                    (run_id, gold_namespace, silver_namespace, mode, event_start,
                     event_end, observation_day, status)
                VALUES ('stale-writer', :mart, :silver, 'rebuild', CURRENT_DATE,
                        CURRENT_DATE, CURRENT_DATE, 'RUNNING')
            """), {"mart": MART, "silver": SILVER})
        try:
            releases.publish(
                MART, GoldRelease("stale-writer", new.snapshots), expected=old,
                table_counts={}, wall_s=0,
            )
        except ReleaseConflict:
            pass
        else:
            raise AssertionError("Stale writer must lose publication")
        with engine.connect() as conn:
            assert conn.execute(text("""
                SELECT status FROM gold_spark_meta.runs WHERE run_id = 'stale-writer'
            """)).scalar_one() == "RUNNING"
            assert conn.execute(text("""
                SELECT COUNT(*) FROM gold_spark_meta.release_manifests WHERE run_id = 'stale-writer'
            """)).scalar_one() == 0
        print("Rollback verified by Trino; stale publication left no manifest or PUBLISHED receipt", flush=True)
    finally:
        engine.dispose()
        spark.stop()


if __name__ == "__main__":
    main()
