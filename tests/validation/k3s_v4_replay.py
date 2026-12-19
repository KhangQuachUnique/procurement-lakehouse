"""R5.8. Only the disposable S3 credentials reach the standalone executor."""

import hashlib
import json
import os
from dataclasses import replace
from time import monotonic
from urllib.request import urlopen

from sqlalchemy import text

from procurement.gold.period_v4 import START, YTD
from procurement.silver.control import PlannedBatch, ReceiptStore, resolve_bronze_manifests
from procurement.silver.resources.registry import CONTRACTOR_RESULT_V2_SHADOW, SPARK_RESOURCES
from procurement.silver.runner import _create_pg_engine, _run_one_batch
from procurement.spark.config import SparkSilverSettings
from procurement.spark.spark_session import build_spark_session
from procurement.spark.table_contract import prepare_tables
from procurement.storage.bronze_migration import copy_verified
from tests.validation.gold_o01_shadow import trino_query


def stale_commits():
    cfg = SparkSilverSettings.from_environment(load_dotenv_file=True)
    source = _create_pg_engine(cfg.app_database_url)
    try:
        with source.begin() as conn:
            conn.execute(text("SET TRANSACTION READ ONLY"))
            return {
                str(v)
                for v in conn.scalars(
                    text("""
                SELECT p.current_commit_id FROM bronze_meta.partitions p
                JOIN bronze_meta.commits c ON c.id=p.current_commit_id
                LEFT JOIN silver_spark_meta.receipts r
                ON r.namespace='silver_spark' AND r.resource=p.resource AND r.source_date=p.source_date
                WHERE p.source='muasamcong' AND p.resource IN ('bid_opening','contractor_result')
                AND p.source_date BETWEEN :start AND :end AND c.record_count>0
                AND (r.input_commit_id IS DISTINCT FROM c.id::text OR r.status IS DISTINCT FROM 'PUBLISHED')
            """),
                    {"start": START, "end": YTD},
                )
            }
    finally:
        source.dispose()


def check_dagster_guards(engine):
    from tempfile import TemporaryDirectory
    from unittest.mock import patch

    from procurement.gold.control.coverage import SOURCES, check_current
    from procurement.orchestration.v4_shadow import ShadowConfig, execute

    cfg = ShadowConfig(silver_release="a" * 64, nso_release="b" * 64)
    with engine.begin() as conn, TemporaryDirectory() as root:
        rows = conn.execute(
            text("""
            SELECT resource,source_date,current_commit_id::text FROM bronze_meta.partitions
            WHERE source='muasamcong' AND source_date BETWEEN :start AND :end
        """),
            {"start": START, "end": YTD},
        ).all()
        names = {v: k for k, v in SOURCES.items()}
        commits = {f"{names[r]}/{d}": c for r, d, c in rows if r in names}
        check_current(conn, {"commits": commits}, lock=True)
        commits.pop(f"notice/{YTD}")
        try:
            check_current(conn, {"commits": commits})
        except ValueError as exc:
            assert "Missing or stale" in str(exc)
        else:
            raise AssertionError("Incomplete release accepted")
        conn.execute(
            text("SELECT pg_advisory_xact_lock(hashtext(:key))"),
            {"key": "v4/" + cfg.gold_namespace},
        )
        with patch.dict(
            os.environ,
            APP_DATABASE_URL=os.environ["O01_DATABASE_URL"],
            V4_SHADOW_DIR=root,
            OBJECT_STORAGE_BUCKET="bronze",
        ):
            try:
                execute(cfg)
            except RuntimeError as exc:
                assert "already running" in str(exc)
            else:
                raise AssertionError("Competing publisher accepted")
    print("DAGSTER_GUARDS_OK", len(commits) + 1, flush=True)


def rehearse(cfg, engine, layout, files, source, target, trino):
    from ipaddress import IPv4Address

    host = IPv4Address(os.environ["R58_K3S_HOST"])
    if not (host.is_private or str(host).startswith("100.")):
        raise ValueError("Require a private local Spark master")
    with urlopen(f"http://{host}:8080/json/", timeout=5) as response:
        state = json.load(response)
    # The disposable S3/REST ports are loopback only. Require a single host-network worker.
    workers = [w for w in state["workers"] if w["state"] == "ALIVE"]
    if state["activeapps"] or len(workers) != 1 or workers[0]["host"] != str(host):
        raise RuntimeError("Require idle same-host worker for loopback rehearsal")
    check_dagster_guards(engine)
    ids = stale_commits()
    selected = [r for r in files if r.active and str(r.commit_id) in ids]
    assert ids and {str(r.commit_id) for r in selected} == ids
    for row in selected:
        copy_verified(source, target, row, layout)
    print("K3S_COPY", len(ids), len(selected), sum(r.size_bytes for r in selected), flush=True)
    ns = "shadow_r58"
    cfg = cfg.model_copy(
        update={
            "spark_driver_host": str(host),
            "spark_driver_bind_address": str(host),
            "spark_master": f"spark://{host}:7077",
            "spark_executor_memory": "1408m",
            "spark_executor_cores": 2,
            "spark_app_name": "procurement-shadow-r58",
            "spark_shuffle_partitions": 8,
            "s3_bucket": "bronze",
            "iceberg_catalog_name": "silver",
            "iceberg_namespace": ns,
        }
    )
    receipts = ReceiptStore(engine)
    receipts.ensure_schema()
    spark = build_spark_session(cfg, layers=layout)
    try:
        assert spark.sparkContext.master == cfg.spark_master
        print("K3S_APPLICATION", spark.sparkContext.applicationId, flush=True)
        for spec in (CONTRACTOR_RESULT_V2_SHADOW, SPARK_RESOURCES["bid_opening"]):
            days = resolve_bronze_manifests(engine, spec.bronze_resource, START, YTD)
            scope = tuple(
                replace(
                    m,
                    files=tuple(
                        replace(f, bucket="bronze", object_key=layout.bronze_key(f.object_key))
                        for f in m.files
                    ),
                )
                for m in days.values()
                if m.commit_id in ids
            )
            if not scope:
                continue
            digest = hashlib.sha256(json.dumps([m.commit_id for m in scope]).encode()).hexdigest()
            batch = PlannedBatch(
                "r58_" + digest[:16], "stale", spec.name, spec.transform_version, scope
            )
            prepare_tables(spark, catalog="silver", namespace=ns, specs=spec.table_specs)
            t = monotonic()
            outcome = _run_one_batch(spark, settings=cfg, receipts=receipts, batch=batch)
            if outcome.status != "PUBLISHED":
                raise ValueError(outcome.error)
            assert outcome.raw_input_rows == batch.total_expected_records
            done = receipts.list_processed(ns, spec.name, START, YTD)
            assert {k: v.input_commit_id for k, v in done.items()} == {
                m.source_date: m.commit_id for m in scope
            }
            table = spec.primary_tables[0][0]
            pin = outcome.snapshots[table]
            count = trino_query(
                trino,
                f"SELECT count(*),count(distinct source_date) FROM silver.{ns}.{table} FOR VERSION AS OF {pin}",
            )[0]
            assert count[0] > 0 and count[1] == len(scope)
            print(
                "K3S_OK",
                spec.name,
                len(scope),
                outcome.raw_input_rows,
                count,
                round(monotonic() - t, 2),
                digest,
                flush=True,
            )
    finally:
        spark.stop()
