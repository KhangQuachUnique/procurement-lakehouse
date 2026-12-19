"""Finish the pinned migration on the isolated R5 services."""

import json
import os
from hashlib import sha256
from ipaddress import IPv4Address
from urllib.request import urlopen

from procurement.silver.control import PlannedBatch, ReceiptStore, resolve_bronze_manifests
from procurement.silver.control.receipts import SKIPPED_EMPTY, SilverReceipt
from procurement.silver.control.release import publish, read_pins
from procurement.silver.runner import _run_one_batch
from procurement.spark.spark_session import build_spark_session
from procurement.storage.layers import LayerBuckets
from tests.validation.r5_seed import CUTOFF, FIRST, SPECS


def cluster(cfg, host):
    with urlopen(f"http://{host}:8080/json/", timeout=5) as response:
        state = json.load(response)
    workers = [w for w in state["workers"] if w["state"] == "ALIVE"]
    if state["activeapps"] or len(workers) != 1 or workers[0]["host"] != host:
        raise RuntimeError("Require idle same-host worker for loopback rehearsal")
    os.environ["SPARK_LOCAL_IP"] = host
    os.environ["PYSPARK_SUBMIT_ARGS"] = (
        "--conf spark.cores.max=2 " + os.environ["PYSPARK_SUBMIT_ARGS"]
    )
    return cfg.model_copy(
        update={
            "spark_driver_host": host,
            "spark_driver_bind_address": host,
            "spark_master": f"spark://{host}:7077",
            "spark_executor_memory": "1408m",
            "spark_executor_cores": 2,
            "spark_shuffle_partitions": 8,
            "spark_driver_memory": "2g",
        }
    )


def classify(spec, m, old, done):
    if done:
        if done.input_commit_id != m.commit_id or done.transform_version != spec.transform_version:
            raise ValueError("Existing shadow receipt changed")
        return "done"
    if not old or old.input_commit_id != m.commit_id or old.status != "PUBLISHED":
        return "replay"
    expected = (
        "spark_contractor_result_v1" if spec.name == "contractor_result" else spec.transform_version
    )
    if old.transform_version != expected:
        raise ValueError("Unverified legacy transform")
    return "seed"


def refresh(cfg, engine, root, ns):
    seed = json.loads((root / "seed.json").read_text())
    if not (root / "bronze.json").exists() or set(seed) != {
        t for s in SPECS.values() for t in s.iceberg_ddls
    }:
        raise ValueError("Incomplete migration")
    receipts = ReceiptStore(engine)
    receipts.ensure_schema()
    cfg = cluster(cfg, str(IPv4Address(os.environ["R58_K3S_HOST"])))
    spark = build_spark_session(cfg, layers=LayerBuckets())
    spark.sparkContext.setLogLevel("ERROR")
    try:
        commits = {}
        for name, spec in SPECS.items():
            days = resolve_bronze_manifests(engine, spec.bronze_resource, FIRST, CUTOFF)
            if len(days) != (CUTOFF - FIRST).days + 1:
                raise ValueError(f"Incomplete scope {name}")
            old = receipts.list_processed("silver_spark", name, FIRST, CUTOFF)
            done = receipts.list_processed(ns, name, FIRST, CUTOFF)
            imported = []
            stale = []
            pins = {t: seed[t]["snapshot"] for t in spec.iceberg_ddls}
            for day, m in days.items():
                commits[f"{name}/{day}"] = m.commit_id
                action = classify(spec, m, old.get(day), done.get(day))
                if action == "replay":
                    stale.append(m)
                if action != "seed":
                    continue
                prev = old[day]
                metrics = {
                    "source_version": prev.transform_version,
                    "source_batch": prev.batch_id,
                    "source_pins": {t: seed[t]["source"] for t in pins},
                    "data_preserved": m.is_empty,
                }
                imported.append(
                    SilverReceipt(
                        name,
                        day,
                        ns,
                        m.commit_id,
                        spec.transform_version,
                        "r5_seed_" + prev.batch_id,
                        SKIPPED_EMPTY if m.is_empty else "PUBLISHED",
                        {} if m.is_empty else pins,
                        metrics,
                    )
                )
            if imported:
                receipts.upsert_many(imported)
            print(name, len(imported), len(stale))
            if stale:
                digest = sha256(json.dumps([m.commit_id for m in stale]).encode()).hexdigest()
                batch = PlannedBatch(
                    "r5_" + digest[:16], "stale", name, spec.transform_version, tuple(stale)
                )
                outcome = _run_one_batch(spark, settings=cfg, receipts=receipts, batch=batch)
                if (
                    outcome.status != "PUBLISHED"
                    or outcome.raw_input_rows != batch.total_expected_records
                ):
                    raise ValueError(outcome.error or outcome.status)
                print("REPLAY_OK", name, outcome.raw_input_rows)
        release = publish(spark, engine, ns, commits)
        pins = read_pins(engine, ns, release)
        (root / "silver.json").write_text(
            json.dumps({"release": release, "pins": pins, "days": len(commits)})
        )
        print("SILVER_OK", release)
    finally:
        spark.stop()


def gold(cfg, root):
    from procurement.orchestration.v4_shadow import gold_v4_shadow_job

    os.environ.update(
        APP_DATABASE_URL=cfg.app_database_url,
        OBJECT_STORAGE_BUCKET="bronze",
        OBJECT_STORAGE_ENDPOINT=cfg.s3_endpoint,
        OBJECT_STORAGE_ACCESS_KEY=cfg.s3_access_key,
        OBJECT_STORAGE_SECRET_KEY=cfg.s3_secret_key,
        ICEBERG_CATALOG_URI=cfg.iceberg_catalog_uri,
        SPARK_MASTER=cfg.spark_master,
        SPARK_DRIVER_MEMORY=cfg.spark_driver_memory,
        SPARK_SHUFFLE_PARTITIONS=str(cfg.spark_shuffle_partitions),
        SPARK_USE_BUNDLED_JARS="true",
        V4_SHADOW_DIR=str(root),
    )
    config = {
        f"{layer}_release": json.loads((root / f"{layer}.json").read_text())["release"]
        for layer in ("silver", "nso")
    }
    result = gold_v4_shadow_job.execute_in_process(
        run_config={"ops": {"publish_v4_shadow": {"config": config}}}
    )
    print("GOLD_OK", result.output_for_node("publish_v4_shadow"))
