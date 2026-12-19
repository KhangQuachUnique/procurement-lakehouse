"""Rehearse manifest migration in a fresh PostgreSQL clone and three disposable buckets."""

import json
import os
from functools import reduce
from urllib.parse import urlparse

import s3fs
from sqlalchemy import text
from sqlalchemy.engine import make_url

from procurement.silver.bronze_reader import read_checked_bronze, validate_manifests
from procurement.silver.control.manifest import resolve_bronze_manifests
from procurement.silver.runner import _create_pg_engine
from procurement.spark.config import SparkSilverSettings
from procurement.spark.spark_session import build_spark_session
from procurement.storage.bronze_migration import copy_verified
from procurement.storage.layers import LayerBuckets
from procurement.storage.object_store import create_s3_filesystem
from tests.validation.gold_o01_shadow import trino_query
from tests.validation.storage_inventory import objects


def main():
    db, rest, s3, trino = [
        os.environ["O01_" + k] for k in ("DATABASE_URL", "ICEBERG_URI", "S3_ENDPOINT", "TRINO_URI")
    ]
    if make_url(db).database != "storage_shadow" or {
        urlparse(u).hostname for u in (db, rest, s3, trino)
    } != {"127.0.0.1"}:
        raise ValueError("Only disposable loopback storage is supported")
    layout = LayerBuckets()
    source = create_s3_filesystem()
    key = os.environ["O01_S3_ACCESS_KEY"]
    secret = os.environ["O01_S3_SECRET_KEY"]
    target = s3fs.S3FileSystem(key=key, secret=secret, endpoint_url=s3, use_listings_cache=False)
    assert set(target.ls("")) == {layout.bronze, layout.silver, layout.gold}
    engine = _create_pg_engine(db)
    cfg = SparkSilverSettings(
        app_database_url=db,
        iceberg_catalog_uri=rest,
        s3_endpoint=s3,
        s3_access_key=key,
        s3_secret_key=secret,
        spark_master="local[2]",
        spark_driver_memory="2g",
        spark_shuffle_partitions=2,
        spark_use_bundled_jars=True,
    )
    if os.getenv("BRONZE_SMOKE") == "1":
        from tests.validation.layered_silver import bronze_replay

        bronze_replay(engine, target, cfg)
        engine.dispose()
        return
    with engine.connect() as conn:
        files = conn.execute(
            text("""
            SELECT f.*,p.source_date,p.resource,p.current_commit_id=c.id AS active
            FROM bronze_meta.commit_files f JOIN bronze_meta.commits c ON c.id=f.commit_id
            JOIN bronze_meta.partitions p ON p.id=c.partition_id ORDER BY f.object_key
        """)
        ).all()
        empty = conn.execute(
            text("""
            SELECT p.resource,p.source_date,p.current_commit_id FROM bronze_meta.partitions p
            JOIN bronze_meta.commits c ON c.id=p.current_commit_id WHERE c.record_count=0 LIMIT 1
        """)
        ).one()
    if os.getenv("R58_K3S_HOST"):
        from tests.validation.k3s_v4_replay import rehearse

        try:
            rehearse(cfg, engine, layout, files, source, target, trino)
        finally:
            engine.dispose()
        return
    sample = {}
    for row in files:
        sample.setdefault((row.table_name, row.active), row.commit_id)
    selected = set(sample.values())
    batch = [r for r in files if r.commit_id in selected]
    assert batch and any(not r.active for r in batch)
    for row in batch:
        copy_verified(source, target, row, layout)
        assert not copy_verified(source, target, row, layout)

    def pointer(row):
        return resolve_bronze_manifests(engine, row.resource, row.source_date, row.source_date)[
            row.source_date
        ]

    old = {r.commit_id: pointer(r) for r in batch if r.active}
    assert pointer(empty).is_empty

    def remap(reverse=False):
        with engine.begin() as conn:
            for r in batch:
                a, b = (r.bucket, r.object_key), (layout.bronze, layout.bronze_key(r.object_key))
                if reverse:
                    a, b = b, a
                result = conn.execute(
                    text("""
                    UPDATE bronze_meta.commit_files SET bucket=:bucket,object_key=:key
                    WHERE commit_id=:id AND file_number=:num AND bucket=:prev AND object_key=:old
                    AND sha256=:sha AND size_bytes=:size
                """),
                    {
                        "id": r.commit_id,
                        "num": r.file_number,
                        "bucket": b[0],
                        "key": b[1],
                        "prev": a[0],
                        "old": a[1],
                        "sha": r.sha256,
                        "size": r.size_bytes,
                    },
                )
                assert result.rowcount == 1

    remap()
    for r in batch:
        if r.active:
            m = pointer(r)
            assert (
                m.commit_id == str(r.commit_id)
                and m.expected_records == old[r.commit_id].expected_records
            )
            assert all(f.bucket == layout.bronze for f in m.files)
    assert pointer(empty).is_empty
    print(
        "COPY_OK",
        json.dumps(
            {
                "files": len(batch),
                "commits": len(selected),
                "tables": len({r.table_name for r in batch}),
                "resources": len({r.resource for r in batch}),
                "history_files": sum(not r.active for r in batch),
                "bytes": sum(r.size_bytes for r in batch),
            }
        ),
        flush=True,
    )
    spark = build_spark_session(cfg, layers=layout)
    try:
        # Inspect the actual copied Parquet through the same manifest reader used by Silver.
        active = {r.commit_id: pointer(r) for r in batch if r.active}
        inventory = {}
        for manifest in active.values():
            tables = tuple({f.table_name for f in manifest.files})
            for table, files_for_table in validate_manifests((manifest,), tables).items():
                inventory.setdefault(table, {}).update(files_for_table)
        frames = read_checked_bronze(spark, inventory)
        frame = reduce(
            lambda a, b: a.unionByName(b), [f.select("source_date") for f in frames.values()]
        )
        total = sum(m.expected_records for m in active.values())
        assert frame.count() == total and total > 0
        print("CHECKED_OK", len(inventory), sum(map(len, inventory.values())), total, flush=True)
        spark.sql("CREATE NAMESPACE silver.vneps")
        spark.sql("CREATE NAMESPACE gold.mart")
        frame.select("source_date").writeTo("silver.vneps.sample").using("iceberg").create()
        spark.sql(
            "CREATE TABLE gold.mart.sample USING iceberg AS SELECT source_date,count(*) n FROM silver.vneps.sample GROUP BY source_date"
        )
        assert spark.sql("SELECT sum(n) FROM gold.mart.sample").collect()[0][0] == total
        assert trino_query(
            trino,
            "SELECT (SELECT count(*) FROM silver.vneps.sample), (SELECT sum(n) FROM gold.mart.sample)",
        ) == [[total] * 2]
        trino_query(
            trino,
            "CREATE TABLE gold.mart.trino_check AS SELECT count(*) AS n FROM silver.vneps.sample",
        )
        assert spark.sql("SELECT n FROM gold.mart.trino_check").collect()[0][0] == total
        for bucket, prefix in [(layout.silver, "vneps/sample"), (layout.gold, "mart/sample")]:
            paths = [k for k, _ in objects(target, bucket)]
            print("LOCATION", bucket, paths[:2], flush=True)
            assert any(k.startswith(prefix) and k.endswith(".parquet") for k in paths)
        print("SPARK_TRINO_OK", total)
        if os.getenv("REPLAY_SILVER") == "1":
            from tests.validation.layered_silver import nso_replay, replay

            nso_replay(spark, target)
            replay(spark, engine, cfg, active.values())
    finally:
        spark.stop()
        remap(reverse=True)
        assert all(pointer(r) == old[r.commit_id] for r in batch if r.active)
        with engine.connect() as conn:
            restored = conn.execute(
                text(
                    "SELECT commit_id, file_number,bucket,object_key,sha256 FROM bronze_meta.commit_files ORDER BY object_key"
                )
            ).all()
        assert restored == [
            (r.commit_id, r.file_number, r.bucket, r.object_key, r.sha256) for r in files
        ]
        print("ROLLBACK_OK")
    if os.getenv("REPLAY_SILVER") == "1":
        from tests.validation.layered_silver import bronze_replay

        bronze_replay(engine, target, cfg)
    engine.dispose()


if __name__ == "__main__":
    main()
