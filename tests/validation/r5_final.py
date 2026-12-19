"""Persistent R5 rehearsal. Fixed private endpoints, no writes to legacy services."""

import json
import sys
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import s3fs
from dotenv import dotenv_values
from sqlalchemy import text

from procurement.silver.runner import _create_pg_engine
from procurement.spark.config import SparkSilverSettings
from procurement.storage.bronze_migration import copy_verified
from procurement.storage.layers import LayerBuckets
from procurement.storage.object_store import create_s3_filesystem

ROOT = Path("data/r5-final").resolve()
NS = "shadow_vneps"
layout = LayerBuckets()


def settings():
    keys = dotenv_values(ROOT / "keys.env")
    return SparkSilverSettings(
        app_database_url=f"postgresql://postgres:{keys['R5_DB_KEY']}@127.0.0.1:35432/r5_shadow",
        iceberg_catalog_name="silver",
        iceberg_namespace=NS,
        iceberg_catalog_uri="http://127.0.0.1:38181",
        s3_bucket="bronze",
        s3_endpoint="http://127.0.0.1:38333",
        s3_access_key="r5shadow",
        s3_secret_key=str(keys["R5_STORAGE_KEY"]),
        spark_master="local[2]",
        spark_driver_memory="3g",
        spark_shuffle_partitions=48,
        spark_use_bundled_jars=True,
    )


def migrate(cfg, engine):
    source = create_s3_filesystem()
    target = s3fs.S3FileSystem(
        key=cfg.s3_access_key,
        secret=cfg.s3_secret_key,
        endpoint_url=cfg.s3_endpoint,
        use_listings_cache=False,
    )
    if set(target.ls("")) != {"bronze", "silver", "gold"}:
        raise ValueError("Unexpected storage layout")
    with engine.connect() as conn:
        rows = conn.execute(
            text("SELECT * FROM bronze_meta.commit_files ORDER BY object_key")
        ).all()
    if not rows:
        raise ValueError("Empty metadata clone")
    if all(r.bucket == "bronze" for r in rows):
        with engine.connect() as conn:
            matched = conn.scalar(
                text("""
                SELECT count(*) FROM bronze_meta.commit_files f
                JOIN bronze_meta.r5_original_paths p USING(commit_id,file_number)
                WHERE f.sha256=p.sha256 AND f.object_key=regexp_replace(p.object_key,'^bronze/muasamcong/','vneps/')
            """)
            )
        if matched != len(rows):
            raise ValueError("Mapping differs from original manifest")
        (ROOT / "bronze.json").write_text(
            json.dumps({"files": len(rows), "bytes": sum(r.size_bytes for r in rows)})
        )
        print("Already mapped", len(rows))
        return
    keys = [layout.bronze_key(r.object_key) for r in rows]
    if len(set(keys)) != len(rows):
        raise ValueError("Overlapping object keys")
    with ThreadPoolExecutor(max_workers=6) as pool:
        for n, _ in enumerate(
            pool.map(lambda r: copy_verified(source, target, r, layout), rows), 1
        ):
            if n % 1000 == 0:
                print("verified", n, flush=True)
    with engine.begin() as conn:
        conn.execute(
            text("""CREATE TABLE bronze_meta.r5_original_paths AS
            SELECT commit_id,file_number,bucket,object_key,sha256 FROM bronze_meta.commit_files""")
        )
        changed = conn.execute(
            text("""UPDATE bronze_meta.commit_files SET bucket='bronze',
            object_key=regexp_replace(object_key,'^bronze/muasamcong/','vneps/')
            WHERE object_key LIKE 'bronze/muasamcong/%'""")
        )
        if changed.rowcount != len(rows):
            raise ValueError("Incomplete mapping")
    summary = {"files": len(rows), "bytes": sum(r.size_bytes for r in rows)}
    (ROOT / "bronze.json").write_text(json.dumps(summary))
    print("BRONZE_OK", summary)


if __name__ == "__main__":
    cfg = settings()
    engine = _create_pg_engine(cfg.app_database_url)
    try:
        if sys.argv[1] == "copy":
            migrate(cfg, engine)
        elif sys.argv[1] == "seed":
            from tests.validation.r5_seed import seed

            seed(cfg, engine, ROOT, NS)
        elif sys.argv[1] == "refresh":
            from tests.validation.r5_publish import refresh

            refresh(cfg, engine, ROOT, NS)
        elif sys.argv[1] == "gold":
            from tests.validation.r5_publish import gold

            gold(cfg, ROOT)
        elif sys.argv[1] == "verify":
            from tests.validation.r5_verify import verify

            verify(cfg, engine, ROOT, NS)
        elif sys.argv[1] == "rebuild":
            from tests.validation.r5_verify import rebuild

            rebuild(cfg, engine, ROOT, NS)
        elif sys.argv[1] == "trino":
            from tests.validation.r5_verify import trino

            trino(engine, ROOT)
        else:
            raise ValueError("Unknown R5 command")
    finally:
        engine.dispose()
