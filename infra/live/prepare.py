"""One-time local migration. Preserve the original .env and watcher volume."""

import os
import sqlite3
from pathlib import Path

from dotenv import dotenv_values

from procurement.ingestion.engine.metadata import calculate_content_hash

root = Path("data/cutover").resolve()
legacy = dotenv_values(root / "legacy.env")
keys = dotenv_values("data/r5-final/keys.env")
watch = root / "watch" / "bid_opening.sqlite3"
if not watch.exists():
    src = sqlite3.connect((watch.parent / "legacy.sqlite3").as_uri() + "?mode=ro", uri=True)
    if src.execute("SELECT value FROM metadata WHERE name='namespace'").fetchone() != (
        calculate_content_hash([legacy["OBJECT_STORAGE_BUCKET"]]),
    ):
        raise ValueError("Unknown source watcher")
    tmp = watch.with_suffix(".tmp")
    if tmp.exists():
        raise FileExistsError(tmp)
    dst = sqlite3.connect(tmp)
    src.backup(dst)
    with dst:
        dst.execute(
            "UPDATE metadata SET value=? WHERE name='namespace'",
            (calculate_content_hash(["bronze"]),),
        )
    for table in ("seeds", "notices", "gaps"):
        sql = f"SELECT count(*) FROM {table}"
        before = src.execute(sql).fetchone()
        if before != dst.execute(sql).fetchone():
            raise ValueError(table)
        print(table, before[0])
    dst.close()
    src.close()
    tmp.rename(watch)
values = {
    "APP_DATABASE_URL": f"postgresql://postgres:{keys['R5_DB_KEY']}@127.0.0.1:35432/procurement_green",
    "LAKEHOUSE_DB_PASSWORD": keys["R5_DB_KEY"],
    "LAYERED_STORAGE": "true",
    "OBJECT_STORAGE_BUCKET": "bronze",
    "OBJECT_STORAGE_ACCESS_KEY": "r5shadow",
    "OBJECT_STORAGE_SECRET_KEY": keys["R5_STORAGE_KEY"],
    "OBJECT_STORAGE_ENDPOINT": "http://127.0.0.1:38333",
    "ICEBERG_CATALOG_URI": "http://127.0.0.1:38181",
    "ICEBERG_WAREHOUSE": "s3://silver",
    "SPARK_LOCAL_IP": "127.0.0.1",
    "SPARK_MASTER": "local[3]",
    "SPARK_USE_BUNDLED_JARS": "true",
    "SPARK_DRIVER_MEMORY": "3g",
    "SPARK_SHUFFLE_PARTITIONS": "40",
    "SPARK_SILVER_NAMESPACE": "vneps",
    "SILVER_TARGET_NAMESPACE": "vneps",
    "SILVER_RELEASE_NAMESPACE": "vneps",
    "GOLD_TARGET_NAMESPACE": "mart",
    "GOLD_RELEASE_NAMESPACE": "mart",
    "V4_RELEASE_DIR": str(Path("data/r6").resolve()),
    "BID_OPENING_WATCH_PATH": str(watch),
    "INGESTION_LOCK_DIR": str(root / "locks"),
    "DLT_PIPELINES_DIR": str(root / "pipelines"),
    "RUNTIME__DLTHUB_TELEMETRY": "false",
    "DAGSTER_HOME": str(Path("data/r6/dagster").resolve()),
}
if not all(values.values()):
    raise ValueError("Incomplete config")
lines = [
    l
    for l in (root / "legacy.env").read_text().splitlines()
    if l.partition("=")[0].strip()
    not in values.keys()
    | {"OBJECT_STORAGE_BIND_ADDRESS", "ICEBERG_CATALOG_BIND_ADDRESS", "SPARK_K3S_MASTER"}
]
with (root / "live.env").open("x") as out:
    os.chmod(out.name, 0o600)
    out.write("\n".join(lines) + "\n\n# Three-bucket deployment\n")
    for k, v in values.items():
        out.write(f"{k}='{v}'\n")
