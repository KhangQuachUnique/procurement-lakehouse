"""Build selected immutable shadow tables from the serving release's Silver pins."""

import argparse
import json
from pathlib import Path
from time import monotonic

from dotenv import load_dotenv

NAMESPACE = "gold.shadow_star_v1"


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("tables", nargs="+")
    args = parser.parse_args()
    load_dotenv(".env")
    from procurement.cli.lakehouse import configure_spark

    configure_spark()
    from procurement.gold.star import TABLES, build
    from procurement.orchestration.layered import settings
    from procurement.silver.control.release import read_manifest
    from procurement.silver.runner import _create_pg_engine
    from procurement.spark.spark_session import build_spark_session
    from procurement.storage.layers import LayerBuckets

    if not set(args.tables) <= set(TABLES):
        parser.error(str(TABLES))
    g = json.loads(Path("data/r6/serving.json").read_text())
    cfg = settings()
    engine = _create_pg_engine(cfg.app_database_url)
    snapshots = read_manifest(engine, "vneps", g["silver"])["snapshots"]
    engine.dispose()
    spark = build_spark_session(cfg, layers=LayerBuckets())
    try:
        spark.sparkContext.setLogLevel("ERROR")
        spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {NAMESPACE}")
        for existing in TABLES:
            target = f"{NAMESPACE}.{existing}"
            if spark.catalog.tableExists(target):
                if existing in args.tables:
                    raise ValueError(f"Already exists {target}")
                source = spark.sql(f"SHOW TBLPROPERTIES {target} ('source-release')").first()
                if source.value != g["release"]:
                    raise ValueError(f"Release mismatch in {target}")
        for name in args.tables:
            start = monotonic()
            target = f"{NAMESPACE}.{name}"
            frame = build(spark, name, snapshots, g)
            print(name, frame.columns, flush=True)
            (
                frame.writeTo(target)
                .using("iceberg")
                .tableProperty("format-version", "2")
                .tableProperty("write.parquet.compression-codec", "zstd")
                .tableProperty("write.target-file-size-bytes", "134217728")
                .tableProperty("source-release", g["release"])
                .create()
            )
            print(target, round(monotonic() - start, 1), flush=True)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
