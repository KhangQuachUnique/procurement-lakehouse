"""Copy the approved immutable star into mart, with no replace or delete operations."""

import json
import os
from pathlib import Path

from dotenv import load_dotenv
from sqlalchemy import text


def main():
    load_dotenv(".env")
    from procurement.cli.lakehouse import configure_spark

    configure_spark()
    from procurement.gold.control.releases import GoldReleaseStore
    from procurement.gold.star_serving import BI, STAR, baseline, dependencies
    from procurement.orchestration.layered import record, settings
    from procurement.silver.control.release import read_manifest
    from procurement.silver.runner import _create_pg_engine
    from procurement.spark.spark_session import build_spark_session
    from procurement.storage.layers import LayerBuckets

    root = Path(os.environ["V4_RELEASE_DIR"])
    cfg = settings()
    engine = _create_pg_engine(cfg.app_database_url)
    with engine.begin() as conn:
        if not conn.scalar(text("SELECT pg_try_advisory_xact_lock(hashtext('layered/vneps'))")):
            raise RuntimeError("Writer active")
        g = json.loads((root / "serving.json").read_text())
        preview = json.loads((root / f"{BI}.json").read_text())
        active = GoldReleaseStore(engine).active("mart")
        if (
            not active
            or (active.run_id, active.snapshots) != (g["release"], g["pins"])
            or json.loads((root / "gold.json").read_text()) != g
        ):
            raise ValueError("Gold changed")
        for key in ("compare", "recovery"):
            if json.loads((root / f"{key}.json").read_text())["release"] != active.run_id:
                raise ValueError("Missing approval evidence")
        snaps = read_manifest(engine, "vneps", g["silver"])["snapshots"]
        if dependencies(snaps, g["nso"]) != preview["dependencies"]:
            raise ValueError("Preview dependencies changed")
        spark = build_spark_session(cfg, layers=LayerBuckets())
        try:
            spark.sparkContext.setLogLevel("ERROR")
            refs = baseline(spark, g)
            if refs != preview["inputs"]:
                raise ValueError("Preview snapshots changed")
            copies = {}
            for name, sid in refs.items():
                src = spark.read.option("snapshot-id", str(sid)).table(f"gold.{STAR}.{name}")
                dst = "gold.mart." + name
                if not spark.catalog.tableExists(dst):
                    (
                        src.coalesce(4)
                        .writeTo(dst)
                        .using("iceberg")
                        .tableProperty("format-version", "2")
                        .tableProperty("write.parquet.compression-codec", "zstd")
                        .tableProperty("write.target-file-size-bytes", "134217728")
                        .tableProperty("bootstrap-snapshot", str(sid))
                        .create()
                    )
                if spark.sql(f"SHOW TBLPROPERTIES {dst} ('bootstrap-snapshot')").first()[-1] != str(
                    sid
                ):
                    raise ValueError("Unexpected table " + dst)
                copies[name] = spark.sql(
                    f"SELECT snapshot_id FROM {dst}.refs WHERE name='main'"
                ).first()[0]
                if src.count() != spark.table(dst).count() or src.isEmpty():
                    raise ValueError("Invalid transfer " + dst)
                print(dst, copies[name], flush=True)
            record(
                root,
                "star_bootstrap",
                {
                    "inputs": copies,
                    "dependencies": preview["dependencies"],
                    "release": active.run_id,
                },
            )
        finally:
            spark.stop()


if __name__ == "__main__":
    main()
