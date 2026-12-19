"""Verify live star snapshots against the existing dashboard before enabling the writer."""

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
    from procurement.gold.star_serving import TABLES, dependencies, reconcile, star_frames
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
        g = json.loads((root / "gold.json").read_text())
        live = root / "star_live.json"
        doc = json.loads((live if live.exists() else root / "star_bootstrap.json").read_text())
        active = GoldReleaseStore(engine).active("mart")
        if (
            not active
            or (active.run_id, active.snapshots) != (g["release"], g["pins"])
            or doc["release"] != active.run_id
        ):
            raise ValueError("Candidate changed")
        snaps = read_manifest(engine, "vneps", g["silver"])["snapshots"]
        if dependencies(snaps, g["nso"]) != doc["dependencies"]:
            raise ValueError("Input metadata mismatch")
        spark = build_spark_session(cfg, layers=LayerBuckets())
        try:
            spark.sparkContext.setLogLevel("ERROR")
            for name in TABLES:
                if (
                    spark.sql(
                        f"SELECT snapshot_id FROM gold.mart.{name}.refs WHERE name='main'"
                    ).first()[0]
                    != doc["inputs"][name]
                ):
                    raise ValueError("Unexpected main " + name)
            frames = star_frames(spark, root, g, snaps, doc["inputs"], live=True)
            reconcile(spark, frames, g)
            if not live.exists():
                record(root, "star_live", doc)
            print("PASS", active.run_id)
        finally:
            spark.stop()


if __name__ == "__main__":
    main()
