"""Replay a year extension against a separate shadow namespace, then roll back and forward."""

import json
import os
from pathlib import Path

from dotenv import load_dotenv

from procurement.gold.control.releases import GoldReleaseStore
from procurement.gold.marts.serving_v4 import publish_annual
from procurement.gold.star_serving import BI, YEARS

TARGET = "shadow_star_recovery"


class InjectedFailure(Exception):
    pass


def replay(spark, engine, root):
    from procurement.silver.control.release import read_manifest

    store = GoldReleaseStore(engine)
    source = store.active(BI)
    live = store.active("mart")
    if not source or store.active(TARGET):
        raise ValueError("Need an active shadow dashboard and an unused replay namespace")
    candidate = json.loads((root / "gold.json").read_text())
    refs = read_manifest(engine, "vneps", candidate["silver"])["snapshots"]
    frames = {
        k.split(".")[1]: spark.read.option("snapshot-id", str(s))
        .table("gold." + k)
        .localCheckpoint(eager=True)
        for k, s in source.snapshots.items()
    }
    if {
        r.release_id for f in frames.values() for r in f.select("release_id").distinct().collect()
    } != {candidate["release"]}:
        raise ValueError("Stale dashboard source")

    def write(years, hook=None):
        return publish_annual(
            spark,
            engine,
            {k: f.where(f"observation_year <= {max(years)}") for k, f in frames.items()},
            years=years,
            silver_snapshots=refs,
            namespace=TARGET,
            catalog="gold",
            silver_namespace="vneps",
            before_publish=hook,
        )

    def fail():
        raise InjectedFailure()

    old = write(YEARS[:-1])
    try:
        write(YEARS, fail)
    except InjectedFailure:
        if store.active(TARGET) != old:
            raise RuntimeError("Partial publication")
    else:
        raise RuntimeError("Failure hook skipped")
    new = write(YEARS)
    if new.run_id == old.run_id or new != write(YEARS):
        raise RuntimeError("Non-idempotent replay")
    for name, frame in frames.items():
        ref = f"{TARGET}.{name}"
        actual = spark.read.option("snapshot-id", str(new.snapshots[ref])).table("gold." + ref)
        if sorted(map(repr, frame.collect())) != sorted(map(repr, actual.collect())):
            raise RuntimeError(f"Full build differs from incremental output {name}")
    for target in (old, new):
        store.rollback(
            spark,
            catalog="gold",
            namespace=TARGET,
            target=target.run_id,
            expected=store.active(TARGET),
        )
        if store.active(TARGET).snapshots != target.snapshots:
            raise RuntimeError("Recovery pin mismatch")
    if store.active("mart") != live or store.active(BI) != source:
        raise RuntimeError("External release changed")
    print("PASS", old.run_id, new.run_id, flush=True)


def main():
    load_dotenv(".env")
    from procurement.cli.lakehouse import configure_spark

    configure_spark()
    from procurement.orchestration.layered import settings
    from procurement.silver.runner import _create_pg_engine
    from procurement.spark.spark_session import build_spark_session
    from procurement.storage.layers import LayerBuckets

    cfg = settings()
    engine = _create_pg_engine(cfg.app_database_url)
    spark = build_spark_session(cfg, layers=LayerBuckets())
    try:
        spark.sparkContext.setLogLevel("ERROR")
        replay(spark, engine, Path(os.environ["V4_RELEASE_DIR"]))
    finally:
        spark.stop()
        engine.dispose()


if __name__ == "__main__":
    main()
