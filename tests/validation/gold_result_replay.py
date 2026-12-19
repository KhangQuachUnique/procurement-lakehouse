"""Replay the three new Silver attributes only into a fresh private local directory."""

import hashlib
import json
import sys
from datetime import date
from pathlib import Path

from sqlalchemy import event

from procurement.silver.bronze_reader import read_checked_bronze, validate_manifests
from procurement.silver.control import resolve_bronze_manifests
from procurement.silver.resources.registry import CONTRACTOR_RESULT_V2_SHADOW as spec
from procurement.silver.runner import _create_pg_engine
from procurement.spark.config import SparkSilverSettings
from procurement.spark.spark_session import build_spark_session

START = date(2026, 5, 1)
END = date(2026, 10, 31)


def main(target: Path):
    target.mkdir(mode=0o700)
    settings = SparkSilverSettings.from_environment(
        load_dotenv_file=True, spark_master="local[2]", spark_driver_memory="3g"
    ).model_copy(update={"spark_use_bundled_jars": True, "spark_shuffle_partitions": 32})
    engine = _create_pg_engine(settings.app_database_url)

    @event.listens_for(engine, "begin")
    def readonly(conn):
        conn.exec_driver_sql("SET TRANSACTION READ ONLY")

    days = resolve_bronze_manifests(engine, spec.bronze_resource, START, END)
    engine.dispose()
    assert len(days) == (END - START).days + 1
    commits = json.dumps({str(d): days[d].commit_id for d in sorted(days)})
    (target / "commits.json").write_text(commits)
    print("manifest", hashlib.sha256(commits.encode()).hexdigest(), flush=True)
    spark = build_spark_session(settings)
    try:
        inventory = validate_manifests(tuple(days.values()), spec.bronze_tables)
        raw = read_checked_bronze(spark, inventory)
        revisions = spec.transform_fn(raw).tables["result_revision"]
        revisions.select(
            "revision_id", "content_hash", "is_internet", "bid_form", "notify_id"
        ).write.parquet((target / "fields").as_uri())
        print("replayed", sum(day.expected_records for day in days.values()), flush=True)
    finally:
        spark.stop()


if __name__ == "__main__":
    main(Path(sys.argv[1]).resolve())
