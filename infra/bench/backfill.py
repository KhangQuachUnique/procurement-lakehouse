"""Đo backfill Bronze → Silver → Gold từ kho rỗng. Chỉ chạy qua run.sh, trong khu tách riêng."""

import json
import os
import sys
from datetime import date
from pathlib import Path
from time import monotonic
from urllib.request import ProxyHandler, build_opener

from pyspark.sql import SparkSession

from procurement.gold import period_v4

# Đo một phần dữ liệu thì Gold cũng chỉ tính đúng khoảng đó. Phải đặt trước khi nạp các module Gold.
FIRST_DAY, LAST_DAY = map(date.fromisoformat, sys.argv[2:4])
WHOLE = FIRST_DAY <= period_v4.START and LAST_DAY >= period_v4.YTD
if not WHOLE:
    REPORTING_END = period_v4.YTD
    period_v4.START, period_v4.YTD = FIRST_DAY, LAST_DAY

from infra.bench.fingerprint import fingerprint
from procurement.cli.lakehouse import configure_spark
from procurement.gold import star_release as gold
from procurement.silver.control import (
    ReceiptStore,
    plan_batches,
    resolve_bronze_manifests,
)
from procurement.silver.control.release import publish, read_manifest
from procurement.silver.nso.release import create_from_inputs
from procurement.silver.runner import _create_pg_engine, _run_one_batch
from procurement.spark.config import SparkSilverSettings
from procurement.spark.spark_session import build_spark_session
from procurement.spark.table_contract import prepare_tables
from procurement.storage.layers import LayerBuckets

if not WHOLE:
    # Năm đang đo là năm trọn vẹn, không phải năm dở dang như 2026.
    from procurement.gold.marts import economy, serving_v4, trends_v4

    for module in (economy, serving_v4, trends_v4):
        module.YTD = REPORTING_END
# K-Means cần đủ 2023–2025 nên chỉ tính khi đo toàn bộ.
TABLES = [n for n in gold.ORDER if WHOLE or n != "mart_province_cluster"]


def session(cfg, workers, archive):
    """Như pipeline, chỉ khác tổng số nhân theo số worker."""
    configure_spark()
    original = SparkSession.Builder.config

    def config(self, key=None, value=None, **kw):
        if key == "spark.cores.max":
            value = str(6 * workers)
        return original(self, key, value, **kw)

    SparkSession.Builder.config = config
    try:
        return build_spark_session(cfg, layers=LayerBuckets(), python_archive=archive)
    finally:
        SparkSession.Builder.config = original


SILVER_TABLES = set()


def nso(spark, live, root):
    """Nạp lại đúng các file NSO đã lưu vào kho tạm, trước khi bấm giờ."""
    release = json.loads((live / "nso.json").read_text())["release"]
    files = json.loads((live / "nso/releases" / f"{release}.json").read_text())["files"]
    raw = {c: next((live / "nso/raw").glob(d + ".*")).read_bytes() for c, d in files.items()}
    return create_from_inputs(spark, raw, root / "nso", catalog="silver", namespace="nso")[
        "release"
    ]


def silver(spark, engine, cfg, first, last, report):
    from procurement.orchestration.layered import SPECS

    receipts = ReceiptStore(engine)
    receipts.ensure_schema()
    commits, rows = {}, 0
    for name, spec in SPECS.items():
        prepare_tables(spark, catalog="silver", namespace="vneps", specs=spec.table_specs)
        SILVER_TABLES.update(table.name for table in spec.table_specs)
        days = resolve_bronze_manifests(engine, spec.bronze_resource, first, last)
        batches, missing = plan_batches(
            resource=name,
            transform_version=spec.transform_version,
            manifests=days,
            published_receipts={},
            start_date=first,
            end_date=last,
        )
        if missing:
            raise ValueError(f"Missing Bronze {name} {missing[0]}")
        start = monotonic()
        size = 0
        for batch in batches:
            result = _run_one_batch(spark, settings=cfg, receipts=receipts, batch=batch)
            if result.status not in ("PUBLISHED", "NO_OP"):
                raise ValueError(result.error)
            if result.raw_input_rows != batch.total_expected_records:
                raise ValueError(f"Row mismatch {name} {batch.label}")
            size += result.raw_input_rows
            print("BATCH", name, batch.label, result.raw_input_rows, result.wall_s, flush=True)
        report["silver"][name] = {
            "rows": size,
            "batches": len(batches),
            "seconds": round(monotonic() - start, 1),
        }
        print("SILVER", name, report["silver"][name], flush=True)
        rows += size
        commits.update({f"{name}/{day}": m.commit_id for day, m in days.items()})
    report["bronze_rows"] = rows
    return publish(spark, engine, "vneps", commits)


def build_gold(spark, root, snapshots, g, report):
    spark.sql("CREATE NAMESPACE IF NOT EXISTS gold.mart")
    refs, marts = {}, {}
    for name in TABLES:
        start = monotonic()
        frame = gold.make(spark, name, snapshots, g, gold.pinned(spark, refs), root, marts)
        (
            frame.writeTo(f"gold.mart.{name}")
            .using("iceberg")
            .tableProperty("format-version", "2")
            .tableProperty("write.parquet.compression-codec", "zstd")
            .create()
        )
        refs[name] = gold.head(spark, name)
        report["gold"][name] = {"seconds": round(monotonic() - start, 1)}
        print("GOLD", name, report["gold"][name], flush=True)
    for name, count in gold.verify(gold.pinned(spark, refs), TABLES).items():
        report["gold"][name]["rows"] = count


def main():
    workers, first, last = int(sys.argv[1]), FIRST_DAY, LAST_DAY
    root, live = Path(os.environ["BENCH_DIR"]), Path(os.environ["BENCH_LIVE_DIR"])
    host, store = os.environ["BENCH_HOST"], os.environ["BENCH_STORE"]
    cfg = SparkSilverSettings(
        app_database_url=os.environ["BENCH_DB"],
        s3_endpoint=store,
        s3_access_key=os.environ["BENCH_KEY"],
        s3_secret_key=os.environ["BENCH_SECRET"],
        s3_bucket="bronze",
        iceberg_catalog_name="silver",
        iceberg_catalog_uri=os.environ["BENCH_CATALOG"],
        iceberg_namespace="vneps",
        spark_master=f"spark://{host}:7177",
        spark_driver_host=host,
        spark_driver_bind_address=host,
        spark_driver_memory="3g",
        spark_executor_memory="3g",
        spark_executor_cores=6,
        spark_shuffle_partitions=24,
        spark_app_name=f"bench-{workers}w",
        spark_use_bundled_jars=True,
        java_home="/usr/lib/jvm/java-21-openjdk",
    )
    # Không bao giờ được trỏ vào kho hoặc database đang phục vụ.
    if (
        ":39333" not in store
        or ":39181" not in cfg.iceberg_catalog_uri
        or "/bench" not in cfg.app_database_url
    ):
        raise SystemExit("Require the isolated benchmark services")
    engine = _create_pg_engine(cfg.app_database_url)
    report = {"workers": workers, "first": str(first), "last": str(last), "silver": {}, "gold": {}}
    start = monotonic()
    spark = session(cfg, workers, Path(os.environ["BENCH_PYTHON"]))
    spark.sparkContext.setLogLevel("ERROR")
    try:
        for catalog in ("silver", "gold"):
            if spark.sql(f"SHOW NAMESPACES IN {catalog}").count():
                raise SystemExit("Benchmark storage is not empty")
        # Đánh thức executor trên mọi máy để không tính thời gian tải thư viện.
        spark.sparkContext.parallelize(range(64), 64).map(lambda x: x).count()
        with build_opener(ProxyHandler({})).open(f"http://{host}:8180/json/") as response:
            state = json.load(response)
        report["hosts"] = sorted(w["host"] for w in state["workers"] if w["coresused"])
        if len(report["hosts"]) != workers:
            raise SystemExit(f"Wrong executors {report['hosts']}")
        release = nso(spark, live, root)
        report["startup_s"] = round(monotonic() - start, 1)
        begin = monotonic()
        sid = silver(spark, engine, cfg, first, last, report)
        report["silver_s"] = round(monotonic() - begin, 1)
        middle = monotonic()
        if WHOLE or (first.month, first.day, last.month, last.day) == (1, 1, 12, 31):
            snapshots = read_manifest(engine, "vneps", sid)["snapshots"]
            build_gold(spark, root, snapshots, {"release": "bench", "nso": release}, report)
            report["gold_s"] = round(monotonic() - middle, 1)
        report["total_s"] = round(monotonic() - begin, 1)
        # Ngoài giờ đo: dấu vân tay để so dữ liệu giữa các lượt.
        report["check"] = fingerprint(spark, SILVER_TABLES, first, last)
        report["application"] = spark.sparkContext.applicationId
        (root / "report.json").write_text(json.dumps(report, indent=1))
        print(
            "PASS",
            json.dumps({k: v for k, v in report.items() if k not in ("silver", "gold", "check")}),
        )
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
