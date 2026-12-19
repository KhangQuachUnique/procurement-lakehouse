"""Seed a new namespace from pinned R0 data. Validate each imported snapshot before reuse."""

import json
from datetime import date
from pathlib import Path

from pyspark.sql import functions as F

from procurement.silver.bronze_reader import read_bronze_parquet
from procurement.silver.control.manifest import resolve_bronze_manifests
from procurement.silver.resources.registry import CONTRACTOR_RESULT_V2_SHADOW, SPARK_RESOURCES
from procurement.spark.config import SparkSilverSettings
from procurement.spark.spark_session import build_spark_session
from procurement.spark.table_contract import prepare_tables
from procurement.storage.layers import LayerBuckets

CUTOFF = date(2026, 10, 31)
FIRST = date(2022, 1, 1)
SPECS = {**SPARK_RESOURCES, "contractor_result": CONTRACTOR_RESULT_V2_SHADOW}


def source_catalog(spark):
    origin = SparkSilverSettings.from_environment(load_dotenv_file=True)
    for k, v in {
        "": "org.apache.iceberg.spark.SparkCatalog",
        ".type": "rest",
        ".uri": origin.iceberg_catalog_uri,
        ".warehouse": origin.iceberg_warehouse,
        ".io-impl": "org.apache.iceberg.aws.s3.S3FileIO",
        ".s3.endpoint": origin.s3_endpoint,
        ".s3.path-style-access": "true",
        ".s3.access-key-id": origin.s3_access_key,
        ".s3.secret-access-key": origin.s3_secret_key,
        ".client.region": origin.s3_region,
    }.items():
        spark.conf.set("spark.sql.catalog.r0" + k, v)


def profile(frame):
    cols = sorted(frame.columns)
    return list(frame.agg(F.count("*"), F.sum(F.xxhash64(*cols).cast("decimal(38,0)"))).first())


def enrich(spark, engine, base):
    from procurement.silver.common import clean_text, parse_boolean
    from procurement.silver.resources.contractor_result.transform import (
        RESULT_PAYLOAD_SCHEMA,
        _rfield,
    )

    manifests = resolve_bronze_manifests(engine, "contractor_result", FIRST, CUTOFF)
    files = [f.s3a_uri for m in manifests.values() for f in m.files]
    if not all(f.startswith("s3a://bronze/vneps/") for f in files):
        raise ValueError("Wait for verified Bronze remap")
    raw = read_bronze_parquet(spark, files)
    fields = (
        raw.withColumn(
            "_p", F.from_json("payload", RESULT_PAYLOAD_SCHEMA, {"primitivesAsString": "true"})
        )
        .select(
            "source_date",
            "content_hash",
            clean_text(_rfield("notifyId")).alias("notify_id"),
            parse_boolean(_rfield("isInternet")).alias("is_internet"),
            clean_text(_rfield("bidForm")).alias("bid_form"),
        )
        .distinct()
    )
    return base.join(fields, ["source_date", "content_hash"], "left").select(
        *base.columns, "notify_id", "is_internet", "bid_form"
    )


def seed(cfg, engine, root, ns):
    import os

    import s3fs

    from procurement.silver.nso.bronze import archive_inputs, load_inputs
    from procurement.silver.nso.release import create_from_inputs, read_inputs

    spark = build_spark_session(cfg, layers=LayerBuckets())
    spark.sparkContext.setLogLevel("ERROR")
    try:
        source_catalog(spark)
        raw = s3fs.S3FileSystem(
            key=cfg.s3_access_key, secret=cfg.s3_secret_key, endpoint_url=cfg.s3_endpoint
        )
        if not (root / "nso.json").exists():
            files = read_inputs(
                Path(
                    os.environ.get("NSO_DATASETS_ZIP", Path.home() / "Bản tải về/nso_datasets.zip")
                ),
                Path(
                    os.environ.get(
                        "NSO_ANCHOR_CSV", "artifacts/grdp_gia_so_sanh_2010_63_tinh_2015_2021.csv"
                    )
                ),
            )
            bundle = archive_inputs(raw, files)
            nso = create_from_inputs(
                spark,
                load_inputs(raw, bundle),
                root / "nso",
                catalog="silver",
                namespace="shadow_nso",
            )
            (root / "nso.json").write_text(json.dumps({**nso, "bundle": bundle}))
            print("NSO_OK", nso["rows"])
        inventory = json.loads(Path("docs/refactor/runtime/runtime_catalog.json").read_text())[
            "tables"
        ]["silver_spark"]
        specs = {s.name: s for r in SPECS.values() for s in r.table_specs}
        if set(inventory) != set(specs) or len(specs) != 21:
            raise ValueError("Unexpected Silver inventory")
        prepare_tables(spark, catalog="silver", namespace=ns, specs=tuple(specs.values()))
        checkpoint = root / "seed.json"
        done = json.loads(checkpoint.read_text()) if checkpoint.exists() else {}
        for table in sorted(specs, key=lambda k: (k == "result_revision", k)):
            pin = int(inventory[table]["current-snapshot-id"])
            dest = f"silver.{ns}.{table}"
            src = f"r0.silver_spark.{table}"
            if table in done:
                if done[table]["source"] != pin:
                    raise ValueError("Source snapshot changed")
                continue
            source_head = spark.sql(f"SELECT snapshot_id FROM {src}.refs WHERE name='main'").first()
            if not source_head or source_head[0] != pin:
                raise ValueError("Source has moved since R0")
            base = (
                spark.read.option("snapshot-id", str(pin))
                .table(src)
                .where(F.col("source_date").between(FIRST, CUTOFF))
            )
            head = spark.sql(f"SELECT snapshot_id FROM {dest}.refs WHERE name='main'").first()
            if not head:
                output = enrich(spark, engine, base) if table == "result_revision" else base
                output.writeTo(dest).option("snapshot-property.r5.source", str(pin)).append()
                head = spark.sql(f"SELECT snapshot_id FROM {dest}.refs WHERE name='main'").first()
            if not head:
                raise ValueError(f"Missing snapshot {dest}")
            sid = head[0]
            provenance = spark.sql(
                f"SELECT summary['r5.source'] FROM {dest}.snapshots WHERE snapshot_id={sid}"
            ).first()
            if not provenance or str(provenance[0]) != str(pin):
                raise ValueError(f"Unverified target {dest}")
            current = spark.read.option("snapshot-id", str(sid)).table(dest)
            expected = profile(base)
            if expected != profile(current.select(*base.columns)):
                raise ValueError(f"Imported data differs for {table}")
            done[table] = {
                "source": pin,
                "snapshot": sid,
                "rows": expected[0],
                "hash_sum": str(expected[1]),
            }
            tmp = checkpoint.with_suffix(".tmp")
            tmp.write_text(json.dumps(done, indent=2))
            tmp.replace(checkpoint)
            print("SEED_OK", table, expected[0])
    finally:
        spark.stop()
