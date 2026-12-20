"""Manual operations on the green deployment only. Run from the repo root."""

import json
import os
import sys
from pathlib import Path

from sqlalchemy.engine import make_url

from procurement.silver.runner import _create_pg_engine
from procurement.spark.spark_session import build_spark_session
from procurement.storage.layers import LayerBuckets

ROOT = Path(os.environ["V4_RELEASE_DIR"])


def seed(cfg, engine):
    import s3fs

    from procurement.silver.nso.bronze import load_inputs
    from procurement.silver.nso.release import create_from_inputs
    from procurement.spark.table_contract import prepare_tables
    from tests.validation.r5_seed import SPECS, profile

    evidence = json.loads(Path("docs/refactor/runtime/r5_final.json").read_text())
    pins = evidence["silver"]["pins"]
    specs = {t.name: t for spec in SPECS.values() for t in spec.table_specs}
    if set(pins) != set(specs) or len(pins) != 21:
        raise ValueError("Incomplete source")
    spark = build_spark_session(cfg, layers=LayerBuckets())
    spark.sparkContext.setLogLevel("ERROR")
    try:
        raw = s3fs.S3FileSystem(
            key=cfg.s3_access_key, secret=cfg.s3_secret_key, endpoint_url=cfg.s3_endpoint
        )
        files = load_inputs(raw, evidence["nso"]["bundle"])
        nso = create_from_inputs(spark, files, ROOT / "nso", catalog="silver", namespace="nso")
        (ROOT / "nso.json").write_text(json.dumps(nso))
        print("NSO", nso["rows"])
        prepare_tables(spark, catalog="silver", namespace="vneps", specs=tuple(specs.values()))
        checkpoint = ROOT / "seed.json"
        done = json.loads(checkpoint.read_text()) if checkpoint.exists() else {}
        for name, pin in sorted(pins.items()):
            if name in done and done[name]["source"] == pin:
                continue
            src = spark.read.option("snapshot-id", str(pin)).table(f"silver.shadow_vneps.{name}")
            target = f"silver.vneps.{name}"
            head = f"SELECT snapshot_id FROM {target}.refs WHERE name='main'"
            if not spark.sql(head).first():
                src.writeTo(target).option("snapshot-property.r6.source", str(pin)).append()
            (snap,) = spark.sql(head).collect()
            sid = snap[0]
            provenance = spark.sql(
                f"SELECT summary['r6.source'] FROM {target}.snapshots WHERE snapshot_id={sid}"
            ).first()
            if not provenance or provenance[0] != str(pin):
                raise ValueError(f"Refusing unrelated target {name}")
            dst = spark.read.option("snapshot-id", str(sid)).table(target)
            expected = profile(src)
            if expected != profile(dst):
                raise ValueError(f"Published copy differs {name}")
            done[name] = {
                "source": pin,
                "snapshot": sid,
                "rows": expected[0],
                "hash_sum": str(expected[1]),
            }
            tmp = checkpoint.with_suffix(".tmp")
            tmp.write_text(json.dumps(done, indent=2))
            tmp.replace(checkpoint)
            print("PASS", name, expected[0])
    finally:
        spark.stop()


def bootstrap(cfg, engine):
    from dataclasses import replace

    from procurement.gold.period_v4 import YTD
    from procurement.orchestration.layered import FIRST, SPECS
    from procurement.silver.control import ReceiptStore, resolve_bronze_manifests
    from procurement.silver.control.release import read_manifest

    prior = json.loads(Path("docs/refactor/runtime/r5_final.json").read_text())["silver"]
    seed = json.loads((ROOT / "seed.json").read_text())
    if {name: r["source"] for name, r in seed.items()} != prior["pins"]:
        raise ValueError("Incomplete migration")
    new = ReceiptStore(engine)
    new.ensure_schema()
    shadow = _create_pg_engine(
        make_url(cfg.app_database_url)
        .set(database="r5_shadow")
        .render_as_string(hide_password=False)
    )
    try:
        source = read_manifest(shadow, "shadow_vneps", prior["release"])
        old = ReceiptStore(shadow)
        if source["snapshots"] != prior["pins"]:
            raise ValueError("Unverified R5 release")
        pending = []
        for name, spec in SPECS.items():
            imported = old.list_processed("shadow_vneps", name, FIRST, YTD)
            done = new.list_processed("vneps", name, FIRST, YTD)
            days = resolve_bronze_manifests(engine, spec.bronze_resource, FIRST, YTD)
            if set(days) != set(imported) or len(days) != (YTD - FIRST).days + 1:
                raise ValueError("Missing days")
            for day, m in days.items():
                if day in done:
                    continue
                row = imported[day]
                if (
                    row.input_commit_id != m.commit_id
                    or source["commits"][f"{name}/{day}"] != m.commit_id
                    or row.transform_version != spec.transform_version
                ):
                    raise ValueError("Source changed")
                metrics = {"imported_release": prior["release"], "original_batch": row.batch_id}
                if m.is_empty:
                    if not row.metrics.get("data_preserved") or row.metrics.get(
                        "previous_publication"
                    ):
                        raise ValueError("Check preserved receipt lineage")
                    metrics["data_preserved"] = True
                pending.append(
                    replace(
                        row,
                        namespace="vneps",
                        batch_id="r6_" + prior["release"][:16],
                        snapshot_map={t: seed[t]["snapshot"] for t in row.snapshot_map},
                        metrics=metrics,
                    )
                )
        new.upsert_many(pending)
        print("IMPORTED", len(pending))
    finally:
        shadow.dispose()


def compare(engine):
    """Compare live aggregates with the frozen R5 projection, including duplicate counts."""
    from collections import Counter
    from hashlib import sha256

    from procurement.gold.control.releases import GoldReleaseStore
    from procurement.orchestration.layered import record
    from tests.validation.gold_o01_shadow import trino_query

    old = json.loads(Path("docs/refactor/runtime/r5_final.json").read_text())
    payload = (ROOT / "r5_baseline.json").read_bytes()
    if sha256(payload).hexdigest() != "bc6db62cf4576466234472c4342fc79e2885308c01864a6754139ac1f689be6e":
        raise ValueError("R5 baseline checksum mismatch")
    baseline = json.loads(payload)
    current = GoldReleaseStore(engine).active("mart")
    if not current:
        raise ValueError("Missing serving release")
    results = {}
    for name, size in old["checks"]["rows"].items():
        item = baseline[name]
        if item["snapshot"] != old["releases"]["shadow_v4_ytd"]["snapshots"][f"shadow_v4_ytd.{name}"]:
            raise ValueError("R5 snapshot mismatch")
        table = current.trino_relation("gold", "mart", name)
        columns = trino_query("http://127.0.0.1:38085", f"SHOW COLUMNS FROM gold.mart.{name}")
        fields = [r[0] for r in columns if r[0] not in ("release_id", "nso_release_id")]
        if fields != item["columns"] or len(item["rows"]) != size:
            raise ValueError(f"R5 contract mismatch for {name}")
        cols = ", ".join(f'"{col}"' for col in fields)
        rows = trino_query("http://127.0.0.1:38085", f"SELECT {cols} FROM {table}")
        actual = Counter(map(tuple, rows))
        expected = Counter(map(tuple, item["rows"]))
        results[name] = [len(rows), (actual - expected).total(), (expected - actual).total()]
        print(name, results[name])
    if any(results[n] != [size, 0, 0] for n, size in old["checks"]["rows"].items()):
        raise ValueError("Investigate before routing BI")
    record(ROOT, "compare", {"release": current.run_id, "results": results})


def backup(cfg, engine):
    from zipfile import ZipFile

    from procurement.gold.control.releases import GoldReleaseStore
    from procurement.gold.control.v4_backup import backup_serving, restore_frames

    current = GoldReleaseStore(engine).active("mart")
    if not current:
        raise ValueError("Missing release")
    path = ROOT / f"{current.run_id}.zip"
    spark = build_spark_session(cfg, layers=LayerBuckets())
    spark.sparkContext.setLogLevel("ERROR")
    try:
        if not current.refs_retained(spark, "gold"):
            raise ValueError("Gold refs missing")
        if not path.exists():
            tmp = path.with_suffix(".partial")
            backup_serving(spark, current, "mart", tmp, catalog="gold")
            tmp.rename(path)
        with ZipFile(path) as archive:
            if json.loads(archive.read("manifest.json"))["snapshots"] != current.snapshots:
                raise ValueError("Wrong backup")
        frames = restore_frames(spark, path, (2023, 2024, 2025, 2026))
        for name, frame in frames.items():
            sid = current.snapshots[f"mart.{name}"]
            original = spark.read.option("snapshot-id", str(sid)).table(f"gold.mart.{name}")
            if sorted(original.select(*frame.columns).collect()) != sorted(frame.collect()):
                raise ValueError(f"Restore failed {name}")
            print("RESTORED", name)
        (ROOT / "recovery.json").write_text(
            json.dumps({"release": current.run_id, "backup": path.name})
        )
    finally:
        spark.stop()


def activate(engine):
    import subprocess

    from sqlalchemy import text

    from procurement.gold.control.coverage import check_current
    from procurement.gold.control.releases import GoldReleaseStore
    from procurement.silver.control.release import read_manifest

    with engine.begin() as conn:
        if not conn.scalar(text("SELECT pg_try_advisory_xact_lock(hashtext('layered/vneps'))")):
            raise RuntimeError("Layered writer active")
        current = GoldReleaseStore(engine).active("mart")
        gold = json.loads((ROOT / "gold.json").read_text())
        if not current or gold["release"] != current.run_id or gold["pins"] != current.snapshots:
            raise ValueError("Stale release")
        if json.loads((ROOT / "recovery.json").read_text())["release"] != current.run_id:
            raise ValueError("Recovery required")
        manifest = read_manifest(engine, "vneps", gold["silver"])
        check_current(conn, manifest, lock=True)
        conn.execute(
            text(
                "SELECT 1 FROM gold_spark_meta.active_releases WHERE gold_namespace='mart' AND run_id=:id FOR SHARE"
            ),
            {"id": current.run_id},
        ).one()
        subprocess.run(["bash", "infra/r6/bi.sh", "activate-verified", current.run_id], check=True)
        from procurement.orchestration.layered import record
        record(ROOT,"serving",gold)


if __name__ == "__main__":
    from procurement.orchestration.layered import settings

    cfg = settings()
    engine = _create_pg_engine(cfg.app_database_url)
    try:
        step = sys.argv[1]
        if step == "seed":
            seed(cfg, engine)
        elif step == "bootstrap":
            bootstrap(cfg, engine)
        elif step == "backup":
            backup(cfg, engine)
        elif step == "activate":
            activate(engine)
        elif step == "compare":
            compare(engine)
        else:
            raise ValueError("Unknown step")
    finally:
        engine.dispose()
