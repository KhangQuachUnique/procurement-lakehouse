"""Independent checks of the pinned R5 shadow, with aggregate-only diagnostics."""

import json
from pathlib import Path
from tempfile import mkdtemp

from procurement.gold.annual_v4 import OUTPUTS, stage_key
from procurement.gold.control.releases import GoldReleaseStore
from procurement.gold.control.v4_backup import backup_serving, restore_frames
from procurement.gold.marts.serving_v4 import publish_annual
from procurement.gold.period_v4 import YTD
from procurement.spark.spark_session import build_spark_session
from procurement.storage.layers import LayerBuckets
from tests.validation.gold_v4_review import review

NS = "shadow_v4_ytd"
RESTORE = "shadow_r5_recovery"


def diagnose(spark, pins, ns, engine):
    for name in ("contract_revision", "result_revision", "award_lot"):
        spark.read.option("snapshot-id", str(pins[name])).table(
            f"silver.{ns}.{name}"
        ).createOrReplaceTempView(name)
    s02 = (
        spark.sql("""
        SELECT count(*) repeated, sum(n-1) extra, count_if(n<>days) same_day,
               count_if(hashes<>1) changed_content, count_if(ids>1 OR versions>1) changed_key
        FROM (SELECT revision_id,count(*) n,count(distinct source_date) days,
          count(distinct content_hash) hashes,count(distinct source_contract_id) ids,
          count(distinct contract_version) versions FROM contract_revision
          GROUP BY revision_id HAVING count(*)>1)
    """)
        .first()
        .asDict()
    )
    print("S02", s02)
    if s02["same_day"] or s02["changed_content"] or s02["changed_key"]:
        raise ValueError("Contract observation conflict")
    g07 = spark.sql("""
        WITH candidates AS (
          SELECT notify_no, min(result_id) first_id,max(result_id) last_id,
            min(if(year(public_date)<2026,result_id,null)) old_min,
            max(if(year(public_date)<2026,result_id,null)) old_max,
            count(distinct notify_id) notices, count(distinct notify_version) versions,
            count(distinct bid_id) bids, count_if(notify_id is null) missing
          FROM result_revision WHERE notify_no is not null AND public_date<='2026-10-31'
          GROUP BY notify_no HAVING old_min=old_max AND max(year(public_date))=2026
        )
        SELECT year(r.public_date) yr,c.first_id<>c.last_id different_result,
          c.notices>1 different_notice,c.versions>1 different_version,c.bids>1 different_bid,
          c.missing>0 missing_id,count(distinct r.notify_no) groups_n,
          count(*) lots,sum(l.winning_price) vnd, collect_set(r.notify_no) sample
        FROM candidates c JOIN result_revision r USING(notify_no)
        JOIN award_lot l ON l.revision_id=r.revision_id
        WHERE r.public_date BETWEEN '2023-01-01' AND '2025-12-31'
          AND (c.first_id<>c.last_id OR l.winning_price=618425000)
          AND r.status_raw='IS_PUBLISH' AND (l.status IS NULL OR l.status='1')
          AND l.currency='VND' AND l.winning_price>0 AND l.winning_price<=50000000000000
          AND (l.lot_price IS NULL OR l.lot_price<=0 OR l.winning_price<=2*l.lot_price)
        GROUP BY 1,2,3,4,5,6 ORDER BY 1,2,3,4,5,6
    """).collect()
    samples = {n for row in g07 for n in row.sample}
    raw = raw_identity(spark, engine, samples)
    return {
        "s02": s02,
        "g07": [{k: v for k, v in r.asDict().items() if k != "sample"} for r in g07],
        "bronze_check": raw,
    }


def raw_identity(spark, engine, numbers):
    from pyspark.sql import functions as F

    from procurement.silver.bronze_reader import read_bronze_parquet
    from procurement.silver.control.manifest import resolve_bronze_manifests
    from tests.validation.r5_seed import CUTOFF, FIRST

    if not numbers:
        raise ValueError("No historical overlap to verify")
    keys = {"id": "result_id", "notifyNo": "notify_no", "notifyId": "notify_id", "bidId": "bid_id"}
    silver = (
        spark.table("result_revision")
        .where(F.col("notify_no").isin(list(numbers)))
        .select("source_date", "content_hash", *keys.values())
        .cache()
    )
    try:
        days = resolve_bronze_manifests(engine, "contractor_result", FIRST, CUTOFF)
        dates = silver.select("source_date").distinct().collect()
        files = [f.s3a_uri for row in dates for f in days[row.source_date].files]
        raw = read_bronze_parquet(spark, files).select("source_date", "content_hash", "payload")
        pairs = silver.join(raw, ["source_date", "content_hash"], "left")
        invalid = F.col("payload").isNull()
        for field, col in keys.items():
            value = F.trim(
                F.coalesce(
                    F.get_json_object("payload", f"$.bideContractorInputResultDTO.{field}"),
                    F.get_json_object("payload", f"$.{field}"),
                )
            )
            invalid = invalid | (~F.when(value != "", value).eqNullSafe(F.col(col)))
        check = pairs.agg(F.count("*"), F.count_if(invalid)).first()
        if check[0] != silver.count() or check[1]:
            raise ValueError("Historical identity mismatch with Bronze")
        return {"notices": len(numbers), "revisions": check[0], "mismatches": check[1]}
    finally:
        silver.unpersist()


def verify(cfg, engine, root, ns):
    pins = json.loads((root / "silver.json").read_text())["pins"]
    release = GoldReleaseStore(engine).active(NS)
    if not release:
        raise ValueError("No serving pointer")
    out = Path(mkdtemp(prefix="review-", dir=root))
    spark = build_spark_session(cfg, layers=LayerBuckets())
    spark.sparkContext.setLogLevel("ERROR")
    try:
        backup = out / "backup.zip"
        backup_serving(spark, release, NS, backup, catalog="gold")
        years = (2023, 2024, 2025, 2026)
        frames = restore_frames(spark, backup, years)
        counts = {}
        for name, frame in frames.items():
            sid = release.snapshots[f"{NS}.{name}"]
            original = spark.read.option("snapshot-id", str(sid)).table(f"gold.{NS}.{name}")
            rows = original.select(*frame.columns).collect()
            if sorted(rows) != sorted(frame.collect()):
                raise ValueError(f"Restore mismatch {name}")
            counts[name] = len(rows)
            (out / f"{name}.json").write_text(
                json.dumps([r.asDict() for r in rows], default=str, ensure_ascii=False)
            )
        print("BACKUP_OK", counts)
        for mode, names in OUTPUTS.items():
            key = stage_key(mode, pins, f"silver.{ns}", YTD)
            for name in names:
                (out / name).symlink_to(root / NS / "cache" / key / name, target_is_directory=True)
        review(out, out, out / "review.zip", ytd=True)
        recovered = publish_annual(
            spark,
            engine,
            frames,
            namespace=RESTORE,
            years=years,
            silver_snapshots=pins,
            silver_namespace=ns,
            catalog="gold",
        )
        if recovered.fingerprint != release.fingerprint:
            raise ValueError("Recovery fingerprint mismatch")
        checks = diagnose(spark, pins, ns, engine)
        report = dict(
            **checks, rows=counts, run=release.run_id, recovery=recovered.run_id, review=out.name
        )
        (root / "checks.json").write_text(json.dumps(report, indent=2, default=str))
        print("CHECKS_OK", out.name)
    finally:
        spark.stop()


def trino(engine, root):
    from tests.validation.gold_o01_shadow import trino_query

    report = json.loads((root / "checks.json").read_text())
    store = GoldReleaseStore(engine)
    current, restored = store.active(NS), store.active(RESTORE)
    if not current or not restored:
        raise ValueError("Missing release")
    if current.run_id != report["run"] or restored.run_id != report["recovery"]:
        raise ValueError("Release changed")
    for name in report["rows"]:
        a = current.trino_relation("gold", NS, name)
        b = restored.trino_relation("gold", RESTORE, name)
        for left, right in [(a, b), (b, a)]:
            result = trino_query(
                "http://127.0.0.1:38085",
                f"SELECT count(*) FROM (SELECT * FROM {left} EXCEPT ALL SELECT * FROM {right})",
            )
            if result != [[0]]:
                raise ValueError(f"Trino mismatch {name}")
        print("TRINO_OK", name)


def rebuild(cfg, engine, root, ns):
    """Recompute all groups in a separate cache, with a different shuffle width."""
    from procurement.gold.annual_v4 import build_annual_frames, reduce_annual
    from procurement.gold.core.economy import economic_indicators
    from procurement.gold.marts.serving_v4 import _checked_rows

    silver = json.loads((root / "silver.json").read_text())
    nso = json.loads((root / "nso.json").read_text())
    release = GoldReleaseStore(engine).active(NS)
    if not release:
        raise ValueError("Missing reference release")
    cache = root / "rebuild" / silver["release"]
    spark = build_spark_session(
        cfg.model_copy(update={"spark_shuffle_partitions": 32, "spark_master": "local[4]"}),
        layers=LayerBuckets(),
    )
    spark.sparkContext.setLogLevel("ERROR")
    try:
        groups = reduce_annual(
            spark, cache, silver["pins"], catalog="silver", silver_namespace=ns, end=YTD
        )
        facts = economic_indicators(spark, root / "nso", nso["release"])
        years = (2023, 2024, 2025, 2026)
        frames = build_annual_frames(groups, facts, years)
        rows = _checked_rows(frames, years)
        counts = {}
        for name, batch in rows.items():
            sid = release.snapshots[f"{NS}.{name}"]
            original = spark.read.option("snapshot-id", str(sid)).table(f"gold.{NS}.{name}")
            expected = original.select(*frames[name].columns).collect()
            if sorted(expected) != sorted(batch):
                raise ValueError(f"Rebuild mismatch {name}")
            counts[name] = len(batch)
        if GoldReleaseStore(engine).active(NS) != release:
            raise ValueError("Reference changed")
        (root / "parity.json").write_text(json.dumps({"run": release.run_id, "rows": counts}))
        print("REBUILD_OK", counts)
    finally:
        spark.stop()
