"""Read-only inventory. Include superseded commits and preserve empty partitions."""

import json
from collections import Counter

from sqlalchemy import text

from procurement.common.settings import settings
from procurement.silver.runner import _create_pg_engine
from procurement.spark.config import SparkSilverSettings
from procurement.storage.layers import LayerBuckets
from procurement.storage.object_store import create_s3_filesystem


def manifest_files():
    cfg = SparkSilverSettings.from_environment(load_dotenv_file=True)
    engine = _create_pg_engine(cfg.app_database_url)
    try:
        with engine.begin() as conn:
            conn.execute(text("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY"))
            rows = conn.execute(
                text("""
                SELECT f.commit_id, f.file_number, f.bucket, f.object_key, f.sha256, f.size_bytes, f.row_count,
                       f.table_name, p.current_commit_id IS NOT NULL AS active
                FROM bronze_meta.commit_files f LEFT JOIN bronze_meta.partitions p ON p.current_commit_id=f.commit_id
                ORDER BY f.bucket,f.object_key
            """)
            ).all()
            counts = conn.execute(
                text("""
                SELECT count(*),count(*) FILTER (WHERE c.record_count=0),count(*) FILTER (WHERE c.file_count=0)
                FROM bronze_meta.partitions p JOIN bronze_meta.commits c ON c.id=p.current_commit_id
            """)
            ).one()
            attempts = {
                attempt.hex: status
                for attempt, status in conn.execute(
                    text("SELECT id, status FROM bronze_meta.attempts")
                )
            }
            invalid = conn.scalar(
                text("""
                SELECT count(*) FROM bronze_meta.commits c LEFT JOIN (
                  SELECT commit_id, count(*) n, sum(row_count) records
                  FROM bronze_meta.commit_files GROUP BY commit_id
                ) f ON c.id=f.commit_id
                WHERE c.file_count<>coalesce(f.n,0) OR c.record_count<>coalesce(f.records,0)
            """)
            )
            return rows, tuple(counts), attempts, invalid
    finally:
        engine.dispose()


def objects(fs, bucket):
    options = {}
    while True:
        page = fs.call_s3("list_objects_v2", Bucket=bucket, **options)
        for item in page.get("Contents", []):
            yield item["Key"], item["Size"]
        if not page.get("IsTruncated"):
            return
        options = {"ContinuationToken": page["NextContinuationToken"]}


def main():
    rows, counts, attempts, invalid = manifest_files()
    fs = create_s3_filesystem()
    layout = LayerBuckets()
    src = settings.OBJECT_STORAGE_BUCKET
    buckets = set(fs.ls("", detail=False))
    out = {
        "current_commits": counts[0],
        "empty": counts[1],
        "no_files": counts[2],
        "files": len(rows),
        "active_files": sum(r.active for r in rows),
        "bytes": sum(r.size_bytes for r in rows),
        "existing_targets": sorted(
            buckets.intersection((layout.bronze, layout.silver, layout.gold))
        ),
        "inventory": {},
        "commit_count_mismatches": invalid,
        "unreferenced_by_attempt_status": Counter(),
        "unreferenced_parquet": 0,
        "unreferenced_parquet_bytes": 0,
    }
    expected = {r.object_key: r for r in rows}
    assert len(expected) == len(rows) and all(r.bucket == src for r in rows)
    targets = {layout.bronze_key(k) for k in expected}
    assert len(targets) == len(rows) and rows
    for bucket in (src, "warehouse"):
        groups = Counter()
        sizes = Counter()
        for key, size in objects(fs, bucket):
            group = key.split("/")[0]
            groups[group] += 1
            sizes[group] += size
            if (
                bucket == src
                and key.startswith("bronze/")
                and key.endswith(".parquet")
                and key not in expected
            ):
                run = key.partition("/run_id=")[2].split("/")[0].replace("-", "").lower()
                out["unreferenced_by_attempt_status"][attempts.get(run, "unmatched")] += 1
                out["unreferenced_parquet"] += 1
                out["unreferenced_parquet_bytes"] += size
            if bucket == src and key in expected:
                row = expected.pop(key)
                assert size == row.size_bytes and len(row.sha256) == 64
        out["inventory"][bucket] = {k: [n, sizes[k]] for k, n in groups.items()}
    out["missing"] = len(expected)
    print(json.dumps(out), flush=True)
    assert not expected and invalid == 0


if __name__ == "__main__":
    main()
