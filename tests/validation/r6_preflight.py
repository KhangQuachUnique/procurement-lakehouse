"""Read-only comparison of the legacy source and the R5 candidate before routing."""

import json
from collections import Counter
from pathlib import Path

import s3fs
from sqlalchemy import text

from procurement.gold.control.releases import GoldReleaseStore
from procurement.gold.period_v4 import YTD
from procurement.silver.runner import _create_pg_engine
from procurement.spark.config import SparkSilverSettings
from procurement.storage.layers import LayerBuckets
from tests.validation.r5_final import settings
from tests.validation.r5_verify import NS


def inventory(engine):
    with engine.begin() as db:
        db.execute(text("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY"))
        pointers = {
            (s, r, d): str(c) if c else None
            for s, r, d, c in db.execute(
                text("""
            SELECT source,resource,source_date,current_commit_id FROM bronze_meta.partitions
        """)
            )
        }
        files = {
            (c, n): (h, size, b, k)
            for c, n, h, size, b, k in db.execute(
                text("""
            SELECT commit_id,file_number,sha256,size_bytes,bucket,object_key FROM bronze_meta.commit_files
        """)
            )
        }
    if not pointers or not files:
        raise ValueError("Empty Bronze inventory")
    return pointers, files


def compare(origin, candidate):
    old, files = origin
    new, mapped = candidate
    layout = LayerBuckets()
    different = Counter(
        k[1] for k in old.keys() | new.keys() if not old.get(k) or old[k] != new.get(k)
    )
    delta = sum(
        mapped.get(key) != (h, size, layout.bronze, layout.bronze_key(path))
        for key, (h, size, _, path) in files.items()
    )
    return {
        "pointers": len(old),
        "changed_or_missing": dict(different),
        "files": len(files),
        "unmapped_or_changed_files": delta,
        "extra_files": len(mapped.keys() - files.keys()),
        "after_cutoff": dict(Counter(r for (_, r, d), v in old.items() if d > YTD and v)),
    }


def main():
    cfg = settings()
    source = SparkSilverSettings.from_environment(load_dotenv_file=True)
    if source.app_database_url == cfg.app_database_url or source.s3_endpoint == cfg.s3_endpoint:
        raise ValueError("Require isolated candidate")
    legacy = _create_pg_engine(source.app_database_url)
    shadow = _create_pg_engine(cfg.app_database_url)
    try:
        report = compare(inventory(legacy), inventory(shadow))
        fs = s3fs.S3FileSystem(
            key=cfg.s3_access_key, secret=cfg.s3_secret_key, endpoint_url=cfg.s3_endpoint
        )
        buckets = sorted(fs.ls("", detail=False))
        if buckets != ["bronze", "gold", "silver"]:
            raise ValueError("Unexpected candidate buckets")
        report["roots"] = {b: sorted(fs.ls(b, detail=False)) for b in buckets}
        evidence = json.loads(Path("docs/refactor/runtime/r5_final.json").read_text())
        release = GoldReleaseStore(shadow).active(NS)
        prior = evidence["releases"][NS]
        report["gold_unchanged"] = bool(
            release
            and release.run_id == prior["run"]
            and release.snapshots == prior["snapshots"]
            and release.fingerprint == prior["fingerprint"]
        )
        print(json.dumps(report, indent=2, sort_keys=True))
        if (
            any(
                report[k]
                for k in ("changed_or_missing", "unmapped_or_changed_files", "extra_files")
            )
            or not report["gold_unchanged"]
        ):
            raise SystemExit("Hold routing: candidate differs")
    finally:
        legacy.dispose()
        shadow.dispose()


if __name__ == "__main__":
    main()
