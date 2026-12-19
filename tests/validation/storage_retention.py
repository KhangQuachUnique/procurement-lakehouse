"""Read-only check for Bronze objects beyond PostgreSQL commit history."""

import hashlib
import io
import json
from collections import Counter, defaultdict

import pyarrow.parquet as pq

from procurement.common.settings import settings
from procurement.storage.object_store import create_s3_filesystem
from tests.validation.storage_inventory import manifest_files, objects


def content(blob):
    parquet = pq.ParquetFile(io.BytesIO(blob))
    keys = ["source_date", "source_id", "source_version", "payload"]
    if not {"source_date", "source_id", "payload"} <= set(parquet.schema_arrow.names):
        raise ValueError("Unexpected Bronze schema")
    result = Counter()
    for chunk in parquet.iter_batches(columns=keys, batch_size=512):
        for row in chunk.to_pylist():
            payload = json.loads(row["payload"])
            values = [str(row["source_date"]), row["source_id"], row.get("source_version"), payload]
            result[
                row["source_id"],
                hashlib.sha256(
                    json.dumps(values, sort_keys=True, separators=(",", ":")).encode()
                ).digest(),
            ] += 1
    return result


def main():
    rows, _, attempts, invalid = manifest_files()
    assert invalid == 0
    fs = create_s3_filesystem()
    bucket = settings.OBJECT_STORAGE_BUCKET
    committed = {r.object_key for r in rows}
    groups = defaultdict(list)
    for r in rows:
        if r.active:
            groups[r.object_key.partition("/run_id=")[0]].append(r)
    outside = defaultdict(list)
    other = Counter()
    for key, size in objects(fs, bucket):
        if key in committed:
            continue
        if key.startswith("bronze/") and key.endswith(".parquet"):
            outside[key.partition("/run_id=")[0]].append((key, size))
        elif key.startswith("bronze/"):
            other[key.split("/")[2]] += 1
    counts = Counter()
    print("OTHER", json.dumps(other), flush=True)
    for prefix, files in outside.items():
        current = Counter()
        for r in groups[prefix]:
            blob = fs.cat_file(f"{bucket}/{r.object_key}")
            assert isinstance(blob, bytes)
            assert hashlib.sha256(blob).hexdigest() == r.sha256
            current.update(content(blob))
        for key, size in files:
            blob = fs.cat_file(f"{bucket}/{key}")
            assert isinstance(blob, bytes)
            assert len(blob) == size
            run = key.partition("/run_id=")[2].split("/")[0].replace("-", "").lower()
            status = attempts.get(run, "unmatched")
            try:
                raw = content(blob)
            except (ValueError, TypeError):
                counts["unreadable"] += 1
                print("REVIEW", key.split("/")[:4], flush=True)
                continue
            difference = raw - current
            missing = difference.total()
            known_ids = {source_id for source_id, _ in current if source_id}
            absent = sum(
                n for (source_id, _), n in difference.items() if source_id not in known_ids
            )
            counts["source_id_not_confirmed"] += absent
            counts["files"] += 1
            counts["rows"] += raw.total()
            counts["unmatched_rows"] += missing
            counts[status + ("_review" if missing or not current else "_covered")] += 1
            print(
                json.dumps(
                    {
                        "scope": prefix,
                        "source_id_not_confirmed": absent,
                        "decision": "retain_review"
                        if missing or not current
                        else "omit_from_new_bronze",
                        "attempt": status,
                        "object_sha256": hashlib.sha256(blob).hexdigest(),
                        "bytes": size,
                        "rows": raw.total(),
                        "current": current.total(),
                        "outside_current": missing,
                    }
                ),
                flush=True,
            )
    print("SUMMARY", json.dumps(counts))


if __name__ == "__main__":
    main()
