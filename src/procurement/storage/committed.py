"""Read and verify one fixed selection of successful attempts, never raw failed data."""

import json
from dataclasses import dataclass
from datetime import date, timedelta

import pyarrow.parquet as pq

from procurement.bronze.paths import dataset_prefix
from procurement.common.catalog import ResourceDefinition
from procurement.common.settings import settings
from procurement.ingestion.coverage import read_coverage
from procurement.ingestion.engine.metadata import calculate_content_hash


@dataclass(frozen=True)
class CommittedDay:
    source_date: date
    run_id: str
    expected_records: int
    files: tuple[tuple[str, str], ...]


def layered_days(definition: ResourceDefinition, start: date, end: date):
    """Freeze the PostgreSQL commit list, including days without a published commit."""
    from procurement.bootstrap import get_metadata_service
    from procurement.metadata.models import PartitionIdentity

    if start > end or settings.OBJECT_STORAGE_BUCKET != "bronze":
        raise ValueError("Expected ordered dates and the bronze bucket")
    identity = definition.identity
    dates = [start + timedelta(days=i) for i in range((end - start).days + 1)]
    views = get_metadata_service().get_snapshot(
        [PartitionIdentity(identity.source, identity.resource, d) for d in dates]
    )
    by_day = {v.partition.identity.source_date: v for v in views if v.commit is not None}
    for day in dates:
        view = by_day.get(day)
        if view is None:
            yield day, None
            continue
        files = []
        runs = set()
        for f in view.files:
            prefix = f"vneps/{f.table_name}/source_date={day}/run_id="
            if (
                f.bucket != "bronze"
                or f.table_name not in definition.tables
                or not f.object_key.startswith(prefix)
            ):
                raise ValueError(f"Unexpected Bronze file at {day}")
            runs.add(f.object_key[len(prefix) :].split("/")[0])
            files.append((f.table_name, f"{f.bucket}/{f.object_key}"))
        if (
            len(runs) > 1
            or len(files) != view.commit.file_count
            or sum(f.row_count for f in view.files) != view.commit.record_count
        ):
            raise ValueError(f"Inconsistent Bronze manifest at {day}")
        run_id = next(iter(runs), str(view.commit.attempt_id))
        yield day, CommittedDay(day, run_id, view.commit.record_count, tuple(files))


def select_committed_days(
    fs,
    definition: ResourceDefinition,
    start: date,
    end: date,
    *,
    dataset: str = "muasamcong",
    workers: int = 16,
    runs=None,
) -> tuple[CommittedDay, ...]:
    selected = []
    if settings.LAYERED_STORAGE:
        for source_date, selection in layered_days(definition, start, end):
            if selection is None:
                raise ValueError(
                    f"No committed attempt: {definition.identity.resource}/{source_date}"
                )
            selected.append(selection)
        return tuple(selected)
    for day in read_coverage(fs, definition.identity, start, end, workers=workers, runs=runs):
        if day.effective is None:
            raise ValueError(
                f"No committed attempt: {definition.identity.resource}/{day.source_date}"
            )
        attempt = day.effective
        files = []
        for table in definition.tables:
            prefix = (
                f"{dataset_prefix(settings.OBJECT_STORAGE_BUCKET, dataset)}/{table}/"
                f"source_date={day.source_date}/run_id={attempt.run_id}"
            )
            files.extend((table, key) for key in sorted(fs.glob(f"{prefix}/*.parquet")))
        selected.append(
            CommittedDay(day.source_date, attempt.run_id, attempt.bronze_records, tuple(files))
        )
    return tuple(selected)


def iter_committed_records(fs, selection: tuple[CommittedDay, ...], *, verify_hash: bool = False):
    """Selection is frozen for the whole read, including resources with multiple tables."""
    for day in selection:
        count = 0
        for table, key in day.files:
            with fs.open(key, "rb") as file:
                parquet = pq.ParquetFile(file)
                for batch in parquet.iter_batches(batch_size=1024):
                    for record in batch.to_pylist():
                        if (
                            record["run_id"] != day.run_id
                            or str(record["source_date"])[:10] != day.source_date.isoformat()
                        ):
                            raise ValueError(f"Bronze lineage mismatch in {key}")
                        if verify_hash:
                            payload = record["payload"]
                            if isinstance(payload, str):
                                payload = json.loads(payload)
                            if calculate_content_hash(payload) != record["content_hash"]:
                                raise ValueError(f"Bronze content hash mismatch in {key}")
                        count += 1
                        yield table, record
        if count != day.expected_records:
            raise ValueError(
                f"Bronze count mismatch for {day.source_date}/{day.run_id}: "
                f"expected={day.expected_records}, actual={count}"
            )


def verify_committed(fs, selection: tuple[CommittedDay, ...]) -> dict[str, int]:
    records = sum(1 for _ in iter_committed_records(fs, selection, verify_hash=True))
    return {
        "days": len(selection),
        "files": sum(len(day.files) for day in selection),
        "records": records,
    }
