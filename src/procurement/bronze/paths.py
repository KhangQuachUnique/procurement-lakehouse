"""Layout rules and path templates for Bronze storage."""

from datetime import date

from procurement.common.settings import settings


def physical_dataset(dataset: str) -> str:
    if not settings.LAYERED_STORAGE:
        return dataset
    if dataset != "muasamcong":
        raise ValueError("Unknown layered Bronze dataset")
    return "vneps"


def bronze_root(bucket: str) -> str:
    if not settings.LAYERED_STORAGE:
        return f"{bucket}/bronze"
    if bucket != "bronze" and not bucket.startswith("/"):
        raise ValueError("Layered ingestion requires the bronze bucket")
    return bucket


def dataset_prefix(bucket: str, dataset: str) -> str:
    return f"{bronze_root(bucket)}/{physical_dataset(dataset)}"


def bronze_attempt_prefix(
    *,
    bucket: str,
    dataset: str = "muasamcong",
    table_name: str,
    source_date: date,
    run_id: str,
) -> str:
    """Return prefix path for an attempt's files on object storage."""
    return f"{dataset_prefix(bucket, dataset)}/{table_name}/source_date={source_date.isoformat()}/run_id={run_id}"


def bronze_layout_template() -> str:
    """Return DLT filesystem layout template."""
    return "{table_name}/source_date={source_date}/run_id={run_id}/{load_id}.{file_id}.{ext}"
