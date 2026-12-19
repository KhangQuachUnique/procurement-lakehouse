from dagster import resource

from procurement.storage.object_store import create_s3_filesystem


@resource
def object_storage(_context):
    """Use the same storage settings as the existing ingestion application."""
    from procurement.orchestration.layered import settings

    settings()  # Refuse manual jobs on an unconfigured or legacy storage target.
    return create_s3_filesystem()
