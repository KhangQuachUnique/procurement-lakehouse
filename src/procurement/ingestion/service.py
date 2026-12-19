"""Ingestion service: core business use case for materializing a resource for a day."""

import re
from collections import Counter, defaultdict
from collections.abc import Callable
from datetime import UTC, datetime
from threading import Event, Thread
from typing import Any
from uuid import UUID, uuid4

import dlt
import pyarrow.parquet as pq
import s3fs

from procurement.bronze.dlt_writer import (
    DltBronzeWriter,
    create_bronze_destination,
)
from procurement.bronze.paths import dataset_prefix, physical_dataset
from procurement.bronze.verification import calculate_file_sha256
from procurement.bronze.writer import BufferedBronzeWriter
from procurement.common.dates import api_day_window
from procurement.common.errors import extract_http_status, sanitize_error_message
from procurement.ingestion.contracts import (
    MaterializeDayRequest,
    MaterializeDayResult,
)
from procurement.ingestion.engine.models import ResourceSpec
from procurement.ingestion.engine.pagination import iter_search_pages
from procurement.ingestion.engine.stats import PageStats
from procurement.metadata.contracts import MetadataService
from procurement.metadata.models import (
    CommitFileDescriptor,
    ErrorDescriptor,
    PageRecordDescriptor,
    PartitionIdentity,
)


def _pipeline_component(value: str) -> str:
    return re.sub(r"[^A-Za-z0-9_]+", "_", value).strip("_")


class IngestionService:
    """Orchestrates materializing a single resource partition for a single source date."""

    def __init__(
        self,
        *,
        metadata: MetadataService,
        spec_factory: Callable[[str], ResourceSpec],
        bucket: str,
        access_key: str,
        secret_key: str,
        endpoint_url: str | None = None,
        fs: s3fs.S3FileSystem | None = None,
        pipelines_dir: str | None = None,
    ):
        self.metadata = metadata
        self._spec_factory = spec_factory
        self.bucket = bucket
        self.access_key = access_key
        self.secret_key = secret_key
        self.endpoint_url = endpoint_url
        self.pipelines_dir = pipelines_dir

        if fs is not None:
            self.fs = fs
        elif (
            ":\\" in str(bucket)
            or ":/" in str(bucket)
            or str(bucket).startswith("file://")
            or "\\" in str(bucket)
            or (str(bucket).startswith("/") and not str(bucket).startswith("/procurement"))
        ):
            import fsspec

            self.fs = fsspec.filesystem("file", auto_mkdir=True)
        else:
            s3_client_kwargs: dict[str, Any] = {}
            if endpoint_url:
                s3_client_kwargs["endpoint_url"] = endpoint_url
            self.fs = s3fs.S3FileSystem(
                key=access_key,
                secret=secret_key,
                client_kwargs=s3_client_kwargs,
            )

    def materialize_day(self, request: MaterializeDayRequest) -> MaterializeDayResult:
        identity = PartitionIdentity(
            source=request.source,
            resource=request.resource,
            source_date=request.source_date,
        )

        begin_res = self.metadata.begin_or_reuse(
            identity,
            refresh=request.refresh,
            request_id=request.request_id,
            owner_id=request.owner_id,
            dagster_run_id=request.dagster_run_id,
        )

        if begin_res.reused:
            commit = begin_res.commit
            return MaterializeDayResult(
                source=request.source,
                resource=request.resource,
                source_date=request.source_date,
                reused=True,
                status="success",
                record_count=commit.record_count if commit else 0,
                file_count=commit.file_count if commit else 0,
                commit_id=commit.id if commit else None,
                attempt_id=begin_res.attempt.id if begin_res.attempt else None,
                metrics={"reused": True},
            )

        attempt = begin_res.attempt
        assert attempt is not None
        assert begin_res.lease is not None
        generation = begin_res.lease.generation
        run_id_str = str(attempt.id)

        heartbeat_stop = Event()
        heartbeat_errors: list[Exception] = []
        heartbeat_thread = None
        spec: ResourceSpec | None = None
        page_num = 0

        def renew_heartbeat():
            while not heartbeat_stop.wait(30):
                try:
                    self.metadata.renew_lease(
                        attempt.id,
                        owner_id=request.owner_id,
                        generation=generation,
                    )
                except Exception as exc:
                    heartbeat_errors.append(exc)
                    return

        try:
            spec = self._spec_factory(request.resource)
            if spec.strict_pagination:
                heartbeat_thread = Thread(target=renew_heartbeat, daemon=True)
                heartbeat_thread.start()
            pipeline_name = "_".join(
                (
                    _pipeline_component(spec.pipeline_name),
                    _pipeline_component(request.resource),
                    request.source_date.strftime("%Y%m%d"),
                    _pipeline_component(run_id_str[:8]),
                )
            )

            destination = create_bronze_destination(
                source_partition_date=request.source_date,
                run_id=run_id_str,
                bucket=self.bucket,
                access_key=self.access_key,
                secret_key=self.secret_key,
                endpoint_url=self.endpoint_url,
                dataset=spec.dataset_name,
            )

            dlt_pipeline_opts: dict[str, Any] = {}
            if self.pipelines_dir:
                dlt_pipeline_opts["pipelines_dir"] = self.pipelines_dir
            execution_cluster = request.resource == "contract_performance"
            if execution_cluster:
                # A unique attempt starts from source; PostgreSQL commits are the resume authority.
                dlt_pipeline_opts["restore_from_destination"] = False

            pipeline = dlt.pipeline(
                pipeline_name=pipeline_name,
                destination=destination,
                dataset_name=physical_dataset(spec.dataset_name),
                **dlt_pipeline_opts,
            )

            raw_writer = DltBronzeWriter(lambda: pipeline, batch_tables=execution_cluster)
            buffered_writer = BufferedBronzeWriter(raw_writer)

            window_from, window_to = api_day_window(request.source_date)
            page_num = 0
            total_records = 0
            search_count = 0
            record_counts = Counter()
            issue_counts = Counter()
            contract_codes = set()
            written_tables: Counter[str] = Counter()
            strict_pages = (
                iter_search_pages(
                    spec.fetch_page,
                    window_from=window_from,
                    window_to=window_to,
                    page_size=request.page_size,
                    search_key=spec.search_key,
                )
                if spec.strict_pagination
                else None
            )

            while True:
                # Renew heartbeat before each fetch
                self.metadata.renew_lease(
                    attempt.id,
                    owner_id=request.owner_id,
                    generation=generation,
                )

                page_start = datetime.now(UTC)
                if heartbeat_errors:
                    raise heartbeat_errors[0]
                if strict_pages is not None:
                    returned_page, page_data = next(strict_pages)
                    if returned_page != page_num:
                        raise ValueError("Unexpected strict page index")
                else:
                    page_data = spec.fetch_page(
                        page_number=page_num,
                        page_size=request.page_size,
                        window_from=window_from,
                        window_to=window_to,
                    )

                items = page_data.get("page", {}).get("content", [])
                stats = PageStats()
                errors: list[Any] = []

                bronze_items = list(
                    spec.iter_records(
                        search_items=items,
                        run_id=run_id_str,
                        source_date=request.source_date,
                        search_page=page_num,
                        errors=errors,
                        stats=stats,
                    )
                )

                if heartbeat_errors:
                    raise heartbeat_errors[0]
                search_count += len(items)
                record_counts.update(stats.record_counts)
                issue_counts.update(
                    code
                    for issue in stats.quality_observations
                    if (code := issue.get("code") or (issue.get("result") or {}).get("status"))
                )
                contract_codes.update(i["contractCode"] for i in items if i.get("contractCode"))
                table_batches: dict[str, list[Any]] = defaultdict(list)
                for item in bronze_items:
                    table_batches[item.table].append(item.record)

                if errors:
                    for err in errors:
                        raw_id = getattr(err, "error_id", None)
                        try:
                            err_uuid = UUID(hex=str(raw_id)) if raw_id else uuid4()
                        except (ValueError, TypeError):
                            err_uuid = uuid4()
                        self.metadata.record_error(
                            ErrorDescriptor(
                                id=err_uuid,
                                attempt_id=attempt.id,
                                stage=getattr(err, "stage", "extract"),
                                error_type=getattr(err, "error_type", "Error"),
                                message=getattr(err, "message", str(err)),
                                page_number=page_num,
                                source_record_id=getattr(err, "source_id", None),
                                http_status=getattr(err, "http_status", None),
                                details={},
                                occurred_at=getattr(err, "occurred_at", datetime.now(UTC)),
                            )
                        )
                    self.metadata.record_page(
                        PageRecordDescriptor(
                            attempt_id=attempt.id,
                            page_number=page_num,
                            page_size=request.page_size,
                            status="failed",
                            search_items=len(items),
                            bronze_records=0,
                            error_count=len(errors),
                            started_at=page_start,
                            completed_at=datetime.now(UTC),
                        )
                    )
                    buffered_writer.abort()
                    raise RuntimeError(
                        f"Extraction failed on page {page_num} with {len(errors)} error(s)"
                    )

                written_tables.update({name: len(rows) for name, rows in table_batches.items()})
                buffered_writer.write_page(table_batches)
                page_records = sum(len(records) for records in table_batches.values())
                total_records += page_records

                self.metadata.record_page(
                    PageRecordDescriptor(
                        attempt_id=attempt.id,
                        page_number=page_num,
                        page_size=request.page_size,
                        status="success",
                        search_items=len(items),
                        bronze_records=page_records,
                        error_count=0,
                        started_at=page_start,
                        completed_at=datetime.now(UTC),
                    )
                )

                total_pages = page_data.get("page", {}).get("totalPages", 1)
                page_num += 1
                if page_num >= total_pages or not items:
                    break

            buffered_writer.flush()

            # Inspect and verify written parquet files on storage
            if hasattr(self.fs, "invalidate_cache"):
                self.fs.invalidate_cache()
            clean_bucket = str(self.bucket).removeprefix("file://").replace("\\", "/")
            # Keep listing bounded to tables actually emitted by this attempt. A wildcard
            # before source_date makes S3 traverse unrelated resources and historical days.
            found_keys = sorted(
                key
                for table_name in sorted(written_tables)
                for key in self.fs.glob(
                    f"{dataset_prefix(clean_bucket, spec.dataset_name)}/{table_name}/"
                    f"source_date={request.source_date.isoformat()}/run_id={run_id_str}/*.parquet"
                )
            )

            commit_files: list[CommitFileDescriptor] = []
            for file_num, raw_key in enumerate(found_keys):
                full_key = str(raw_key).replace("\\", "/")
                # Extract relative object key (without bucket prefix)
                object_key = (
                    full_key.removeprefix(f"{clean_bucket}/")
                    .removeprefix(f"{self.bucket}/")
                    .lstrip("/")
                )
                table_name = object_key.split("/")[-4]

                with self.fs.open(full_key, "rb") as f:
                    raw_content = f.read()
                    content_bytes = (
                        raw_content.encode("utf-8")
                        if isinstance(raw_content, str)
                        else bytes(raw_content)
                    )
                    sha256 = calculate_file_sha256(content_bytes)
                    f.seek(0)
                    pq_file = pq.ParquetFile(f)
                    row_count = pq_file.metadata.num_rows

                commit_files.append(
                    CommitFileDescriptor(
                        commit_id=attempt.id,  # temporary placeholder; publish_commit assigns commit_id
                        file_number=file_num,
                        table_name=table_name,
                        bucket=self.bucket,
                        object_key=object_key,
                        row_count=row_count,
                        size_bytes=len(content_bytes),
                        sha256=sha256,
                        schema_version=1,
                    )
                )

            if heartbeat_errors:
                raise heartbeat_errors[0]
            verified_rows: Counter[str] = Counter()
            for descriptor in commit_files:
                verified_rows[descriptor.table_name] += descriptor.row_count
            if verified_rows != written_tables:
                raise ValueError("Bronze files do not match emitted records")
            metrics = {
                "records": total_records,
                "files": len(commit_files),
                "search_items": search_count,
                "record_counts": dict(record_counts),
                "quality_counts": dict(issue_counts),
                "distinct_contracts": len(contract_codes),
                "pages": page_num,
            }
            commit = self.metadata.publish_commit(
                attempt.id,
                owner_id=request.owner_id,
                generation=generation,
                expected_base_commit_id=attempt.base_commit_id,
                record_count=total_records,
                files=commit_files,
                verification={"files_verified": len(commit_files), **metrics},
            )

            return MaterializeDayResult(
                source=request.source,
                resource=request.resource,
                source_date=request.source_date,
                reused=False,
                status="success",
                record_count=commit.record_count,
                file_count=commit.file_count,
                commit_id=commit.id,
                attempt_id=attempt.id,
                metrics=metrics,
            )

        except BaseException as exc:
            if spec is not None and spec.strict_pagination:
                self.metadata.record_error(
                    ErrorDescriptor(
                        id=uuid4(),
                        attempt_id=attempt.id,
                        stage="ingestion",
                        error_type=type(exc).__name__,
                        message=sanitize_error_message(str(exc)),
                        page_number=page_num,
                        http_status=extract_http_status(exc),
                        details=getattr(exc, "diagnostics", {}),
                        occurred_at=datetime.now(UTC),
                    )
                )
            self.metadata.fail_attempt(
                attempt.id,
                owner_id=request.owner_id,
                generation=generation,
                reason=sanitize_error_message(str(exc)),
            )
            raise

        finally:
            heartbeat_stop.set()
            if heartbeat_thread is not None:
                heartbeat_thread.join(timeout=15)
