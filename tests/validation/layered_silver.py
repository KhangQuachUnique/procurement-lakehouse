"""Replay all resource types only inside the disposable storage rehearsal."""

from procurement.gold.source import load_silver_views
from procurement.silver.control.release import read_pins
from procurement.silver.shadow import replay_scope


def replay(spark, engine, cfg, manifests):
    ns = "shadow_vneps"
    cfg = cfg.model_copy(
        update={"iceberg_catalog_name": "silver", "iceberg_namespace": ns, "s3_bucket": "bronze"}
    )
    release, written = replay_scope(spark, engine, cfg, manifests)
    assert written == sum(m.expected_records for m in manifests)
    assert replay_scope(spark, engine, cfg, manifests) == (release, 0)
    pins = read_pins(engine, ns, release)
    assert len(pins) == 21
    views = load_silver_views(spark, catalog="silver", silver_namespace=ns, snapshot_ids=pins)
    assert views["package_revision"].count() > 0
    assert "notify_id" in views["result_revision"].columns
    # Simulate a committed empty refresh after publication, then reopen both releases.
    from dataclasses import replace

    empty = [
        replace(m, commit_id="fixture-empty", expected_records=0, expected_files=0, files=())
        if m.resource == "project"
        else m
        for m in manifests
    ]
    second, count = replay_scope(spark, engine, cfg, empty)
    assert count == 0 and second != release
    assert read_pins(engine, ns, second) == read_pins(engine, ns, release) == pins
    print("EMPTY_PRESERVED_OK", second, flush=True)
    print("RELEASE_OK", len(pins), written, release, flush=True)
    from procurement.watcher.observation_replay import _read_pinned
    from procurement.watcher.observations import append_observations

    files = {
        f.s3a_uri: (m.commit_id, m.source_date, f.row_count, f.sha256)
        for m in manifests
        if m.resource == "bid_opening"
        for f in m.files
    }
    captures = _read_pinned(spark, files)
    try:

        def observe():
            return append_observations(
                spark, captures, catalog="silver", namespace="shadow_observed"
            )

        count = observe()
        assert count > 0 and observe() == 0
        print("OPENING_OK", count, flush=True)
    finally:
        captures.unpersist()


def bronze_replay(engine, target, cfg):
    from datetime import date
    from tempfile import TemporaryDirectory
    from types import SimpleNamespace
    from unittest.mock import patch
    from uuid import uuid4

    from procurement.common.settings import settings
    from procurement.ingestion.contracts import MaterializeDayRequest
    from procurement.ingestion.service import IngestionService
    from procurement.ingestion.sources.muasamcong.project.resource import create_project_spec
    from procurement.metadata.service import PostgresMetadataService
    from procurement.quality.audit import frozen_selection, selection_day
    from procurement.silver.control import resolve_bronze_manifests
    from procurement.storage.committed import verify_committed
    from procurement.watcher.service import selection_for
    from tests.integration.ingestion.test_service import FakeMockClient

    with TemporaryDirectory() as root, patch.object(settings, "LAYERED_STORAGE", True):
        client = FakeMockClient()
        service = IngestionService(
            metadata=PostgresMetadataService(engine),
            spec_factory=lambda _: create_project_spec(client),
            bucket="bronze",
            access_key=cfg.s3_access_key,
            secret_key=cfg.s3_secret_key,
            endpoint_url=cfg.s3_endpoint,
            fs=target,
            pipelines_dir=root,
        )
        day = date(2099, 1, 1)

        def run(refresh):
            return service.materialize_day(
                MaterializeDayRequest(
                    source_date=day, resource="project", refresh=refresh, request_id=uuid4()
                )
            )

        first = run(False)
        assert first.record_count == 1 and run(False).reused
        original = resolve_bronze_manifests(engine, "project", day, day)[day]
        assert original.files[0].object_key.startswith("vneps/project_detail/")
        with (
            patch.object(settings, "OBJECT_STORAGE_BUCKET", "bronze"),
            patch("procurement.bootstrap.get_metadata_service", return_value=service.metadata),
        ):
            selected = selection_day(frozen_selection(target, "project", day, day)[0])
            assert verify_committed(target, (selected,))["records"] == 1
            manifest = SimpleNamespace(source_date=day, run_id=selected.run_id, bronze_records=1)
            assert selection_for(target, "project", manifest) == selected
            print("AUDIT_WATCHER_OK", selected.expected_records, flush=True)
        client.empty = True
        assert run(True).record_count == 0
        client.empty = False
        assert run(True).record_count == 1
        later = resolve_bronze_manifests(engine, "project", day, day)[day]
        assert later.commit_id != original.commit_id
        assert target.exists("bronze/" + original.files[0].object_key)
        print("DLT_OK", original.files[0].table_name, flush=True)


def nso_replay(spark, target):
    import os
    from pathlib import Path
    from tempfile import TemporaryDirectory

    from procurement.silver.nso.bronze import archive_inputs, load_inputs
    from procurement.silver.nso.release import create_from_inputs, read_inputs, read_release

    files = read_inputs(Path(os.environ["NSO_DATASETS_ZIP"]), Path(os.environ["NSO_ANCHOR_CSV"]))
    version = archive_inputs(target, files)
    assert archive_inputs(target, files) == version
    raw = load_inputs(target, version)
    assert raw == files and len(raw) == 9
    with TemporaryDirectory() as root:
        archive = Path(root)

        def run():
            return create_from_inputs(spark, raw, archive, catalog="silver", namespace="shadow_nso")

        first = run()
        second = run()
        assert second["status"] == "NO_OP" and second["release"] == first["release"]
        assert read_release(spark, archive, str(first["release"])).count() == first["rows"]
        print("NSO_OK", version, first["rows"], flush=True)
