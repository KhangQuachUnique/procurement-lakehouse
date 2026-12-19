from datetime import date
from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest

from procurement.bronze.paths import bronze_attempt_prefix
from procurement.common.settings import settings
from procurement.gold.source import load_silver_views
from procurement.silver.control.release import _verified_inputs, check_revision_keys
from procurement.silver.nso import bronze
from procurement.silver.shadow import replay_scope


def test_layout_opt_in_and_bucket_guard(monkeypatch):
    kwargs = {"table_name": "project_detail", "source_date": date(2025, 1, 1), "run_id": "r1"}
    monkeypatch.setattr(settings, "LAYERED_STORAGE", False)
    legacy = bronze_attempt_prefix(bucket="old", **kwargs)
    assert legacy == "old/bronze/muasamcong/project_detail/source_date=2025-01-01/run_id=r1"
    monkeypatch.setattr(settings, "LAYERED_STORAGE", True)
    with pytest.raises(ValueError, match="bucket"):
        bronze_attempt_prefix(bucket="old", **kwargs)
    assert bronze_attempt_prefix(bucket="bronze", **kwargs) == legacy.replace(
        "old/bronze/muasamcong", "bronze/vneps"
    )


def test_protect_namespace_and_scope():
    cfg = SimpleNamespace(
        iceberg_namespace="silver_spark", iceberg_catalog_name="silver", s3_bucket="bronze"
    )
    with pytest.raises(ValueError, match="isolated"):
        replay_scope(None, None, cfg, [])
    cfg.iceberg_namespace = "shadow_a"
    with pytest.raises(ValueError, match="Missing"):
        replay_scope(None, None, cfg, [])


def test_missing_pins_and_ambiguous_revision_fail_closed():
    with pytest.raises(ValueError, match="Missing Silver snapshot"):
        load_silver_views(MagicMock(), snapshot_ids={})
    spark = MagicMock()
    spark.sql.return_value.first.return_value = ("duplicate",)
    with pytest.raises(ValueError, match="Ambiguous"):
        check_revision_keys(spark, "shadow_a", {"project_revision": 1})


@pytest.mark.parametrize("status", ["FAILED", "RUNNING", "SKIPPED_EMPTY"])
def test_unverified_receipts_never_release(status):
    engine = MagicMock()
    row = SimpleNamespace(
        resource="project",
        source_date=date(2025, 1, 1),
        input_commit_id="abc",
        transform_version="v1",
        status=status,
        snapshot_map_json="{}",
        metrics_json="{}",
    )
    engine.connect.return_value.__enter__.return_value.execute.return_value.all.return_value = [row]
    with pytest.raises(ValueError, match="Incomplete|Unverified"):
        _verified_inputs(engine, "shadow_x", {})


def test_nso_manifest_last_and_corruption(monkeypatch):
    fs = MagicMock()
    objects = {}

    def put(*, Bucket, Key, Body, IfNoneMatch):
        assert IfNoneMatch == "*" and Bucket + "/" + Key not in objects
        objects[Bucket + "/" + Key] = Body

    fs.exists.side_effect = objects.__contains__
    fs.cat_file.side_effect = objects.__getitem__
    fs.call_s3.side_effect = lambda op, **kwargs: put(**kwargs)
    with pytest.raises(ValueError, match="Incomplete"):
        bronze.archive_inputs(fs, {})
    assert not objects
    monkeypatch.setattr(bronze, "validate_bundle", lambda files: None)
    files = {"V03.10": b"raw"}
    version = bronze.archive_inputs(fs, files)
    assert list(objects)[-1] == f"bronze/nso/releases/{version}.json"
    assert bronze.archive_inputs(fs, files) == version
    assert bronze.load_inputs(fs, version) == files
    objects[next(iter(objects))] = b"corrupt"
    for operation, arg in [(bronze.load_inputs, version), (bronze.archive_inputs, files)]:
        with pytest.raises(ValueError, match="checksum"):
            operation(fs, arg)
    assert fs.call_s3.call_count == 2


def test_layered_readers_pin_pg_files_and_ignore_globs(monkeypatch):
    from procurement import bootstrap
    from procurement.quality.audit import frozen_selection
    from procurement.watcher import policy, service

    day = date(2025, 1, 1)
    key = f"vneps/project_detail/source_date={day}/run_id=r1/data.parquet"
    file = SimpleNamespace(
        bucket="bronze", table_name="project_detail", object_key=key, row_count=3
    )
    view = SimpleNamespace(
        partition=SimpleNamespace(identity=SimpleNamespace(source_date=day)),
        commit=SimpleNamespace(record_count=3, file_count=1, attempt_id="r1"),
        files=(file,),
    )
    metadata = MagicMock()
    metadata.get_snapshot.return_value = [view]
    monkeypatch.setattr(bootstrap, "get_metadata_service", lambda: metadata)
    monkeypatch.setattr(settings, "LAYERED_STORAGE", True)
    monkeypatch.setattr(settings, "OBJECT_STORAGE_BUCKET", "bronze")
    selection = frozen_selection(None, "project", day, day)[0]
    assert selection["files"] == [["project_detail", "bronze/" + key]]
    manifest = service._snapshot_to_manifest(view)
    assert service.selection_for(None, "project", manifest) == policy.selection_for(
        None, "project", manifest
    )
    manifest.run_id = "old"
    with pytest.raises(ValueError, match="changed"):
        policy.selection_for(None, "project", manifest)
    file.bucket = "old"
    with pytest.raises(ValueError, match="Unexpected"):
        frozen_selection(None, "project", day, day)
