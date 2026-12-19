import hashlib
import os
import subprocess
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock

import pytest

from procurement.storage.bronze_migration import copy_verified
from procurement.storage.layers import LayerBuckets

KEY = "bronze/muasamcong/plan/source_date=2026-10-01/run_id=abc/part-1.parquet"
PAYLOAD = b"sample"


def test_copy_preserves_lineage_and_verifies_readback():
    layout = LayerBuckets()
    target = Mock()
    source = Mock()
    source.cat_file.return_value = PAYLOAD
    row = SimpleNamespace(
        bucket="old",
        object_key=KEY,
        commit_id="id",
        file_number=1,
        sha256=hashlib.sha256(PAYLOAD).hexdigest(),
        size_bytes=len(PAYLOAD),
    )
    key = "vneps/plan/source_date=2026-10-01/run_id=abc/part-1.parquet"
    assert layout.bronze_key(KEY) == key
    target.exists.return_value = False
    source.cat_file.return_value = b"broken"
    with pytest.raises(ValueError, match="Checksum"):
        copy_verified(source, target, row, layout)
    target.call_s3.assert_not_called()
    source.cat_file.return_value = PAYLOAD
    target.cat_file.return_value = PAYLOAD
    assert copy_verified(source, target, row, layout)
    target.call_s3.assert_called_once_with(
        "put_object", Bucket="bronze", Key=key, Body=PAYLOAD, IfNoneMatch="*"
    )
    target.exists.return_value = True
    assert not copy_verified(source, target, row, layout)
    target.cat_file.return_value = b"broken"
    with pytest.raises(ValueError, match="Checksum"):
        copy_verified(source, target, row, layout)
    target.call_s3.assert_called_once()


@pytest.mark.parametrize(
    "bad",
    [
        "../x",
        KEY.replace("plan/", "../"),
        KEY.replace("bronze/", ""),
        KEY.replace("parquet", "txt"),
    ],
)
def test_refuse_ambiguous_mapping(bad):
    with pytest.raises(ValueError):
        LayerBuckets().bronze_key(bad)


def test_trino_layered_config(tmp_path):
    with pytest.raises(ValueError):
        LayerBuckets(silver="gold")
    env = dict(
        os.environ,
        LAYERED_STORAGE="true",
        TRINO_RENDER_ONLY="true",
        TRINO_ETC_DIR=str(tmp_path),
        TRINO_DATA_DIR=str(tmp_path / "data"),
        SILVER_BUCKET="silver",
        GOLD_BUCKET="gold",
        OBJECT_STORAGE_ACCESS_KEY="dummy",
        OBJECT_STORAGE_SECRET_KEY="dummy",
    )
    subprocess.run(
        ["bash", str(Path(__file__).resolve().parents[2] / "infra/trino/entrypoint.sh")],
        env=env,
        check=True,
    )
    for cat in ("silver", "gold"):
        props = (tmp_path / "catalog" / f"{cat}.properties").read_text()
        assert f"iceberg.rest-catalog.warehouse=s3://{cat}\n" in props
    assert not (tmp_path / "catalog/lake.properties").exists()

    env["GOLD_BUCKET"] = "gold-v4"
    with pytest.raises(ValueError):
        LayerBuckets(gold="gold-v4")
    rejected = subprocess.run(
        ["bash", str(Path(__file__).resolve().parents[2] / "infra/trino/entrypoint.sh")],
        env=env,
        check=False,
    )
    assert rejected.returncode == 2


def test_layered_writer_rejects_legacy_bucket():
    from procurement.common.settings import Settings

    assert Settings(LAYERED_STORAGE=True, OBJECT_STORAGE_BUCKET="bronze").LAYERED_STORAGE
    with pytest.raises(ValueError, match="OBJECT_STORAGE_BUCKET"):
        Settings(LAYERED_STORAGE=True, OBJECT_STORAGE_BUCKET="legacy")


def test_preflight_rejects_stale_pointer_or_misrouted_file():
    from datetime import date

    from tests.validation.r6_preflight import compare

    day = ("muasamcong", "plan", date(2026, 10, 1))
    origin = ({day: "commit"}, {("commit", 1): ("digest", 12, "old", KEY)})
    candidate = (
        {day: "another"},
        {("commit", 1): ("digest", 12, "gold", LayerBuckets().bronze_key(KEY))},
    )
    report = compare(origin, candidate)
    assert report["changed_or_missing"] == {"plan": 1}
    assert report["unmapped_or_changed_files"] == 1
