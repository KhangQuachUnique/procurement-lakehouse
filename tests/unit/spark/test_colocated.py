from unittest.mock import Mock

import pytest

from procurement.spark import colocated

HOST = "100.64.0.1"
WORKER = {"host": HOST, "state": "ALIVE", "memoryfree": 1800, "coresfree": 2}


def test_dagster_parent_predating_opt_in_and_explicit_local(monkeypatch, tmp_path):
    monkeypatch.setattr(colocated, "__file__", str(tmp_path / "src/procurement/spark/colocated.py"))
    monkeypatch.delenv("PIPELINE_K3S_HOST", raising=False)
    assert colocated.pipeline_host() is None
    (tmp_path / ".env").write_text(f"PIPELINE_K3S_HOST={HOST}\n")
    assert colocated.pipeline_host() == HOST
    monkeypatch.setenv("PIPELINE_K3S_HOST", "")
    assert colocated.pipeline_host() == ""


@pytest.mark.parametrize(
    ("workers", "active", "expected"),
    [
        ([WORKER], [], True),
        ([WORKER, dict(WORKER, state="DEAD")], [], True),
        ([], [], False),
        ([WORKER], [{"id": "busy"}], False),
        ([dict(WORKER, host="100.64.0.2")], [], False),
        ([WORKER, dict(WORKER, host="100.64.0.2")], [], False),
        ([dict(WORKER, memoryfree=1024)], [], False),
        ([dict(WORKER, coresfree=1)], [], False),
    ],
)
def test_local_storage_needs_one_idle_same_host_worker(workers, active, expected):
    state = {"workers": workers, "activeapps": active, "status": "ALIVE"}
    assert colocated.available(state, HOST) is expected


def test_missing_archive_uses_configured_local_backend(monkeypatch, tmp_path):
    monkeypatch.setenv("V4_RELEASE_DIR", str(tmp_path / "r6"))
    monkeypatch.setenv("PIPELINE_K3S_HOST", HOST)
    build = Mock()
    monkeypatch.setattr(colocated, "build_spark_session", build)
    cfg = Mock(spark_master="local[2]")
    colocated.pipeline_session(cfg)
    build.assert_called_once_with(cfg, layers=colocated.LayerBuckets())
