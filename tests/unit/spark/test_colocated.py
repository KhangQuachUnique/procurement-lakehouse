import io
import json
from unittest.mock import Mock

import pytest

from procurement.spark import colocated

HOST = "127.0.0.1"
WORKER = {"host": HOST, "state": "ALIVE", "memoryfree": 4096, "coresfree": 6}


def cluster(*workers, active=(), status="ALIVE"):
    return {"workers": list(workers), "activeapps": list(active), "status": status}


@pytest.fixture
def archive(monkeypatch, tmp_path):
    monkeypatch.setenv("V4_RELEASE_DIR", str(tmp_path / "r6"))
    monkeypatch.setenv("PIPELINE_K3S_HOST", HOST)
    minor = f"{colocated.sys.version_info.major}{colocated.sys.version_info.minor}"
    path = tmp_path / "k3s" / f"python{minor}.tar.gz"
    path.parent.mkdir()
    path.touch()
    return path


@pytest.fixture
def build(monkeypatch):
    mock = Mock()
    monkeypatch.setattr(colocated, "build_spark_session", mock)
    monkeypatch.setattr(colocated, "sleep", lambda _: None)
    return mock


def answer(monkeypatch, *states):
    replies = iter(states)
    opener = Mock()
    opener.open.side_effect = lambda *a, **k: io.StringIO(json.dumps(next(replies)))
    monkeypatch.setattr(colocated, "build_opener", lambda *a: opener)


def test_dagster_parent_predating_the_setting_reads_env_file(monkeypatch, tmp_path):
    monkeypatch.setattr(colocated, "__file__", str(tmp_path / "src/procurement/spark/colocated.py"))
    monkeypatch.delenv("PIPELINE_K3S_HOST", raising=False)
    assert colocated.pipeline_host() is None
    (tmp_path / ".env").write_text(f"PIPELINE_K3S_HOST={HOST}\n")
    assert colocated.pipeline_host() == HOST


@pytest.mark.parametrize(
    ("state", "ready"),
    [
        (cluster(WORKER), True),
        (cluster(WORKER, dict(WORKER, host="100.64.0.2", state="DEAD")), True),
        (cluster(), False),
        (cluster(WORKER, status="STANDBY"), False),
        (cluster(WORKER, active=[{"id": "busy"}]), False),
        (cluster(dict(WORKER, host="100.64.0.2")), False),
        (cluster(WORKER, dict(WORKER, host="100.64.0.2")), False),
        (cluster(dict(WORKER, memoryfree=1024)), False),
        (cluster(dict(WORKER, coresfree=1)), False),
    ],
)
def test_loopback_storage_needs_one_idle_worker_on_this_host(state, ready):
    assert (colocated.blocker(state, HOST) is None) is ready


def test_waits_for_the_previous_layer_then_uses_the_cluster(monkeypatch, archive, build):
    answer(monkeypatch, cluster(WORKER, active=[{"id": "silver"}]), cluster(WORKER))
    cfg = Mock()
    colocated.pipeline_session(cfg)
    update = cfg.model_copy.call_args.kwargs["update"]
    assert update["spark_master"] == f"spark://{HOST}:7077"
    assert (update["spark_executor_cores"], update["spark_executor_memory"]) == (6, "3072m")
    assert build.call_args.kwargs["python_archive"] == archive


@pytest.mark.parametrize("problem", ["host", "archive", "cluster", "offline"])
def test_never_falls_back_to_local_spark(monkeypatch, archive, build, problem):
    monkeypatch.setattr(colocated.wait_until_ready, "__defaults__", (0,))
    answer(monkeypatch, cluster())
    if problem == "host":
        monkeypatch.setenv("PIPELINE_K3S_HOST", "")
    elif problem == "archive":
        archive.unlink()
    elif problem == "offline":
        opener = Mock()
        opener.open.side_effect = ConnectionRefusedError
        monkeypatch.setattr(colocated, "build_opener", lambda *a: opener)
    with pytest.raises(RuntimeError):
        colocated.pipeline_session(Mock(spark_master="local[2]"))
    build.assert_not_called()
