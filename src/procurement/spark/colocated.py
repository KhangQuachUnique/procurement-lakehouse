"""Spark Standalone on K3s for the live pipeline. Data services stay on loopback, so the only
worker must run on this host. There is no local fallback: an unavailable cluster stops the job."""

import json
import os
import socket
import sys
from ipaddress import IPv4Address
from pathlib import Path
from time import monotonic, sleep
from urllib.request import ProxyHandler, build_opener

from dotenv import dotenv_values

from procurement.spark.spark_session import build_spark_session
from procurement.storage.layers import LayerBuckets

CORES, MEMORY_MB = 6, 3072
# Đủ cho phiên Silver vừa đóng trả lại worker, hoặc K3s vừa khởi động cùng máy.
WAIT_S = 120


def blocker(state, host):
    """Lý do chưa chạy được trên cụm, hoặc None khi đã sẵn sàng."""
    workers = [w for w in state["workers"] if w["state"] == "ALIVE"]
    if state["status"] != "ALIVE":
        return "Spark master is not alive"
    if state["activeapps"]:
        return "another Spark application is running"
    if [w["host"] for w in workers] != [host]:
        return f"expected one worker on {host}, found {len(workers)} alive"
    if workers[0]["coresfree"] < CORES or workers[0]["memoryfree"] < MEMORY_MB:
        return f"worker needs {CORES} free cores and {MEMORY_MB} MB"
    return None


def pipeline_host():
    # Long-lived Dagster parents may predate this setting.
    if "PIPELINE_K3S_HOST" in os.environ:
        return os.environ["PIPELINE_K3S_HOST"]
    path = Path(__file__).resolve().parents[3] / ".env"
    return dotenv_values(path, interpolate=False).get("PIPELINE_K3S_HOST")


def wait_until_ready(host, timeout=WAIT_S):
    deadline = monotonic() + timeout
    while True:
        try:
            with build_opener(ProxyHandler({})).open(
                f"http://{host}:8080/json/", timeout=3
            ) as response:
                reason = blocker(json.load(response), host)
        except (OSError, ValueError, KeyError, TypeError) as exc:
            reason = f"Spark master did not answer ({type(exc).__name__})"
        if reason is None:
            return
        if monotonic() >= deadline:
            raise RuntimeError(f"Spark on K3s is not ready: {reason}")
        sleep(3)


def pipeline_session(cfg):
    host = pipeline_host()
    if not host:
        raise RuntimeError("Set PIPELINE_K3S_HOST to this machine's K3s address")
    host = str(IPv4Address(host))
    archive = (
        Path(os.environ["V4_RELEASE_DIR"]).parent
        / "k3s"
        / f"python{sys.version_info.major}{sys.version_info.minor}.tar.gz"
    )
    if not archive.is_file():
        raise RuntimeError(f"Missing Python archive for Spark workers: {archive.name}")
    with socket.socket() as local:
        local.bind((host, 0))
    wait_until_ready(host)
    cfg = cfg.model_copy(
        update={
            "spark_master": f"spark://{host}:7077",
            "spark_driver_host": host,
            "spark_driver_bind_address": host,
            "spark_driver_memory": "3g",
            "spark_executor_memory": f"{MEMORY_MB}m",
            "spark_executor_cores": CORES,
            "spark_shuffle_partitions": 24,
        }
    )
    return build_spark_session(cfg, layers=LayerBuckets(), python_archive=archive)
