"""Single-host Spark Standalone on K3s while the data services use loopback."""

import json
import os
import socket
import sys
from ipaddress import IPv4Address
from pathlib import Path
from urllib.request import ProxyHandler, build_opener

from dotenv import dotenv_values

from procurement.spark.spark_session import build_spark_session
from procurement.storage.layers import LayerBuckets


def available(state, host):
    workers = [w for w in state["workers"] if w["state"] == "ALIVE"]
    return (
        state["status"] == "ALIVE"
        and not state["activeapps"]
        and len(workers) == 1
        and workers[0]["host"] == host
        and workers[0]["coresfree"] >= 2
        and workers[0]["memoryfree"] >= 1800
    )


def pipeline_host():
    # Long-lived Dagster parents may predate the opt-in. An explicit empty
    # environment value still disables K3s for a single run.
    if "PIPELINE_K3S_HOST" in os.environ:
        return os.environ["PIPELINE_K3S_HOST"]
    path = Path(__file__).resolve().parents[3] / ".env"
    return dotenv_values(path, interpolate=False).get("PIPELINE_K3S_HOST")


def pipeline_session(cfg):
    """Choose a backend before starting Spark. Never retry a partially written job."""
    host = pipeline_host()
    archive = (
        Path(os.environ["V4_RELEASE_DIR"]).parent
        / "k3s"
        / f"python{sys.version_info.major}{sys.version_info.minor}.tar.gz"
    )
    if host and archive.is_file():
        host = str(IPv4Address(host))
        try:
            with socket.socket() as local:
                local.bind((host, 0))
            with build_opener(ProxyHandler({})).open(
                f"http://{host}:8080/json/", timeout=3
            ) as response:
                state = json.load(response)
            ready = available(state, host)
        except (OSError, ValueError, KeyError, TypeError) as exc:
            print("K3s preflight failed", type(exc).__name__, flush=True)
            ready = False
        if ready:
            cfg = cfg.model_copy(
                update={
                    "spark_master": f"spark://{host}:7077",
                    "spark_driver_host": host,
                    "spark_driver_bind_address": host,
                    "spark_executor_memory": "1800m",
                    "spark_executor_cores": 2,
                    "spark_shuffle_partitions": 8,
                }
            )
            return build_spark_session(cfg, layers=LayerBuckets(), python_archive=archive)
    if host:
        print(
            "K3s unavailable or incompatible with loopback storage, using",
            cfg.spark_master,
            flush=True,
        )
    return build_spark_session(cfg, layers=LayerBuckets())
