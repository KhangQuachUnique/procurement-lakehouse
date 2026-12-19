"""Create and reopen immutable, local NSO shadow release manifests."""

from __future__ import annotations

import argparse
import fcntl
import hashlib
import json
import os
import re
from pathlib import Path
from tempfile import NamedTemporaryFile

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from procurement.silver.nso.ingest import (
    check_snapshot,
    refresh_snapshot,
    shadow_table,
    validate_bundle,
)
from procurement.silver.nso.parser import PARSER_VERSION, read_bundle
from procurement.silver.nso.supplements import ANCHOR
from procurement.spark.cli_common import add_spark_runtime_args, settings_from_cli_args
from procurement.spark.spark_session import build_spark_session


def _extension(code: str) -> str:
    return ".csv" if code == ANCHOR else ".xlsx"


def _store(path: Path, data: bytes) -> None:
    """Install complete files atomically without replacing previous archive content."""
    path.parent.mkdir(parents=True, exist_ok=True)
    with NamedTemporaryFile(dir=path.parent) as tmp:
        tmp.write(data)
        tmp.flush()
        os.fsync(tmp.fileno())
        try:
            os.link(tmp.name, path)
        except FileExistsError:
            if path.read_bytes() != data:
                raise ValueError(f"Archive checksum mismatch at {path}") from None


def create_release(
    spark: SparkSession,
    source: Path,
    archive: Path,
    *,
    catalog: str,
    namespace: str,
    anchor: Path | None = None,
) -> dict[str, object]:
    return create_from_inputs(
        spark, read_inputs(source, anchor), archive, catalog=catalog, namespace=namespace
    )


def read_inputs(source: Path, anchor: Path | None = None) -> dict[str, bytes]:
    files = read_bundle(source)
    if anchor is not None:
        files[ANCHOR] = anchor.read_bytes()
        for code in ("PL.V02.31", "V02.01"):
            files[code] = source.with_name(f"{code}.xlsx").read_bytes()
    return files


def create_from_inputs(
    spark: SparkSession,
    files: dict[str, bytes],
    archive: Path,
    *,
    catalog: str,
    namespace: str,
) -> dict[str, object]:
    table = shadow_table(catalog, namespace)
    rows = validate_bundle(files)
    hashes = {code: hashlib.sha256(data).hexdigest() for code, data in files.items()}
    for code, data in files.items():
        _store(archive / "raw" / f"{hashes[code]}{_extension(code)}", data)
    # One local shadow archive per target. Serialize retry checks and the snapshot commit.
    with (archive / f"{table}.lock").open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        inputs = {"parser_version": PARSER_VERSION, "files": hashes}
        fingerprint = hashlib.sha256(json.dumps(inputs, sort_keys=True).encode()).hexdigest()
        snapshot, status = refresh_snapshot(
            spark, rows, fingerprint, catalog=catalog, namespace=namespace
        )
        manifest = json.dumps(
            {
                "catalog": catalog,
                "namespace": namespace,
                "snapshot": snapshot,
                **inputs,
            },
            sort_keys=True,
        ).encode()
        release = hashlib.sha256(manifest).hexdigest()
        _store(archive / "releases" / f"{release}.json", manifest)
        return {"release": release, "snapshot": snapshot, "rows": len(rows), "status": status}


def read_release(spark: SparkSession, archive: Path, release: str) -> DataFrame:
    """Resolve only explicit release IDs, verifying raw files and pinned Silver values."""
    if not re.fullmatch("[0-9a-f]{64}", release):
        raise ValueError("Invalid release ID")
    data = (archive / "releases" / f"{release}.json").read_bytes()
    if hashlib.sha256(data).hexdigest() != release:
        raise ValueError("Invalid release manifest checksum")
    manifest = json.loads(data)
    if manifest["parser_version"] != PARSER_VERSION:
        raise ValueError("Unsupported parser version")
    files = {}
    for code, digest in manifest["files"].items():
        if not re.fullmatch("[0-9a-f]{64}", digest):
            raise ValueError("Invalid workbook checksum")
        raw = (archive / "raw" / f"{digest}{_extension(code)}").read_bytes()
        if hashlib.sha256(raw).hexdigest() != digest:
            raise ValueError("Invalid archive checksum")
        files[code] = raw
    rows = validate_bundle(files)
    table = shadow_table(manifest["catalog"], manifest["namespace"])
    frame = spark.read.option("snapshot-id", str(manifest["snapshot"])).table(table)
    check_snapshot(frame, rows)
    return frame.withColumn("release_id", F.lit(release))


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("source", type=Path)
    parser.add_argument("--archive", required=True, type=Path)
    parser.add_argument("--namespace", required=True)
    parser.add_argument(
        "--anchor", type=Path, help="GRDP CSV. Read V02.01 and PL.V02.31 next to the ZIP."
    )
    add_spark_runtime_args(parser)
    args = parser.parse_args()
    settings = settings_from_cli_args(args, namespace=args.namespace)
    spark = build_spark_session(settings)
    try:
        print(
            json.dumps(
                create_release(
                    spark,
                    args.source,
                    args.archive,
                    catalog=settings.iceberg_catalog_name,
                    namespace=args.namespace,
                    anchor=args.anchor,
                )
            )
        )
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
