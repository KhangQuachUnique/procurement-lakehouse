"""Local, immutable export and verified read-back of the four V4 serving aggregates."""

import hashlib
import json
import zipfile
from pathlib import Path
from tempfile import TemporaryDirectory

from pyspark.sql import DataFrame, SparkSession

from procurement.common.sql import identifier
from procurement.gold.control.releases import GoldRelease
from procurement.gold.marts.serving_v4 import COUNTRY, LOCAL, _checked_rows
from procurement.gold.marts.trends_v4 import COHORT, MONTHLY

TABLES = (COUNTRY, LOCAL, MONTHLY, COHORT)


def backup_serving(
    spark: SparkSession, release: GoldRelease, namespace: str, path: Path, *, catalog="lake"
):
    """Read only pinned snapshots. No bidder/recipient identities, raw events or credentials."""
    if (catalog, namespace) != ("gold", "mart") and not namespace.startswith("shadow_"):
        raise ValueError("Unreviewed backup namespace")
    prefix = f"{identifier(catalog)}.{identifier(namespace)}"
    with TemporaryDirectory() as work:
        sources = {}
        for table in TABLES:
            sid = release.snapshots[f"{namespace}.{table}"]
            folder = Path(work) / table
            frame = spark.read.option("snapshot-id", str(sid)).table(f"{prefix}.{table}")
            frame.coalesce(1).write.parquet(folder.as_uri())
            (file,) = folder.glob("*.parquet")
            sources[table] = file.read_bytes()
        manifest = {
            "release": release.run_id,
            "namespace": namespace,
            "snapshots": release.snapshots,
            "fingerprint": release.fingerprint,
            "sha256": {name: hashlib.sha256(data).hexdigest() for name, data in sources.items()},
        }
        with zipfile.ZipFile(path, "x", compression=zipfile.ZIP_DEFLATED) as archive:
            archive.writestr("manifest.json", json.dumps(manifest, sort_keys=True))
            for name, data in sources.items():
                archive.writestr(name + ".parquet", data)


def restore_frames(spark: SparkSession, path: Path, years: tuple[int, ...]) -> dict[str, DataFrame]:
    """Validate all four tables before allowing a new shadow publish. Never mutate a pointer."""
    with TemporaryDirectory() as work, zipfile.ZipFile(path) as archive:
        manifest = json.loads(archive.read("manifest.json"))
        frames = {}
        for name in TABLES:
            payload = archive.read(name + ".parquet")
            if hashlib.sha256(payload).hexdigest() != manifest["sha256"][name]:
                raise ValueError(f"Invalid {name} backup checksum")
            file = Path(work) / (name + ".parquet")
            file.write_bytes(payload)
            frames[name] = spark.read.parquet(file.as_uri())
        rows = _checked_rows(frames, years)
        return {name: spark.createDataFrame(rows[name], df.schema) for name, df in frames.items()}
