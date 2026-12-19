"""Explicit immutable release IDs for single-writer Silver runs."""

import json
from hashlib import sha256

from sqlalchemy import text

from procurement.common.sql import identifier
from procurement.silver.control.receipts import SKIPPED_EMPTY
from procurement.silver.resources.registry import SPARK_RESOURCES


def _tables(namespace: str) -> set[str]:
    if namespace != "vneps" and not identifier(namespace).startswith("shadow_"):
        raise ValueError("Silver release requires vneps or a shadow namespace")
    return {name for spec in SPARK_RESOURCES.values() for name in spec.iceberg_ddls}


def _verified_inputs(engine, namespace, commits):
    with engine.connect() as conn:
        rows = conn.execute(
            text("""
            SELECT resource, source_date, input_commit_id, transform_version, status, snapshot_map_json, metrics_json
            FROM silver_spark_meta.receipts WHERE namespace = :ns
        """),
            {"ns": namespace},
        ).all()
    expected = {}
    versions = {}
    candidates = {}
    preserved = {}
    for row in rows:
        key = f"{row.resource}/{row.source_date}"
        if (
            row.status not in {"PUBLISHED", SKIPPED_EMPTY}
            or versions.setdefault(row.resource, row.transform_version) != row.transform_version
        ):
            raise ValueError(f"Incomplete or mixed Silver receipts at {key}")
        expected[key] = row.input_commit_id
        pins = json.loads(row.snapshot_map_json)
        if row.status == SKIPPED_EMPTY:
            metrics = json.loads(row.metrics_json)
            if not metrics.get("data_preserved"):
                raise ValueError(f"Unverified empty receipt at {key}")
            previous = metrics.get("previous_publication")
            if not previous:
                continue
            preserved[key] = previous["commit_id"]
            pins = previous["snapshot_map"]
        if set(pins) != set(SPARK_RESOURCES[row.resource].iceberg_ddls):
            raise ValueError(f"Incomplete table coverage at {key}")
        for table, pin in pins.items():
            candidates.setdefault(table, set()).add(pin)
    if commits != expected:
        raise ValueError("Silver candidate differs from successful receipts")
    return versions, candidates, preserved


def check_revision_keys(spark, namespace, snapshots):
    """Prevent revision-only joins from multiplying rows in the V4 shadow."""
    for spec in SPARK_RESOURCES.values():
        for table, key in spec.primary_tables:
            snapshot = int(snapshots[table])
            # Contract observations have no revision-keyed child tables and are outside V4.
            # Do not discard repeated observations or choose a canonical contract here.
            grain = f"source_date, {key}" if spec.name == "contract_performance" else key
            conflict = spark.sql(f"""
                SELECT {key} FROM silver.{identifier(namespace)}.{table} VERSION AS OF {snapshot}
                GROUP BY {grain} HAVING count(*) > 1 OR {key} IS NULL LIMIT 1
            """).first()
            if conflict is not None:
                raise ValueError(f"Ambiguous Silver revision in {table}, hold previous release")


def publish(spark, engine, namespace: str, commits: dict[str, str]) -> str:
    """Pin the exact successful WAP outputs, never a fresh scan of arbitrary main heads."""
    tables = _tables(namespace)
    versions, candidates, preserved = _verified_inputs(engine, namespace, commits)
    if set(candidates) != tables:
        raise ValueError("Incomplete Silver snapshots")
    snapshots = {}
    for table in sorted(tables):
        ref = spark.sql(
            f"SELECT snapshot_id FROM silver.{namespace}.{table}.refs WHERE name='main'"
        ).first()
        if not ref or ref[0] not in candidates[table]:
            raise ValueError(f"Unverified head for {table}")
        snapshots[table] = int(ref[0])
    if {key.split("/")[0] for key in commits} != set(SPARK_RESOURCES):
        raise ValueError("Incomplete Bronze scope")
    check_revision_keys(spark, namespace, snapshots)
    payload = json.dumps(
        {
            "namespace": namespace,
            "snapshots": snapshots,
            "commits": commits,
            "versions": versions,
            "preserved": preserved,
        },
        sort_keys=True,
    )
    release = sha256(payload.encode()).hexdigest()
    tag = f"release_{release}"
    for table, snapshot in sorted(snapshots.items()):
        name = f"silver.{namespace}.{table}"
        spark.sql(f"ALTER TABLE {name} CREATE TAG IF NOT EXISTS {tag} AS OF VERSION {snapshot}")
        ref = spark.sql(
            f"SELECT snapshot_id FROM {name}.refs WHERE name='{tag}' AND type='TAG'"
        ).first()
        if not ref or ref[0] != snapshot:
            raise ValueError(f"Wrong Silver tag for {table}")
    registry = "releases" if namespace == "vneps" else "shadow_releases"
    with engine.begin() as conn:
        conn.execute(
            text(f"""CREATE TABLE IF NOT EXISTS silver_spark_meta.{registry} (
            release_id text PRIMARY KEY, manifest text NOT NULL)""")
        )
        conn.execute(
            text(f"""INSERT INTO silver_spark_meta.{registry} VALUES (:id,:payload)
            ON CONFLICT (release_id) DO NOTHING"""),
            {"id": release, "payload": payload},
        )
    return release


def read_manifest(engine, namespace: str, release: str) -> dict:
    registry = "releases" if namespace == "vneps" else "shadow_releases"
    with engine.connect() as conn:
        payload = conn.execute(
            text(f"SELECT manifest FROM silver_spark_meta.{registry} WHERE release_id=:id"),
            {"id": release},
        ).scalar_one()
    if sha256(payload.encode()).hexdigest() != release:
        raise ValueError("Silver release checksum mismatch")
    doc = json.loads(payload)
    if doc["namespace"] != namespace or set(doc["snapshots"]) != _tables(namespace):
        raise ValueError("Invalid Silver release scope")
    return doc


def read_pins(engine, namespace: str, release: str) -> dict[str, int]:
    return read_manifest(engine, namespace, release)["snapshots"]
