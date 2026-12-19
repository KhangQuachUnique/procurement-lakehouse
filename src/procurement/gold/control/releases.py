"""Publish a complete set of Gold snapshots through one PostgreSQL pointer."""

from __future__ import annotations

import json
from dataclasses import dataclass
from typing import TYPE_CHECKING

from sqlalchemy import Engine, text
from sqlalchemy.exc import DBAPIError

if TYPE_CHECKING:
    from pyspark.sql import SparkSession


class ReleaseConflict(RuntimeError):
    """The active release changed before publication or rollback."""


@dataclass(frozen=True)
class GoldRelease:
    run_id: str
    snapshots: dict[str, int]
    generation: int = 0
    fingerprint: str | None = None

    def trino_relation(self, catalog: str, namespace: str, table: str) -> str:
        """Use the same release object for every table in a query or dashboard load."""
        snapshot = self.snapshots[f"{namespace}.{table}"]
        qualified = ".".join('"' + part.replace('"', '""') + '"' for part in (
            catalog, namespace, table,
        ))
        return f"{qualified} FOR VERSION AS OF {int(snapshot)}"

    def refs_retained(self, spark: SparkSession, catalog: str) -> bool:
        return all(
            spark.sql(
                f"SELECT snapshot_id FROM {catalog}.{table}.refs WHERE snapshot_id = {int(snapshot)}"
            ).first() is not None
            for table, snapshot in self.snapshots.items()
        )


def branch_snapshots(
    spark: SparkSession, *, catalog: str, namespace: str, branch: str, tables: list[str],
) -> dict[str, int]:
    """Resolve every required output snapshot from its dedicated WAP branch."""
    snapshots: dict[str, int] = {}
    for table in tables:
        name = f"{namespace}.{table}"
        row = spark.sql(
            f"SELECT snapshot_id FROM {catalog}.{name}.refs WHERE name = '{branch}'"
        ).first()
        if row is None:
            raise RuntimeError(f"Missing candidate snapshot for {catalog}.{name} on {branch}")
        snapshots[name] = int(row[0])
    return snapshots


class GoldReleaseStore:
    def __init__(self, engine: Engine) -> None:
        self._engine = engine

    def ensure_schema(self) -> None:
        """Create the release tables after the existing Gold runs table."""
        with self._engine.begin() as conn:
            conn.execute(text("""
                CREATE TABLE IF NOT EXISTS gold_spark_meta.release_manifests (
                    gold_namespace TEXT NOT NULL,
                    run_id TEXT NOT NULL REFERENCES gold_spark_meta.runs(run_id),
                    snapshots_json TEXT NOT NULL,
                    fingerprint TEXT,
                    PRIMARY KEY (gold_namespace, run_id)
                )
            """))
            if conn.execute(text("""
                SELECT 1 FROM information_schema.columns
                WHERE table_schema = 'gold_spark_meta' AND table_name = 'release_manifests'
                  AND column_name = 'fingerprint'
            """)).first() is None:
                conn.execute(text("""
                    ALTER TABLE gold_spark_meta.release_manifests
                    ADD COLUMN IF NOT EXISTS fingerprint TEXT
                """))
            conn.execute(text("""
                CREATE TABLE IF NOT EXISTS gold_spark_meta.active_releases (
                    gold_namespace TEXT PRIMARY KEY,
                    run_id TEXT NOT NULL,
                    generation BIGINT NOT NULL DEFAULT 1,
                    FOREIGN KEY (gold_namespace, run_id)
                        REFERENCES gold_spark_meta.release_manifests(gold_namespace, run_id)
                )
            """))

    def active(self, namespace: str) -> GoldRelease | None:
        """Load all output refs in one statement to pin a reader."""
        with self._engine.connect() as conn:
            row = conn.execute(text("""
                SELECT m.run_id, m.snapshots_json, a.generation, m.fingerprint
                FROM gold_spark_meta.active_releases a
                JOIN gold_spark_meta.release_manifests m USING (gold_namespace, run_id)
                WHERE a.gold_namespace = :namespace
            """), {"namespace": namespace}).first()
        return GoldRelease(row[0], json.loads(row[1]), row[2], row[3]) if row else None

    def publish(
        self, namespace: str, release: GoldRelease, *, expected: GoldRelease | None,
        table_counts: dict[str, int], wall_s: float,
    ) -> None:
        """Commit the manifest, active pointer and PUBLISHED watermark together."""
        params = {
            "namespace": namespace, "run_id": release.run_id,
            "expected": expected.generation if expected else None,
            "expected_run_id": expected.run_id if expected else None,
            "snapshots": json.dumps(release.snapshots, sort_keys=True),
            "fingerprint": release.fingerprint,
            "counts": json.dumps(table_counts), "wall_s": wall_s,
        }
        try:
            with self._engine.begin() as conn:
                receipt = conn.execute(text("""
                    UPDATE gold_spark_meta.runs
                    SET status = 'PUBLISHED', table_counts_json = :counts,
                        wall_s = :wall_s, updated_at = NOW()
                    WHERE run_id = :run_id AND gold_namespace = :namespace AND status = 'RUNNING'
                """), params)
                if receipt.rowcount != 1:
                    raise ReleaseConflict(f"Gold run {release.run_id} is no longer RUNNING")
                conn.execute(text("""
                    INSERT INTO gold_spark_meta.release_manifests
                        (gold_namespace, run_id, snapshots_json, fingerprint)
                    VALUES (:namespace, :run_id, :snapshots, :fingerprint)
                """), params)
                if expected is None:
                    pointer = conn.execute(text("""
                        INSERT INTO gold_spark_meta.active_releases (gold_namespace, run_id)
                        VALUES (:namespace, :run_id)
                        ON CONFLICT (gold_namespace) DO NOTHING
                    """), params)
                else:
                    pointer = conn.execute(text("""
                        UPDATE gold_spark_meta.active_releases
                        SET run_id = :run_id, generation = generation + 1
                        WHERE gold_namespace = :namespace AND generation = :expected
                          AND run_id = :expected_run_id
                    """), params)
                if pointer.rowcount != 1:
                    raise ReleaseConflict(f"Gold release changed for {namespace}; rebuild and retry")
        except (DBAPIError, ReleaseConflict):
            # A committed manifest proves success even if the ACK was lost or the pointer moved again.
            with self._engine.connect() as conn:
                saved = conn.execute(text("""
                    SELECT snapshots_json, fingerprint FROM gold_spark_meta.release_manifests
                    WHERE gold_namespace = :namespace AND run_id = :run_id
                """), params).first()
            if saved is None or tuple(saved) != (params["snapshots"], release.fingerprint):
                raise

    def rollback(
        self, spark: SparkSession, *, catalog: str, namespace: str, target: str,
        expected: GoldRelease,
    ) -> None:
        """Switch to a previously published manifest if its output refs are still retained."""
        params = {
            "namespace": namespace, "run_id": target,
            "expected": expected.generation, "expected_run_id": expected.run_id,
        }
        with self._engine.connect() as conn:
            saved = conn.execute(text("""
                SELECT snapshots_json FROM gold_spark_meta.release_manifests
                WHERE gold_namespace = :namespace AND run_id = :run_id
            """), params).scalar_one_or_none()
        if saved is None:
            raise ValueError(f"Unknown release {target} for {namespace}")
        if not GoldRelease(target, json.loads(saved)).refs_retained(spark, catalog):
            raise RuntimeError(f"Release {target} has missing retained refs")
        with self._engine.begin() as conn:
            pointer = conn.execute(text("""
                UPDATE gold_spark_meta.active_releases
                SET run_id = :run_id, generation = generation + 1
                WHERE gold_namespace = :namespace AND generation = :expected
                  AND run_id = :expected_run_id
            """), params)
            if pointer.rowcount != 1:
                raise ReleaseConflict(f"Gold release changed for {namespace}; retry rollback")
