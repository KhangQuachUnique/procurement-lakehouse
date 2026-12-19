"""Direct Iceberg reader for ``lake.silver_spark.*`` (no local DuckDB copy or fake observation shim)."""

from __future__ import annotations

from collections.abc import Mapping

from pyspark.sql import DataFrame, SparkSession

SILVER_INPUT_TABLES: tuple[str, ...] = (
    "plan_revision",
    "package_revision",
    "package_location",
    "notice_revision",
    "notice_location",
    "opening_revision",
    "opening_submission",
    "result_revision",
    "award_lot",
    "award_contractor",
    "contract_revision",
    "contract_performance_revision",
)


def has_append_only_history(
    spark: SparkSession,
    *,
    table: str,
    previous: int,
    current: int,
) -> bool:
    """Verify ancestry and operations before using an append scan as a delta."""
    snapshots = {
        int(row.snapshot_id): (row.parent_id, row.operation)
        for row in spark.sql(
            f"SELECT snapshot_id, parent_id, operation FROM {table}.snapshots"
        ).collect()
    }
    snapshot_id = current
    visited = set()
    while snapshot_id != previous:
        if snapshot_id in visited or snapshot_id not in snapshots:
            return False
        visited.add(snapshot_id)
        parent_id, operation = snapshots[snapshot_id]
        if parent_id is None or operation != "append":
            return False
        snapshot_id = int(parent_id)
    return previous in snapshots


def read_silver_snapshot_ids(
    spark: SparkSession,
    *,
    catalog: str = "lake",
    silver_namespace: str = "silver_spark",
    tables: tuple[str, ...] = SILVER_INPUT_TABLES,
) -> dict[str, int | None]:
    """Capture the current ``main`` Iceberg snapshot_id for each Silver input table.

    Used both for audit receipts and as the ``start-snapshot-id`` / ``end-snapshot-id``
    watermark pair for incremental Gold runs.
    """
    snapshots: dict[str, int | None] = {}
    for tbl in tables:
        full_name = f"{catalog}.{silver_namespace}.{tbl}"
        rows = spark.sql(f"SELECT snapshot_id FROM {full_name}.refs WHERE name = 'main'").collect()
        snapshots[tbl] = int(rows[0]["snapshot_id"]) if rows else None
    return snapshots


def load_silver_views(
    spark: SparkSession,
    *,
    catalog: str = "lake",
    silver_namespace: str = "silver_spark",
    view_prefix: str = "silver_",
    tables: tuple[str, ...] = SILVER_INPUT_TABLES,
    snapshot_ids: Mapping[str, int | None] | None = None,
) -> dict[str, DataFrame]:
    """Register direct Iceberg DataFrames from ``silver_spark`` as Spark TempViews.

    Each entry in ``snapshot_ids`` pins the table to the recorded Iceberg snapshot.
    An explicit ``None`` means the table had no snapshot when the refs were captured.
    """
    if snapshot_ids is not None and (missing := set(tables).difference(snapshot_ids)):
        raise ValueError(f"Missing Silver snapshot pins: {sorted(missing)}")
    views: dict[str, DataFrame] = {}
    for tbl in tables:
        full_name = f"{catalog}.{silver_namespace}.{tbl}"
        reader = spark.read.format("iceberg")
        snap = snapshot_ids.get(tbl) if snapshot_ids else None
        if snap is not None:
            reader = reader.option("snapshot-id", str(snap))
        df = reader.load(full_name)
        if snapshot_ids is not None and tbl in snapshot_ids and snap is None:
            df = df.limit(0)
        if tbl == "contract_revision":
            df = contract_revisions(df)
        view_name = f"{view_prefix}{tbl}"
        df.createOrReplaceTempView(view_name)
        views[tbl] = df
    return views


def load_silver_incremental_deltas(
    spark: SparkSession,
    *,
    catalog: str = "lake",
    silver_namespace: str = "silver_spark",
    from_snapshots: dict[str, int | None],
    to_snapshots: dict[str, int | None],
    tables: tuple[str, ...] = SILVER_INPUT_TABLES,
) -> dict[str, DataFrame]:
    """Read only newly appended Silver rows between ``from_snapshots`` and ``to_snapshots``.

    Tables whose snapshot_id did not advance are omitted from the returned dict.
    """
    deltas: dict[str, DataFrame] = {}
    for tbl in tables:
        start_snap = from_snapshots.get(tbl)
        end_snap = to_snapshots.get(tbl)
        if start_snap == end_snap:
            continue
        full_name = f"{catalog}.{silver_namespace}.{tbl}"
        if end_snap is None:
            raise ValueError(f"{full_name} lost its current snapshot; a rebuild is required")
        reader = spark.read.format("iceberg")
        if start_snap is not None:
            if not has_append_only_history(
                spark,
                table=full_name,
                previous=start_snap,
                current=end_snap,
            ):
                raise ValueError(
                    f"{full_name} has no verified append-only history; a rebuild is required"
                )
            reader = reader.option("start-snapshot-id", str(start_snap)).option(
                "end-snapshot-id", str(end_snap)
            )
        else:
            reader = reader.option("snapshot-id", str(end_snap))
        deltas[tbl] = reader.load(full_name)
    return deltas


def contract_revisions(observations: DataFrame) -> DataFrame:
    """S02: Silver observes daily. Gold counts each content-based revision once."""
    from pyspark.sql import Window
    from pyspark.sql import functions as F

    order = Window.partitionBy("revision_id").orderBy("source_date")
    return (
        observations.withColumn("_observation_rank", F.row_number().over(order))
        .where((F.col("_observation_rank") == 1) | F.col("revision_id").isNull())
        .drop("_observation_rank")
    )
