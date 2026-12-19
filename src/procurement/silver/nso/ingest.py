"""Validate a complete NSO bundle and atomically replace one shadow snapshot."""

from __future__ import annotations

from collections import Counter
from dataclasses import asdict

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from procurement.common.sql import identifier
from procurement.silver.nso.parser import PARSERS, NsoObservation
from procurement.silver.nso.schema import NSO_OBSERVATION
from procurement.silver.nso.supplements import SUPPLEMENT_COUNTS, parse_supplement
from procurement.spark.table_contract import prepare_tables

# Reviewed workbook layouts. A change in coverage requires explicit review before Gold consumption.
_COUNTS = {
    "V04.02": (32, 1),
    "V03.10": (552, 0),
    "V03.12": (552, 0),
    "V02.63": (560, 0),
    "V03.16": (440, 80),
    "V04.08": (192, 3),
}


_MISSING = {
    "V04.02": {"C4"},
    "V04.08": {"C52", "D52", "E52"},
    "V03.16": {f"{col}{i}" for col in "OPQRSTUV" for i in (8, 10, 11, 12, 13, 19, 21, 22, 23, 24)},
}


def shadow_table(catalog: str, namespace: str) -> str:
    if not namespace.startswith("shadow_") and (catalog, namespace) != ("silver", "nso"):
        raise ValueError("NSO releases require silver.nso or a shadow_ namespace")
    return f"{identifier(catalog)}.{identifier(namespace)}.{NSO_OBSERVATION.name}"


def validate_bundle(files: dict[str, bytes]) -> list[NsoObservation]:
    counts = _COUNTS if files.keys() == _COUNTS.keys() else _COUNTS | SUPPLEMENT_COUNTS
    if files.keys() != counts.keys():
        raise ValueError("Incomplete NSO release")
    rows = []
    for code, workbook in files.items():
        batch = PARSERS[code](workbook) if code in PARSERS else parse_supplement(code, workbook)
        if (len(batch), sum(r.value is None for r in batch)) != counts[code]:
            raise ValueError(f"Unreviewed coverage for {code}")
        missing = {r.source_cell for r in batch if r.missing_reason == "SOURCE_MISSING"}
        if missing != _MISSING.get(code, set()):
            raise ValueError(f"Unreviewed missing cells for {code}")
        rows.extend(batch)
    keys = {r.business_key() for r in rows}
    if len(rows) != len(keys):
        raise ValueError("Duplicate economic observation")
    return rows


def _record(row: NsoObservation) -> dict:
    data = asdict(row)
    del data["source_cell"], data["missing_reason"]
    return data


def check_snapshot(frame: DataFrame, rows: list[NsoObservation]) -> None:
    expected = Counter(tuple(_record(row).values()) for row in rows)
    if Counter(map(tuple, frame.limit(len(rows) + 1).collect())) != expected:
        raise ValueError("NSO snapshot differs from the archived observations")


def _head(spark: SparkSession, table: str):
    return spark.sql(f"""
        SELECT s.snapshot_id, s.summary['nso.fingerprint'] AS fingerprint
        FROM {table}.refs r JOIN {table}.snapshots s ON r.snapshot_id = s.snapshot_id
        WHERE r.name = 'main'
    """).first()


def refresh_snapshot(
    spark: SparkSession,
    rows: list[NsoObservation],
    fingerprint: str,
    *,
    catalog: str,
    namespace: str,
) -> tuple[int, str]:
    if not rows or not any(row.value is not None for row in rows):
        raise ValueError("Refusing empty NSO refresh")
    actual = Counter(r.dataset_code for r in rows)
    counts = _COUNTS | SUPPLEMENT_COUNTS if actual.keys() & SUPPLEMENT_COUNTS.keys() else _COUNTS
    if actual != {k: v[0] for k, v in counts.items()}:
        raise ValueError("Refusing partial NSO refresh")
    table = shadow_table(catalog, namespace)
    prepare_tables(spark, catalog=catalog, namespace=namespace, specs=(NSO_OBSERVATION,))
    head = _head(spark, table)
    if head is not None and not head.fingerprint:
        raise ValueError("Unrecognized NSO snapshot, use a fresh shadow namespace")
    if head is not None:
        previous = spark.read.option("snapshot-id", str(head.snapshot_id)).table(table)
        if {
            r.dataset_code for r in previous.select("dataset_code").distinct().collect()
        } != actual.keys():
            raise ValueError("Dataset scope changed, use a fresh shadow namespace")
    changed = head is None or head.fingerprint != fingerprint
    if changed:
        candidate = spark.createDataFrame(
            [_record(row) for row in rows], NSO_OBSERVATION.columns_ddl
        )
        candidate.coalesce(1).writeTo(table).option(
            "snapshot-property.nso.fingerprint",
            fingerprint,
        ).overwrite(F.lit(True))
        head = _head(spark, table)
    if head is None or head.fingerprint != fingerprint:
        raise ValueError("Unexpected NSO snapshot after refresh")
    pinned = spark.read.option("snapshot-id", str(head.snapshot_id)).table(table)
    check_snapshot(pinned, rows)
    return head.snapshot_id, "PUBLISHED" if changed else "NO_OP"
