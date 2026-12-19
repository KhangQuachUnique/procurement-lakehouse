"""Declared Iceberg storage contracts and a read-only drift check."""

from __future__ import annotations

import json
from dataclasses import dataclass
from typing import Any, cast

from pyspark.sql import SparkSession
from pyspark.sql.types import StructType

from procurement.common.sql import identifier


class TableContractError(RuntimeError):
    """An existing table requires an explicit migration before it can be used."""


@dataclass(frozen=True)
class TableSpec:
    name: str
    columns_ddl: str
    partitions: tuple[tuple[str, str], ...] = ()  # (Iceberg transform, source column)
    properties: tuple[tuple[str, str], ...] = ()
    format_version: int = 2

    def create_sql(self, namespace: str) -> str:
        """Render the bootstrap DDL from the same contract used for validation."""
        transforms = [
            identifier(column)
            if transform == "identity"
            else f"{identifier(transform)}({identifier(column)})"
            for transform, column in self.partitions
        ]
        partition_clause = f" PARTITIONED BY ({', '.join(transforms)})" if transforms else ""
        properties = (("format-version", str(self.format_version)), *self.properties)
        properties_sql = ", ".join(
            "'{}'='{}'".format(key.replace("'", "''"), value.replace("'", "''"))
            for key, value in properties
        )
        return (
            f"CREATE TABLE IF NOT EXISTS {namespace}.{identifier(self.name)} "
            f"({self.columns_ddl}) USING iceberg{partition_clause} "
            f"TBLPROPERTIES ({properties_sql})"
        )


def validate_table(spark: SparkSession, *, catalog: str, namespace: str, spec: TableSpec) -> None:
    """Read current Iceberg metadata and fail on a mismatch with the declared profile."""
    name = f"{identifier(catalog)}.{identifier(namespace)}.{identifier(spec.name)}"
    jvm = spark.sparkContext._jvm
    assert jvm is not None
    # Py4J resolves Iceberg classes from Spark's runtime classpath.
    iceberg = cast(Any, jvm).org.apache.iceberg
    table = iceberg.spark.Spark3Util.loadIcebergTable(spark._jsparkSession, name)
    schema = table.schema()
    observed = StructType.fromJson(json.loads(iceberg.spark.SparkSchemaUtil.convert(schema).json()))
    expected = cast(StructType, StructType.fromDDL(spec.columns_ddl))
    observed_columns = [(field.name, field.dataType, field.nullable) for field in observed]
    expected_columns = [(field.name, field.dataType, field.nullable) for field in expected]
    errors = []
    if observed_columns != expected_columns:
        errors.append(f"schema expected ({expected.toDDL()}), found ({observed.toDDL()})")

    partitions = tuple(
        (field.transform().toString(), schema.findColumnName(field.sourceId()))
        for field in table.spec().fields()
    )
    if partitions != spec.partitions:
        errors.append(f"partition expected {spec.partitions!r}, found {partitions!r}")
    format_version = iceberg.TableUtil.formatVersion(table)
    if format_version != spec.format_version:
        errors.append(f"format version expected {spec.format_version}, found {format_version}")
    properties = table.properties()
    for key, value in spec.properties:
        actual = properties.get(key)
        if actual != value:
            errors.append(f"{key} expected {value!r}, found {actual!r}")
    if errors:
        raise TableContractError(f"Iceberg contract drift for {name}. " + ". ".join(errors))


def prepare_tables(
    spark: SparkSession, *, catalog: str, namespace: str, specs: tuple[TableSpec, ...]
) -> None:
    """Validate every existing table before creating any missing table."""
    missing = validate_existing_tables(spark, catalog=catalog, namespace=namespace, specs=specs)
    qualified_namespace = f"{identifier(catalog)}.{identifier(namespace)}"
    if missing:
        spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {qualified_namespace}")
    for spec in missing:
        spark.sql(spec.create_sql(qualified_namespace))
        # IF NOT EXISTS may observe a table created by another writer after the initial check.
        validate_table(spark, catalog=catalog, namespace=namespace, spec=spec)


def validate_existing_tables(
    spark: SparkSession, *, catalog: str, namespace: str, specs: tuple[TableSpec, ...]
) -> tuple[TableSpec, ...]:
    """Validate an existing namespace without writes and return its missing tables."""
    qualified_namespace = f"{identifier(catalog)}.{identifier(namespace)}"
    missing: list[TableSpec] = []
    for spec in specs:
        name = f"{qualified_namespace}.{identifier(spec.name)}"
        if spark.catalog.tableExists(name):
            validate_table(spark, catalog=catalog, namespace=namespace, spec=spec)
        else:
            missing.append(spec)
    return tuple(missing)
