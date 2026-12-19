"""Registry of Spark Iceberg storage contracts for Gold Core and Mart."""

from procurement.gold.core.schema import CORE_SPECS
from procurement.gold.marts.schema import MART_PRIMARY_KEYS, MART_SPECS, MartTableSpec
from procurement.spark.table_contract import TableSpec

__all__ = [
    "CORE_INCREMENTAL_DATE_COLUMNS",
    "CORE_MERGE_KEYS",
    "CORE_TABLES",
    "GOLD_CORE_CONTRACTS",
    "GOLD_CORE_DDLS",
    "GOLD_MART_CONTRACTS",
    "GOLD_MART_DDLS",
    "MART_DIMENSIONS",
    "MART_FACTS",
    "MART_PRIMARY_KEYS",
    "MART_SPECS",
    "MartTableSpec",
]

_GOLD_PROPERTIES = (
    ("write.wap.enabled", "true"),
    ("write.format.default", "parquet"),
    ("write.parquet.compression-codec", "zstd"),
)
_CORE_PROPERTIES = (
    *_GOLD_PROPERTIES,
    ("write.delete.mode", "merge-on-read"),
    ("write.update.mode", "merge-on-read"),
    ("write.merge.mode", "merge-on-read"),
)

CORE_TABLES = tuple(CORE_SPECS)
CORE_MERGE_KEYS = {name: spec.merge_keys for name, spec in CORE_SPECS.items()}
CORE_INCREMENTAL_DATE_COLUMNS = {
    name: spec.incremental_dates for name, spec in CORE_SPECS.items() if spec.incremental_dates
}

MART_DIMENSIONS = tuple(name for name, spec in MART_SPECS.items() if not spec.is_fact)
MART_FACTS = tuple(name for name, spec in MART_SPECS.items() if spec.is_fact)

GOLD_CORE_CONTRACTS = {
    name: TableSpec(name, spec.columns_ddl.strip(), properties=_CORE_PROPERTIES)
    for name, spec in CORE_SPECS.items()
}
GOLD_MART_CONTRACTS = {
    name: TableSpec(
        name,
        ", ".join(f"{column} {dtype}" for column, dtype in spec.columns),
        partitions=(("month", spec.partition_col),) if spec.partition_col else (),
        properties=_GOLD_PROPERTIES,
    )
    for name, spec in MART_SPECS.items()
}


def _ddl_templates(contracts: dict[str, TableSpec]) -> dict[str, str]:
    return {
        name: spec.create_sql("{namespace}").replace(f"{{namespace}}.{name}", "{full_name}", 1)
        for name, spec in contracts.items()
    }


GOLD_CORE_DDLS = _ddl_templates(GOLD_CORE_CONTRACTS)
GOLD_MART_DDLS = _ddl_templates(GOLD_MART_CONTRACTS)
