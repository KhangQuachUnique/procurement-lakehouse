"""Physical Silver contract for one complete NSO release."""

from procurement.spark.table_contract import TableSpec

NSO_OBSERVATION = TableSpec(
    "nso_observation",
    """
    dataset_code STRING NOT NULL,
    year INT NOT NULL,
    geo_code STRING NOT NULL,
    geo_level STRING NOT NULL,
    indicator_code STRING NOT NULL,
    breakdown_code STRING NOT NULL,
    value DECIMAL(24,6),
    unit_code STRING NOT NULL,
    price_basis STRING NOT NULL,
    base_year INT,
    publication_status STRING NOT NULL
    """,
    properties=(("write.format.default", "parquet"), ("write.parquet.compression-codec", "zstd")),
)
