"""SparkSession factory configured for SeaweedFS S3A + Apache Iceberg REST Catalog + WAP."""

from __future__ import annotations

import os
import sys
from pathlib import Path

from pyspark.sql import SparkSession

from procurement.spark.config import SparkSilverSettings
from procurement.storage.layers import LayerBuckets


def build_spark_session(
    settings: SparkSilverSettings,
    *,
    local_unit_test: bool = False,
    layers: LayerBuckets | None = None,
    python_archive: Path | None = None,
) -> SparkSession:
    """Create a SparkSession for either full S3A+Iceberg execution or lightweight local unit tests."""
    if settings.java_home:
        os.environ["JAVA_HOME"] = settings.java_home
    if python_archive:
        if not settings.spark_driver_host:
            raise ValueError("An explicit driver host is required for the K3s Python archive")
        os.environ["PYSPARK_PYTHON"] = "./runtime/bin/python3"
        os.environ["SPARK_LOCAL_IP"] = settings.spark_driver_host
    elif settings.spark_master.startswith("spark://"):
        os.environ["PYSPARK_PYTHON"] = "python3"
    else:
        os.environ["PYSPARK_PYTHON"] = sys.executable
    os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable

    builder = (
        SparkSession.builder.appName(settings.spark_app_name)
        .master(settings.spark_master)
        .config("spark.driver.memory", settings.spark_driver_memory)
        .config("spark.sql.shuffle.partitions", str(settings.spark_shuffle_partitions))
        .config("spark.sql.adaptive.enabled", "true")
        .config("spark.sql.adaptive.coalescePartitions.enabled", "true")
        .config("spark.sql.session.timeZone", "Asia/Ho_Chi_Minh")
        .config("spark.ui.enabled", "false")
    )

    if python_archive:
        builder = builder.config(
            "spark.archives", python_archive.resolve().as_uri() + "#runtime"
        ).config("spark.cores.max", str(settings.spark_executor_cores))
    is_cluster_mode = settings.spark_master.startswith("spark://")
    if not local_unit_test:
        if is_cluster_mode:
            if settings.spark_driver_bind_address:
                builder = builder.config(
                    "spark.driver.bindAddress", settings.spark_driver_bind_address
                )
            elif settings.spark_driver_host:
                os.environ.setdefault("SPARK_LOCAL_IP", settings.spark_driver_host)
            if settings.spark_driver_host:
                builder = builder.config("spark.driver.host", settings.spark_driver_host)
            if settings.spark_driver_port:
                builder = builder.config("spark.driver.port", str(settings.spark_driver_port))
            if settings.spark_blockmanager_port:
                builder = builder.config(
                    "spark.blockManager.port", str(settings.spark_blockmanager_port)
                )
        else:
            builder = builder.config("spark.driver.bindAddress", "127.0.0.1").config(
                "spark.driver.host", "127.0.0.1"
            )

    if settings.spark_local_dir and not local_unit_test:
        os.makedirs(settings.spark_local_dir, exist_ok=True)
        builder = builder.config("spark.local.dir", settings.spark_local_dir)

    if local_unit_test:
        return builder.getOrCreate()

    if not settings.spark_use_bundled_jars:
        packages = (
            f"{settings.iceberg_spark_package},"
            f"{settings.iceberg_aws_bundle_package},"
            f"{settings.hadoop_aws_package}"
        )
        builder = builder.config("spark.jars.packages", packages)

    catalogs = (
        {"silver": f"s3://{layers.silver}", "gold": f"s3://{layers.gold}"}
        if layers
        else {settings.iceberg_catalog_name: settings.iceberg_warehouse}
    )
    for cat, warehouse in catalogs.items():
        builder = (
            builder.config(f"spark.sql.catalog.{cat}", "org.apache.iceberg.spark.SparkCatalog")
            .config(f"spark.sql.catalog.{cat}.type", "rest")
            .config(f"spark.sql.catalog.{cat}.uri", settings.iceberg_catalog_uri)
            .config(f"spark.sql.catalog.{cat}.warehouse", warehouse)
            .config(f"spark.sql.catalog.{cat}.io-impl", "org.apache.iceberg.aws.s3.S3FileIO")
            .config(f"spark.sql.catalog.{cat}.s3.endpoint", settings.s3_endpoint)
            .config(f"spark.sql.catalog.{cat}.s3.path-style-access", "true")
            .config(f"spark.sql.catalog.{cat}.s3.access-key-id", settings.s3_access_key)
            .config(f"spark.sql.catalog.{cat}.s3.secret-access-key", settings.s3_secret_key)
            .config(f"spark.sql.catalog.{cat}.client.region", settings.s3_region)
        )
    s3_ssl = "true" if settings.s3_endpoint.lower().startswith("https://") else "false"
    builder = (
        builder.config("spark.executor.memory", settings.spark_executor_memory)
        .config("spark.executor.cores", str(settings.spark_executor_cores))
        # Iceberg SQL extensions + REST Catalog
        .config(
            "spark.sql.extensions",
            "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions",
        )
        # Enable Write-Audit-Publish (WAP) branching natively
        .config("spark.wap.enabled", "true")
        # Hadoop S3A for reading raw Bronze Parquet directly from SeaweedFS
        .config("spark.hadoop.fs.s3a.endpoint", settings.s3_endpoint)
        .config("spark.hadoop.fs.s3a.access.key", settings.s3_access_key)
        .config("spark.hadoop.fs.s3a.secret.key", settings.s3_secret_key)
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
        .config(
            "spark.hadoop.fs.s3a.aws.credentials.provider",
            "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider",
        )
        .config("spark.hadoop.fs.s3a.connection.ssl.enabled", s3_ssl)
        # Map s3:// scheme to S3AFileSystem so Iceberg remove_orphan_files can list s3:// warehouse paths
        .config("spark.hadoop.fs.s3.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
        .config("spark.hadoop.fs.s3.endpoint", settings.s3_endpoint)
        .config("spark.hadoop.fs.s3.access.key", settings.s3_access_key)
        .config("spark.hadoop.fs.s3.secret.key", settings.s3_secret_key)
        .config("spark.hadoop.fs.s3.path.style.access", "true")
        .config(
            "spark.hadoop.fs.s3.aws.credentials.provider",
            "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider",
        )
        .config("spark.hadoop.fs.s3.connection.ssl.enabled", s3_ssl)
        # Bound columnar batch sizes so wide raw-JSON Parquet rows never spike JVM heap
        # Có payload Bronze nặng tới 19 MB. Gom ít dòng mỗi lần để không tràn bộ nhớ worker.
        .config("spark.sql.inMemoryColumnarStorage.batchSize", "100")
        .config("spark.sql.parquet.columnarReaderBatchSize", "128")
        # Bound Spark UI / SQL execution history so long-lived Drivers never leak heap
        .config("spark.ui.retainedStages", "100")
        .config("spark.sql.ui.retainedExecutions", "50")
    )
    return builder.getOrCreate()
