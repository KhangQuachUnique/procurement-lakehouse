"""Dấu vân tay từng bảng Silver, để biết hai lượt chạy có ra cùng dữ liệu không."""

from pyspark.sql import functions as F

# Cùng một bản ghi nạp lại ở ngày khác chỉ khác các cột này.
INGEST = {"source_date", "ingested_at", "run_id"}


def fingerprint(spark, tables, first, last):
    """rows và exact so từng dòng. distinct và content bỏ qua bản ghi trùng ở ngày khác."""
    found = {}
    for table in sorted(tables):
        frame = spark.table(f"silver.vneps.{table}").where(
            F.col("source_date").between(F.lit(first), F.lit(last))
        )
        hashed = frame.select(
            F.xxhash64(*frame.columns).alias("a"),
            F.xxhash64(*[c for c in frame.columns if c not in INGEST]).alias("b"),
        )
        total = lambda c: F.sum(F.col(c).cast("decimal(38,0)"))
        rows, exact = hashed.agg(F.count("*"), total("a")).first()
        distinct, content = hashed.select("b").distinct().agg(F.count("*"), total("b")).first()
        found[table] = [rows, str(exact), distinct, str(content)]
    return found
