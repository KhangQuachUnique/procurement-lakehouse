"""Phát hành 14 bảng Gold cùng một lần: dựng trên nhánh riêng, kiểm tra, rồi mới chuyển main.

Bản `v4_*` cũ và con trỏ `mart` của nó không bị đụng tới.
"""

import hashlib
import json
from datetime import date
from time import monotonic
from uuid import uuid4

from pyspark import StorageLevel
from pyspark.sql import functions as F

from procurement.gold import star
from procurement.gold import star_tables as t
from procurement.gold.annual_v4 import stage_key
from procurement.gold.control.releases import GoldRelease, GoldReleaseStore
from procurement.gold.control.watermarks import GoldWatermarkStore
from procurement.gold.core.selection_v4 import read_cohort, selection_facts
from procurement.gold.period_v4 import START, YTD

POINTER = "star"
MANIFEST = "gold_tables"
LOOKUPS = {
    "dim_sector": ("sector_key", t.SECTORS),
    "dim_procurement_method": ("method_key", t.METHODS),
}
ORDER = ("dim_date", "dim_geography", *t.FACTS, *LOOKUPS, *t.MARTS)
CODED = ("fact_award", "fact_tender_notice")
# Bảng tính từ bảng Gold khác. Fact và hai dim còn lại phụ thuộc Silver, NSO hoặc danh mục.
UPSTREAM = {
    "dim_sector": CODED,
    "dim_procurement_method": CODED,
    "mart_national_monthly": (
        "fact_procurement_plan",
        "fact_award",
        "fact_tender_notice",
        "fact_bidder_monthly",
        "fact_economic_indicator",
    ),
    "mart_national_yearly": (
        "fact_award",
        "fact_tender_notice",
        "fact_bidder_monthly",
        "fact_economic_indicator",
    ),
    "mart_province_yearly": ("fact_award", "fact_tender_notice", "fact_economic_indicator"),
    "mart_bidder_retention": ("fact_bidder_monthly", "fact_economic_indicator"),
    "mart_province_cluster": ("mart_province_yearly",),
}
KEYS = {
    "dim_date": ("date_key",),
    "dim_geography": ("geography_key",),
    "dim_sector": ("sector_key",),
    "dim_procurement_method": ("method_key",),
    "fact_procurement_plan": ("plan_key",),
    "fact_award": ("result_id", "award_lot_id"),
    "fact_tender_notice": ("notice_business_key",),
    "fact_bidder_monthly": ("bidder_key", "reporting_geography_key", "activity_month"),
    "fact_economic_indicator": ("geography_key", "observation_year", "indicator_code"),
    "mart_national_monthly": ("period",),
    "mart_national_yearly": ("observation_year",),
    "mart_province_yearly": ("geography_key", "observation_year"),
    "mart_bidder_retention": ("observation_year", "first_year"),
    "mart_province_cluster": ("geography_key",),
}
PLACE = ("reporting_geography_key", "dim_geography", "geography_key")
CODES = (
    ("sector_key", "dim_sector", "sector_key"),
    ("method_key", "dim_procurement_method", "method_key"),
)


def day(column):
    return (column, "dim_date", "date_key")


FOREIGN = {
    "fact_procurement_plan": (PLACE, day("plan_publication_date")),
    "fact_award": (PLACE, *CODES, day("award_publication_date")),
    "fact_tender_notice": (
        PLACE,
        *CODES,
        day("first_publication_date"),
        day("opening_date"),
        day("comparison_date"),
    ),
    "fact_bidder_monthly": (PLACE, day("activity_month")),
    "fact_economic_indicator": (
        ("geography_key", "dim_geography", "geography_key"),
        day("year_start"),
    ),
    "mart_province_yearly": (("geography_key", "dim_geography", "geography_key"),),
    "mart_province_cluster": (("geography_key", "dim_geography", "geography_key"),),
}


def dependency(name, snapshots, nso, refs):
    """Dấu nhận dạng đầu vào của một bảng. Giữ nguyên thì không phải tính lại."""
    if name in UPSTREAM:
        payload = ["v2", name, str(START), str(YTD), *[refs[k] for k in UPSTREAM[name]]]
        return hashlib.sha256(json.dumps(payload).encode()).hexdigest()
    if name == "dim_date":
        return f"2022-01-01/{YTD}/{START}"
    if name == "dim_geography":
        return "VN_34_252"
    if name == "fact_economic_indicator":
        return f"population-area-v1/{START}/{nso}"
    mode = {
        "fact_procurement_plan": "plans",
        "fact_award": "awards",
        "fact_tender_notice": "rounds",
        "fact_bidder_monthly": "dashboard",
    }[name]
    key = stage_key(mode, snapshots, "silver.vneps", YTD)
    if name == "fact_tender_notice":
        # Ngày công bố kế hoạch lấy từ hai bảng này.
        key += "/" + "/".join(str(snapshots[k]) for k in ("package_revision", "plan_revision"))
    return key


def disk(frame):
    return frame.localCheckpoint(eager=True, storageLevel=StorageLevel.DISK_ONLY)


def area_workbook(root, nso_release):
    """File NSO V02.01 có diện tích từng tỉnh, kiểm mã băm trước khi dùng."""
    nso = root / "nso"
    digest = json.loads((nso / "releases" / f"{nso_release}.json").read_text())["files"]["V02.01"]
    raw = (nso / "raw" / f"{digest}.xlsx").read_bytes()
    if hashlib.sha256(raw).hexdigest() != digest:
        raise ValueError("V02.01 checksum mismatch")
    return raw


def make(spark, name, snapshots, g, read, root, marts):
    if name == "dim_date":
        return t.calendar(spark)
    if name in LOOKUPS:
        key, names = LOOKUPS[name]
        return t.lookup(spark, [read(f) for f in CODED], key, names)
    if name == "mart_province_cluster":
        return clusters(spark, read("mart_province_yearly"), g["release"])
    if name in t.MARTS:
        if not marts:
            marts.update(
                t.mart_frames(lambda f: read(f).withColumn("release_id", F.lit(g["release"])), disk)
            )
        return marts[name]
    if name == "fact_bidder_monthly":
        notices = read_cohort(
            spark,
            snapshots=snapshots,
            start=date.min,
            as_of=YTD,
            release_id=g["release"],
            catalog="silver",
            silver_namespace="vneps",
        )
        with selection_facts(disk(notices), as_of=YTD) as frames:
            return disk(t.bidder_monthly(frames))
    frame = star.build(spark, name, snapshots, g, archive=root / "nso")
    if name == "fact_economic_indicator":
        return t.economic_indicators(spark, frame, area_workbook(root, g["nso"]))
    if name in CODED:
        frame = t.code_keys(frame)
    if name == "fact_tender_notice":
        package, plan = [
            spark.read.option("snapshot-id", str(snapshots[k])).table("silver.vneps." + k)
            for k in ("package_revision", "plan_revision")
        ]
        frame = t.plan_dates(frame, package, plan)
    return frame


def clusters(spark, yearly, release):
    from procurement.gold.marts.province_cluster import YEARS, province_clusters

    result = province_clusters(yearly.where(F.col("observation_year").isin(*YEARS)).toPandas())
    return (
        spark.createDataFrame(result.astype(object).values.tolist(), list(result.columns))
        .withColumn("cluster_no", F.col("cluster_no").cast("int"))
        .withColumn("period_start_year", F.lit(min(YEARS)))
        .withColumn("period_end_year", F.lit(max(YEARS)))
        .withColumn("release_id", F.lit(release))
        .withColumn("as_of", F.lit(YTD))
    )


def head(spark, name, branch="main"):
    row = spark.sql(f"SELECT snapshot_id FROM gold.mart.{name}.refs WHERE name='{branch}'").first()
    if row is None:
        raise ValueError(f"Missing {branch} of {name}")
    return row[0]


def pinned(spark, refs):
    return lambda name: spark.read.option("snapshot-id", str(refs[name])).table("gold.mart." + name)


def verify(read, names=ORDER):
    """Khóa chính duy nhất, đủ giá trị, và mọi khóa ngoại nối được sang dim."""
    counts = {}
    for name in names:
        frame, key = read(name), list(KEYS[name])
        missing = " OR ".join(f"{k} IS NULL" for k in key)
        total, empty = frame.agg(F.count("*"), F.count_if(F.expr(missing))).first()
        if not total or empty or frame.select(*key).distinct().count() != total:
            raise ValueError(f"Empty table or invalid key in {name}")
        for column, dim, target in FOREIGN.get(name, ()):
            lost = (
                frame.select(F.col(column).alias("k"))
                .where("k IS NOT NULL")
                .distinct()
                .join(read(dim).select(F.col(target).alias("k")), "k", "left_anti")
            )
            if not lost.isEmpty():
                raise ValueError(f"{name}.{column} has values outside {dim}")
        counts[name] = total
    return counts


def advance(spark, prior, refs):
    """Chỉ chuyển main từ đúng snapshot cũ sang nhánh đã kiểm tra. Chạy lại được khi bị ngắt."""
    for name in ORDER:
        if head(spark, name) == refs[name]:
            continue
        if head(spark, name) != prior[name]:
            raise ValueError(f"Unexpected main snapshot on {name}")
        branch = next(
            r.name
            for r in spark.sql(f"SELECT name,snapshot_id FROM gold.mart.{name}.refs").collect()
            if r.snapshot_id == refs[name] and r.name.startswith("star_")
        )
        if len(branch) != 37 or not branch[5:].isalnum():
            raise ValueError("Invalid branch")
        spark.sql(f"CALL gold.system.fast_forward('mart.{name}', 'main', '{branch}')").collect()
        if head(spark, name) != refs[name]:
            raise RuntimeError(f"Failed to advance {name}")


def rebuild(spark, root, snapshots, g, prior):
    """Tính lại các bảng có đầu vào thay đổi, ghi lên nhánh riêng. Main chưa đổi."""
    refs, keys, marts = dict(prior["inputs"]), dict(prior["dependencies"]), {}
    if set(refs) != set(ORDER) or set(keys) != set(ORDER):
        raise ValueError("Incomplete Gold manifest")
    for name in ORDER:
        key = dependency(name, snapshots, g["nso"], refs)
        if keys[name] == key:
            continue
        print("Rebuilding", name, flush=True)
        try:
            frame = make(spark, name, snapshots, g, pinned(spark, refs), root, marts)
        except ValueError as error:
            if name != "mart_province_cluster":
                raise
            # Nhóm đổi tới mức phải đặt lại tên: giữ bản cũ, không chặn các bảng khác.
            print("KEPT_PREVIOUS", name, error, flush=True)
            continue
        frame = disk(frame)
        if frame.isEmpty():
            raise ValueError(f"Empty refresh refused for {name}")
        table, branch = f"gold.mart.{name}", "star_" + uuid4().hex
        spark.sql(f"ALTER TABLE {table} CREATE BRANCH {branch} AS OF VERSION {int(refs[name])}")
        frame.writeTo(f"{table}.branch_{branch}").overwrite(F.lit(True))
        refs[name], keys[name] = head(spark, name, branch), key
        frame.unpersist()
    return refs, keys


def publish(spark, engine, run, refs, counts, snapshots, before_publish, started):
    """Ghi một bản phát hành gồm đủ 14 snapshot vào PostgreSQL."""
    receipts, releases = GoldWatermarkStore(engine), GoldReleaseStore(engine)
    receipts.ensure_schema()
    releases.ensure_schema()
    receipts.record_run(
        run_id=run,
        gold_namespace=POINTER,
        core_namespace=None,
        silver_namespace="vneps",
        mode="incremental",
        event_start=START,
        event_end=YTD,
        observation_day=YTD,
        status="RUNNING",
        silver_snapshots=dict(snapshots),
    )
    try:
        before_publish()
        releases.publish(
            POINTER,
            GoldRelease(run, {"mart." + k: v for k, v in refs.items()}),
            expected=releases.active(POINTER),
            table_counts=counts,
            wall_s=monotonic() - started,
        )
    except Exception as error:
        receipts.fail_if_running(POINTER, run, type(error).__name__)
        raise


def load(root):
    return json.loads((root / f"{MANIFEST}.json").read_text())


def refresh(spark, engine, root, snapshots, silver, nso, before_publish, record):
    started, prior = monotonic(), load(root)
    if "previous" in prior:
        # Lần trước bị ngắt sau khi công bố: chuyển nốt main rồi mới nhận bản mới.
        advance(spark, prior.pop("previous"), prior["inputs"])
        record(root, MANIFEST, prior)
    run = "gold_" + uuid4().hex
    refs, keys = rebuild(spark, root, snapshots, {"release": run, "nso": nso}, prior)
    if refs == prior["inputs"]:
        before_publish()
        doc = {**prior, "silver": silver, "nso": nso, "dependencies": keys}
        if doc != prior:
            record(root, MANIFEST, doc)
        return prior["release"], refs
    counts = verify(pinned(spark, refs))
    doc = {"release": run, "silver": silver, "nso": nso, "dependencies": keys, "inputs": refs}
    publish(spark, engine, run, refs, counts, snapshots, before_publish, started)
    record(root, MANIFEST, {**doc, "previous": prior["inputs"]})
    advance(spark, prior["inputs"], refs)
    record(root, MANIFEST, doc)
    return run, refs


def check(engine, root):
    """Con trỏ PostgreSQL, manifest và đầu vào Silver phải cùng một bản phát hành."""
    from procurement.silver.control.release import read_manifest

    doc = load(root)
    active = GoldReleaseStore(engine).active(POINTER)
    pins = {"mart." + k: v for k, v in doc["inputs"].items()}
    if (
        "previous" in doc
        or not active
        or (active.run_id, active.snapshots) != (doc["release"], pins)
    ):
        raise ValueError("Gold release mismatch")
    snapshots = read_manifest(engine, "vneps", doc["silver"])["snapshots"]
    stale = [
        n
        for n in ORDER
        if doc["dependencies"][n] != dependency(n, snapshots, doc["nso"], doc["inputs"])
        and n != "mart_province_cluster"
    ]
    if stale:
        raise ValueError(f"Stale Gold inputs {stale}")
    return doc
