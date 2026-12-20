"""Rebuild the four dashboard contracts from immutable dimensional snapshots."""

import json
from math import isclose
from uuid import uuid4

from pyspark import StorageLevel
from pyspark.sql import functions as F

from procurement.gold.annual_v4 import build_annual_frames, stage_key
from procurement.gold.control.releases import GoldReleaseStore
from procurement.gold.core.economy import economic_indicators
from procurement.gold.marts.economy import KEYS, annual_awards, annual_competition
from procurement.gold.marts.serving_v4 import _checked_rows, publish_annual
from procurement.gold.period_v4 import START, YTD
from procurement.gold.star import TABLES, build, economic, geographies, result_population

STAR = "shadow_star_v1"
BI = "shadow_star_bi"
YEARS = tuple(range(START.year, YTD.year + 1))


def dependencies(snapshots, nso):
    return {
        "dim_geography": "VN_34_252",
        "fact_economic_indicator": nso,
        **{
            name: stage_key(mode, snapshots, "silver.vneps", YTD)
            for name, mode in (
                ("fact_procurement_plan", "plans"),
                ("fact_bidder_activity", "dashboard"),
                ("fact_tender_notice", "rounds"),
                ("fact_award", "awards"),
            )
        },
    }


def prepare(spark, root, g, snapshots, *, live=False):
    # Initial reference is the reviewed, immutable V1 baseline. On subsequent runs
    # isolate changed facts on private branches until every aggregate reconciles.
    namespace = "mart" if live else STAR
    path = root / ("star_live.json" if live else f"{BI}.json")
    prior = json.loads(path.read_text()) if path.exists() else {}
    keys = dependencies(snapshots, g["nso"])
    if "dependencies" not in prior:
        if live:
            raise ValueError("Missing live star manifest")
        return baseline(spark, g), keys
    refs = dict(prior["inputs"])
    if set(refs) != set(TABLES):
        raise ValueError("Incomplete star manifest")
    for name in TABLES:
        table = f"gold.{namespace}.{name}"
        if prior["dependencies"].get(name) == keys[name]:
            continue
        print("Rebuilding", table, flush=True)
        frame = build(spark, name, snapshots, g, archive=root / "nso")
        if name == "fact_award":
            frame = frame.localCheckpoint(eager=True, storageLevel=StorageLevel.DISK_ONLY)
        if frame.isEmpty():
            raise ValueError(f"Empty refresh refused for {name}")
        branch = "star_" + uuid4().hex
        spark.sql(f"ALTER TABLE {table} CREATE BRANCH {branch} AS OF VERSION {int(refs[name])}")
        frame.writeTo(f"{table}.branch_{branch}").overwrite(F.lit(True))
        refs[name] = spark.sql(
            f"SELECT snapshot_id FROM {table}.refs WHERE name='{branch}'"
        ).first()[0]
        frame.unpersist()
    return refs, keys


def baseline(spark, g):
    result = {}
    for name in TABLES:
        table = f"gold.{STAR}.{name}"
        owner = spark.sql(f"SHOW TBLPROPERTIES {table} ('source-release')").first()[-1]
        if owner != g["release"]:
            raise ValueError(f"Mixed source release {table}")
        result[name] = spark.sql(f"SELECT snapshot_id FROM {table}.refs WHERE name='main'").first()[
            0
        ]
    return result


def reductions(spark, root, g, snapshots, refs, namespace):
    def read(name):
        return (
            spark.read.option("snapshot-id", str(refs[name]))
            .table(f"gold.{namespace}.{name}")
            .withColumn("release_id", F.lit(g["release"]))
        )

    def stage(frame):
        return frame.localCheckpoint(eager=True, storageLevel=StorageLevel.DISK_ONLY)

    def month(frame, event):
        return frame.where(F.col(event).between(START, YTD)).groupBy(
            "release_id", "as_of", F.trunc(event, "month").alias("period")
        )

    # Published results include non-awards. Read only these two coverage columns
    # from the existing reduction with the identical Silver snapshot fingerprint.
    key = stage_key("awards", snapshots, "silver.vneps", YTD)
    cache = root / "cache" / key / "awards"
    if (cache / "_SUCCESS").is_file():
        if spark.sparkContext.master.startswith("spark://"):
            # Only the driver has this local cache. Transfer the small annual projection.
            import pyarrow.parquet as pq

            rows = pq.read_table(cache, columns=[*KEYS, "results", "publication_days"])
            if not 0 < rows.num_rows <= 37 * len(YEARS):
                raise ValueError("Invalid annual coverage size")
            coverage = spark.createDataFrame(
                rows.to_pylist(),
                "release_id string, as_of date, observation_year int, geography_key string, results long, publication_days long",
            )
        else:
            coverage = spark.read.parquet(str(cache))
    else:
        coverage = stage(
            annual_awards(result_population(spark, snapshots, g))
            .select(*KEYS, "results", "publication_days")
            .withColumn("release_id", F.lit(key))
        )

    if [tuple(r) for r in coverage.select("release_id", "as_of").distinct().collect()] != [
        (key, YTD)
    ]:
        raise ValueError("Invalid result coverage")
    coverage = coverage.withColumn("release_id", F.lit(g["release"])).select(
        *KEYS, "results", "publication_days"
    )
    awards = read("fact_award").withColumn("award_state", F.lit("AWARDED"))
    won = annual_awards(awards).drop("results", "publication_days")
    inputs = {"awards": stage(coverage.join(won, list(KEYS), "full"))}
    inputs["award_months"] = stage(
        awards.groupBy(
            "release_id",
            "as_of",
            F.trunc("award_publication_date", "month").alias("period"),
            "reporting_geography_key",
            "bid_field",
            F.col("recipient_key").alias("recipient"),
        ).agg(
            F.count("*").alias("awarded_scopes"),
            F.count("award_amount_vnd").alias("priced_scopes"),
            F.sum("award_amount_vnd").alias("award_vnd"),
        )
    )
    plan = "observed_planned_package_amount_vnd"
    inputs["plan_months"] = stage(
        month(read("fact_procurement_plan"), "plan_publication_date").agg(
            F.count("*").alias("plans"),
            F.count(plan).alias("priced_plans"),
            F.sum(plan).alias("planned_vnd"),
        )
    )
    activity = read("fact_bidder_activity")
    inputs["activity_months"] = activity
    inputs["bidders"] = stage(
        activity.groupBy(
            "release_id", "as_of", F.year("activity_month").alias("observation_year")
        ).agg(
            F.count_distinct("bidder_key").alias("bidders"),
            *[
                F.sum(c).alias(c)
                for c in ("participations", "wins", "losses", "pending", "unknown")
            ],
        )
    )
    notices = read("fact_tender_notice")
    inputs["lifecycle"] = stage(
        month(notices, "first_publication_date")
        .agg(
            F.count("*").alias("notices"),
            F.count_if("verified_open").alias("opened"),
            F.count_if("opened_complete").alias("completed"),
            F.count_if("opened_successful").alias("successful"),
            F.count("backlog_type").alias("backlog"),
            F.sum("duration_days").alias("duration_total"),
            F.count("duration_days").alias("duration_n"),
        )
        .withColumn("observation_year", F.year("period"))
    )
    opened = notices.where("successful_round").where(F.col("opening_date").between(START, YTD))
    inputs["competition"] = stage(annual_competition(opened))
    n = F.col("eligible_bidder_count")
    inputs["competition_months"] = stage(
        month(opened, "opening_date").agg(
            F.count("*").alias("successful_rounds"),
            F.count(n).alias("known_rounds"),
            F.sum(n).alias("total_bidders"),
            F.count_if(n == 1).alias("single_rounds"),
            F.count_if(n >= 3).alias("three_plus_rounds"),
        )
    )
    prices = notices.where(F.col("comparison_date").between(START, YTD))
    totals = [
        F.sum("baseline_vnd").alias("baseline_vnd"),
        F.sum("matched_award_vnd").alias("matched_award_vnd"),
        F.count("*").alias("comparable_rounds"),
    ]
    inputs["price_months"] = stage(
        month(prices, "comparison_date").agg(
            *totals,
            F.median("difference_rate").alias("median_rate"),
            F.count_if(F.col("difference_rate") < 0).alias("over_budget"),
        )
    )
    inputs["prices"] = stage(
        prices.withColumn("observation_year", F.year("comparison_date"))
        .withColumn(
            "geography_key", F.explode(F.array(F.lit("VN"), F.col("reporting_geography_key")))
        )
        .groupBy(*KEYS)
        .agg(
            *totals,
            F.try_divide(F.sum("difference_vnd"), F.sum("baseline_vnd")).alias("difference_rate"),
        )
    )
    return inputs


def compare(actual, expected):
    def keyed(rows):
        return {
            (
                r["observation_year"],
                r.get("geography_key"),
                r.get("month_no"),
                r.get("first_year"),
            ): r
            for r in rows
        }

    left, right = keyed(actual), keyed(expected)
    if (
        not left
        or len(left) != len(actual)
        or len(right) != len(expected)
        or left.keys() != right.keys()
    ):
        raise ValueError("Empty, duplicate or mismatched dashboard keys")
    for k, row in left.items():
        if row.keys() != right[k].keys():
            raise ValueError("Dashboard schema mismatch")
        for col, v in row.items():
            old = right[k][col]
            if col == "release_id" or v == old:
                continue
            if (
                isinstance(v, float)
                and isinstance(old, float)
                and isclose(v, old, rel_tol=1e-12, abs_tol=1e-12)
            ):
                continue
            raise ValueError(f"Dashboard mismatch {k} {col} {v} vs {old}")


def refresh(spark, engine, root):
    from procurement.silver.control.release import read_manifest

    candidate = root / "gold.json"
    g = json.loads(candidate.read_text())
    store = GoldReleaseStore(engine)

    def guard():
        active = store.active("mart")
        if (
            not active
            or active.run_id != g["release"]
            or active.snapshots != g["pins"]
            or json.loads(candidate.read_text()) != g
        ):
            raise ValueError("Gold candidate changed or inactive")

    guard()
    snapshots = read_manifest(engine, "vneps", g["silver"])["snapshots"]
    refs, keys = prepare(spark, root, g, snapshots)
    frames = star_frames(spark, root, g, snapshots, refs, live=False)
    reconcile(spark, frames, g)
    guard()
    result = publish_annual(
        spark,
        engine,
        frames,
        namespace=BI,
        years=YEARS,
        silver_snapshots=snapshots,
        catalog="gold",
        silver_namespace="vneps",
        before_publish=guard,
    )
    return refs, keys, result


def star_frames(spark, root, g, snapshots, refs, *, live):
    namespace = "mart" if live else STAR
    facts = economic_indicators(spark, root / "nso", g["nso"])

    # The common V4 reducer needs extra NSO metadata (anchor, predecessor count).
    # Admit that source only when it reproduces all long-form values and statuses.
    def checked(name, expected):
        actual = spark.read.option("snapshot-id", str(refs[name])).table(f"gold.{namespace}.{name}")
        if name == "fact_economic_indicator":
            actual = actual.withColumn("release_id", F.lit(g["release"]))
        rows = actual.limit(len(expected) + 1).collect()
        if not expected or len(rows) != len(expected) or set(map(tuple, rows)) != set(expected):
            raise ValueError(f"Invalid dimensional input {name}")

    checked("dim_geography", [(*r, "VN_34") for r in geographies()])
    checked(
        "fact_economic_indicator", [tuple(r) for r in economic(spark, g, facts=facts).collect()]
    )
    inputs = reductions(spark, root, g, snapshots, refs, namespace)
    frames = build_annual_frames(inputs, facts, YEARS)
    frames = {k: v.localCheckpoint(eager=True) for k, v in frames.items()}
    return frames


def reconcile(spark, frames, g):
    for name, rows in _checked_rows(frames, YEARS).items():
        table = "mart." + name
        expected = (
            spark.read.option("snapshot-id", str(g["pins"][table])).table("gold." + table).collect()
        )
        compare([r.asDict() for r in rows], [r.asDict() for r in expected])
        print(name, len(rows), len(rows[0]), flush=True)


def advance(spark, prior, refs):
    """Move only private descendants of the previously accepted main snapshots."""
    for name in TABLES:
        table = f"gold.mart.{name}"
        branches = {
            r.name: r.snapshot_id
            for r in spark.sql(f"SELECT name,snapshot_id FROM {table}.refs").collect()
        }
        if branches["main"] == refs[name]:
            continue
        if branches["main"] != prior[name]:
            raise ValueError(f"Unexpected main snapshot on {table}")
        branch = next(k for k, v in branches.items() if k.startswith("star_") and v == refs[name])
        if len(branch) != 37 or not branch[5:].isalnum():
            raise ValueError("Invalid branch")
        spark.sql(f"CALL gold.system.fast_forward('mart.{name}', 'main', '{branch}')").collect()
        if (
            spark.sql(f"SELECT snapshot_id FROM {table}.refs WHERE name='main'").first()[0]
            != refs[name]
        ):
            raise RuntimeError(f"Failed to advance {table}")


def live_refresh(spark, engine, root, snapshots, silver, nso, before_publish, record):
    """Hold layered/vneps for the entire call. The dashboard reads immutable aggregate pins."""
    import hashlib

    from procurement.gold.annual_v4 import OUTPUTS

    previous = json.loads((root / "star_live.json").read_text())
    # Resume an interrupted main-branch promotion before accepting another release.
    if "previous" in previous:
        advance(spark, previous["previous"], previous["inputs"])
        previous.pop("previous")
        record(root, "star_live", previous)

    keys = {mode: stage_key(mode, snapshots, "silver.vneps", YTD) for mode in OUTPUTS}
    source = hashlib.sha256(json.dumps(keys, sort_keys=True).encode()).hexdigest()
    g = {"release": source, "nso": nso}
    refs, deps = prepare(spark, root, g, snapshots, live=True)
    frames = star_frames(spark, root, g, snapshots, refs, live=True)
    old = json.loads((root / "gold.json").read_text())
    active = GoldReleaseStore(engine).active("mart")
    if (old["silver"], old["nso"], old["release"], old["pins"]) == (
        silver,
        nso,
        active.run_id,
        active.snapshots,
    ) and previous["inputs"] == refs:
        reconcile(spark, frames, old)
        before_publish()
        result = active
    else:
        result = publish_annual(
            spark,
            engine,
            frames,
            namespace="mart",
            years=YEARS,
            silver_snapshots=snapshots,
            catalog="gold",
            silver_namespace="vneps",
            before_publish=before_publish,
        )
    doc = {"release": result.run_id, "dependencies": deps, "inputs": refs}
    if refs != previous["inputs"]:
        record(root, "star_live", {**doc, "previous": previous["inputs"]})
    advance(spark, previous["inputs"], refs)
    if doc != previous:
        record(root, "star_live", doc)
    return result, refs
