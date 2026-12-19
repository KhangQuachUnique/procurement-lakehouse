"""Two-Tier Spark Gold runner (Full WAP Rebuild + Tier 1 Core persistence + Silver watermarks)."""

from __future__ import annotations

import gc
import hashlib
import json
import logging
import time
import uuid
from datetime import date
from typing import Any

from pyspark import StorageLevel
from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql import functions as F

from procurement.common.dates import today_vn
from procurement.gold.control import GoldWatermarkStore
from procurement.gold.control.releases import (
    GoldRelease,
    GoldReleaseStore,
    ReleaseConflict,
    branch_snapshots,
)
from procurement.gold.core.award import build_award
from procurement.gold.core.competition import build_competition
from procurement.gold.core.demand import build_demand
from procurement.gold.core.dimensions_base import GoldBuildConfig, build_base_dimensions
from procurement.gold.core.dimensions_biz import build_business_dimensions
from procurement.gold.core.duration import build_duration
from procurement.gold.core.notice import build_notice
from procurement.gold.core.savings import build_savings
from procurement.gold.core.selection import build_selection_views
from procurement.gold.functions import register_gold_functions
from procurement.gold.marts.dimensions import build_public_dimensions
from procurement.gold.marts.facts import build_public_facts
from procurement.gold.quality import run_gold_quality_gate
from procurement.gold.schema import (
    CORE_INCREMENTAL_DATE_COLUMNS,
    CORE_MERGE_KEYS,
    GOLD_CORE_CONTRACTS,
    GOLD_MART_CONTRACTS,
    MART_SPECS,
)
from procurement.gold.source import (
    load_silver_incremental_deltas,
    load_silver_views,
    read_silver_snapshot_ids,
)
from procurement.silver.runner import _create_pg_engine
from procurement.spark.config import SparkSilverSettings
from procurement.spark.iceberg_writer import (
    abort_wap_branch,
    merge_into_table,
    publish_wap_branch,
)
from procurement.spark.spark_session import build_spark_session
from procurement.spark.table_contract import (
    TableContractError,
    prepare_tables,
    validate_existing_tables,
)

logger = logging.getLogger(__name__)

_MONTHLY_PARTITIONED_FACTS = tuple(
    name for name, spec in MART_SPECS.items() if spec.incremental_write == "overwrite_months"
)
_UNSCOPED_INPUT_TABLES = (
    "result_revision", "award_lot", "award_contractor",
    "package_location", "notice_location", "opening_submission",
)
# Advance when Gold business rules, taxonomy, output contracts, or publication checks change.
_GOLD_MODEL_VERSION = "gold-r3.2-v1"


def _prepare_gold_outputs(
    spark: SparkSession,
    *,
    catalog: str,
    core_namespace: str | None,
    gold_namespace: str,
    bootstrap: bool,
) -> None:
    """Check both output tiers before any table creation or data staging."""
    contracts = [(gold_namespace, GOLD_MART_CONTRACTS)]
    if core_namespace is not None:
        contracts.insert(0, (core_namespace, GOLD_CORE_CONTRACTS))
    pending = [
        (namespace, validate_existing_tables(
            spark, catalog=catalog, namespace=namespace, specs=tuple(specs.values())
        ))
        for namespace, specs in contracts
    ]
    for namespace, specs in pending:
        if specs and not bootstrap:
            names = ", ".join(spec.name for spec in specs)
            raise TableContractError(f"Missing Gold tables in {namespace}: {names}. Run a rebuild.")
        if specs:
            prepare_tables(spark, catalog=catalog, namespace=namespace, specs=specs)


def _collect_affected_mart_months(
    spark: SparkSession,
    *,
    catalog: str,
    core_namespace: str,
    delta_core: dict[str, DataFrame],
) -> tuple[list[date], bool]:
    """Collect distinct affected month starts (and whether NULL date is affected) from delta_core + pre-merge keys."""
    month_dfs: list[DataFrame] = []
    for core_tbl, date_cols in CORE_INCREMENTAL_DATE_COLUMNS.items():
        delta_df = delta_core.get(core_tbl)
        if delta_df is None:
            continue
        merge_keys = CORE_MERGE_KEYS[core_tbl]
        existing_df = spark.read.table(f"{catalog}.{core_namespace}.{core_tbl}")
        prev_matched = existing_df.join(
            F.broadcast(delta_df.select(*merge_keys).distinct()),
            on=list(merge_keys),
            how="left_semi",
        )
        for col_name in date_cols:
            if col_name in delta_df.columns:
                month_dfs.append(
                    delta_df.select(F.trunc(F.col(col_name), "month").alias("ym"))
                )
            if col_name in prev_matched.columns:
                month_dfs.append(
                    prev_matched.select(F.trunc(F.col(col_name), "month").alias("ym"))
                )

    if not month_dfs:
        return [], False

    unioned = month_dfs[0]
    for nxt in month_dfs[1:]:
        unioned = unioned.unionByName(nxt)
    rows = unioned.distinct().collect()
    months: list[date] = []
    include_null = False
    for row in rows:
        ym = row["ym"]
        if ym is None:
            include_null = True
        else:
            months.append(ym)
    return sorted(months), include_null


def _build_affected_months_condition(
    affected_months: list[date],
    include_null: bool,
) -> Column:
    """Build an Iceberg-translatable filter on ``report_date`` for affected months."""
    clauses: list[Column] = []
    for month_start in affected_months:
        next_month = date(
            month_start.year + (month_start.month // 12),
            (month_start.month % 12) + 1,
            1,
        )
        clauses.append(
            (F.col("report_date") >= F.lit(month_start))
            & (F.col("report_date") < F.lit(next_month))
        )
    if include_null:
        clauses.append(F.col("report_date").isNull())
    if not clauses:
        return F.lit(False)
    cond = clauses[0]
    for extra in clauses[1:]:
        cond = cond | extra
    return cond


def _stage_incremental_marts_wap(
    spark: SparkSession,
    *,
    catalog: str,
    namespace: str,
    branch_name: str,
    full_replace_dfs: dict[str, DataFrame],
    partition_overwrite_dfs: dict[str, DataFrame],
    overwrite_condition: Column | None = None,
) -> None:
    """Create WAP branch for staged Mart tables and write via overwrite or partition-scoped overwrite."""
    staged_names = [*full_replace_dfs.keys(), *partition_overwrite_dfs.keys()]
    for table_name in staged_names:
        full_name = f"{catalog}.{namespace}.{table_name}"
        spark.sql(f"ALTER TABLE {full_name} CREATE OR REPLACE BRANCH `{branch_name}`")

    prev_branch = spark.conf.get("spark.wap.branch", None)
    try:
        spark.conf.set("spark.wap.branch", branch_name)
        for table_name, df in full_replace_dfs.items():
            full_name = f"{catalog}.{namespace}.{table_name}"
            df.writeTo(full_name).overwrite(F.lit(True))
        for table_name, df in partition_overwrite_dfs.items():
            full_name = f"{catalog}.{namespace}.{table_name}"
            if overwrite_condition is not None:
                df.writeTo(full_name).overwrite(overwrite_condition)
            else:
                df.writeTo(full_name).overwritePartitions()
    finally:
        if prev_branch is not None:
            spark.conf.set("spark.wap.branch", prev_branch)
        else:
            spark.conf.unset("spark.wap.branch")


def _stage_full_replace_wap(
    spark: SparkSession,
    *,
    catalog: str,
    namespace: str,
    branch_name: str,
    table_dfs: dict[str, DataFrame],
) -> None:
    """Create WAP branch per table and atomically overwrite all rows on that branch."""
    for table_name in table_dfs:
        full_name = f"{catalog}.{namespace}.{table_name}"
        spark.sql(f"ALTER TABLE {full_name} CREATE OR REPLACE BRANCH `{branch_name}`")

    prev_branch = spark.conf.get("spark.wap.branch", None)
    try:
        spark.conf.set("spark.wap.branch", branch_name)
        for table_name, df in table_dfs.items():
            full_name = f"{catalog}.{namespace}.{table_name}"
            df.writeTo(full_name).overwrite(F.lit(True))
    finally:
        if prev_branch is not None:
            spark.conf.set("spark.wap.branch", prev_branch)
        else:
            spark.conf.unset("spark.wap.branch")


def run_spark_gold_rebuild(
    *,
    event_start: date = date(2022, 1, 1),
    event_end: date | None = None,
    observation_day: date | None = None,
    silver_namespace: str | None = None,
    gold_namespace: str = "gold_spark",
    core_namespace: str | None = "gold_spark_core",
    persist_core: bool = True,
    settings: SparkSilverSettings | None = None,
    spark: SparkSession | None = None,
    silver_snapshots: dict[str, int | None] | None = None,
    publish_manifest: bool = False,
    skip_matching_release: bool = False,
) -> dict[str, Any]:
    """Full Two-Tier Gold rebuild on Spark 4.0 + Iceberg WAP.

    1. Uses the supplied Silver snapshots or pins all 12 Silver tables to their current refs.
    2. Computes Tier 1 (Gold Core atomic entity tables) and optionally publishes them
       to ``lake.<core_namespace>.*`` via WAP for BI drill-down and future MERGE INTO.
    3. Aggregates Tier 2 (17 public dim_* & fact_*_daily) into WAP branch of
       ``lake.<gold_namespace>.*``, runs pre-publish Quality Gate, and fast-forwards.
    4. Records the run & Silver snapshot watermarks in PostgreSQL ``gold_spark_meta.runs``.
    """
    if skip_matching_release and not publish_manifest:
        raise ValueError("Release comparison requires manifest publication")
    if publish_manifest and (not persist_core or not core_namespace or core_namespace == gold_namespace):
        raise ValueError("Manifest publication requires separate Core and Mart namespaces")
    cfg = settings or SparkSilverSettings.from_environment(load_dotenv_file=True)
    src_ns = silver_namespace or cfg.iceberg_namespace
    ev_end = event_end or today_vn()
    obs_day = observation_day or ev_end
    run_id = f"gold_{uuid.uuid4().hex[:12]}"
    mart_branch = f"wap_{run_id}"
    core_branch = f"wap_core_{run_id}"
    t_total = time.perf_counter()

    build_cfg = GoldBuildConfig(
        event_start=event_start,
        event_end=ev_end,
        observation_day=obs_day,
        release_id=run_id,
    )

    engine = _create_pg_engine(cfg.app_database_url)
    watermarks = GoldWatermarkStore(engine)
    watermarks.ensure_schema()

    owns_spark = spark is None
    active_spark = spark or build_spark_session(cfg)
    persisted: list[DataFrame] = []
    silver_snaps: dict[str, int | None] = {}
    release_store = GoldReleaseStore(engine) if publish_manifest else None
    publication_started = False

    def _pin_disk(df: DataFrame, view_name: str) -> DataFrame:
        p = df.persist(StorageLevel.DISK_ONLY)
        p.createOrReplaceTempView(view_name)
        persisted.append(p)
        return p

    def _stage_and_rebind_core(table_name: str, df: DataFrame) -> None:
        """Write one Tier 1 Core table onto core_branch and re-bind core_<tbl> to it."""
        if persist_core and core_namespace:
            full_name = f"{cat}.{core_namespace}.{table_name}"
            df.writeTo(full_name).overwrite(F.lit(True))
            active_spark.read.table(full_name).createOrReplaceTempView(f"core_{table_name}")
        else:
            _pin_disk(df, f"core_{table_name}")

    try:
        cat = cfg.iceberg_catalog_name
        expected_release = None
        output_snapshots: dict[str, int] = {}
        if release_store is not None:
            release_store.ensure_schema()
            expected_release = release_store.active(gold_namespace)
        # 1. Pin Silver to a consistent point-in-time snapshot
        silver_snaps = (
            read_silver_snapshot_ids(
                active_spark, catalog=cat, silver_namespace=src_ns
            )
            if silver_snapshots is None
            else silver_snapshots
        )
        fingerprint = None
        if release_store is not None:
            fingerprint = hashlib.sha256(json.dumps({
                "catalog": cat,
                "silver_namespace": src_ns,
                "core_namespace": core_namespace,
                "gold_namespace": gold_namespace,
                "silver_snapshots": silver_snaps,
                "event_start": event_start.isoformat(),
                "event_end": ev_end.isoformat(),
                "observation_day": obs_day.isoformat(),
                "model_version": _GOLD_MODEL_VERSION,
            }, sort_keys=True).encode()).hexdigest()
            required_tables = {
                *(f"{core_namespace}.{table}" for table in GOLD_CORE_CONTRACTS),
                *(f"{gold_namespace}.{table}" for table in GOLD_MART_CONTRACTS),
            }
            if (
                skip_matching_release
                and expected_release is not None
                and expected_release.fingerprint == fingerprint
                and expected_release.snapshots.keys() == required_tables
                and expected_release.refs_retained(active_spark, cat)
            ):
                if release_store.active(gold_namespace) != expected_release:
                    raise ReleaseConflict(f"Gold release changed for {gold_namespace}; retry")
                return {
                    "run_id": expected_release.run_id,
                    "status": "NO_OP",
                    "mode": "incremental",
                    "silver_namespace": src_ns,
                    "core_namespace": core_namespace,
                    "gold_namespace": gold_namespace,
                    "award_amount_sum": "0",
                    "table_counts": {},
                    "wall_s": round(time.perf_counter() - t_total, 2),
                }
            if skip_matching_release:
                logger.info("Gold manifest inputs changed or need repair; rebuilding from pinned snapshots")

        register_gold_functions(active_spark)
        watermarks.record_run(
            run_id=run_id,
            gold_namespace=gold_namespace,
            core_namespace=core_namespace if persist_core else None,
            silver_namespace=src_ns,
            mode="rebuild",
            event_start=event_start,
            event_end=ev_end,
            observation_day=obs_day,
            status="RUNNING",
            silver_snapshots=silver_snaps,
        )

        load_silver_views(
            active_spark,
            catalog=cat,
            silver_namespace=src_ns,
            snapshot_ids=silver_snaps,
        )

        # Prepare Tier 1 Core WAP branch up front so each table streams directly to Iceberg
        # and downstream steps read compact Parquet instead of holding huge DataFrames in RAM.
        _prepare_gold_outputs(
            active_spark, catalog=cat, core_namespace=core_namespace if persist_core else None,
            gold_namespace=gold_namespace, bootstrap=True,
        )
        core_table_names = list(GOLD_CORE_CONTRACTS)
        core_branch_open = False
        if persist_core and core_namespace:
            for tname in core_table_names:
                active_spark.sql(
                    f"ALTER TABLE {cat}.{core_namespace}.{tname} CREATE OR REPLACE BRANCH `{core_branch}`"
                )
            core_branch_open = True

        try:
            if core_branch_open:
                active_spark.conf.set("spark.wap.branch", core_branch)

            # 2. Tier 1 — Gold Core compute (staged sequentially to keep heap flat)
            build_base_dimensions(active_spark, build_cfg)
            sel = build_selection_views(active_spark)
            for vname in (
                "_gtmp_cand_package",
                "_gtmp_cand_notice",
                "_gtmp_cand_result",
                "_gtmp_result_package_match",
                "_gtmp_notice_package_match",
            ):
                _pin_disk(sel[vname], vname)

            biz = build_business_dimensions(active_spark, build_cfg)
            _stage_and_rebind_core("dim_package", biz["dim_package"])
            _stage_and_rebind_core("dim_scope", biz["dim_scope"])

            dem = build_demand(active_spark, build_cfg)
            _stage_and_rebind_core("fact_procurement_demand", dem["fact_procurement_demand"])
            _stage_and_rebind_core("bridge_location", dem["bridge_location"])

            not_out = build_notice(active_spark, build_cfg)
            _stage_and_rebind_core("fact_tender_notice", not_out["fact_tender_notice"])

            awd = build_award(active_spark, build_cfg)
            _pin_disk(awd["dim_party"], "core_dim_party")
            _stage_and_rebind_core("fact_award", awd["fact_award"])
            _stage_and_rebind_core("bridge_party_member", awd["bridge_party_member"])

            sav = build_savings(active_spark, build_cfg)
            _stage_and_rebind_core("fact_savings", sav["fact_savings"])

            dur = build_duration(active_spark, build_cfg)
            _stage_and_rebind_core("fact_selection_round", dur["fact_selection_round"])

            cmp = build_competition(active_spark, build_cfg)
            _stage_and_rebind_core("fact_bidding_competition", cmp["fact_bidding_competition"])

            if core_branch_open:
                active_spark.conf.unset("spark.wap.branch")
                assert core_namespace is not None
                if publish_manifest:
                    output_snapshots.update(branch_snapshots(
                        active_spark, catalog=cat, namespace=core_namespace,
                        branch=core_branch, tables=core_table_names,
                    ))
                else:
                    publish_wap_branch(
                        active_spark, catalog=cat, namespace=core_namespace,
                        branch_name=core_branch, table_names=core_table_names,
                    )
                core_branch_open = False
                for tname in core_table_names:
                    name = f"{core_namespace}.{tname}"
                    if publish_manifest:
                        core_df = (
                            active_spark.read.format("iceberg")
                            .option("snapshot-id", str(output_snapshots[name]))
                            .load(f"{cat}.{name}")
                        )
                    else:
                        core_df = active_spark.table(f"{cat}.{name}")
                    core_df.createOrReplaceTempView(f"core_{tname}")
        except Exception:
            if core_branch_open and core_namespace:
                active_spark.conf.unset("spark.wap.branch")
                abort_wap_branch(
                    active_spark,
                    catalog=cat,
                    namespace=core_namespace,
                    branch_name=core_branch,
                    table_names=core_table_names,
                )
            raise

        # 3. Tier 2 — Public 17 Mart tables via Iceberg WAP + Quality Gate
        mart_dims = build_public_dimensions(active_spark)
        mart_facts = build_public_facts(active_spark, build_cfg)
        all_marts: dict[str, DataFrame] = {**mart_dims, **mart_facts}

        try:
            _stage_full_replace_wap(
                active_spark,
                catalog=cat,
                namespace=gold_namespace,
                branch_name=mart_branch,
                table_dfs=all_marts,
            )
            gate = run_gold_quality_gate(
                active_spark,
                catalog=cat,
                namespace=gold_namespace,
                branch_name=mart_branch,
            )
            if not gate.passed:
                raise ValueError(f"Gold WAP Quality Gate failed: {'; '.join(gate.failures)}")

            if publish_manifest:
                output_snapshots.update(branch_snapshots(
                    active_spark, catalog=cat, namespace=gold_namespace,
                    branch=mart_branch, tables=list(GOLD_MART_CONTRACTS),
                ))
            else:
                publish_wap_branch(
                    active_spark, catalog=cat, namespace=gold_namespace,
                    branch_name=mart_branch, table_names=list(all_marts),
                )
        except Exception:
            abort_wap_branch(
                active_spark,
                catalog=cat,
                namespace=gold_namespace,
                branch_name=mart_branch,
                table_names=list(all_marts.keys()),
            )
            raise

        wall_s = round(time.perf_counter() - t_total, 2)
        if release_store is not None:
            publication_started = True
            release_store.publish(
                gold_namespace, GoldRelease(run_id, output_snapshots, fingerprint=fingerprint),
                expected=expected_release, table_counts=gate.table_counts, wall_s=wall_s,
            )
        else:
            watermarks.record_run(
                run_id=run_id,
                gold_namespace=gold_namespace,
                core_namespace=core_namespace if persist_core else None,
                silver_namespace=src_ns,
                mode="rebuild",
                event_start=event_start,
                event_end=ev_end,
                observation_day=obs_day,
                status="PUBLISHED",
                silver_snapshots=silver_snaps,
                table_counts=gate.table_counts,
                wall_s=wall_s,
            )
        return {
            "run_id": run_id,
            "status": "PUBLISHED",
            "mode": "rebuild",
            "silver_namespace": src_ns,
            "core_namespace": core_namespace if persist_core else None,
            "gold_namespace": gold_namespace,
            "event_start": event_start.isoformat(),
            "event_end": ev_end.isoformat(),
            "observation_day": obs_day.isoformat(),
            "award_amount_sum": str(gate.award_amount_sum),
            "table_counts": gate.table_counts,
            "wall_s": wall_s,
        }
    except Exception as exc:
        if publication_started:
            # The server may have committed the pointer before connection loss.
            raise
        wall_s = round(time.perf_counter() - t_total, 2)
        try:
            watermarks.record_run(
                run_id=run_id,
                gold_namespace=gold_namespace,
                core_namespace=core_namespace if persist_core else None,
                silver_namespace=src_ns,
                mode="rebuild",
                event_start=event_start,
                event_end=ev_end,
                observation_day=obs_day,
                status="FAILED",
                silver_snapshots=silver_snaps,
                wall_s=wall_s,
                error_message=f"{type(exc).__name__}: {exc}",
            )
        except Exception:
            pass
        raise
    finally:
        for df in persisted:
            try:
                df.unpersist()
            except Exception:
                pass
        if owns_spark:
            active_spark.stop()
        engine.dispose()
        gc.collect()


def _filter_silver_views_to_affected(
    spark: SparkSession,
    *,
    catalog: str,
    silver_namespace: str,
    snapshot_ids: dict[str, int | None],
    deltas: dict[str, DataFrame],
    persisted: list[DataFrame] | None = None,
) -> int:
    """Register ``silver_*`` TempViews scoped strictly to entities touched by ``deltas``.

    Materializes and truncates Catalyst lineage via ``localCheckpoint(eager=True)`` on the
    key sets and each cascading ``silver_*`` view so downstream ``MERGE INTO`` queries never
    re-expand nested ``IN (SELECT ...)`` subqueries into the driver heap.

    Returns the count of distinct affected business keys (0 means deltas were empty).
    """
    def _cache_small_key_view(df: DataFrame, view_name: str) -> DataFrame:
        cached = df.persist(StorageLevel.MEMORY_AND_DISK)
        F.broadcast(cached).createOrReplaceTempView(view_name)
        if persisted is not None:
            persisted.append(cached)
        return cached

    def _checkpoint_hub(df: DataFrame, view_name: str) -> DataFrame:
        if spark.sparkContext.getCheckpointDir():
            cp = df.checkpoint(eager=True)
        else:
            cp = df.localCheckpoint(eager=True)
            if persisted is not None:
                persisted.append(cp)
        cp.createOrReplaceTempView(view_name)
        return cp
    pkg_ids: list[DataFrame] = []
    pkg_nos: list[DataFrame] = []
    notify_nos: list[DataFrame] = []
    plan_ids: list[DataFrame] = []
    contract_codes: list[DataFrame] = []

    if "package_revision" in deltas:
        d = deltas["package_revision"]
        pkg_ids.append(d.select(F.col("entity_id").alias("k")))
        pkg_ids.append(d.select(F.col("source_id").alias("k")))
        pkg_nos.append(d.select(F.col("package_no").alias("k")))
        plan_ids.append(d.select(F.col("plan_id").alias("k")))
    if "plan_revision" in deltas:
        d = deltas["plan_revision"]
        plan_ids.append(d.select(F.col("entity_id").alias("k")))
        plan_ids.append(d.select(F.col("source_id").alias("k")))
    if "notice_revision" in deltas:
        d = deltas["notice_revision"]
        pkg_ids.append(d.select(F.col("package_id").alias("k")))
        pkg_nos.append(d.select(F.col("package_no").alias("k")))
        notify_nos.append(d.select(F.col("notify_no").alias("k")))
    if "opening_revision" in deltas:
        d = deltas["opening_revision"]
        pkg_ids.append(d.select(F.col("package_id").alias("k")))
        pkg_nos.append(d.select(F.col("package_no").alias("k")))
        notify_nos.append(d.select(F.col("notify_no").alias("k")))
    if "result_revision" in deltas:
        d = deltas["result_revision"]
        pkg_ids.append(d.select(F.col("bid_id").alias("k")))
        pkg_nos.append(d.select(F.col("package_no").alias("k")))
        notify_nos.append(d.select(F.col("notify_no").alias("k")))
    if "contract_revision" in deltas:
        d = deltas["contract_revision"]
        notify_nos.append(d.select(F.col("notice_no").alias("k")))
        pkg_ids.append(d.select(F.col("result_source_id").alias("k")))
        contract_codes.append(d.select(F.col("contract_code").alias("k")))
    if "contract_performance_revision" in deltas:
        d = deltas["contract_performance_revision"]
        contract_codes.append(d.select(F.col("contract_code").alias("k")))

    def _union_keys(dfs: list[DataFrame]) -> DataFrame | None:
        if not dfs:
            return None
        out = dfs[0]
        for nxt in dfs[1:]:
            out = out.unionByName(nxt)
        return out.filter(F.col("k").isNotNull() & (F.trim(F.col("k")) != "")).distinct()

    u_pkg_ids = _union_keys(pkg_ids)
    u_pkg_nos = _union_keys(pkg_nos)
    u_notify = _union_keys(notify_nos)
    u_plans = _union_keys(plan_ids)
    u_contracts = _union_keys(contract_codes)

    total_keys = sum(
        df.count() for df in (u_pkg_ids, u_pkg_nos, u_notify, u_plans, u_contracts) if df is not None
    )
    if total_keys == 0:
        return 0

    full_views = load_silver_views(
        spark,
        catalog=catalog,
        silver_namespace=silver_namespace,
        view_prefix="_full_silver_",
        snapshot_ids=snapshot_ids,
    )

    # Register tiny key sets as broadcast-cached TempViews (no S3A checkpoint I/O needed)
    empty_str = spark.range(0).select(F.lit(None).cast("string").alias("k"))
    _cache_small_key_view(u_pkg_ids or empty_str, "_inc_pkg_ids")
    _cache_small_key_view(u_pkg_nos or empty_str, "_inc_pkg_nos")
    _cache_small_key_view(u_notify or empty_str, "_inc_notify_nos")
    _cache_small_key_view(u_plans or empty_str, "_inc_plan_ids")
    _cache_small_key_view(u_contracts or empty_str, "_inc_contract_codes")

    # Expand 1 hop so related notices/results/packages/contracts in the same procurement chain are included.
    # Checkpoint ONLY the 4 fan-out hub views (package, notice, result, contract) to break nested lineage
    # while keeping leaf views lightweight (avoids 13 unnecessary S3A checkpoint round-trips).
    _checkpoint_hub(
        spark.sql(
            """
            SELECT *
            FROM _full_silver_package_revision
            WHERE entity_id IN (SELECT k FROM _inc_pkg_ids)
               OR source_id IN (SELECT k FROM _inc_pkg_ids)
               OR package_no IN (SELECT k FROM _inc_pkg_nos)
               OR plan_id IN (SELECT k FROM _inc_plan_ids)
            """
        ),
        "silver_package_revision",
    )

    spark.sql(
        """
        SELECT *
        FROM _full_silver_plan_revision
        WHERE entity_id IN (SELECT k FROM _inc_plan_ids)
           OR source_id IN (SELECT k FROM _inc_plan_ids)
           OR entity_id IN (SELECT plan_id FROM silver_package_revision WHERE plan_id IS NOT NULL)
           OR source_id IN (SELECT plan_id FROM silver_package_revision WHERE plan_id IS NOT NULL)
        """
    ).createOrReplaceTempView("silver_plan_revision")

    spark.sql(
        """
        SELECT l.*
        FROM _full_silver_package_location l
        LEFT SEMI JOIN silver_package_revision p ON l.revision_id = p.revision_id
        """
    ).createOrReplaceTempView("silver_package_location")

    _checkpoint_hub(
        spark.sql(
            """
            SELECT *
            FROM _full_silver_notice_revision
            WHERE notify_no IN (SELECT k FROM _inc_notify_nos)
               OR package_id IN (SELECT k FROM _inc_pkg_ids)
               OR package_no IN (SELECT k FROM _inc_pkg_nos)
               OR package_no IN (SELECT package_no FROM silver_package_revision WHERE package_no IS NOT NULL)
            """
        ),
        "silver_notice_revision",
    )

    spark.sql(
        """
        SELECT l.*
        FROM _full_silver_notice_location l
        LEFT SEMI JOIN silver_notice_revision n ON l.revision_id = n.revision_id
        """
    ).createOrReplaceTempView("silver_notice_location")

    spark.sql(
        """
        SELECT *
        FROM _full_silver_opening_revision
        WHERE notify_no IN (SELECT k FROM _inc_notify_nos)
           OR notify_no IN (SELECT notify_no FROM silver_notice_revision WHERE notify_no IS NOT NULL)
           OR package_id IN (SELECT k FROM _inc_pkg_ids)
           OR package_no IN (SELECT k FROM _inc_pkg_nos)
        """
    ).createOrReplaceTempView("silver_opening_revision")

    spark.sql(
        """
        SELECT s.*
        FROM _full_silver_opening_submission s
        LEFT SEMI JOIN silver_opening_revision o ON s.revision_id = o.revision_id
        """
    ).createOrReplaceTempView("silver_opening_submission")

    _checkpoint_hub(
        spark.sql(
            """
            SELECT *
            FROM _full_silver_result_revision
            WHERE notify_no IN (SELECT k FROM _inc_notify_nos)
               OR notify_no IN (SELECT notify_no FROM silver_notice_revision WHERE notify_no IS NOT NULL)
               OR bid_id IN (SELECT k FROM _inc_pkg_ids)
               OR package_no IN (SELECT k FROM _inc_pkg_nos)
               OR package_no IN (SELECT package_no FROM silver_package_revision WHERE package_no IS NOT NULL)
            """
        ),
        "silver_result_revision",
    )

    spark.sql(
        """
        SELECT l.*
        FROM _full_silver_award_lot l
        LEFT SEMI JOIN silver_result_revision r ON l.revision_id = r.revision_id
        """
    ).createOrReplaceTempView("silver_award_lot")

    spark.sql(
        """
        SELECT c.*
        FROM _full_silver_award_contractor c
        LEFT SEMI JOIN silver_result_revision r ON c.revision_id = r.revision_id
        """
    ).createOrReplaceTempView("silver_award_contractor")

    _checkpoint_hub(
        spark.sql(
            """
            SELECT *
            FROM _full_silver_contract_revision
            WHERE contract_code IN (SELECT k FROM _inc_contract_codes)
               OR notice_no IN (SELECT k FROM _inc_notify_nos)
               OR notice_no IN (SELECT notify_no FROM silver_result_revision WHERE notify_no IS NOT NULL)
               OR result_source_id IN (SELECT result_id FROM silver_result_revision WHERE result_id IS NOT NULL)
               OR result_source_id IN (SELECT bid_id FROM silver_result_revision WHERE bid_id IS NOT NULL)
            """
        ),
        "silver_contract_revision",
    )

    spark.sql(
        """
        SELECT *
        FROM _full_silver_contract_performance_revision
        WHERE contract_code IN (SELECT k FROM _inc_contract_codes)
           OR contract_code IN (SELECT contract_code FROM silver_contract_revision WHERE contract_code IS NOT NULL)
        """
    ).createOrReplaceTempView("silver_contract_performance_revision")

    _ = full_views
    return total_keys


def run_spark_gold_incremental(
    *,
    event_start: date = date(2022, 1, 1),
    event_end: date | None = None,
    observation_day: date | None = None,
    silver_namespace: str | None = None,
    gold_namespace: str = "gold_spark",
    core_namespace: str = "gold_spark_core",
    settings: SparkSilverSettings | None = None,
    spark: SparkSession | None = None,
    publish_manifest: bool = False,
) -> dict[str, Any]:
    """Incremental Two-Tier Gold run using Iceberg ``start-snapshot-id`` + ``MERGE INTO``.

    - Returns ``NO_OP`` if the Silver snapshots and requested dates match the last PUBLISHED run.
    - Safely falls back to ``run_spark_gold_rebuild`` if no prior watermark exists or if an
      intermediate Silver snapshot was expired / overwritten (non-append).
    - Rebuilds when changed inputs or request dates lack verified scoped replacement.
    - With manifest publication, compares the active fingerprint and otherwise rebuilds
      from pinned Silver snapshots until incremental dependency coverage is verified.
    """
    if publish_manifest:
        return run_spark_gold_rebuild(
            event_start=event_start,
            event_end=event_end,
            observation_day=observation_day,
            silver_namespace=silver_namespace,
            gold_namespace=gold_namespace,
            core_namespace=core_namespace,
            settings=settings,
            spark=spark,
            publish_manifest=True,
            skip_matching_release=True,
        )

    cfg = settings or SparkSilverSettings.from_environment(load_dotenv_file=True)
    src_ns = silver_namespace or cfg.iceberg_namespace
    ev_end = event_end or today_vn()
    obs_day = observation_day or ev_end
    t_total = time.perf_counter()

    engine = _create_pg_engine(cfg.app_database_url)
    watermarks = GoldWatermarkStore(engine)
    watermarks.ensure_schema()
    prev = watermarks.get_latest_published_watermarks(
        gold_namespace=gold_namespace,
        silver_namespace=src_ns,
    )
    engine.dispose()

    if prev is None or not prev.get("silver_snapshots"):
        return run_spark_gold_rebuild(
            event_start=event_start,
            event_end=ev_end,
            observation_day=obs_day,
            silver_namespace=src_ns,
            gold_namespace=gold_namespace,
            core_namespace=core_namespace,
            persist_core=True,
            settings=cfg,
            spark=spark,
        )

    owns_spark = spark is None
    active_spark = spark or build_spark_session(cfg)
    cat = cfg.iceberg_catalog_name
    prev_snaps: dict[str, int | None] = prev["silver_snapshots"]
    persisted: list[DataFrame] = []
    checkpoint_uri: str | None = None

    def _pin_inc(df: DataFrame, view_name: str) -> DataFrame:
        p = df.persist(StorageLevel.DISK_ONLY)
        p.createOrReplaceTempView(view_name)
        persisted.append(p)
        return p

    def _rebuild_from_snapshots(snapshots: dict[str, int | None]) -> dict[str, Any]:
        return run_spark_gold_rebuild(
            event_start=event_start,
            event_end=ev_end,
            observation_day=obs_day,
            silver_namespace=src_ns,
            gold_namespace=gold_namespace,
            core_namespace=core_namespace,
            persist_core=True,
            settings=cfg,
            spark=active_spark,
            silver_snapshots=snapshots,
        )

    try:
        curr_snaps = read_silver_snapshot_ids(
            active_spark, catalog=cat, silver_namespace=src_ns
        )
        if (
            prev.get("event_start", event_start) != event_start
            or prev.get("event_end", ev_end) != ev_end
            or prev.get("observation_day", obs_day) != obs_day
        ):
            logger.info("Gold event bounds or observation day changed; rebuilding from pinned snapshots")
            return _rebuild_from_snapshots(curr_snaps)
        if curr_snaps == prev_snaps:
            return {
                "run_id": f"noop_{uuid.uuid4().hex[:8]}",
                "status": "NO_OP",
                "mode": "incremental",
                "silver_namespace": src_ns,
                "core_namespace": core_namespace,
                "gold_namespace": gold_namespace,
                "award_amount_sum": "0",
                "table_counts": {},
                "wall_s": round(time.perf_counter() - t_total, 2),
            }

        # The legacy scope planner cannot derive parent invalidation from child deltas.
        # Result revisions also require removal of superseded award keys.
        unscoped_inputs = [
            table for table in _UNSCOPED_INPUT_TABLES if curr_snaps.get(table) != prev_snaps.get(table)
        ]
        if unscoped_inputs:
            logger.info(
                "Gold rebuild required for inputs without verified scope: %s",
                ", ".join(unscoped_inputs),
            )
            return _rebuild_from_snapshots(curr_snaps)

        run_id = f"gold_inc_{uuid.uuid4().hex[:10]}"
        core_branch = f"wap_core_{run_id}"
        mart_branch = f"wap_{run_id}"
        build_cfg = GoldBuildConfig(
            event_start=event_start,
            event_end=ev_end,
            observation_day=obs_day,
            release_id=run_id,
        )
        # Reliable S3A checkpoint dir: breaks Catalyst lineage with zero executor RAM pressure
        # and survives executor restarts without CHECKPOINT_RDD_BLOCK_ID_NOT_FOUND.
        checkpoint_uri = f"s3a://{cfg.s3_bucket}/_ops/spark_checkpoints/{run_id}"
        active_spark.sparkContext.setCheckpointDir(checkpoint_uri)

        try:
            deltas = load_silver_incremental_deltas(
                active_spark,
                catalog=cat,
                silver_namespace=src_ns,
                from_snapshots=prev_snaps,
                to_snapshots=curr_snaps,
            )
            # Trigger lightweight metadata validation on deltas before committing to incremental path
            affected_count = _filter_silver_views_to_affected(
                active_spark,
                catalog=cat,
                silver_namespace=src_ns,
                snapshot_ids=curr_snaps,
                deltas=deltas,
                persisted=persisted,
            )
        except Exception as exc:
            # Expired snapshot or non-append overwrite in Silver -> safe automatic full rebuild
            logger.warning(
                "Gold incremental delta scan failed (%s: %s); falling back to full rebuild",
                type(exc).__name__,
                exc,
            )
            return _rebuild_from_snapshots(curr_snaps)

        if affected_count == 0:
            logger.warning("Silver snapshots changed without verified Gold scopes; rebuilding")
            return _rebuild_from_snapshots(curr_snaps)

        _prepare_gold_outputs(
            active_spark, catalog=cat, core_namespace=core_namespace,
            gold_namespace=gold_namespace, bootstrap=False,
        )

        try:
            register_gold_functions(active_spark)
            build_base_dimensions(active_spark, build_cfg)
            sel = build_selection_views(active_spark)
            for vname in (
                "_gtmp_cand_package",
                "_gtmp_cand_notice",
                "_gtmp_cand_result",
                "_gtmp_result_package_match",
                "_gtmp_notice_package_match",
            ):
                _pin_inc(sel[vname], vname)
            biz = build_business_dimensions(active_spark, build_cfg)
            _pin_inc(biz["dim_package"], "core_dim_package")
            _pin_inc(biz["dim_scope"], "core_dim_scope")
            dem = build_demand(active_spark, build_cfg)
            not_out = build_notice(active_spark, build_cfg)
            awd = build_award(active_spark, build_cfg)
            _pin_inc(awd["dim_party"], "core_dim_party")
            _pin_inc(awd["fact_award"], "core_fact_award")
            sav = build_savings(active_spark, build_cfg)
            dur = build_duration(active_spark, build_cfg)
            cmp = build_competition(active_spark, build_cfg)

            delta_core: dict[str, DataFrame] = {
                "dim_package": biz["dim_package"],
                "dim_scope": biz["dim_scope"],
                "bridge_location": dem["bridge_location"],
                "bridge_party_member": awd["bridge_party_member"],
                "fact_procurement_demand": dem["fact_procurement_demand"],
                "fact_tender_notice": not_out["fact_tender_notice"],
                "fact_award": awd["fact_award"],
                "fact_savings": sav["fact_savings"],
                "fact_selection_round": dur["fact_selection_round"],
                "fact_bidding_competition": cmp["fact_bidding_competition"],
            }

            # Collect affected report months BEFORE publishing Tier 1 so date-shifted keys are covered
            affected_months, include_null_month = _collect_affected_mart_months(
                active_spark,
                catalog=cat,
                core_namespace=core_namespace,
                delta_core=delta_core,
            )

            core_names = list(delta_core)

            # MERGE INTO Tier 1 Gold Core on WAP branch
            for tname in core_names:
                active_spark.sql(
                    f"ALTER TABLE {cat}.{core_namespace}.{tname} CREATE OR REPLACE BRANCH `{core_branch}`"
                )
            try:
                active_spark.conf.set("spark.wap.branch", core_branch)
                for tname, df in delta_core.items():
                    merge_into_table(
                        active_spark,
                        full_name=f"{cat}.{core_namespace}.{tname}",
                        source_df=df,
                        merge_keys=CORE_MERGE_KEYS[tname],
                    )
                active_spark.conf.unset("spark.wap.branch")
                publish_wap_branch(
                    active_spark,
                    catalog=cat,
                    namespace=core_namespace,
                    branch_name=core_branch,
                    table_names=core_names,
                )
            except Exception:
                active_spark.conf.unset("spark.wap.branch")
                abort_wap_branch(
                    active_spark,
                    catalog=cat,
                    namespace=core_namespace,
                    branch_name=core_branch,
                    table_names=core_names,
                )
                raise

            # Free Tier 1 persisted views before Tier 2 Marts to minimize executor memory pressure
            for df in persisted:
                try:
                    df.unpersist()
                except Exception:
                    pass
            persisted.clear()

            # Re-bind core_* TempViews to full updated Gold Core + merge new dims, then refresh Tier 2 Marts
            for tname in core_names:
                active_spark.read.table(f"{cat}.{core_namespace}.{tname}").createOrReplaceTempView(
                    f"core_{tname}"
                )
            # Union existing dynamic/observed public dimensions with any newly observed dimension rows
            # (skip 3 static lookup dims during incremental sync to avoid unnecessary WAP commits)
            for dim_name, key_col in (
                ("dim_date", "date_key"),
                ("dim_currency", "currency_key"),
                ("dim_sector", "sector_key"),
                ("dim_geography", "geography_key"),
                ("dim_procurement_method", "method_key"),
                ("dim_party", "party_key"),
            ):
                existing = active_spark.read.table(f"{cat}.{gold_namespace}.{dim_name}")
                new_dim = active_spark.table(f"core_{dim_name}").select(*existing.columns)
                merged_dim = new_dim.unionByName(
                    existing.join(new_dim.select(key_col), on=key_col, how="left_anti")
                )
                merged_dim.createOrReplaceTempView(f"core_{dim_name}")

            mart_dims = build_public_dimensions(active_spark)
            mart_facts = build_public_facts(active_spark, build_cfg)

            all_marts = {**mart_dims, **mart_facts}
            full_replace_marts = {
                name: df
                for name, df in all_marts.items()
                if MART_SPECS[name].incremental_write == "replace"
            }

            partition_overwrite_marts: dict[str, DataFrame] = {}
            month_cond: Column | None = None
            if affected_months or include_null_month:
                month_cond = _build_affected_months_condition(affected_months, include_null_month)
                for fname in _MONTHLY_PARTITIONED_FACTS:
                    partition_overwrite_marts[fname] = mart_facts[fname].filter(month_cond)

            staged_mart_names = [*full_replace_marts.keys(), *partition_overwrite_marts.keys()]

            try:
                _stage_incremental_marts_wap(
                    active_spark,
                    catalog=cat,
                    namespace=gold_namespace,
                    branch_name=mart_branch,
                    full_replace_dfs=full_replace_marts,
                    partition_overwrite_dfs=partition_overwrite_marts,
                    overwrite_condition=month_cond,
                )
                gate = run_gold_quality_gate(
                    active_spark,
                    catalog=cat,
                    namespace=gold_namespace,
                    branch_name=mart_branch,
                    staged_tables=set(staged_mart_names),
                )
                if not gate.passed:
                    raise ValueError(f"Gold incremental WAP Gate failed: {'; '.join(gate.failures)}")
                publish_wap_branch(
                    active_spark,
                    catalog=cat,
                    namespace=gold_namespace,
                    branch_name=mart_branch,
                    table_names=staged_mart_names,
                )
            except Exception:
                abort_wap_branch(
                    active_spark,
                    catalog=cat,
                    namespace=gold_namespace,
                    branch_name=mart_branch,
                    table_names=staged_mart_names,
                )
                raise

            wall_s = round(time.perf_counter() - t_total, 2)
            eng2 = _create_pg_engine(cfg.app_database_url)
            try:
                wm2 = GoldWatermarkStore(eng2)
                wm2.record_run(
                    run_id=run_id,
                    gold_namespace=gold_namespace,
                    core_namespace=core_namespace,
                    silver_namespace=src_ns,
                    mode="incremental",
                    event_start=event_start,
                    event_end=ev_end,
                    observation_day=obs_day,
                    status="PUBLISHED",
                    silver_snapshots=curr_snaps,
                    table_counts=gate.table_counts,
                    wall_s=wall_s,
                )
            finally:
                eng2.dispose()

            return {
                "run_id": run_id,
                "status": "PUBLISHED",
                "mode": "incremental",
                "affected_keys": affected_count,
                "silver_namespace": src_ns,
                "core_namespace": core_namespace,
                "gold_namespace": gold_namespace,
                "award_amount_sum": str(gate.award_amount_sum),
                "table_counts": gate.table_counts,
                "wall_s": wall_s,
            }
        except Exception as exc:
            wall_s = round(time.perf_counter() - t_total, 2)
            eng_err = _create_pg_engine(cfg.app_database_url)
            try:
                GoldWatermarkStore(eng_err).record_run(
                    run_id=run_id,
                    gold_namespace=gold_namespace,
                    core_namespace=core_namespace,
                    silver_namespace=src_ns,
                    mode="incremental",
                    event_start=event_start,
                    event_end=ev_end,
                    observation_day=obs_day,
                    status="FAILED",
                    silver_snapshots=curr_snaps,
                    wall_s=wall_s,
                    error_message=f"{type(exc).__name__}: {exc}",
                )
            except Exception:
                pass
            finally:
                eng_err.dispose()
            raise
    finally:
        for df in persisted:
            try:
                df.unpersist()
            except Exception:
                pass
        if checkpoint_uri:
            try:
                jvm: Any = getattr(active_spark, "_jvm", None)
                jsc: Any = getattr(active_spark, "_jsc", None)
                if jvm is not None and jsc is not None:
                    hpath = jvm.org.apache.hadoop.fs.Path(checkpoint_uri)
                    hfs = hpath.getFileSystem(jsc.hadoopConfiguration())
                    if hfs.exists(hpath):
                        hfs.delete(hpath, True)
            except Exception as cleanup_exc:
                logger.warning(
                    "Failed to clean up Spark checkpoint dir %s: %s",
                    checkpoint_uri,
                    cleanup_exc,
                )
        if owns_spark:
            active_spark.stop()
        gc.collect()
