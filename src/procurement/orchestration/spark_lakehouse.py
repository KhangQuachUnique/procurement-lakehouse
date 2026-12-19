"""Dagster assets, jobs, and schedules for the Apache Spark 4.0 + Iceberg Silver & Two-Tier Gold Lakehouse."""

import os
from datetime import date, datetime, timedelta
from typing import Any

from dagster import (
    AssetCheckEvaluation,
    AssetCheckResult,
    AssetCheckSpec,
    AssetExecutionContext,
    AssetKey,
    AssetMaterialization,
    AssetObservation,
    AssetsDefinition,
    AssetSpec,
    Config,
    DefaultScheduleStatus,
    In,
    MaterializeResult,
    Nothing,
    OpExecutionContext,
    Output,
    ScheduleDefinition,
    job,
    multi_asset,
    op,
)
from pydantic import Field

# ============================================================================
# ASSET LINEAGE SPECIFICATIONS (21 Silver + 10 Gold Core + 17 Gold Marts = 48)
# ============================================================================

SILVER_RESOURCE_SPECS: tuple[tuple[str, str, tuple[str, ...]], ...] = (
    (
        "project",
        "bronze_project",
        ("silver_project_revision", "silver_project_location"),
    ),
    (
        "khlcnt",
        "bronze_khlcnt",
        (
            "silver_plan_revision",
            "silver_package_revision",
            "silver_package_location",
            "silver_package_lot",
        ),
    ),
    (
        "notice",
        "bronze_notify_contractor",
        (
            "silver_notice_revision",
            "silver_notice_location",
            "silver_notice_lot",
            "silver_notice_reoffer_submission",
        ),
    ),
    (
        "bid_opening",
        "bronze_bid_opening",
        (
            "silver_opening_revision",
            "silver_opening_phase",
            "silver_opening_submission",
            "silver_opening_lot_submission",
        ),
    ),
    (
        "contractor_result",
        "bronze_contractor_result",
        (
            "silver_result_revision",
            "silver_award_lot",
            "silver_award_contractor",
        ),
    ),
    (
        "contract_performance",
        "bronze_contract_performance",
        (
            "silver_contract_revision",
            "silver_contract_performance_revision",
        ),
    ),
)

SILVER_DQ_TABLES: tuple[str, ...] = ("silver_dq_issues", "silver_quarantine")
SILVER_DQ_UPSTREAM_DEPS: tuple[str, ...] = (
    "silver_project_revision",
    "silver_package_revision",
    "silver_notice_revision",
    "silver_opening_revision",
    "silver_result_revision",
    "silver_contract_revision",
)

# Tier 1 Gold Core (10 tables in lake.gold_spark_core) -> accurate Silver lineage
GOLD_CORE_TABLE_DEPS: tuple[tuple[str, tuple[str, ...]], ...] = (
    (
        "dim_package",
        ("silver_package_revision", "silver_plan_revision", "silver_project_revision"),
    ),
    (
        "dim_scope",
        ("silver_package_revision", "silver_notice_revision", "silver_result_revision"),
    ),
    (
        "bridge_location",
        ("silver_package_location", "silver_notice_location", "silver_project_location"),
    ),
    (
        "bridge_party_member",
        ("silver_award_contractor", "silver_opening_submission"),
    ),
    (
        "fact_procurement_demand",
        ("silver_plan_revision", "silver_package_revision", "silver_package_location"),
    ),
    (
        "fact_tender_notice",
        ("silver_notice_revision", "silver_notice_location", "silver_package_revision"),
    ),
    (
        "fact_award",
        (
            "silver_result_revision",
            "silver_award_lot",
            "silver_award_contractor",
            "silver_contract_revision",
            "silver_contract_performance_revision",
        ),
    ),
    (
        "fact_savings",
        ("silver_package_revision", "silver_result_revision", "silver_award_lot"),
    ),
    (
        "fact_selection_round",
        (
            "silver_notice_revision",
            "silver_opening_revision",
            "silver_result_revision",
            "silver_contract_revision",
        ),
    ),
    (
        "fact_bidding_competition",
        ("silver_opening_revision", "silver_opening_submission", "silver_notice_revision"),
    ),
)

# Tier 2 Gold Marts (17 tables in lake.gold_spark) -> clean lineage from Gold Core only
GOLD_MART_TABLE_DEPS: tuple[tuple[str, tuple[str, ...]], ...] = (
    # 9 Dimensions
    ("dim_date", ("gold_core_dim_package",)),
    ("dim_currency", ("gold_core_fact_procurement_demand", "gold_core_fact_award")),
    ("dim_sector", ("gold_core_dim_package",)),
    ("dim_value_band", ("gold_core_dim_package",)),
    ("dim_geography", ("gold_core_bridge_location",)),
    ("dim_party", ("gold_core_bridge_party_member", "gold_core_fact_award")),
    (
        "dim_procurement_method",
        ("gold_core_dim_package", "gold_core_fact_tender_notice"),
    ),
    ("dim_duration_metric", ("gold_core_fact_selection_round",)),
    ("dim_progress_status", ("gold_core_fact_selection_round", "gold_core_fact_award")),
    # 8 Daily Facts
    (
        "fact_demand_daily",
        (
            "gold_core_fact_procurement_demand",
            "gold_core_dim_package",
            "gold_core_bridge_location",
        ),
    ),
    (
        "fact_notice_daily",
        (
            "gold_core_fact_tender_notice",
            "gold_core_dim_package",
            "gold_core_bridge_location",
        ),
    ),
    (
        "fact_award_daily",
        (
            "gold_core_fact_award",
            "gold_core_dim_package",
            "gold_core_bridge_location",
        ),
    ),
    (
        "fact_savings_daily",
        ("gold_core_fact_savings", "gold_core_dim_package"),
    ),
    (
        "fact_duration_daily",
        ("gold_core_fact_selection_round", "gold_core_dim_package"),
    ),
    (
        "fact_supplier_daily",
        ("gold_core_fact_award", "gold_core_bridge_party_member"),
    ),
    (
        "fact_status_daily",
        (
            "gold_core_fact_selection_round",
            "gold_core_fact_award",
            "gold_core_dim_scope",
        ),
    ),
    (
        "fact_bidding_competition_daily",
        ("gold_core_fact_bidding_competition", "gold_core_dim_package"),
    ),
)

GOLD_CORE_ASSET_SPECS: list[AssetSpec] = [
    AssetSpec(
        key=f"gold_core_{table_name}",
        group_name="gold_spark_core",
        deps=list(deps),
        description=f"Tier 1 Gold Core Iceberg table lake.gold_spark_core.{table_name}",
        kinds={"spark", "iceberg"},
        skippable=True,
    )
    for table_name, deps in GOLD_CORE_TABLE_DEPS
]

GOLD_MART_ASSET_SPECS: list[AssetSpec] = [
    AssetSpec(
        key=f"gold_{table_name}",
        group_name="gold_spark",
        deps=list(deps),
        description=f"Tier 2 Public Gold Mart Iceberg table lake.gold_spark.{table_name}",
        kinds={"spark", "iceberg"},
        skippable=True,
    )
    for table_name, deps in GOLD_MART_TABLE_DEPS
]

GOLD_RECONCILIATION_CHECK = AssetCheckSpec(
    name="reconciliation_gate",
    asset="gold_fact_award_daily",
    description="Validates Gold Two-Tier publication and reconciled award amount sum.",
)

SUCCESS_STATUSES = frozenset({"PUBLISHED", "SUCCESS", "NO_OP", "OK"})


# ============================================================================
# LAUNCHPAD CONFIGS (empty string defaults so dates always render in YAML)
# ============================================================================

_DEFAULT_SILVER_NS = os.getenv("SPARK_SILVER_NAMESPACE", "silver_spark")
_DEFAULT_GOLD_CORE_NS = os.getenv("SPARK_GOLD_CORE_NAMESPACE", "gold_spark_core")
_DEFAULT_GOLD_NS = os.getenv("SPARK_GOLD_NAMESPACE", "gold_spark")
_DEFAULT_EVENT_START = (
    os.getenv("GOLD_EVENT_START")
    or os.getenv("DAGSTER_BRONZE_START_DATE")
    or "2022-01-01"
)


class SparkSilverConfig(Config):
    resources: str = "all"
    mode: str = "incremental"  # incremental | daily | backfill
    start_date: str = ""
    end_date: str = ""
    namespace: str = _DEFAULT_SILVER_NS
    k3s: bool = True
    spark_master: str = ""
    driver_memory: str = "3g"
    force: bool = False


class SparkSilverResourceConfig(Config):
    mode: str = "incremental"  # incremental | daily | backfill
    start_date: str = ""
    end_date: str = ""
    namespace: str = _DEFAULT_SILVER_NS
    k3s: bool = True
    spark_master: str = ""
    driver_memory: str = "3g"
    force: bool = False


class SparkSilverDqConfig(Config):
    namespace: str = _DEFAULT_SILVER_NS


class SparkGoldConfig(Config):
    mode: str = "incremental"  # incremental | rebuild
    event_start: str = _DEFAULT_EVENT_START
    event_end: str = ""  # defaults to today (Asia/Ho_Chi_Minh)
    observation_day: str = ""  # defaults to event_end
    silver_namespace: str = _DEFAULT_SILVER_NS
    core_namespace: str = _DEFAULT_GOLD_CORE_NS
    gold_namespace: str = _DEFAULT_GOLD_NS
    k3s: bool = True
    spark_master: str = ""
    driver_memory: str = "4g"


class SparkMaintenanceConfig(Config):
    namespaces: list[str] = Field(
        default_factory=lambda: [_DEFAULT_SILVER_NS, _DEFAULT_GOLD_CORE_NS, _DEFAULT_GOLD_NS]
    )
    retain_last_snapshots: int = 5
    expire_older_than_days: int = 7
    orphan_older_than_days: int = 3
    dry_run_orphans: bool = False
    k3s: bool = True
    spark_master: str = ""
    driver_memory: str = "3g"


class LakehouseE2EConfig(Config):
    target_date: str = ""  # defaults to yesterday (Asia/Ho_Chi_Minh) if blank
    refresh: bool = False
    silver_force: bool = False
    gold_mode: str = "incremental"  # incremental | rebuild
    event_start: str = _DEFAULT_EVENT_START
    silver_namespace: str = _DEFAULT_SILVER_NS
    core_namespace: str = _DEFAULT_GOLD_CORE_NS
    gold_namespace: str = _DEFAULT_GOLD_NS
    k3s: bool = True
    spark_master: str = ""
    driver_memory: str = "4g"


# ============================================================================
# HELPERS
# ============================================================================


def _clean_opt_str(value: str | None) -> str | None:
    if value is None:
        return None
    stripped = value.strip()
    return stripped or None


def _parse_opt_date(value: str | None) -> date | None:
    cleaned = _clean_opt_str(value)
    return date.fromisoformat(cleaned) if cleaned else None


def _require_silver_success(summary: dict[str, Any]) -> None:
    failed = set(summary.get("resources_failed") or [])
    for item in summary.get("results") or []:
        if item.get("status") not in SUCCESS_STATUSES:
            failed.add(item.get("resource", "unknown"))
    if failed or summary.get("status") not in SUCCESS_STATUSES:
        raise RuntimeError(
            f"Spark Silver failed with status={summary.get('status')!r}, resources={sorted(failed)}"
        )


def _extract_silver_resource_metrics(
    summary: dict[str, Any], resource_name: str, *, spark_master: str
) -> dict[str, Any]:
    """Extract per-resource status and summed batch metrics from run_spark_silver_all() output."""
    results_list = summary.get("results") or []
    res_entry = next(
        (item for item in results_list if item.get("resource") == resource_name),
        None,
    )
    if res_entry is None:
        return {
            "status": str(summary.get("status", "UNKNOWN")),
            "mode": str(summary.get("mode", "incremental")),
            "namespace": str(summary.get("namespace", "silver_spark")),
            "raw_input_rows": 0,
            "valid_rows": 0,
            "quarantined_rows": 0,
            "warn_rows": 0,
            "batches_count": 0,
            "wall_s": float(summary.get("wall_s", 0.0)),
            "spark_master": spark_master,
        }

    batches = res_entry.get("batches") or []
    return {
        "status": str(res_entry.get("status", summary.get("status", "UNKNOWN"))),
        "mode": str(res_entry.get("mode", summary.get("mode", "incremental"))),
        "namespace": str(res_entry.get("namespace", summary.get("namespace", "silver_spark"))),
        "raw_input_rows": sum(int(b.get("raw_input_rows", 0) or 0) for b in batches),
        "valid_rows": sum(int(b.get("valid_rows", 0) or 0) for b in batches),
        "quarantined_rows": sum(int(b.get("quarantined_rows", 0) or 0) for b in batches),
        "warn_rows": sum(int(b.get("warn_rows", 0) or 0) for b in batches),
        "batches_count": len(batches),
        "empty_days_preserved": len(res_entry.get("empty_bronze_dates") or []),
        "wall_s": float(res_entry.get("wall_s", 0.0)),
        "spark_master": spark_master,
    }


def _query_silver_dq_receipt_stats(namespace: str) -> dict[str, Any]:
    """Read aggregated DQ/quarantine counts from Postgres silver_spark_meta.receipts (no Spark)."""
    from sqlalchemy import text

    from procurement.silver.runner import _create_pg_engine
    from procurement.spark.config import SparkSilverSettings

    cfg = SparkSilverSettings.from_environment(load_dotenv_file=True, namespace=namespace)
    engine = _create_pg_engine(cfg.app_database_url)
    try:
        with engine.connect() as conn:
            row = conn.execute(
                text(
                    """
                    SELECT
                        COUNT(*) AS total_receipts,
                        COUNT(*) FILTER (WHERE status = 'PUBLISHED') AS published_receipts,
                        COUNT(*) FILTER (WHERE status = 'FAILED') AS failed_receipts,
                        COALESCE(SUM((COALESCE(NULLIF(TRIM(metrics_json), ''), '{}')::jsonb->>'warn_rows')::bigint), 0) AS total_warn_rows,
                        COALESCE(SUM((COALESCE(NULLIF(TRIM(metrics_json), ''), '{}')::jsonb->>'quarantined_rows')::bigint), 0) AS total_quarantined_rows
                    FROM silver_spark_meta.receipts
                    WHERE namespace = :ns
                    """
                ),
                {"ns": namespace},
            ).mappings().one()
            return {
                "namespace": namespace,
                "status": "OK",
                "total_receipts": int(row["total_receipts"] or 0),
                "published_receipts": int(row["published_receipts"] or 0),
                "failed_receipts": int(row["failed_receipts"] or 0),
                "total_warn_rows": int(row["total_warn_rows"] or 0),
                "total_quarantined_rows": int(row["total_quarantined_rows"] or 0),
            }
    finally:
        engine.dispose()


def _gold_table_metadata(
    summary: dict[str, Any],
    table_name: str,
    *,
    mode: str,
    spark_master: str,
) -> dict[str, Any]:
    table_counts = summary.get("table_counts") or {}
    meta: dict[str, Any] = {
        "status": str(summary.get("status", "UNKNOWN")),
        "mode": str(summary.get("mode", mode)),
        "award_amount_sum": str(summary.get("award_amount_sum", "0")),
        "wall_s": float(summary.get("wall_s", 0.0)),
        "run_id": str(summary.get("run_id", "")),
        "spark_master": spark_master,
    }
    if table_name in table_counts:
        meta["row_count"] = int(table_counts[table_name])
    return meta


def _gold_outputs(summary: dict[str, Any], mode: str, spark_master: str):
    for prefix, tables in (("gold_core_", GOLD_CORE_TABLE_DEPS), ("gold_", GOLD_MART_TABLE_DEPS)):
        for name, _ in tables:
            yield AssetKey(prefix + name), _gold_table_metadata(
                summary, name, mode=mode, spark_master=spark_master
            )


# ============================================================================
# SILVER MULTI-ASSETS (6 per-resource + 1 DQ summary = 21 Silver tables)
# ============================================================================


def _build_silver_resource_multi_asset(
    resource_name: str,
    bronze_dep: str,
    silver_tables: tuple[str, ...],
) -> AssetsDefinition:
    specs = [
        AssetSpec(
            key=tbl,
            group_name="silver_spark",
            deps=[bronze_dep],
            description=f"Spark Silver Iceberg table lake.silver_spark.{tbl.removeprefix('silver_')}",
            kinds={"spark", "iceberg"},
            skippable=True,
        )
        for tbl in silver_tables
    ]

    @multi_asset(
        name=f"spark_silver_{resource_name}",
        specs=specs,
        can_subset=False,
    )
    def _silver_resource_asset(
        context: AssetExecutionContext,
        config: SparkSilverResourceConfig,
    ):
        from procurement.silver.runner import run_spark_silver_all
        from procurement.spark.config import SparkSilverSettings

        cfg = SparkSilverSettings.from_environment(
            load_dotenv_file=True,
            namespace=config.namespace,
            k3s=config.k3s,
            spark_master=_clean_opt_str(config.spark_master),
            spark_driver_memory=config.driver_memory,
        )
        summary = run_spark_silver_all(
            resources=[resource_name],
            mode=config.mode,  # type: ignore[arg-type]
            start_date=_parse_opt_date(config.start_date),
            end_date=_parse_opt_date(config.end_date),
            force=config.force,
            settings=cfg,
        )
        metrics = _extract_silver_resource_metrics(
            summary, resource_name, spark_master=cfg.spark_master
        )
        context.log.info(
            "Spark Silver [%s] %s (%s): status=%s batches=%d valid=%d quarantined=%d wall_s=%s",
            resource_name,
            metrics["namespace"],
            metrics["mode"],
            metrics["status"],
            metrics["batches_count"],
            metrics["valid_rows"],
            metrics["quarantined_rows"],
            metrics["wall_s"],
        )
        _require_silver_success(summary)

        for tbl in silver_tables:
            if metrics["status"] == "NO_OP":
                context.log_event(AssetObservation(asset_key=AssetKey(tbl), metadata=metrics))
            else:
                yield MaterializeResult(asset_key=tbl, metadata=metrics)

    return _silver_resource_asset


SILVER_RESOURCE_ASSETS: list[AssetsDefinition] = [
    _build_silver_resource_multi_asset(res_name, bronze_dep, tables)
    for res_name, bronze_dep, tables in SILVER_RESOURCE_SPECS
]


@multi_asset(
    name="spark_silver_dq_summary",
    specs=[
        AssetSpec(
            key=tbl,
            group_name="silver_spark",
            deps=list(SILVER_DQ_UPSTREAM_DEPS),
            description=f"Spark Silver quality/quarantine table lake.silver_spark.{tbl}",
            kinds={"iceberg", "postgres"},
        )
        for tbl in SILVER_DQ_TABLES
    ],
    can_subset=False,
)
def spark_silver_dq_summary(
    context: AssetExecutionContext,
    config: SparkSilverDqConfig,
):
    """Lightweight metadata-only summary of Silver DQ/quarantine receipts from Postgres."""
    stats = _query_silver_dq_receipt_stats(config.namespace)
    context.log.info(
        "Spark Silver DQ summary (%s): receipts=%d published=%d failed=%d warn=%d quarantined=%d",
        stats["namespace"],
        stats["total_receipts"],
        stats["published_receipts"],
        stats["failed_receipts"],
        stats["total_warn_rows"],
        stats["total_quarantined_rows"],
    )
    for tbl in SILVER_DQ_TABLES:
        yield MaterializeResult(asset_key=tbl, metadata=stats)


# ============================================================================
# GOLD TWO-TIER MULTI-ASSET (10 Gold Core + 17 Gold Marts = 27 tables)
# ============================================================================


@multi_asset(
    name="spark_gold_two_tier",
    specs=[*GOLD_CORE_ASSET_SPECS, *GOLD_MART_ASSET_SPECS],
    check_specs=[GOLD_RECONCILIATION_CHECK],
    can_subset=False,
)
def spark_gold_two_tier(
    context: AssetExecutionContext,
    config: SparkGoldConfig,
):
    """Run Two-Tier Spark Gold (10 Core + 17 Marts) and emit reconciliation gate check."""
    from procurement.common.dates import VIETNAM_TZ
    from procurement.gold.runner import run_spark_gold_incremental, run_spark_gold_rebuild
    from procurement.spark.config import SparkSilverSettings

    cfg = SparkSilverSettings.from_environment(
        load_dotenv_file=True,
        namespace=config.silver_namespace,
        k3s=config.k3s,
        spark_master=_clean_opt_str(config.spark_master),
        spark_driver_memory=config.driver_memory,
    )
    ev_start = date.fromisoformat(config.event_start)
    ev_end = _parse_opt_date(config.event_end) or datetime.now(VIETNAM_TZ).date()
    obs_day = _parse_opt_date(config.observation_day) or ev_end

    if config.mode == "rebuild":
        summary = run_spark_gold_rebuild(
            event_start=ev_start,
            event_end=ev_end,
            observation_day=obs_day,
            silver_namespace=config.silver_namespace,
            gold_namespace=config.gold_namespace,
            core_namespace=config.core_namespace,
            persist_core=True,
            settings=cfg,
        )
    else:
        summary = run_spark_gold_incremental(
            event_start=ev_start,
            event_end=ev_end,
            observation_day=obs_day,
            silver_namespace=config.silver_namespace,
            gold_namespace=config.gold_namespace,
            core_namespace=config.core_namespace,
            settings=cfg,
        )

    status = str(summary.get("status", "UNKNOWN"))
    passed = status in SUCCESS_STATUSES
    context.log.info(
        "Spark Gold %s <- %s (%s): status=%s award_sum=%s wall_s=%s",
        summary.get("gold_namespace", config.gold_namespace),
        summary.get("silver_namespace", config.silver_namespace),
        config.mode,
        status,
        summary.get("award_amount_sum", "0"),
        summary.get("wall_s", 0.0),
    )

    if passed:
        for key, meta in _gold_outputs(summary, config.mode, cfg.spark_master):
            if status == "NO_OP":
                context.log_event(AssetObservation(asset_key=key, metadata=meta))
            else:
                yield MaterializeResult(asset_key=key, metadata=meta)

    yield AssetCheckResult(
        check_name="reconciliation_gate",
        asset_key="gold_fact_award_daily",
        passed=passed,
        metadata={
            "status": status,
            "mode": str(summary.get("mode", config.mode)),
            "award_amount_sum": str(summary.get("award_amount_sum", "0")),
            "run_id": str(summary.get("run_id", "")),
            "wall_s": float(summary.get("wall_s", 0.0)),
        },
    )

    if not passed:
        raise RuntimeError(f"Spark Gold failed with status={status!r}")


SPARK_LAKEHOUSE_ASSETS: list[AssetsDefinition] = [
    *SILVER_RESOURCE_ASSETS,
    spark_silver_dq_summary,
    spark_gold_two_tier,
]


# ============================================================================
# OPS & JOBS (legacy daily jobs + new lakehouse_incremental_e2e_job)
# ============================================================================


@op(name="spark_silver_run")
def spark_silver_op(context: OpExecutionContext, config: SparkSilverConfig) -> Output[dict[str, Any]]:
    """Run Spark Silver incremental (or backfill) across all 6 procurement resources."""
    from procurement.silver.runner import run_spark_silver_all
    from procurement.spark.config import SparkSilverSettings

    cfg = SparkSilverSettings.from_environment(
        load_dotenv_file=True,
        namespace=config.namespace,
        k3s=config.k3s,
        spark_master=_clean_opt_str(config.spark_master),
        spark_driver_memory=config.driver_memory,
    )
    resources = (
        None
        if config.resources.strip().lower() == "all"
        else [r.strip() for r in config.resources.split(",") if r.strip()]
    )
    summary = run_spark_silver_all(
        resources=resources,
        mode=config.mode,  # type: ignore[arg-type]
        start_date=_parse_opt_date(config.start_date),
        end_date=_parse_opt_date(config.end_date),
        force=config.force,
        settings=cfg,
    )
    context.log.info(
        "Spark Silver %s (%s): status=%s wall_s=%s",
        summary["namespace"],
        summary["mode"],
        summary["status"],
        summary["wall_s"],
    )
    _require_silver_success(summary)
    return Output(
        summary,
        metadata={
            "namespace": summary["namespace"],
            "mode": summary["mode"],
            "status": summary["status"],
            "wall_s": summary["wall_s"],
            "spark_master": cfg.spark_master,
        },
    )


@op(name="spark_gold_run", ins={"upstream": In(Nothing)})
def spark_gold_op(context: OpExecutionContext, config: SparkGoldConfig) -> Output[dict[str, Any]]:
    """Run Two-Tier Spark Gold incremental (start-snapshot-id + MERGE INTO) or full rebuild."""
    from procurement.common.dates import VIETNAM_TZ
    from procurement.gold.runner import run_spark_gold_incremental, run_spark_gold_rebuild
    from procurement.spark.config import SparkSilverSettings

    cfg = SparkSilverSettings.from_environment(
        load_dotenv_file=True,
        namespace=config.silver_namespace,
        k3s=config.k3s,
        spark_master=_clean_opt_str(config.spark_master),
        spark_driver_memory=config.driver_memory,
    )
    ev_start = date.fromisoformat(config.event_start)
    ev_end = _parse_opt_date(config.event_end) or datetime.now(VIETNAM_TZ).date()
    obs_day = _parse_opt_date(config.observation_day) or ev_end

    if config.mode == "rebuild":
        summary = run_spark_gold_rebuild(
            event_start=ev_start,
            event_end=ev_end,
            observation_day=obs_day,
            silver_namespace=config.silver_namespace,
            gold_namespace=config.gold_namespace,
            core_namespace=config.core_namespace,
            persist_core=True,
            settings=cfg,
        )
    else:
        summary = run_spark_gold_incremental(
            event_start=ev_start,
            event_end=ev_end,
            observation_day=obs_day,
            silver_namespace=config.silver_namespace,
            gold_namespace=config.gold_namespace,
            core_namespace=config.core_namespace,
            settings=cfg,
        )

    if summary.get("status") not in SUCCESS_STATUSES:
        raise RuntimeError(f"Spark Gold failed with status={summary.get('status')!r}")

    context.log.info(
        "Spark Gold %s <- %s (%s): status=%s wall_s=%s",
        summary["gold_namespace"],
        summary["silver_namespace"],
        config.mode,
        summary["status"],
        summary["wall_s"],
    )
    return Output(
        summary,
        metadata={
            "gold_namespace": summary["gold_namespace"],
            "silver_namespace": summary["silver_namespace"],
            "status": summary["status"],
            "award_amount_sum": str(summary.get("award_amount_sum", "0")),
            "wall_s": summary["wall_s"],
            "spark_master": cfg.spark_master,
        },
    )


@op(name="spark_iceberg_maintenance")
def spark_maintenance_op(
    context: OpExecutionContext, config: SparkMaintenanceConfig
) -> Output[dict[str, Any]]:
    """Run Iceberg compaction, manifest rewrite, snapshot expiration, and orphan cleanup."""
    from procurement.spark.config import SparkSilverSettings
    from procurement.spark.maintenance import MaintenanceOptions, run_iceberg_maintenance
    from procurement.spark.spark_session import build_spark_session

    cfg = SparkSilverSettings.from_environment(
        load_dotenv_file=True,
        k3s=config.k3s,
        spark_master=_clean_opt_str(config.spark_master),
        spark_driver_memory=config.driver_memory,
    )
    opts = MaintenanceOptions(
        retain_last_snapshots=config.retain_last_snapshots,
        expire_older_than_days=config.expire_older_than_days,
        orphan_older_than_days=config.orphan_older_than_days,
        dry_run_orphans=config.dry_run_orphans,
    )

    spark = build_spark_session(cfg)
    results: dict[str, Any] = {}
    failed: list[str] = []
    try:
        for ns in config.namespaces:
            res = run_iceberg_maintenance(
                namespace=ns,
                options=opts,
                settings=cfg,
                spark=spark,
            )
            results[ns] = res
            if res["status"] != "OK":
                failed.append(ns)
            context.log.info(
                "Maintenance %s: status=%s tables=%d wall_s=%s",
                ns,
                res["status"],
                res["tables_total"],
                res["wall_s"],
            )
    finally:
        spark.stop()

    if failed:
        raise RuntimeError(f"Iceberg maintenance failed for namespaces: {failed}")
    return Output(
        {"status": "OK", "namespaces": results},
        metadata={"namespaces": ", ".join(config.namespaces), "spark_master": cfg.spark_master},
    )


# --- End-to-End Incremental Job Ops (Bronze -> Silver -> Gold) ---


@op(name="e2e_bronze_ingest")
def e2e_bronze_ingest_op(
    context: OpExecutionContext,
    config: LakehouseE2EConfig,
) -> dict[str, Any]:
    """Ingest all 6 Bronze resources for target_date (defaults to yesterday VN)."""
    from procurement import bootstrap
    from procurement.common.catalog import RESOURCE_CATALOG
    from procurement.common.dates import VIETNAM_TZ, today_vn, validate_closed_range
    from procurement.ingestion.contracts import MaterializeDayRequest

    target_d = _parse_opt_date(config.target_date) or (
        datetime.now(VIETNAM_TZ).date() - timedelta(days=1)
    )
    validate_closed_range(target_d, target_d, today=today_vn())
    target_iso = target_d.isoformat()

    service, _ = bootstrap.bootstrap_services()
    run_id = getattr(getattr(context, "run", None), "run_id", None) or getattr(
        context, "run_id", None
    )

    failed_resources: list[str] = []
    bronze_statuses: dict[str, str] = {}
    for definition in RESOURCE_CATALOG:
        res_name = definition.identity.resource
        req = MaterializeDayRequest(
            source_date=target_d,
            resource=res_name,
            refresh=config.refresh,
            dagster_run_id=run_id,
        )
        result = service.materialize_day(req)
        bronze_statuses[res_name] = result.status
        context.log.info(
            "E2E Bronze [%s] %s: status=%s reused=%s records=%s files=%s",
            res_name,
            target_iso,
            result.status,
            result.reused,
            result.record_count,
            result.file_count,
        )
        if result.status != "success":
            failed_resources.append(res_name)
            continue

        context.log_event(
            AssetMaterialization(
                asset_key=AssetKey(f"bronze_{res_name}"),
                partition=target_iso,
                metadata={
                    "resource": result.resource,
                    "source_date": target_iso,
                    "status": result.status,
                    "reused": result.reused,
                    "commit_id": str(result.commit_id) if result.commit_id else "",
                    "record_count": result.record_count,
                    "file_count": result.file_count,
                },
            )
        )

    if failed_resources:
        raise RuntimeError(
            f"E2E Bronze ingestion failed for {target_iso}: {failed_resources}"
        )

    return {
        "target_date": target_iso,
        "silver_force": config.silver_force,
        "gold_mode": config.gold_mode,
        "event_start": config.event_start,
        "silver_namespace": config.silver_namespace,
        "core_namespace": config.core_namespace,
        "gold_namespace": config.gold_namespace,
        "k3s": config.k3s,
        "spark_master": config.spark_master,
        "driver_memory": config.driver_memory,
        "bronze_statuses": bronze_statuses,
    }


@op(name="e2e_silver_sync")
def e2e_silver_sync_op(
    context: OpExecutionContext,
    e2e_ctx: dict[str, Any],
) -> dict[str, Any]:
    """Run Spark Silver incremental sync across all 6 resources in ONE Spark session."""
    from procurement.silver.runner import run_spark_silver_all
    from procurement.spark.config import SparkSilverSettings

    target_d = date.fromisoformat(e2e_ctx["target_date"])
    silver_force = bool(e2e_ctx.get("silver_force", False))
    cfg = SparkSilverSettings.from_environment(
        load_dotenv_file=True,
        namespace=e2e_ctx["silver_namespace"],
        k3s=e2e_ctx["k3s"],
        spark_master=_clean_opt_str(e2e_ctx.get("spark_master")),
        spark_driver_memory=e2e_ctx["driver_memory"],
    )
    summary = run_spark_silver_all(
        resources=None,
        mode="incremental",
        start_date=target_d if silver_force else None,
        end_date=target_d,
        force=silver_force,
        settings=cfg,
    )
    context.log.info(
        "E2E Silver %s (%s): status=%s wall_s=%s",
        summary["namespace"],
        e2e_ctx["target_date"],
        summary["status"],
        summary["wall_s"],
    )
    _require_silver_success(summary)
    total_warn = 0
    total_quarantined = 0
    for res_name, _bronze_dep, silver_tables in SILVER_RESOURCE_SPECS:
        metrics = _extract_silver_resource_metrics(
            summary, res_name, spark_master=cfg.spark_master
        )
        total_warn += metrics["warn_rows"]
        total_quarantined += metrics["quarantined_rows"]
        event = AssetObservation if metrics["status"] == "NO_OP" else AssetMaterialization
        for tbl in silver_tables:
            context.log_event(event(asset_key=AssetKey(tbl), metadata=metrics))

    dq_meta = {
        "namespace": summary["namespace"],
        "status": summary["status"],
        "warn_rows": total_warn,
        "quarantined_rows": total_quarantined,
        "wall_s": float(summary.get("wall_s", 0.0)),
        "spark_master": cfg.spark_master,
    }
    event = AssetObservation if summary["status"] == "NO_OP" else AssetMaterialization
    for dq_tbl in SILVER_DQ_TABLES:
        context.log_event(event(asset_key=AssetKey(dq_tbl), metadata=dq_meta))

    return {**e2e_ctx, "silver_status": summary["status"], "silver_wall_s": summary["wall_s"]}


@op(name="e2e_gold_sync")
def e2e_gold_sync_op(
    context: OpExecutionContext,
    e2e_ctx: dict[str, Any],
) -> dict[str, Any]:
    """Run Two-Tier Spark Gold incremental (or rebuild) and emit AssetMaterializations + gate check."""
    from procurement.gold.runner import run_spark_gold_incremental, run_spark_gold_rebuild
    from procurement.spark.config import SparkSilverSettings

    target_d = date.fromisoformat(e2e_ctx["target_date"])
    ev_start = date.fromisoformat(_clean_opt_str(e2e_ctx.get("event_start")) or _DEFAULT_EVENT_START)
    gold_mode = e2e_ctx.get("gold_mode", "incremental")
    cfg = SparkSilverSettings.from_environment(
        load_dotenv_file=True,
        namespace=e2e_ctx["silver_namespace"],
        k3s=e2e_ctx["k3s"],
        spark_master=_clean_opt_str(e2e_ctx.get("spark_master")),
        spark_driver_memory=e2e_ctx["driver_memory"],
    )

    if gold_mode == "rebuild":
        summary = run_spark_gold_rebuild(
            event_start=ev_start,
            event_end=target_d,
            observation_day=target_d,
            silver_namespace=e2e_ctx["silver_namespace"],
            gold_namespace=e2e_ctx["gold_namespace"],
            core_namespace=e2e_ctx["core_namespace"],
            persist_core=True,
            settings=cfg,
        )
    else:
        summary = run_spark_gold_incremental(
            event_start=ev_start,
            event_end=target_d,
            observation_day=target_d,
            silver_namespace=e2e_ctx["silver_namespace"],
            gold_namespace=e2e_ctx["gold_namespace"],
            core_namespace=e2e_ctx["core_namespace"],
            settings=cfg,
        )

    status = str(summary.get("status", "UNKNOWN"))
    passed = status in SUCCESS_STATUSES
    context.log.info(
        "E2E Gold %s <- %s (%s): status=%s award_sum=%s wall_s=%s",
        summary.get("gold_namespace", e2e_ctx["gold_namespace"]),
        summary.get("silver_namespace", e2e_ctx["silver_namespace"]),
        gold_mode,
        status,
        summary.get("award_amount_sum", "0"),
        summary.get("wall_s", 0.0),
    )

    if not passed:
        raise RuntimeError(f"E2E Gold failed with status={status!r}")

    event = AssetObservation if status == "NO_OP" else AssetMaterialization
    for key, meta in _gold_outputs(summary, gold_mode, cfg.spark_master):
        context.log_event(event(asset_key=key, metadata=meta))

    context.log_event(
        AssetCheckEvaluation(  # type: ignore[arg-type]
            asset_key=AssetKey("gold_fact_award_daily"),
            check_name="reconciliation_gate",
            passed=passed,
            metadata={
                "status": status,
                "mode": str(summary.get("mode", gold_mode)),
                "award_amount_sum": str(summary.get("award_amount_sum", "0")),
                "run_id": str(summary.get("run_id", "")),
                "wall_s": float(summary.get("wall_s", 0.0)),
            },
        )
    )

    return summary


@job(
    name="lakehouse_transform_job",
    description="Chained Spark Silver incremental -> Two-Tier Spark Gold incremental (or rebuild).",
    tags={"dagster/max_retries": "0"},
)
def lakehouse_transform_job():
    spark_gold_op(upstream=spark_silver_op())


@job(
    name="lakehouse_daily_e2e_job",
    description="End-to-end daily incremental Bronze -> Silver (single Spark session) -> Two-Tier Gold.",
    tags={"dagster/max_retries": "0"},
)
def lakehouse_daily_e2e_job():
    e2e_gold_sync_op(e2e_silver_sync_op(e2e_bronze_ingest_op()))


@job(
    name="lakehouse_maintenance_job",
    description="Weekly Iceberg maintenance (compaction, manifests, expire snapshots, orphan cleanup).",
    tags={"dagster/max_retries": "0"},
)
def lakehouse_maintenance_job():
    spark_maintenance_op()


spark_lakehouse_daily_schedule = ScheduleDefinition(
    name="spark_lakehouse_daily_schedule",
    job=lakehouse_transform_job,
    cron_schedule="30 8 * * *",
    execution_timezone="Asia/Ho_Chi_Minh",
    default_status=DefaultScheduleStatus.STOPPED,
)

spark_iceberg_maintenance_weekly_schedule = ScheduleDefinition(
    name="spark_iceberg_maintenance_weekly_schedule",
    job=lakehouse_maintenance_job,
    cron_schedule="0 3 * * 0",
    execution_timezone="Asia/Ho_Chi_Minh",
    default_status=DefaultScheduleStatus.STOPPED,
)

SPARK_LAKEHOUSE_JOBS = [
    lakehouse_daily_e2e_job,
    lakehouse_transform_job,
    lakehouse_maintenance_job,
]

SPARK_LAKEHOUSE_SCHEDULES = [
    spark_lakehouse_daily_schedule,
    spark_iceberg_maintenance_weekly_schedule,
]
