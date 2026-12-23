"""Unified Spark Silver runner for both Daily Incremental and Quarterly Backfill."""

from __future__ import annotations

import argparse
import gc
import json
import time
from dataclasses import dataclass
from datetime import date
from typing import Any, Literal

from pyspark.sql import DataFrame, SparkSession
from sqlalchemy import create_engine
from sqlalchemy.engine import Engine, make_url

from procurement.common.dates import today_vn
from procurement.silver.bronze_reader import (
    BronzeInputError,
    read_checked_bronze,
    validate_manifests,
)
from procurement.silver.common.reuse import reuse_scope
from procurement.silver.control import (
    PlannedBatch,
    ReceiptStore,
    SilverReceipt,
    plan_batches,
    resolve_bronze_date_bounds,
    resolve_bronze_manifests,
)
from procurement.silver.control.receipts import SKIPPED_EMPTY
from procurement.silver.quality import (
    SHARED_DQ_TABLE,
    SHARED_QUARANTINE_TABLE,
    evaluate_inline_rules,
    run_post_load_gate,
)
from procurement.silver.resources import SPARK_RESOURCES, get_spark_resource
from procurement.silver.resources.registry import CONTRACTOR_RESULT_V2_SHADOW
from procurement.spark.cli_common import (
    add_spark_runtime_args,
    render_runner_summary,
    settings_from_cli_args,
)
from procurement.spark.config import SparkSilverSettings
from procurement.spark.iceberg_writer import (
    abort_wap_branch,
    publish_wap_branch,
    stage_to_wap_branch,
)
from procurement.spark.spark_session import build_spark_session
from procurement.spark.table_contract import prepare_tables


@dataclass(frozen=True)
class BatchRunSummary:
    batch_id: str
    label: str
    status: str
    days_count: int
    raw_input_rows: int
    valid_rows: int
    quarantined_rows: int
    warn_rows: int
    wall_s: float
    snapshots: dict[str, int]
    error: str | None = None


@reuse_scope()
def _run_one_batch(
    spark: SparkSession,
    *,
    settings: SparkSilverSettings,
    receipts: ReceiptStore,
    batch: PlannedBatch,
    prior_receipts: dict[date, SilverReceipt] | None = None,
) -> BatchRunSummary:
    spec = get_spark_resource(batch.resource)
    if (
        batch.resource == CONTRACTOR_RESULT_V2_SHADOW.name
        and batch.transform_version == CONTRACTOR_RESULT_V2_SHADOW.transform_version
        and (settings.iceberg_namespace.startswith("shadow_") or settings.iceberg_namespace == "vneps")
        and settings.iceberg_catalog_name == "silver"
    ):
        spec = CONTRACTOR_RESULT_V2_SHADOW
    if batch.transform_version != spec.transform_version:
        raise ValueError("Silver batch transform version does not match the resource")
    branch_name = f"wap_{batch.batch_id}"
    t0 = time.perf_counter()

    days = batch.days
    bronze_by_table: dict[str, DataFrame] = {}
    staged_tables: list[str] = []
    try:
        inventory = validate_manifests(days, spec.bronze_tables)
        if any(inventory.values()):
            bronze_by_table = read_checked_bronze(spark, inventory)

        empty_receipts = []
        for day in days:
            if day.expected_records:
                continue
            previous = (prior_receipts or {}).get(day.source_date)
            metrics: dict[str, Any] = {"raw_input_rows": 0, "data_preserved": True}
            if previous and previous.status == "PUBLISHED" and previous.snapshot_map:
                metrics["previous_publication"] = {
                    "commit_id": previous.input_commit_id,
                    "snapshot_map": previous.snapshot_map,
                }
            elif previous and "previous_publication" in previous.metrics:
                metrics["previous_publication"] = previous.metrics["previous_publication"]
            empty_receipts.append(
                SilverReceipt(
                    resource=batch.resource,
                    source_date=day.source_date,
                    namespace=settings.iceberg_namespace,
                    input_commit_id=day.commit_id,
                    transform_version=spec.transform_version,
                    batch_id=batch.batch_id,
                    status=SKIPPED_EMPTY,
                    snapshot_map={},
                    metrics=metrics,
                )
            )
        receipts.upsert_many(empty_receipts)
        days = tuple(d for d in days if d.expected_records)
        if not days:
            return BatchRunSummary(
                batch_id=batch.batch_id,
                label=batch.label,
                status="NO_OP",
                days_count=0,
                raw_input_rows=0,
                valid_rows=0,
                quarantined_rows=0,
                warn_rows=0,
                wall_s=round(time.perf_counter() - t0, 2),
                snapshots={},
            )
        target_dates = [d.source_date for d in days]
        receipts.upsert_many(
            [
                SilverReceipt(
                    resource=batch.resource,
                    source_date=d.source_date,
                    namespace=settings.iceberg_namespace,
                    input_commit_id=d.commit_id,
                    transform_version=spec.transform_version,
                    batch_id=batch.batch_id,
                    status="RUNNING",
                    snapshot_map={},
                    metrics={},
                )
                for d in days
            ]
        )
        output = spec.transform_fn(
            {table: frame.drop("_bronze_file") for table, frame in bronze_by_table.items()}
        )

        # Validate source and transform counts before staging changes.
        day_metric_rows = output.per_day_metrics.collect()
        per_day_metrics: dict[date, dict[str, Any]] = {}
        totals: dict[str, int] = {
            "raw_input_rows": 0,
            "valid_rows": 0,
            "quarantined_rows": 0,
            "warn_rows": 0,
            "invalid_money_rows": 0,
            "unknown_currency_rows": 0,
            "invalid_date_order_rows": 0,
        }
        for row in day_metric_rows:
            d_dict = row.asDict(recursive=True)
            src_d = d_dict.pop("source_date")
            if src_d in per_day_metrics:
                raise BronzeInputError(f"Duplicate Silver day metrics for {src_d}")
            per_day_metrics[src_d] = {k: int(v or 0) for k, v in d_dict.items()}
            for k, v in per_day_metrics[src_d].items():
                totals[k] = totals.get(k, 0) + v

        expected = {d.source_date: d.expected_records for d in days}
        if set(per_day_metrics) != set(expected):
            raise BronzeInputError("Silver transform did not account for the pinned source dates")
        for day, count in expected.items():
            metrics = per_day_metrics[day]
            valid, quarantine = metrics["valid_rows"], metrics["quarantined_rows"]
            kept_valid = metrics["retained_valid_rows"]
            kept_quarantine = metrics["retained_quarantine_rows"]
            if (
                count != metrics["raw_input_rows"]
                or count != valid + quarantine
                or not 0 <= kept_valid <= valid
                or not 0 <= kept_quarantine <= quarantine
            ):
                raise BronzeInputError(f"Silver transform does not reconcile with Bronze on {day}")
            if kept_valid == 0:
                raise BronzeInputError(f"Silver replacement would leave no valid revisions on {day}")
            metrics["deduplicated_valid_rows"] = valid - kept_valid
            metrics["deduplicated_quarantine_rows"] = quarantine - kept_quarantine

        staged_tables = list(output.tables)
        stage_to_wap_branch(
            spark,
            catalog=settings.iceberg_catalog_name,
            namespace=settings.iceberg_namespace,
            branch_name=branch_name,
            tables_df=output.tables,
            target_dates=target_dates,
            resource=batch.resource,
            resource_scoped_tables={SHARED_DQ_TABLE, SHARED_QUARANTINE_TABLE},
        )

        # 3. Evaluate inline rules + Post-load SQL Quality Gate on the WAP branch
        inline_ok, inline_evals = evaluate_inline_rules(spec.quality_rules, totals)
        gate_ok, gate_checks = run_post_load_gate(
            spark,
            catalog=settings.iceberg_catalog_name,
            namespace=settings.iceberg_namespace,
            resource=batch.resource,
            primary_tables=spec.primary_tables,
            quarantine_table=spec.quarantine_table,
            branch_name=branch_name,
            target_dates=target_dates,
            expected_valid={
                d: metrics["retained_valid_rows"] for d, metrics in per_day_metrics.items()
            },
            expected_quarantine={
                d: metrics["retained_quarantine_rows"] for d, metrics in per_day_metrics.items()
            },
        )

        if not (inline_ok and gate_ok):
            failed_details = [
                f"inline:{e.rule.name}(count={e.observed_count},rate={e.observed_rate})"
                for e in inline_evals
                if not e.passed and e.rule.severity == "block"
            ] + [f"gate:{c.check_name}({c.detail})" for c in gate_checks if not c.passed]
            err_msg = "Quality gate failed: " + "; ".join(failed_details)
            abort_wap_branch(
                spark,
                catalog=settings.iceberg_catalog_name,
                namespace=settings.iceberg_namespace,
                branch_name=branch_name,
                table_names=list(output.tables.keys()),
            )
            receipts.upsert_many(
                [
                    SilverReceipt(
                        resource=batch.resource,
                        source_date=d.source_date,
                        namespace=settings.iceberg_namespace,
                        input_commit_id=d.commit_id,
                        transform_version=spec.transform_version,
                        batch_id=batch.batch_id,
                        status="FAILED",
                        snapshot_map={},
                        metrics=per_day_metrics.get(d.source_date, {"raw_input_rows": 0}),
                        error_message=err_msg,
                    )
                    for d in days
                ]
            )
            return BatchRunSummary(
                batch_id=batch.batch_id,
                label=batch.label,
                status="FAILED",
                days_count=len(days),
                raw_input_rows=totals["raw_input_rows"],
                valid_rows=totals["valid_rows"],
                quarantined_rows=totals["quarantined_rows"],
                warn_rows=totals["warn_rows"],
                wall_s=round(time.perf_counter() - t0, 2),
                snapshots={},
                error=err_msg,
            )

        # 4. Publish each verified WAP table to main, then record the batch's per-day receipts.
        snapshots = publish_wap_branch(
            spark,
            catalog=settings.iceberg_catalog_name,
            namespace=settings.iceberg_namespace,
            branch_name=branch_name,
            table_names=list(output.tables.keys()),
        )
        receipts.upsert_many(
            [
                SilverReceipt(
                    resource=batch.resource,
                    source_date=d.source_date,
                    namespace=settings.iceberg_namespace,
                    input_commit_id=d.commit_id,
                    transform_version=spec.transform_version,
                    batch_id=batch.batch_id,
                    status="PUBLISHED",
                    snapshot_map=snapshots,
                    metrics=per_day_metrics.get(d.source_date, {"raw_input_rows": 0}),
                )
                for d in days
            ]
        )
        return BatchRunSummary(
            batch_id=batch.batch_id,
            label=batch.label,
            status="PUBLISHED",
            days_count=len(days),
            raw_input_rows=totals["raw_input_rows"],
            valid_rows=totals["valid_rows"],
            quarantined_rows=totals["quarantined_rows"],
            warn_rows=totals["warn_rows"],
            wall_s=round(time.perf_counter() - t0, 2),
            snapshots=snapshots,
        )
    except Exception as exc:
        if staged_tables:
            try:
                abort_wap_branch(
                    spark,
                    catalog=settings.iceberg_catalog_name,
                    namespace=settings.iceberg_namespace,
                    branch_name=branch_name,
                    table_names=staged_tables,
                )
            except Exception:
                pass
        receipts.upsert_many(
            [
                SilverReceipt(
                    resource=batch.resource,
                    source_date=d.source_date,
                    namespace=settings.iceberg_namespace,
                    input_commit_id=d.commit_id,
                    transform_version=spec.transform_version,
                    batch_id=batch.batch_id,
                    status="FAILED",
                    snapshot_map={},
                    metrics={},
                    error_message=str(exc),
                )
                for d in days
            ]
        )
        raise
    finally:
        for df in bronze_by_table.values():
            try:
                df.unpersist()
            except Exception:
                pass


def _create_pg_engine(db_url: str) -> Engine:
    """Create SQLAlchemy PostgreSQL engine using whichever driver (psycopg v3 or psycopg2) is installed."""
    url = make_url(db_url)
    if url.drivername in {"postgresql", "postgresql+psycopg", "postgresql+psycopg2"}:
        try:
            import psycopg  # noqa: F401  # pyright: ignore[reportMissingImports]

            url = url.set(drivername="postgresql+psycopg")
        except ImportError:
            url = url.set(drivername="postgresql+psycopg2")
    return create_engine(
        url,
        pool_pre_ping=True,
        pool_size=5,
        max_overflow=5,
        hide_parameters=True,
        connect_args={"connect_timeout": 10},
    )


def run_spark_silver(
    resource: str,
    start_date: date,
    end_date: date,
    *,
    mode: Literal["daily", "backfill"] = "backfill",
    force: bool = False,
    settings: SparkSilverSettings | None = None,
    spark: SparkSession | None = None,
) -> dict[str, Any]:
    """Run Silver Spark pipeline for a resource over [start_date, end_date].

    Reuses a single SparkSession across all planned batches (quarters in backfill, days in daily).
    """
    cfg = settings or SparkSilverSettings.from_environment(load_dotenv_file=True)
    spec = get_spark_resource(resource)
    engine = _create_pg_engine(cfg.app_database_url)
    owns_spark = spark is None
    t_total = time.perf_counter()

    try:
        receipt_store = ReceiptStore(engine)
        receipt_store.ensure_schema()

        manifests = resolve_bronze_manifests(
            engine,
            spec.bronze_resource,
            start_date,
            end_date,
        )
        published = receipt_store.list_processed(
            cfg.iceberg_namespace,
            spec.name,
            start_date,
            end_date,
        )
        batches, missing_dates = plan_batches(
            resource=spec.name,
            transform_version=spec.transform_version,
            manifests=manifests,
            published_receipts=published,
            start_date=start_date,
            end_date=end_date,
            mode=mode,
            force=force,
        )

        if not batches:
            return {
                "resource": spec.name,
                "namespace": cfg.iceberg_namespace,
                "mode": mode,
                "batches": [],
                "missing_bronze_dates": [d.isoformat() for d in missing_dates],
                "empty_bronze_dates": [
                    d.isoformat() for d, manifest in manifests.items() if manifest.is_empty
                ],
                "wall_s": round(time.perf_counter() - t_total, 2),
                "status": "NO_OP",
            }

        active_spark = spark or build_spark_session(cfg)
        try:
            if any(not day.is_empty for batch in batches for day in batch.days):
                prepare_tables(
                    active_spark,
                    catalog=cfg.iceberg_catalog_name,
                    namespace=cfg.iceberg_namespace,
                    specs=spec.table_specs,
                )
            summaries: list[BatchRunSummary] = []
            for batch in batches:
                summary = _run_one_batch(
                    active_spark,
                    settings=cfg,
                    receipts=receipt_store,
                    batch=batch,
                    prior_receipts=published,
                )
                summaries.append(summary)
        finally:
            if owns_spark:
                active_spark.stop()

        if any(s.status == "FAILED" for s in summaries):
            overall = "FAILED"
        else:
            overall = "PUBLISHED" if any(s.status == "PUBLISHED" for s in summaries) else "NO_OP"
        return {
            "resource": spec.name,
            "namespace": cfg.iceberg_namespace,
            "mode": mode,
            "status": overall,
            "batches": [s.__dict__ for s in summaries],
            "missing_bronze_dates": [d.isoformat() for d in missing_dates],
            "empty_bronze_dates": [
                d.isoformat() for d, manifest in manifests.items() if manifest.is_empty
            ],
            "wall_s": round(time.perf_counter() - t_total, 2),
        }
    finally:
        engine.dispose()


def run_spark_silver_incremental(
    resource: str,
    *,
    since_date: date | None = None,
    until_date: date | None = None,
    batch_mode: Literal["daily", "backfill"] | None = None,
    force: bool = False,
    settings: SparkSilverSettings | None = None,
    spark: SparkSession | None = None,
) -> dict[str, Any]:
    """Auto-discover committed Bronze date bounds and process any unpublished or updated days.

    Returns ``status='NO_OP'`` immediately without starting Spark if all committed Bronze
    days already have matching PUBLISHED receipts.
    """
    cfg = settings or SparkSilverSettings.from_environment(load_dotenv_file=True)
    spec = get_spark_resource(resource)
    t_total = time.perf_counter()

    engine = _create_pg_engine(cfg.app_database_url)
    try:
        bounds = resolve_bronze_date_bounds(
            engine,
            spec.bronze_resource,
            since_date=since_date,
            until_date=until_date,
        )
    finally:
        engine.dispose()

    if bounds is None:
        return {
            "resource": spec.name,
            "namespace": cfg.iceberg_namespace,
            "mode": "incremental",
            "status": "NO_OP",
            "batches": [],
            "missing_bronze_dates": [],
            "wall_s": round(time.perf_counter() - t_total, 2),
        }

    start_date, end_date = bounds
    resolved_mode: Literal["daily", "backfill"] = batch_mode or (
        "backfill" if (end_date - start_date).days > 31 else "daily"
    )
    result = run_spark_silver(
        resource=spec.name,
        start_date=start_date,
        end_date=end_date,
        mode=resolved_mode,
        force=force,
        settings=cfg,
        spark=spark,
    )
    result["discovered_start_date"] = start_date.isoformat()
    result["discovered_end_date"] = end_date.isoformat()
    result["requested_mode"] = "incremental"
    return result


def run_spark_silver_all(
    resources: list[str] | tuple[str, ...] | None = None,
    *,
    mode: Literal["incremental", "daily", "backfill"] = "incremental",
    start_date: date | None = None,
    end_date: date | None = None,
    force: bool = False,
    settings: SparkSilverSettings | None = None,
    spark: SparkSession | None = None,
) -> dict[str, Any]:
    """Run multiple (or all 6) Silver resources sharing a single SparkSession when work exists."""
    cfg = settings or SparkSilverSettings.from_environment(load_dotenv_file=True)
    raw_resources = list(resources) if resources is not None else list(SPARK_RESOURCES.keys())
    target_resources = list(dict.fromkeys(get_spark_resource(res).name for res in raw_resources))

    if mode in {"daily", "backfill"} and (start_date is None or end_date is None):
        raise ValueError(f"--start-date and --end-date are required when mode={mode!r}")

    t_total = time.perf_counter()
    owns_spark = spark is None
    active_spark: SparkSession | None = spark
    results: list[dict[str, Any]] = []

    try:
        for res in target_resources:
            if mode == "incremental":
                # Check if work exists before spinning up a SparkSession on an empty run
                if active_spark is None:
                    engine = _create_pg_engine(cfg.app_database_url)
                    try:
                        spec = get_spark_resource(res)
                        bounds = resolve_bronze_date_bounds(
                            engine,
                            spec.bronze_resource,
                            since_date=start_date,
                            until_date=end_date,
                        )
                        if bounds is None:
                            results.append(
                                {
                                    "resource": spec.name,
                                    "namespace": cfg.iceberg_namespace,
                                    "mode": "incremental",
                                    "status": "NO_OP",
                                    "batches": [],
                                    "missing_bronze_dates": [],
                                    "wall_s": 0.0,
                                }
                            )
                            continue
                        receipt_store = ReceiptStore(engine)
                        receipt_store.ensure_schema()
                        manifests = resolve_bronze_manifests(
                            engine,
                            spec.bronze_resource,
                            bounds[0],
                            bounds[1],
                        )
                        published = receipt_store.list_processed(
                            cfg.iceberg_namespace,
                            spec.name,
                            bounds[0],
                            bounds[1],
                        )
                        batches, missing_dates = plan_batches(
                            resource=spec.name,
                            transform_version=spec.transform_version,
                            manifests=manifests,
                            published_receipts=published,
                            start_date=bounds[0],
                            end_date=bounds[1],
                            mode="daily",
                            force=force,
                        )
                        if not batches:
                            results.append(
                                {
                                    "resource": spec.name,
                                    "namespace": cfg.iceberg_namespace,
                                    "mode": "incremental",
                                    "status": "NO_OP",
                                    "batches": [],
                                    "missing_bronze_dates": [d.isoformat() for d in missing_dates],
                                    "empty_bronze_dates": [
                                        d.isoformat()
                                        for d, manifest in manifests.items()
                                        if manifest.is_empty
                                    ],
                                    "wall_s": 0.0,
                                }
                            )
                            continue
                    finally:
                        engine.dispose()
                    active_spark = build_spark_session(cfg)

                res_summary = run_spark_silver_incremental(
                    res,
                    since_date=start_date,
                    until_date=end_date,
                    force=force,
                    settings=cfg,
                    spark=active_spark,
                )
            else:
                if active_spark is None:
                    active_spark = build_spark_session(cfg)
                assert start_date is not None and end_date is not None
                res_summary = run_spark_silver(
                    res,
                    start_date=start_date,
                    end_date=end_date,
                    mode=mode,
                    force=force,
                    settings=cfg,
                    spark=active_spark,
                )

            results.append(res_summary)
            if active_spark is not None:
                try:
                    active_spark.catalog.clearCache()
                except Exception:
                    pass
                gc.collect()
    finally:
        if owns_spark and active_spark is not None:
            active_spark.stop()

    failed = [r["resource"] for r in results if r["status"] == "FAILED"]
    overall = (
        "FAILED"
        if failed
        else ("NO_OP" if all(r["status"] == "NO_OP" for r in results) else "PUBLISHED")
    )
    return {
        "namespace": cfg.iceberg_namespace,
        "mode": mode,
        "status": overall,
        "resources_failed": failed,
        "results": results,
        "wall_s": round(time.perf_counter() - t_total, 2),
    }


def _parse_iso_date(value: str | None) -> date | None:
    return date.fromisoformat(value) if value else None


def _resolve_cli_date_bounds(args: argparse.Namespace) -> tuple[date | None, date | None]:
    if args.date is not None:
        if args.year is not None or args.start_date is not None or args.end_date is not None:
            raise ValueError("--date cannot be combined with --year, --start-date, or --end-date")
        single = _parse_iso_date(args.date)
        return single, single
    if args.year is not None:
        if args.start_date is not None or args.end_date is not None:
            raise ValueError("--year cannot be combined with --start-date or --end-date")
        return date(args.year, 1, 1), min(date(args.year, 12, 31), today_vn())
    return _parse_iso_date(args.start_date), _parse_iso_date(args.end_date)


def _build_arg_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="silver",
        description="Run Spark Silver pipeline (incremental, daily, or monthly backfill).",
    )
    parser.add_argument(
        "--resource",
        default="all",
        help="Comma-separated resource names (aliases: notify_contractor -> notice) or 'all' (default: all).",
    )
    parser.add_argument(
        "--mode",
        choices=("incremental", "daily", "backfill"),
        default="incremental",
        help="Execution mode (default: incremental).",
    )
    parser.add_argument(
        "--date",
        default=None,
        help="Single partition date YYYY-MM-DD (shortcut for --start-date D --end-date D).",
    )
    parser.add_argument(
        "--year",
        type=int,
        default=None,
        help="Calendar year YYYY (shortcut for Jan 1 through Dec 31 or today VN).",
    )
    parser.add_argument(
        "--start-date",
        default=None,
        help="Start date YYYY-MM-DD (required for daily/backfill unless --date/--year; optional lower bound for incremental).",
    )
    parser.add_argument(
        "--end-date",
        default=None,
        help="End date YYYY-MM-DD (required for daily/backfill unless --date/--year; optional upper bound for incremental).",
    )
    parser.add_argument(
        "--namespace",
        default=None,
        help="Override Iceberg namespace (default: SPARK_SILVER_NAMESPACE or silver_spark).",
    )
    parser.add_argument(
        "--force",
        action="store_true",
        help="Re-run dates even if already PUBLISHED with matching commit_id.",
    )
    parser.add_argument(
        "--json",
        action="store_true",
        dest="as_json",
        help="Emit full JSON summary.",
    )
    add_spark_runtime_args(parser)
    return parser


def main(argv: list[str] | None = None) -> int:
    from procurement.spark.cli_common import require_legacy_storage

    require_legacy_storage()

    args = _build_arg_parser().parse_args(argv)
    resources = (
        None
        if args.resource.strip().lower() == "all"
        else [r.strip() for r in args.resource.split(",") if r.strip()]
    )
    start_d, end_d = _resolve_cli_date_bounds(args)
    cfg = settings_from_cli_args(args, namespace=args.namespace)
    summary = run_spark_silver_all(
        resources=resources,
        mode=args.mode,
        start_date=start_d,
        end_date=end_d,
        force=args.force,
        settings=cfg,
    )
    if args.as_json:
        print(json.dumps(summary, indent=2))
    else:
        render_runner_summary(summary, master=cfg.spark_master)
    return 0 if summary["status"] != "FAILED" else 1


if __name__ == "__main__":
    raise SystemExit(main())
