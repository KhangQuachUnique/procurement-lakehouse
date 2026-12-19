"""Legacy offline commands. Use procurement.cli.lakehouse on the live deployment."""

from __future__ import annotations

import argparse
import json
import os
import sys
from datetime import date
from typing import Any

from procurement.gold.runner import run_spark_gold_incremental, run_spark_gold_rebuild
from procurement.spark.cli_common import add_spark_runtime_args, settings_from_cli_args
from procurement.spark.maintenance import main as maintenance_main


def _render_gold_summary(summary: dict[str, Any], *, master: str | None = None) -> None:
    try:
        from rich.console import Console
        from rich.table import Table

        console = Console()
        title = (
            f"Spark Gold ({summary['gold_namespace']} <- {summary['silver_namespace']}"
            + (f" | master={master}" if master else "")
            + f") — {summary['status']} ({summary['wall_s']}s)"
        )
        table = Table(title=title, show_lines=False)
        table.add_column("Table", style="bold")
        table.add_column("Rows", justify="right")
        for tbl, cnt in sorted(summary["table_counts"].items()):
            table.add_row(tbl, f"{cnt:,}")
        console.print(table)
        console.print(
            f"[bold green]Award Amount Sum (reconciled):[/bold green] {summary['award_amount_sum']} VND"
        )
        return
    except ImportError:
        pass

    print(
        f"[gold] {summary['gold_namespace']} <- {summary['silver_namespace']} "
        f"status={summary['status']} tables={len(summary['table_counts'])} "
        f"award_sum={summary['award_amount_sum']} wall_s={summary['wall_s']}"
    )
    for tbl, cnt in sorted(summary["table_counts"].items()):
        print(f"  - {tbl}: {cnt:,}")


def _build_gold_parser(
    *,
    prog: str,
    description: str,
    include_skip_core: bool,
) -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog=prog, description=description)
    parser.add_argument(
        "--start-date",
        default=None,
        help="Event start YYYY-MM-DD (default: GOLD_EVENT_START / DAGSTER_BRONZE_START_DATE or 2022-01-01).",
    )
    parser.add_argument(
        "--end-date",
        default=None,
        help="Event end YYYY-MM-DD (default: today Asia/Ho_Chi_Minh).",
    )
    parser.add_argument(
        "--observation-day",
        default=None,
        help="Snapshot observation date YYYY-MM-DD (default: --end-date).",
    )
    parser.add_argument(
        "--silver-namespace",
        default=None,
        help="Source Silver namespace (default: SPARK_SILVER_NAMESPACE or silver_spark).",
    )
    parser.add_argument(
        "--namespace",
        default=None,
        help="Target public Gold namespace (default: SPARK_GOLD_NAMESPACE or gold_spark).",
    )
    parser.add_argument(
        "--core-namespace",
        default=None,
        help="Target Tier 1 Core Gold namespace (default: SPARK_GOLD_CORE_NAMESPACE or gold_spark_core).",
    )
    if include_skip_core:
        parser.add_argument(
            "--skip-core-persist",
            action="store_true",
            help="Skip persisting Tier 1 core tables to Iceberg (only write 17 public mart tables).",
        )
    parser.add_argument(
        "--publish-manifest",
        action="store_true",
        help="Publish a pinned release for shadow readers. Supply separate shadow namespaces.",
    )
    parser.add_argument("--json", action="store_true", dest="as_json")
    add_spark_runtime_args(parser)
    return parser


def _build_top_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="gold",
        description="Apache Spark 4.0 + Iceberg Two-Tier Gold CLI.",
    )
    sub = parser.add_subparsers(dest="command", required=True)
    sub.add_parser("run", help="Incremental Two-Tier Gold sync (start-snapshot-id + MERGE INTO).", add_help=False)
    sub.add_parser("rebuild", help="Full Two-Tier Gold rebuild via Iceberg WAP.", add_help=False)
    sub.add_parser("maintain", help="Run Iceberg maintenance on Gold namespaces.", add_help=False)
    return parser


def _resolve_namespaces_and_dates(args: argparse.Namespace) -> dict[str, Any]:
    silver_ns = args.silver_namespace or os.getenv("SPARK_SILVER_NAMESPACE") or "silver_spark"
    gold_ns = args.namespace or os.getenv("SPARK_GOLD_NAMESPACE") or "gold_spark"
    core_ns = args.core_namespace or os.getenv("SPARK_GOLD_CORE_NAMESPACE") or "gold_spark_core"
    start_str = (
        args.start_date
        or os.getenv("GOLD_EVENT_START")
        or os.getenv("DAGSTER_BRONZE_START_DATE")
        or "2022-01-01"
    )
    return {
        "silver_namespace": silver_ns,
        "gold_namespace": gold_ns,
        "core_namespace": core_ns,
        "event_start": date.fromisoformat(start_str),
        "event_end": date.fromisoformat(args.end_date) if args.end_date else None,
        "observation_day": date.fromisoformat(args.observation_day) if args.observation_day else None,
    }


def main(argv: list[str] | None = None) -> int:
    from procurement.spark.cli_common import require_legacy_storage

    require_legacy_storage()

    raw = list(sys.argv[1:] if argv is None else argv)
    if not raw or raw[0] in {"-h", "--help"}:
        _build_top_parser().print_help()
        return 0

    cmd, rest = raw[0], raw[1:]
    if cmd == "run":
        parser = _build_gold_parser(
            prog="gold run",
            description="Incremental Two-Tier Gold sync on Spark 4.0 + Iceberg WAP.",
            include_skip_core=False,
        )
        args = parser.parse_args(rest)
        if args.publish_manifest and (not args.namespace or not args.core_namespace):
            parser.error("--publish-manifest requires explicit Core and Mart namespaces")
        cfg = settings_from_cli_args(args, namespace=args.silver_namespace)
        resolved = _resolve_namespaces_and_dates(args)
        summary = run_spark_gold_incremental(
            event_start=resolved["event_start"],
            event_end=resolved["event_end"],
            observation_day=resolved["observation_day"],
            silver_namespace=resolved["silver_namespace"],
            gold_namespace=resolved["gold_namespace"],
            core_namespace=resolved["core_namespace"],
            settings=cfg,
            publish_manifest=args.publish_manifest,
        )
        if args.as_json:
            print(json.dumps(summary, indent=2))
        else:
            _render_gold_summary(summary, master=cfg.spark_master)
        return 0 if summary["status"] in {"PUBLISHED", "NO_OP"} else 1

    if cmd == "rebuild":
        parser = _build_gold_parser(
            prog="gold rebuild",
            description="Full Two-Tier Gold rebuild on Spark 4.0 + Iceberg WAP.",
            include_skip_core=True,
        )
        args = parser.parse_args(rest)
        if args.publish_manifest and (
            not args.namespace or not args.core_namespace or args.skip_core_persist
        ):
            parser.error("--publish-manifest requires explicit Core and Mart namespaces with Core persistence")
        cfg = settings_from_cli_args(args, namespace=args.silver_namespace)
        resolved = _resolve_namespaces_and_dates(args)
        summary = run_spark_gold_rebuild(
            event_start=resolved["event_start"],
            event_end=resolved["event_end"],
            observation_day=resolved["observation_day"],
            silver_namespace=resolved["silver_namespace"],
            gold_namespace=resolved["gold_namespace"],
            core_namespace=resolved["core_namespace"],
            persist_core=not args.skip_core_persist,
            settings=cfg,
            publish_manifest=args.publish_manifest,
        )
        if args.as_json:
            print(json.dumps(summary, indent=2))
        else:
            _render_gold_summary(summary, master=cfg.spark_master)
        return 0 if summary["status"] == "PUBLISHED" else 1

    if cmd == "maintain":
        if any(a == "--namespace" or a.startswith("--namespace=") for a in rest):
            return maintenance_main(rest)
        from dotenv import load_dotenv

        load_dotenv()
        core_ns = os.getenv("SPARK_GOLD_CORE_NAMESPACE") or "gold_spark_core"
        gold_ns = os.getenv("SPARK_GOLD_NAMESPACE") or "gold_spark"
        rc_core = maintenance_main(["--namespace", core_ns, *rest])
        rc_gold = maintenance_main(["--namespace", gold_ns, *rest])
        return 0 if (rc_core == 0 and rc_gold == 0) else 1

    _build_top_parser().error(f"Unknown command: {cmd!r} (choose from: run, rebuild, maintain)")
    return 2


if __name__ == "__main__":
    raise SystemExit(main())
