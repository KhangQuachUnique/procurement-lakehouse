"""Unit tests for Gold Spark incremental runner (start-snapshot-id + MERGE INTO + fallback)."""

from __future__ import annotations

import logging
from datetime import date
from unittest.mock import MagicMock, patch

import pytest
from pyspark.sql import functions as F

from procurement.gold.cli import main as gold_spark_cli_main
from procurement.gold.runner import (
    _build_affected_months_condition,
    _prepare_gold_outputs,
    run_spark_gold_incremental,
    run_spark_gold_rebuild,
)
from procurement.spark.config import SparkSilverSettings, _detect_java_home
from procurement.spark.iceberg_writer import merge_into_table
from procurement.spark.spark_session import build_spark_session


@pytest.fixture(scope="module")
def spark():
    cfg = SparkSilverSettings(
        app_database_url="postgresql://test:test@localhost/test",
        spark_master="local[2]",
        spark_driver_memory="1g",
        spark_shuffle_partitions=4,
        java_home=_detect_java_home(),
    )
    session = build_spark_session(cfg, local_unit_test=True)
    yield session
    session.stop()


def _test_cfg() -> SparkSilverSettings:
    return SparkSilverSettings(
        app_database_url="postgresql://test:test@localhost/test",
        iceberg_namespace="silver_spark",
    )


def test_manifest_run_does_not_dispatch_to_legacy_incremental() -> None:
    with (
        patch("procurement.gold.runner._create_pg_engine") as legacy_engine,
        patch("procurement.gold.runner.run_spark_gold_rebuild") as rebuild,
    ):
        assert run_spark_gold_incremental(publish_manifest=True) is rebuild.return_value
    assert rebuild.call_args.kwargs["publish_manifest"] is True
    assert rebuild.call_args.kwargs["skip_matching_release"] is True
    legacy_engine.assert_not_called()


def test_merge_into_table_sql() -> None:
    fake_spark = MagicMock()
    fake_df = MagicMock()
    merge_into_table(
        fake_spark,
        full_name="lake.gold_spark_core.fact_procurement_demand",
        source_df=fake_df,
        merge_keys=("package_key",),
    )
    fake_df.createOrReplaceTempView.assert_called_once()
    sql = fake_spark.sql.call_args[0][0]
    assert "MERGE INTO lake.gold_spark_core.fact_procurement_demand AS t" in sql
    assert "ON t.package_key <=> s.package_key" in sql
    assert "WHEN MATCHED THEN UPDATE SET *" in sql
    assert "WHEN NOT MATCHED THEN INSERT *" in sql


def test_incremental_bootstraps_via_rebuild_when_no_watermark() -> None:
    fake_engine = MagicMock()
    fake_store = MagicMock()
    fake_store.get_latest_published_watermarks.return_value = None

    with (
        patch("procurement.gold.runner._create_pg_engine", return_value=fake_engine),
        patch("procurement.gold.runner.GoldWatermarkStore", return_value=fake_store),
        patch(
            "procurement.gold.runner.run_spark_gold_rebuild",
            return_value={"status": "PUBLISHED", "mode": "rebuild"},
        ) as mock_rebuild,
    ):
        res = run_spark_gold_incremental(settings=_test_cfg())

    assert res["status"] == "PUBLISHED"
    mock_rebuild.assert_called_once()


def test_incremental_returns_noop_when_snapshots_unchanged() -> None:
    snaps = {"package_revision": 1001, "notice_revision": 2002}
    fake_engine = MagicMock()
    fake_store = MagicMock()
    fake_store.get_latest_published_watermarks.return_value = {"silver_snapshots": snaps}
    fake_spark = MagicMock()

    with (
        patch("procurement.gold.runner._create_pg_engine", return_value=fake_engine),
        patch("procurement.gold.runner.GoldWatermarkStore", return_value=fake_store),
        patch("procurement.gold.runner.read_silver_snapshot_ids", return_value=dict(snaps)),
        patch("procurement.gold.runner.load_silver_incremental_deltas") as mock_deltas,
    ):
        res = run_spark_gold_incremental(settings=_test_cfg(), spark=fake_spark)

    assert res["status"] == "NO_OP"
    mock_deltas.assert_not_called()


@pytest.mark.parametrize("changed_field", ["event_start", "event_end", "observation_day"])
def test_incremental_rebuilds_when_requested_dates_change(changed_field: str) -> None:
    snapshots = {"package_revision": 1}
    requested = {
        "event_start": date(2025, 1, 1),
        "event_end": date(2025, 12, 31),
        "observation_day": date(2025, 12, 31),
    }
    store = MagicMock()
    store.get_latest_published_watermarks.return_value = {
        **requested, changed_field: date(2024, 12, 31), "silver_snapshots": snapshots,
    }
    with (
        patch("procurement.gold.runner._create_pg_engine"),
        patch("procurement.gold.runner.GoldWatermarkStore", return_value=store),
        patch("procurement.gold.runner.read_silver_snapshot_ids", return_value=snapshots),
        patch("procurement.gold.runner.load_silver_incremental_deltas") as delta_scan,
        patch("procurement.gold.runner.run_spark_gold_rebuild") as rebuild,
    ):
        result = run_spark_gold_incremental(settings=_test_cfg(), spark=MagicMock(), **requested)

    assert result is rebuild.return_value
    assert rebuild.call_args.kwargs["silver_snapshots"] == snapshots
    delta_scan.assert_not_called()


def test_incremental_falls_back_to_rebuild_on_expired_snapshot() -> None:
    prev_snaps = {"package_revision": 1001}
    curr_snaps = {"package_revision": 1005}
    fake_engine = MagicMock()
    fake_store = MagicMock()
    fake_store.get_latest_published_watermarks.return_value = {"silver_snapshots": prev_snaps}
    fake_spark = MagicMock()

    with (
        patch("procurement.gold.runner._create_pg_engine", return_value=fake_engine),
        patch("procurement.gold.runner.GoldWatermarkStore", return_value=fake_store),
        patch("procurement.gold.runner.read_silver_snapshot_ids", return_value=curr_snaps),
        patch(
            "procurement.gold.runner.load_silver_incremental_deltas",
            side_effect=RuntimeError("Cannot read incremental: snapshot 1001 expired"),
        ),
        patch(
            "procurement.gold.runner.run_spark_gold_rebuild",
            return_value={"status": "PUBLISHED", "mode": "rebuild"},
        ) as mock_rebuild,
    ):
        res = run_spark_gold_incremental(settings=_test_cfg(), spark=fake_spark)

    assert res["status"] == "PUBLISHED"
    mock_rebuild.assert_called_once()
    assert mock_rebuild.call_args.kwargs["silver_snapshots"] == curr_snaps


@pytest.mark.parametrize("table", [
    "result_revision", "award_lot", "award_contractor",
    "package_location", "notice_location", "opening_submission",
])
def test_incremental_rebuilds_when_input_scope_is_unverified(table: str) -> None:
    current = {table: 2002, "package_revision": None}
    store = MagicMock()
    store.get_latest_published_watermarks.return_value = {
        "silver_snapshots": {**current, table: 1001},
    }
    spark = MagicMock()
    with (
        patch("procurement.gold.runner._create_pg_engine"),
        patch("procurement.gold.runner.GoldWatermarkStore", return_value=store),
        patch("procurement.gold.runner.read_silver_snapshot_ids", return_value=current),
        patch("procurement.gold.runner.load_silver_incremental_deltas") as delta_scan,
        patch("procurement.gold.runner.run_spark_gold_rebuild") as rebuild,
    ):
        assert run_spark_gold_incremental(settings=_test_cfg(), spark=spark) is rebuild.return_value

    assert rebuild.call_args.kwargs["silver_snapshots"] == current
    assert rebuild.call_args.kwargs["spark"] is spark
    delta_scan.assert_not_called()
    spark.sparkContext.setCheckpointDir.assert_not_called()


def test_changed_snapshots_without_affected_keys_require_rebuild() -> None:
    current = {"package_revision": 2002}
    store = MagicMock()
    store.get_latest_published_watermarks.return_value = {"silver_snapshots": {"package_revision": 1}}
    spark = MagicMock()
    with (
        patch("procurement.gold.runner._create_pg_engine"),
        patch("procurement.gold.runner.GoldWatermarkStore", return_value=store),
        patch("procurement.gold.runner.read_silver_snapshot_ids", return_value=current),
        patch("procurement.gold.runner.load_silver_incremental_deltas"),
        patch("procurement.gold.runner._filter_silver_views_to_affected", return_value=0),
        patch("procurement.gold.runner.run_spark_gold_rebuild") as rebuild,
    ):
        assert run_spark_gold_incremental(settings=_test_cfg(), spark=spark) is rebuild.return_value

    assert rebuild.call_args.kwargs["silver_snapshots"] == current


def test_gold_spark_cli_run_dispatch() -> None:
    with patch(
        "procurement.gold.cli.run_spark_gold_incremental",
        return_value={
            "status": "NO_OP",
            "gold_namespace": "gold_spark",
            "silver_namespace": "silver_spark",
            "award_amount_sum": "0",
            "table_counts": {},
            "wall_s": 0.4,
        },
    ) as mock_inc, patch("procurement.gold.cli.settings_from_cli_args") as mock_cfg:
        mock_cfg.return_value.spark_master = "spark://192.168.1.11:7077"
        assert gold_spark_cli_main(["run", "--k3s", "--namespace", "gold_spark"]) == 0
        mock_inc.assert_called_once()
        assert mock_inc.call_args.kwargs["event_end"] is None


def test_build_affected_months_condition_rollover_and_null(spark) -> None:
    cond = _build_affected_months_condition([date(2025, 12, 1), date(2026, 1, 1)], True)
    cond_str = str(cond)
    assert "2025-12-01" in cond_str
    assert "2026-01-01" in cond_str
    assert "2026-02-01" in cond_str
    assert "isnull" in cond_str.lower()
    assert "trunc" not in cond_str.lower()

    df = spark.createDataFrame(
        [
            (date(2025, 11, 30),),
            (date(2025, 12, 1),),
            (date(2025, 12, 31),),
            (date(2026, 1, 1),),
            (date(2026, 2, 1),),
            (None,),
        ],
        "report_date date",
    )
    matched = [r["report_date"] for r in df.where(cond).collect()]
    assert matched == [date(2025, 12, 1), date(2025, 12, 31), date(2026, 1, 1), None]

    empty_cond = _build_affected_months_condition([], False)
    assert str(empty_cond) == str(F.lit(False))
    assert df.where(empty_cond).count() == 0


def test_gold_refuses_incremental_if_core_table_is_missing() -> None:
    from procurement.gold.schema import GOLD_CORE_CONTRACTS
    from procurement.spark.table_contract import TableContractError

    with (
        patch(
            "procurement.gold.runner.validate_existing_tables",
            side_effect=[(GOLD_CORE_CONTRACTS["fact_award"],), ()],
        ) as check,
        patch("procurement.gold.runner.prepare_tables") as create,
        pytest.raises(TableContractError, match="Missing Gold tables.*fact_award.*rebuild"),
    ):
        _prepare_gold_outputs(
            MagicMock(),
            catalog="lake",
            core_namespace="gold_spark_core",
            gold_namespace="gold_spark",
            bootstrap=False,
        )
    assert check.call_count == 2
    create.assert_not_called()


def test_incremental_mart_strategy_is_explicit() -> None:
    from procurement.gold.schema import MART_SPECS

    kept = {name for name, spec in MART_SPECS.items() if spec.incremental_write == "keep"}
    assert kept == {"dim_value_band", "dim_duration_metric", "dim_progress_status"}
    assert MART_SPECS["fact_status_daily"].partition_col == "report_date"
    assert MART_SPECS["fact_status_daily"].incremental_write == "replace"
    assert MART_SPECS["fact_award_daily"].incremental_write == "overwrite_months"


def test_event_end_defaults_to_today_vn() -> None:
    fake_engine = MagicMock()
    fake_store = MagicMock()
    fake_store.get_latest_published_watermarks.return_value = None

    with (
        patch("procurement.gold.runner._create_pg_engine", return_value=fake_engine),
        patch("procurement.gold.runner.GoldWatermarkStore", return_value=fake_store),
        patch("procurement.gold.runner.today_vn", return_value=date(2026, 12, 10)),
        patch(
            "procurement.gold.runner.run_spark_gold_rebuild",
            return_value={"status": "PUBLISHED", "mode": "rebuild"},
        ) as mock_rebuild,
    ):
        run_spark_gold_incremental(settings=_test_cfg())

    assert mock_rebuild.call_args.kwargs["event_end"] == date(2026, 12, 10)
    assert mock_rebuild.call_args.kwargs["observation_day"] == date(2026, 12, 10)

    fake_spark = MagicMock()
    with (
        patch("procurement.gold.runner._create_pg_engine", return_value=fake_engine),
        patch("procurement.gold.runner.GoldWatermarkStore", return_value=fake_store),
        patch("procurement.gold.runner.today_vn", return_value=date(2026, 12, 10)),
        patch("procurement.gold.runner.register_gold_functions"),
        patch("procurement.gold.runner.read_silver_snapshot_ids", return_value={}),
        patch("procurement.gold.runner.load_silver_views"),
        patch("procurement.gold.runner.build_base_dimensions") as mock_base_dims,
        patch("procurement.gold.runner.build_selection_views", return_value={k: MagicMock() for k in (
            "_gtmp_cand_package", "_gtmp_cand_notice", "_gtmp_cand_result",
            "_gtmp_result_package_match", "_gtmp_notice_package_match",
        )}),
        patch("procurement.gold.runner.build_business_dimensions", return_value={"dim_package": MagicMock(), "dim_scope": MagicMock()}),
        patch("procurement.gold.runner.build_demand", return_value={"fact_procurement_demand": MagicMock(), "bridge_location": MagicMock()}),
        patch("procurement.gold.runner.build_notice", return_value={"fact_tender_notice": MagicMock()}),
        patch("procurement.gold.runner.build_award", return_value={"dim_party": MagicMock(), "fact_award": MagicMock(), "bridge_party_member": MagicMock()}),
        patch("procurement.gold.runner.build_savings", return_value={"fact_savings": MagicMock()}),
        patch("procurement.gold.runner.build_duration", return_value={"fact_selection_round": MagicMock()}),
        patch("procurement.gold.runner.build_competition", return_value={"fact_bidding_competition": MagicMock()}),
        patch("procurement.gold.runner.build_public_dimensions", return_value={}),
        patch("procurement.gold.runner.build_public_facts", return_value={}),
        patch("procurement.gold.runner._prepare_gold_outputs"),
        patch("procurement.gold.runner._stage_full_replace_wap"),
        patch("procurement.gold.runner.publish_wap_branch"),
        patch(
            "procurement.gold.runner.run_gold_quality_gate",
            return_value=MagicMock(passed=True, award_amount_sum="0", table_counts={}),
        ),
    ):
        res = run_spark_gold_rebuild(persist_core=False, settings=_test_cfg(), spark=fake_spark)

    assert res["event_end"] == "2026-12-10"
    assert mock_base_dims.call_args.args[1].event_end == date(2026, 12, 10)


def test_incremental_fallback_logs_warning(caplog) -> None:
    prev_snaps = {"package_revision": 1001}
    curr_snaps = {"package_revision": 1005}
    fake_engine = MagicMock()
    fake_store = MagicMock()
    fake_store.get_latest_published_watermarks.return_value = {"silver_snapshots": prev_snaps}
    fake_spark = MagicMock()

    with (
        caplog.at_level(logging.WARNING, logger="procurement.gold.runner"),
        patch("procurement.gold.runner._create_pg_engine", return_value=fake_engine),
        patch("procurement.gold.runner.GoldWatermarkStore", return_value=fake_store),
        patch("procurement.gold.runner.read_silver_snapshot_ids", return_value=curr_snaps),
        patch(
            "procurement.gold.runner.load_silver_incremental_deltas",
            side_effect=RuntimeError("Cannot read incremental: snapshot 1001 expired"),
        ),
        patch(
            "procurement.gold.runner.run_spark_gold_rebuild",
            return_value={"status": "PUBLISHED", "mode": "rebuild"},
        ),
    ):
        run_spark_gold_incremental(settings=_test_cfg(), spark=fake_spark)

    assert any("falling back to full rebuild" in rec.message for rec in caplog.records)
