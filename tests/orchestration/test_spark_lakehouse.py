"""Unit tests for the 54-asset Bronze -> Silver -> Gold Core -> Gold Marts Dagster Lakehouse."""

from collections import Counter
from datetime import date
from unittest.mock import MagicMock, Mock, patch
from uuid import uuid4

import pytest

pytest.importorskip("dagster")
from dagster import AssetKey, Definitions, build_op_context, materialize

from procurement import bootstrap
from procurement.ingestion.contracts import MaterializeDayResult
from procurement.orchestration.definitions import bronze_job, defs
from procurement.orchestration.spark_lakehouse import (
    GOLD_CORE_TABLE_DEPS,
    GOLD_MART_TABLE_DEPS,
    SILVER_DQ_TABLES,
    SILVER_RESOURCE_ASSETS,
    SILVER_RESOURCE_SPECS,
    LakehouseE2EConfig,
    SparkGoldConfig,
    SparkSilverConfig,
    SparkSilverResourceConfig,
    _query_silver_dq_receipt_stats,
    e2e_silver_sync_op,
    lakehouse_daily_e2e_job,
    spark_gold_two_tier,
    spark_silver_dq_summary,
)
from procurement.spark.config import SparkSilverSettings


def _asset_name(event):
    assert event.asset_key is not None
    return event.asset_key.to_user_string()


def _fake_settings(**_kwargs) -> SparkSilverSettings:
    return SparkSilverSettings(
        app_database_url="postgresql+psycopg://u:p@127.0.0.1:5432/db",
        spark_master="spark://100.70.129.72:7077",
    )


def test_definitions_asset_graph_counts_and_two_tier_lineage():
    Definitions.validate_loadable(defs)
    ag = defs.resolve_asset_graph()
    keys = {k.to_user_string() for k in ag.materializable_asset_keys}
    groups = Counter(ag.get(k).group_name for k in ag.materializable_asset_keys)

    assert len(keys) == 54
    assert dict(groups) == {
        "bronze": 6,
        "silver_spark": 21,
        "gold_spark_core": 10,
        "gold_spark": 17,
    }
    assert defs.jobs is not None
    assert {j.name for j in defs.jobs} == {
        "gold_v4_shadow_job",
        "lakehouse_daily_e2e_job",
        "bronze_backfill_job",
        "lakehouse_transform_job",
        "lakehouse_maintenance_job",
        "bid_opening_watcher_job",
    }

    # bronze_daily selects ALL 6 Bronze assets including bronze_contract_performance
    bronze_resolved = bronze_job.selection.resolve(ag)
    assert {k.to_user_string() for k in bronze_resolved} == {
        "bronze_project",
        "bronze_khlcnt",
        "bronze_notify_contractor",
        "bronze_bid_opening",
        "bronze_contractor_result",
        "bronze_contract_performance",
    }

    # Each Silver resource asset depends 1-to-1 on its exact bronze_* asset
    for _res_name, bronze_dep, silver_tables in SILVER_RESOURCE_SPECS:
        for tbl in silver_tables:
            parents = {p.to_user_string() for p in ag.get(AssetKey(tbl)).parent_keys}
            assert parents == {bronze_dep}

    # All 17 Gold Mart tables depend strictly on gold_core_* tables (no direct Silver/Bronze arrows)
    for mart_name, _ in GOLD_MART_TABLE_DEPS:
        parents = {p.to_user_string() for p in ag.get(AssetKey(f"gold_{mart_name}")).parent_keys}
        assert parents, f"gold_{mart_name} must have Gold Core dependencies"
        assert all(p.startswith("gold_core_") for p in parents), (
            f"gold_{mart_name} has non-core parents: {parents}"
        )

    # All 10 Gold Core tables depend strictly on silver_* tables
    for core_name, _ in GOLD_CORE_TABLE_DEPS:
        parents = {p.to_user_string() for p in ag.get(AssetKey(f"gold_core_{core_name}")).parent_keys}
        assert parents
        assert all(p.startswith("silver_") for p in parents)


def test_launchpad_config_date_fields_default_to_empty_string():
    assert SparkSilverConfig().start_date == ""
    assert SparkSilverConfig().end_date == ""
    assert SparkSilverResourceConfig().start_date == ""
    assert SparkSilverResourceConfig().end_date == ""
    assert SparkGoldConfig().event_end == ""
    assert SparkGoldConfig().observation_day == ""
    assert LakehouseE2EConfig().target_date == ""


def test_silver_resource_multi_asset_emits_results_metrics(monkeypatch):
    monkeypatch.setattr(SparkSilverSettings, "from_environment", classmethod(lambda cls, **kw: _fake_settings()))

    def _fake_silver_all(**kwargs):
        assert kwargs["resources"] == ["project"]
        return {
            "namespace": "silver_spark",
            "mode": "incremental",
            "status": "PUBLISHED",
            "resources_failed": [],
            "results": [
                {
                    "resource": "project",
                    "namespace": "silver_spark",
                    "mode": "incremental",
                    "status": "PUBLISHED",
                    "batches": [
                        {
                            "raw_input_rows": 100,
                            "valid_rows": 98,
                            "quarantined_rows": 2,
                            "warn_rows": 5,
                        },
                        {
                            "raw_input_rows": 50,
                            "valid_rows": 50,
                            "quarantined_rows": 0,
                            "warn_rows": 1,
                        },
                    ],
                    "wall_s": 12.3,
                }
            ],
            "wall_s": 12.3,
        }

    monkeypatch.setattr("procurement.silver.runner.run_spark_silver_all", _fake_silver_all)

    project_asset = next(a for a in SILVER_RESOURCE_ASSETS if a.op.name == "spark_silver_project")
    result = materialize([project_asset])
    assert result.success

    mat_events = result.get_asset_materialization_events()
    assert {_asset_name(e) for e in mat_events} == {
        "silver_project_revision",
        "silver_project_location",
    }
    meta = mat_events[0].step_materialization_data.materialization.metadata
    assert meta["status"].value == "PUBLISHED"
    assert meta["raw_input_rows"].value == 150
    assert meta["valid_rows"].value == 148
    assert meta["quarantined_rows"].value == 2
    assert meta["warn_rows"].value == 6
    assert meta["batches_count"].value == 2
    assert meta["spark_master"].value == "spark://100.70.129.72:7077"


def test_silver_dq_summary_multi_asset_reads_receipt_stats(monkeypatch):
    monkeypatch.setattr(
        "procurement.orchestration.spark_lakehouse._query_silver_dq_receipt_stats",
        lambda ns: {
            "namespace": ns,
            "status": "OK",
            "total_receipts": 1000,
            "published_receipts": 999,
            "failed_receipts": 1,
            "total_warn_rows": 42,
            "total_quarantined_rows": 3,
        },
    )
    result = materialize([spark_silver_dq_summary])
    assert result.success
    mat_events = result.get_asset_materialization_events()
    assert {_asset_name(e) for e in mat_events} == set(SILVER_DQ_TABLES)
    meta = mat_events[0].step_materialization_data.materialization.metadata
    assert meta["total_warn_rows"].value == 42
    assert meta["total_quarantined_rows"].value == 3


@pytest.mark.parametrize("status", ["PUBLISHED", "NO_OP", "SUCCESS", "OK"])
def test_gold_two_tier_reconciliation_gate_accepts_published_and_noop(monkeypatch, status):
    monkeypatch.setattr(SparkSilverSettings, "from_environment", classmethod(lambda cls, **kw: _fake_settings()))
    monkeypatch.setattr(
        "procurement.gold.runner.run_spark_gold_incremental",
        lambda **kwargs: {
            "run_id": "gold_test_001",
            "status": status,
            "mode": "incremental",
            "silver_namespace": "silver_spark",
            "core_namespace": "gold_spark_core",
            "gold_namespace": "gold_spark",
            "award_amount_sum": "123456789",
            "table_counts": {"fact_award_daily": 538122, "dim_date": 5432},
            "wall_s": 45.2,
        },
    )

    result = materialize([spark_gold_two_tier])
    assert result.success

    if status == "NO_OP":
        assert not result.get_asset_materialization_events()
        events = result.get_asset_observation_events()
    else:
        assert not result.get_asset_observation_events()
        events = result.get_asset_materialization_events()
    assert len(events) == 10 + 17
    award_event = next(e for e in events if _asset_name(e) == "gold_fact_award_daily")
    meta = (
        award_event.asset_observation_data.asset_observation.metadata
        if status == "NO_OP"
        else award_event.step_materialization_data.materialization.metadata
    )
    assert meta["row_count"].value == 538122
    assert meta["status"].value == status

    checks = result.get_asset_check_evaluations()
    assert len(checks) == 1
    assert checks[0].check_name == "reconciliation_gate"
    assert checks[0].passed is True


def test_lakehouse_daily_e2e_job_chains_bronze_silver_gold(monkeypatch):
    monkeypatch.setattr(SparkSilverSettings, "from_environment", classmethod(lambda cls, **kw: _fake_settings()))

    cid = uuid4()
    aid = uuid4()
    mock_service = Mock()
    mock_service.materialize_day.side_effect = lambda req: MaterializeDayResult(
        source="muasamcong",
        resource=req.resource,
        source_date=req.source_date,
        status="success",
        reused=True,
        commit_id=cid,
        attempt_id=aid,
        record_count=10,
        file_count=1,
    )
    monkeypatch.setattr(bootstrap, "bootstrap_services", lambda: (mock_service, Mock()))

    monkeypatch.setattr(
        "procurement.silver.runner.run_spark_silver_all",
        lambda **kwargs: {
            "namespace": "silver_spark",
            "mode": "incremental",
            "status": "NO_OP",
            "resources_failed": [],
            "results": [
                {
                    "resource": res_name,
                    "namespace": "silver_spark",
                    "mode": "incremental",
                    "status": "NO_OP",
                    "batches": [],
                    "wall_s": 0.0,
                }
                for res_name, _, _ in SILVER_RESOURCE_SPECS
            ],
            "wall_s": 0.12,
        },
    )

    monkeypatch.setattr(
        "procurement.gold.runner.run_spark_gold_incremental",
        lambda **kwargs: {
            "run_id": "gold_e2e_1",
            "status": "PUBLISHED",
            "mode": "incremental",
            "silver_namespace": "silver_spark",
            "core_namespace": "gold_spark_core",
            "gold_namespace": "gold_spark",
            "award_amount_sum": "999",
            "table_counts": {"fact_award_daily": 538122},
            "wall_s": 10.5,
        },
    )

    result = lakehouse_daily_e2e_job.execute_in_process(
        run_config={
            "ops": {
                "e2e_bronze_ingest": {
                    "config": {
                        "target_date": "2026-10-30",
                        "refresh": False,
                        "silver_force": False,
                        "gold_mode": "incremental",
                        "k3s": True,
                        "driver_memory": "3g",
                    }
                }
            }
        }
    )
    assert result.success
    assert mock_service.materialize_day.call_count == 6

    mat_keys = {
        _asset_name(e)
        for e in result.all_events
        if e.is_step_materialization
    }
    assert len(mat_keys) == 33
    observed_keys = {
        _asset_name(event)
        for event in result.get_asset_observation_events()
    }
    assert observed_keys == {
        *SILVER_DQ_TABLES,
        *(table for _, _, tables in SILVER_RESOURCE_SPECS for table in tables),
    }
    assert mat_keys.isdisjoint(observed_keys)

    check_evals = result.get_asset_check_evaluations()
    assert len(check_evals) == 1
    assert check_evals[0].check_name == "reconciliation_gate"
    assert check_evals[0].passed is True


def test_query_silver_dq_receipt_stats_casts_metrics_json_to_jsonb() -> None:
    executed_sql: list[str] = []
    fake_conn = MagicMock()

    def _execute(stmt, params):
        executed_sql.append(str(stmt))
        res = MagicMock()
        res.mappings.return_value.one.return_value = {
            "total_receipts": 10,
            "published_receipts": 9,
            "failed_receipts": 1,
            "total_warn_rows": 3,
            "total_quarantined_rows": 1,
        }
        return res

    fake_conn.execute.side_effect = _execute
    fake_engine = MagicMock()
    fake_engine.connect.return_value.__enter__.return_value = fake_conn

    with (
        patch("procurement.spark.config.SparkSilverSettings.from_environment", return_value=_fake_settings()),
        patch("procurement.silver.runner._create_pg_engine", return_value=fake_engine),
    ):
        stats = _query_silver_dq_receipt_stats("silver_spark")

    assert stats["total_warn_rows"] == 3
    assert stats["total_quarantined_rows"] == 1
    assert "::jsonb->>'warn_rows'" in executed_sql[0]
    assert "::jsonb->>'quarantined_rows'" in executed_sql[0]


def test_e2e_silver_force_scopes_start_date_and_gold_uses_event_start(monkeypatch) -> None:
    monkeypatch.setattr(SparkSilverSettings, "from_environment", classmethod(lambda cls, **kw: _fake_settings()))

    silver_calls: list[dict] = []

    def _capture_silver(**kwargs):
        silver_calls.append(kwargs)
        return {
            "namespace": "silver_spark",
            "mode": "incremental",
            "status": "NO_OP",
            "resources_failed": [],
            "results": [],
            "wall_s": 0.0,
        }

    monkeypatch.setattr("procurement.silver.runner.run_spark_silver_all", _capture_silver)

    base_ctx = {
        "target_date": "2026-12-09",
        "gold_mode": "incremental",
        "event_start": "2020-01-01",
        "silver_namespace": "silver_spark",
        "core_namespace": "gold_spark_core",
        "gold_namespace": "gold_spark",
        "k3s": True,
        "spark_master": "",
        "driver_memory": "4g",
    }

    e2e_silver_sync_op(build_op_context(), {**base_ctx, "silver_force": False})
    e2e_silver_sync_op(build_op_context(), {**base_ctx, "silver_force": True})

    assert silver_calls[0]["start_date"] is None
    assert silver_calls[0]["end_date"] == date(2026, 12, 9)
    assert silver_calls[0]["force"] is False

    assert silver_calls[1]["start_date"] == date(2026, 12, 9)
    assert silver_calls[1]["end_date"] == date(2026, 12, 9)
    assert silver_calls[1]["force"] is True


    gold_calls: list[dict] = []

    def _capture_gold(**kwargs):
        gold_calls.append(kwargs)
        return {
            "run_id": "gold_inc_1",
            "status": "NO_OP",
            "mode": "incremental",
            "silver_namespace": "silver_spark",
            "core_namespace": "gold_spark_core",
            "gold_namespace": "gold_spark",
            "award_amount_sum": "0",
            "table_counts": {},
            "wall_s": 0.1,
        }

    cid = uuid4()
    aid = uuid4()
    mock_service = Mock()
    mock_service.materialize_day.side_effect = lambda req: MaterializeDayResult(
        source="muasamcong",
        resource=req.resource,
        source_date=req.source_date,
        status="success",
        reused=True,
        commit_id=cid,
        attempt_id=aid,
        record_count=1,
        file_count=1,
    )
    monkeypatch.setattr(bootstrap, "bootstrap_services", lambda: (mock_service, Mock()))
    monkeypatch.setattr("procurement.gold.runner.run_spark_gold_incremental", _capture_gold)

    e2e_result = lakehouse_daily_e2e_job.execute_in_process(
        run_config={
            "ops": {
                "e2e_bronze_ingest": {
                    "config": {
                        "target_date": "2026-12-09",
                        "silver_force": True,
                        "gold_mode": "incremental",
                        "event_start": "2020-01-01",
                        "k3s": True,
                        "driver_memory": "4g",
                    }
                }
            }
        }
    )
    assert e2e_result.success
    assert not any(
        _asset_name(e).startswith("gold_")
        for e in e2e_result.get_asset_materialization_events()
    )
    assert len([
        e for e in e2e_result.get_asset_observation_events()
        if _asset_name(e).startswith("gold_")
    ]) == len(GOLD_CORE_TABLE_DEPS) + len(GOLD_MART_TABLE_DEPS)
    assert silver_calls[2]["start_date"] == date(2026, 12, 9)
    assert silver_calls[2]["end_date"] == date(2026, 12, 9)
    assert silver_calls[2]["force"] is True
    assert gold_calls[0]["event_start"] == date(2020, 1, 1)
    assert gold_calls[0]["event_end"] == date(2026, 12, 9)


def test_silver_empty_no_op_emits_observation_without_materialization(monkeypatch):
    monkeypatch.setattr(
        SparkSilverSettings, "from_environment", classmethod(lambda cls, **kw: _fake_settings())
    )
    monkeypatch.setattr(
        "procurement.silver.runner.run_spark_silver_all",
        lambda **kw: {
            "status": "NO_OP",
            "namespace": "silver_spark",
            "results": [{"resource": "project", "status": "NO_OP", "empty_bronze_dates": ["2026-10-01"]}],
        },
    )
    project_asset = next(a for a in SILVER_RESOURCE_ASSETS if a.op.name == "spark_silver_project")
    result = materialize([project_asset])
    assert result.success
    assert not result.get_asset_materialization_events()
    observations = result.get_asset_observation_events()
    assert len(observations) == 2
    assert observations[0].asset_observation_data.asset_observation.metadata["empty_days_preserved"].value == 1


@pytest.mark.parametrize("status", ["FAILED", "RUNNING", "UNKNOWN"])
def test_gold_failure_never_materializes_tables(monkeypatch, status):
    from procurement.orchestration.spark_lakehouse import e2e_gold_sync_op, spark_gold_op

    monkeypatch.setattr(
        SparkSilverSettings, "from_environment", classmethod(lambda cls, **kw: _fake_settings())
    )
    monkeypatch.setattr(
        "procurement.gold.runner.run_spark_gold_incremental",
        lambda **kw: {"status": status, "wall_s": 0.1},
    )
    result = materialize([spark_gold_two_tier], raise_on_error=False)
    assert not result.success
    assert not result.get_asset_materialization_events()
    with build_op_context() as ctx, pytest.raises(RuntimeError, match=status):
        spark_gold_op(ctx, SparkGoldConfig())
    with build_op_context() as ctx:
        with pytest.raises(RuntimeError, match=status):
            e2e_gold_sync_op(
                ctx,
                {
                    "target_date": "2025-12-31", "silver_namespace": "silver_spark",
                    "gold_namespace": "shadow_gold", "core_namespace": "shadow_core",
                    "k3s": False, "driver_memory": "2g",
                },
            )
        assert not ctx.get_events()


@pytest.mark.parametrize(
    ("status", "resources", "expected_error"),
    [
        ("RUNNING", [], "RUNNING"),
        ("PUBLISHED", [{"resource": "khlcnt", "status": "FAILED"}], "khlcnt"),
    ],
)
def test_daily_schedule_is_stopped_and_silver_failure_blocks_gold(monkeypatch, status, resources, expected_error):
    from dagster import DefaultScheduleStatus

    from procurement.orchestration.spark_lakehouse import (
        lakehouse_transform_job,
        spark_lakehouse_daily_schedule,
    )

    schedule = spark_lakehouse_daily_schedule
    assert schedule.default_status == DefaultScheduleStatus.STOPPED
    assert schedule.execution_timezone == "Asia/Ho_Chi_Minh"
    assert schedule.cron_schedule == "30 8 * * *"
    monkeypatch.setattr(
        SparkSilverSettings, "from_environment", classmethod(lambda cls, **kw: _fake_settings())
    )
    monkeypatch.setattr(
        "procurement.silver.runner.run_spark_silver_all",
        lambda **kw: {
            "status": status,
            "namespace": "silver_spark",
            "mode": "incremental",
            "wall_s": 0.1,
            "results": resources,
        },
    )
    gold = Mock()
    monkeypatch.setattr("procurement.gold.runner.run_spark_gold_incremental", gold)
    result = lakehouse_transform_job.execute_in_process(raise_on_error=False)
    assert not result.success
    failure = result.failure_data_for_node("spark_silver_run")
    assert failure and expected_error in str(failure.error)
    gold.assert_not_called()
