"""Unit tests for the 56-asset Bronze -> Silver -> Gold Core -> Gold Marts Dagster Lakehouse."""

from collections import Counter
from unittest.mock import Mock
from uuid import uuid4

import pytest

pytest.importorskip("dagster")
from dagster import AssetKey, Definitions, materialize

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
    lakehouse_daily_e2e_job,
    spark_gold_two_tier,
    spark_silver_dq_summary,
)
from procurement.spark.config import SparkSilverSettings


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

    assert len(keys) == 56
    assert dict(groups) == {
        "bronze": 6,
        "silver_spark": 21,
        "gold_spark_core": 12,
        "gold_spark": 17,
    }
    assert {j.name for j in defs.jobs} == {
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

    # All 12 Gold Core tables depend strictly on silver_* tables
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
    assert {e.asset_key.to_user_string() for e in mat_events} == {
        "silver_project_revision",
        "silver_project_location",
    }
    meta = mat_events[0].event_specific_data.materialization.metadata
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
    assert {e.asset_key.to_user_string() for e in mat_events} == set(SILVER_DQ_TABLES)
    meta = mat_events[0].event_specific_data.materialization.metadata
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

    mat_events = result.get_asset_materialization_events()
    assert len(mat_events) == 12 + 17
    award_event = next(
        e for e in mat_events if e.asset_key.to_user_string() == "gold_fact_award_daily"
    )
    assert award_event.event_specific_data.materialization.metadata["row_count"].value == 538122
    assert award_event.event_specific_data.materialization.metadata["status"].value == status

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
        e.asset_key.to_user_string()
        for e in result.all_events
        if e.is_step_materialization
    }
    assert len(mat_keys) == 56

    check_evals = [
        e.event_specific_data
        for e in result.all_events
        if e.event_type_value == "ASSET_CHECK_EVALUATION"
    ]
    assert len(check_evals) == 1
    assert check_evals[0].check_name == "reconciliation_gate"
    assert check_evals[0].passed is True
