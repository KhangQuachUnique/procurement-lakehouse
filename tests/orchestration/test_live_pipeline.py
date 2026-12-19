"""Regression coverage of the actual code location, including manual runs."""

from pathlib import Path
from unittest.mock import Mock

import pytest
import yaml

from procurement.orchestration import layered
from procurement.orchestration.definitions import defs


def test_no_legacy_dispatch_or_duplicate_triggers():
    repo = defs.get_repository_def()
    assert not repo.sensor_defs
    assert {s.name: (s.job_name, s.cron_schedule) for s in repo.schedule_defs} == {
        "bronze_daily_schedule": ("bronze_backfill_job", "0 8 * * *"),
        "opening_daily": ("bid_opening_watcher_job", "0 9 * * *"),
        "layered_daily": ("sync_silver_gold", "0 10 * * *"),
    }
    assert not repo.has_job("gold_v4_shadow_job")
    assert not repo.has_job("lakehouse_daily_e2e_job")
    assert repo.has_job("verify_release")


@pytest.mark.parametrize("failure", [None, "silver", "gold"])
def test_sync_orders_layers_and_stops_on_failure(monkeypatch, failure):
    calls = []

    def execute(layer, release=None):
        calls.append((layer, release))
        if failure == layer:
            raise ValueError("simulated publication failure")
        if layer == "silver":
            return "silver-pin", dict.fromkeys(layered.SILVER, 123)
        return "gold-pin", {"mart." + k: 456 for k in layered.GOLD | layered.STAR_KEYS}

    monkeypatch.setattr(layered, "execute", execute)
    result = defs.resolve_job_def("sync_silver_gold").execute_in_process(raise_on_error=False)
    assert result.success == (failure is None)
    expected = [("silver", None)]
    if failure != "silver":
        expected.append(("gold", "silver-pin"))
    assert calls == expected
    outputs = {event.asset_key for event in result.get_asset_materialization_events()}
    if failure:
        assert not outputs.intersection(layered.GOLD.values())
        assert not outputs if failure == "silver" else outputs == set(layered.SILVER.values())
    else:
        assert result.output_for_node("build_gold_marts", "dashboard_bundle") == "gold-pin"
        assert outputs == set(layered.SILVER.values()) | set(layered.GOLD.values()) | set(
            layered.STAR_KEYS.values()
        ) | {
            layered.AssetKey(["bi", "superset_bundle"]),
        }


def test_filer_is_loopback_only_and_reuses_warehouse():
    config = yaml.safe_load((Path(__file__).resolve().parents[2] / "compose.yaml").read_text())
    storage = config["services"]["storage"]
    assert [p for p in storage["ports"] if str(p).endswith(":8888")] == ["127.0.0.1:8888:8888"]
    assert storage["volumes"] == ["warehouse:/data"]
    assert config["volumes"]["warehouse"]["external"] is True


def test_unconfigured_live_run_fails_before_connecting(monkeypatch):
    monkeypatch.delenv("LAYERED_STORAGE", raising=False)
    engine = Mock()
    monkeypatch.setattr(layered, "_create_pg_engine", engine)
    with pytest.raises(ValueError):
        layered.execute("silver")
    engine.assert_not_called()


def test_manual_shadow_job_is_isolated(monkeypatch, tmp_path):
    from procurement.gold.control.releases import GoldRelease
    from procurement.orchestration import star

    release = GoldRelease("test", {f"{star.BI}.{n}": i for i, n in enumerate(star.OUT, 1)})
    monkeypatch.setattr(
        star, "run", lambda: (dict.fromkeys(star.SOURCES, 42), release, tmp_path / "test.zip")
    )
    assert not defs.get_repository_def().has_job("verify_star_dashboard")
    job = star.defs.resolve_job_def("verify_star_dashboard")
    result = job.execute_in_process()
    assert result.output_for_node("reconcile_star", "explorer") == "test"
    assert {e.asset_key for e in result.get_asset_materialization_events()} == set(
        star.OUT.values()
    ) | {star.KEYS[n] for n in star.SOURCES} | {star.BUNDLE}
    assert all(s.job_name != job.name for s in defs.get_repository_def().schedule_defs)


def test_production_lineage_only_lists_business_inputs():
    graph = defs.resolve_asset_graph()
    paths = {tuple(key.path) for key in graph.get_all_asset_keys()}
    assert ("silver", "release") not in paths
    assert not any(p[0].startswith("shadow") for p in paths)
    for name, inputs in (
        ("fact_procurement_plan", layered.PLAN_INPUTS),
        ("fact_tender_notice", layered.INPUTS),
        ("fact_bidder_activity", layered.INPUTS),
        ("fact_award", layered.RESULT_INPUTS),
    ):
        assert graph.get(layered.STAR_KEYS[name]).parent_keys == {layered.SILVER[i] for i in inputs}
    assert graph.get(layered.STAR_KEYS["fact_economic_indicator"]).parent_keys == {layered.NSO}


def test_gold_cannot_reuse_another_runs_silver_release(monkeypatch):
    execute = Mock()
    monkeypatch.setattr(layered, "execute", execute)
    job = defs.resolve_job_def("sync_silver_gold")
    result = job.execute_in_process(op_selection=["build_gold_marts"], raise_on_error=False)
    assert not result.success
    assert "pin Silver before Gold" in str(result.failure_data_for_node("build_gold_marts").error)
    execute.assert_not_called()
