from unittest.mock import MagicMock

import pytest

from procurement.orchestration import layered


def test_green_rejects_legacy_and_shadow(monkeypatch):
    monkeypatch.setenv("LAYERED_STORAGE", "true")
    monkeypatch.setenv("OBJECT_STORAGE_BUCKET", "bronze")
    monkeypatch.setenv("OBJECT_STORAGE_ENDPOINT", "http://127.0.0.1:38333")
    monkeypatch.setenv("ICEBERG_CATALOG_URI", "http://127.0.0.1:38181")
    for database in ("r5_shadow", "procurement"):
        monkeypatch.setenv("APP_DATABASE_URL", "postgresql://127.0.0.1:35432/" + database)
        with pytest.raises(ValueError, match="isolated"):
            layered.settings()
    monkeypatch.setenv("APP_DATABASE_URL", "postgresql://127.0.0.1:35432/procurement_green")
    assert layered.settings().iceberg_namespace == "vneps"
    monkeypatch.setenv("OBJECT_STORAGE_ENDPOINT", "http://localhost:8333")
    with pytest.raises(ValueError, match="isolated"):
        layered.settings()


def test_missing_days_do_not_publish(monkeypatch):
    publish = MagicMock()
    monkeypatch.setattr(layered, "publish", publish)
    monkeypatch.setattr(layered, "ReceiptStore", MagicMock())
    monkeypatch.setattr(
        layered, "resolve_bronze_date_bounds", lambda *a, **kw: (layered.FIRST, layered.YTD)
    )
    monkeypatch.setattr(layered, "resolve_bronze_manifests", lambda *a: {})
    with pytest.raises(ValueError, match="Incomplete Bronze"):
        layered.sync_silver(None, None, None)
    publish.assert_not_called()


def test_live_fill_oldest_gaps_before_refresh(monkeypatch):
    from datetime import date, timedelta

    start = date(2026, 11, 1)
    monkeypatch.setattr(layered, "FIRST", start)
    end = start + timedelta(days=9)
    complete = {
        (s.bronze_resource, start + timedelta(days=i))
        for s in layered.SPECS.values()
        for i in range(10)
    }
    assert layered.daily_dates(complete, end) == [
        (start + timedelta(days=i), True) for i in (7, 8, 9)
    ]
    gaps = complete - {("project", start + timedelta(days=i)) for i in (1, 2, 4, 5)}
    assert layered.daily_dates(gaps, end) == [(start + timedelta(days=i), False) for i in (1, 2, 4)]
    assert layered.daily_dates(set(), start - timedelta(days=1)) == []


def test_production_graph_excludes_legacy_writers(monkeypatch):
    from procurement.orchestration.definitions import (
        bid_opening_watcher_job,
        bronze_assets,
        bronze_job,
        object_storage,
    )

    monkeypatch.setattr(layered, "settings", lambda: None)
    defs = layered.live_definitions(
        bronze_assets, bronze_job, bid_opening_watcher_job, object_storage
    )
    repo = defs.get_repository_def()
    assert {j.name for j in repo.get_all_jobs()} == {
        "__ASSET_JOB",
        "bronze_backfill_job",
        "sync_silver_gold",
        "verify_release",
        "bid_opening_watcher_job",
    }
    assert {s.name for s in repo.schedule_defs} == {
        "bronze_daily_schedule",
        "opening_daily",
        "layered_daily",
    }


def test_table_dependencies_are_scoped():
    assert len(layered.SILVER) == 21
    assert layered.SOURCES["project_revision"] == {layered.AssetKey("bronze_project")}
    assert len(layered.SOURCES["silver_quarantine"]) == 6
    dep = layered.build_gold_marts.asset_deps
    assert layered.NSO in dep[layered.GOLD["v4_province_year"]]
    assert layered.SILVER["plan_revision"] in dep[layered.GOLD["v4_country_month"]]
    assert layered.SILVER["project_revision"] not in dep[layered.GOLD["v4_bidder_cohort"]]
    assert dep[layered.AssetKey(["bi", "superset_bundle"])] == set(layered.GOLD.values())
