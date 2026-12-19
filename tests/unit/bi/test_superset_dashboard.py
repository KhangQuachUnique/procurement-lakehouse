"""Unit tests for Trino + Apache Superset (`--profile bi`) dashboard bundle and infra."""

from __future__ import annotations

import importlib.util
import os
import re
import subprocess
import sys
import zipfile
from pathlib import Path
from typing import Any

import jinja2
import pytest
import yaml

from procurement.bi.superset_dashboard import (
    DEFAULT_DURATION_METRIC_LABEL,
    SupersetBundleConfig,
    build_bundle_files,
    export_bundle_zip,
)
from procurement.gold.control.releases import GoldRelease
from procurement.gold.marts.schema import MART_SPECS

REPO_ROOT = Path(__file__).resolve().parents[3]
TRINO_ENTRYPOINT = REPO_ROOT / "infra" / "trino" / "entrypoint.sh"
SUPERSET_CONFIG_PATH = REPO_ROOT / "infra" / "superset" / "superset_config.py"

EXPECTED_DIM_DATASETS = {
    "bi_dim_date",
    "bi_dim_sector",
    "bi_dim_geography",
    "bi_dim_method",
    "bi_dim_duration_metric",
}

EXPECTED_ANALYTICAL_DATASETS = {
    "bi_demand_daily",
    "bi_award_daily",
    "bi_overview_monthly",
    "bi_competition_daily",
    "bi_competition_insight",
    "bi_savings_daily",
    "bi_duration_daily",
    "bi_supplier_daily",
    "bi_supplier_cr10_overall",
    "bi_supplier_cr10_by_sector",
    "bi_quality_coverage_monthly",
    "bi_quality_sector_rates",
}

EXPECTED_TABS = [
    ("TAB-overview", "Tổng quan thị trường"),
    ("TAB-competition", "Mức độ cạnh tranh"),
    ("TAB-savings", "Tiết kiệm & Chênh lệch giá"),
    ("TAB-duration", "Thời gian quy trình"),
    ("TAB-suppliers", "Thị trường nhà cung cấp"),
    ("TAB-quality", "Chất lượng dữ liệu"),
]


def _load_bundle_zip(tmp_path: Path) -> tuple[Path, dict[str, dict[str, Any]]]:
    zip_path = export_bundle_zip(tmp_path / "bundle.zip")
    docs: dict[str, dict[str, Any]] = {}
    with zipfile.ZipFile(zip_path) as zf:
        for name in zf.namelist():
            # Superset's get_contents_from_bundle strips the top-level folder prefix.
            assert "/" in name, f"Bundle entry must have top-level folder prefix: {name}"
            rel_name = name.split("/", 1)[1]
            docs[rel_name] = yaml.safe_load(zf.read(name).decode("utf-8"))
    return zip_path, docs


def test_bundle_completeness_strict_v1_schema_and_uuid_integrity(tmp_path: Path) -> None:
    _, docs = _load_bundle_zip(tmp_path)

    assert "metadata.yaml" in docs
    assert docs["metadata.yaml"]["version"] == "1.0.0"
    assert docs["metadata.yaml"]["type"] == "Dashboard"

    db_paths = [p for p in docs if p.startswith("databases/")]
    ds_paths = [p for p in docs if p.startswith("datasets/")]
    ch_paths = [p for p in docs if p.startswith("charts/")]
    dash_paths = [p for p in docs if p.startswith("dashboards/")]

    assert len(db_paths) == 1
    assert len(ds_paths) == 17
    assert len(ch_paths) == 44
    assert len(dash_paths) == 1

    db_doc = docs[db_paths[0]]
    db_uuid = db_doc["uuid"]
    assert db_doc["database_name"] == "Trino Lakehouse"
    assert db_doc["sqlalchemy_uri"] == "trino://superset@trino:8080/lake"

    ds_names = {docs[p]["table_name"] for p in ds_paths}
    assert ds_names == (EXPECTED_DIM_DATASETS | EXPECTED_ANALYTICAL_DATASETS)

    ds_uuids: set[str] = set()
    for path in ds_paths:
        ds = docs[path]
        assert "is_physical" not in ds
        assert "catalog" not in ds
        assert ds["database_uuid"] == db_uuid
        assert ds["schema"] == "gold_spark"
        assert ds["sql"]
        for col in ds["columns"]:
            assert col["extra"] is None
        for met in ds["metrics"]:
            assert met["extra"] is None
        ds_uuids.add(ds["uuid"])

    chart_uuids: set[str] = set()
    for path in ch_paths:
        ch = docs[path]
        assert ch["dataset_uuid"] in ds_uuids
        assert ch["params"]["viz_type"] == ch["viz_type"]
        assert ch["params"]["time_range"] == "No filter"
        assert ch["params"]["color_scheme"] == "procurement_enterprise"
        chart_uuids.add(ch["uuid"])

    dash = docs[dash_paths[0]]
    assert "position_json" not in dash
    position = dash["position"]
    meta = dash["metadata"]

    dash_chart_nodes = [n for n in position.values() if isinstance(n, dict) and n.get("type") == "CHART"]
    dash_md_nodes = [n for n in position.values() if isinstance(n, dict) and n.get("type") == "MARKDOWN"]
    assert len(dash_chart_nodes) == 44
    assert len(dash_md_nodes) == 1
    assert {n["meta"]["uuid"] for n in dash_chart_nodes} == chart_uuids

    for nf in meta["native_filter_configuration"]:
        assert "scopes" not in nf
        assert "scope" in nf
        assert nf["targets"][0]["datasetUuid"] in ds_uuids


def test_dashboard_tabs_grid_and_native_filters(tmp_path: Path) -> None:
    _, docs = _load_bundle_zip(tmp_path)
    dash = next(docs[p] for p in docs if p.startswith("dashboards/"))
    position = dash["position"]
    meta = dash["metadata"]

    tabs_node = position["TABS-main"]
    assert tabs_node["children"] == [tab_id for tab_id, _ in EXPECTED_TABS]
    for tab_id, expected_title in EXPECTED_TABS:
        assert position[tab_id]["meta"]["text"] == expected_title

    # Validate tree parent/child consistency & row width <= 12
    for node_id, node in position.items():
        if not isinstance(node, dict):
            continue
        for child_id in node.get("children", []):
            assert child_id in position
            child = position[child_id]
            assert child["parents"][-1] == node_id
        if node.get("type") == "ROW":
            total_width = sum(position[cid]["meta"]["width"] for cid in node["children"])
            assert 1 <= total_width <= 12, f"{node_id} width={total_width}"

    valid_scope_ids = {"ROOT_ID", *(tab_id for tab_id, _ in EXPECTED_TABS)}
    filters_by_name = {nf["name"]: nf for nf in meta["native_filter_configuration"]}
    assert set(filters_by_name) == {
        "Tháng",
        "Lĩnh vực",
        "Địa phương theo nguồn",
        "Phương thức",
        "Chỉ số thời gian (chọn một)",
    }
    for nf in filters_by_name.values():
        assert set(nf["scope"]["rootPath"]).issubset(valid_scope_ids)

    dur_filter = filters_by_name["Chỉ số thời gian (chọn một)"]
    assert dur_filter["controlValues"]["multiSelect"] is False
    assert dur_filter["defaultDataMask"]["filterState"]["value"] == [DEFAULT_DURATION_METRIC_LABEL]


def test_sql_references_match_mart_schema_and_jinja_renders_safely() -> None:
    files = build_bundle_files()
    env = jinja2.Environment()

    table_ref_re = re.compile(r'"lake"\."gold_spark"\."([a-z0-9_]+)"')
    dataset_files = [k for k in files if k.startswith("datasets/")]
    assert len(dataset_files) == 17

    jinja_tested = 0
    for ds_file in dataset_files:
        ds = yaml.safe_load(files[ds_file])
        sql_text = ds["sql"]
        referenced_tables = set(table_ref_re.findall(sql_text))
        assert referenced_tables, f"{ds['table_name']} has no Iceberg table references"
        assert referenced_tables <= set(MART_SPECS), (
            f"{ds['table_name']} references unknown mart tables: {referenced_tables - set(MART_SPECS)}"
        )

        # Render both empty filters and single-quoted filters via Jinja2
        empty_rendered = env.from_string(sql_text).render(filter_values=lambda _name: [])
        assert "{{" not in empty_rendered and "{%" not in empty_rendered

        populated_rendered = env.from_string(sql_text).render(
            filter_values=lambda name: ["L'Oreal"] if name in ("sector_name", "province_name", "method_category", "year_month") else []
        )
        assert "{{" not in populated_rendered and "{%" not in populated_rendered
        if "filter_values(" in sql_text:
            jinja_tested += 1
            assert "'L''Oreal'" in populated_rendered

    assert jinja_tested == 3


def test_bundle_uuids_and_files_are_deterministic_and_cli_runs(tmp_path: Path) -> None:
    cfg = SupersetBundleConfig()
    f1 = build_bundle_files(cfg)
    f2 = build_bundle_files(cfg)

    for key in f1:
        if key == "metadata.yaml":
            continue
        assert f1[key] == f2[key]

    out_zip = tmp_path / "cli_out.zip"
    res = subprocess.run(
        [sys.executable, "-m", "procurement.bi.superset_dashboard", "--output", str(out_zip)],
        capture_output=True,
        text=True,
        check=True,
    )
    assert out_zip.is_file()
    assert "17 datasets, 44 charts, 6 tabs" in res.stdout


def test_pinned_bundle_has_one_snapshot_per_relation_and_separate_asset_ids() -> None:
    refs = {f"shadow_mart.{table}": snap for snap, table in enumerate(MART_SPECS, 1)}
    releases = (GoldRelease("gold_old", refs), GoldRelease("gold_new", refs))
    asset_ids = []
    for release in releases:
        docs = {
            path: yaml.safe_load(doc)
            for path, doc in build_bundle_files(
                SupersetBundleConfig(gold_namespace="shadow_mart", release=release)
            ).items()
        }
        datasets = [doc for path, doc in docs.items() if path.startswith("datasets/")]
        charts = [doc for path, doc in docs.items() if path.startswith("charts/")]
        dashboard = next(doc for path, doc in docs.items() if path.startswith("dashboards/"))
        assert (len(datasets), len(charts)) == (17, 44)
        ds_ids = {doc["uuid"] for doc in datasets}
        chart_ids = {doc["uuid"] for doc in charts}
        assert {doc["dataset_uuid"] for doc in charts} <= ds_ids
        assert {
            node["meta"]["uuid"] for node in dashboard["position"].values()
            if isinstance(node, dict) and node.get("type") == "CHART"
        } == chart_ids
        for native_filter in dashboard["metadata"]["native_filter_configuration"]:
            assert {target["datasetUuid"] for target in native_filter["targets"]} <= ds_ids
        for dataset in datasets:
            refs_found = re.findall(
                r'"lake"\."shadow_mart"\."(\w+)"(?: FOR VERSION AS OF (\d+))?',
                dataset["sql"],
            )
            assert refs_found
            assert all(snapshot == str(refs[f"shadow_mart.{table}"]) for table, snapshot in refs_found)
            assert dataset["table_name"].endswith(f"__{release.run_id}")
        asset_ids.append(ds_ids | chart_ids | {dashboard["uuid"]})

    assert not asset_ids[0] & asset_ids[1]
    with pytest.raises(KeyError, match="shadow_mart"):
        build_bundle_files(SupersetBundleConfig(gold_namespace="shadow_mart", release=GoldRelease("bad", {})))


def test_trino_entrypoint_syntax_and_rendered_properties(tmp_path: Path) -> None:
    subprocess.run(["bash", "-n", str(TRINO_ENTRYPOINT)], check=True)

    etc_dir = tmp_path / "etc"
    data_dir = tmp_path / "data"
    env = os.environ.copy()
    env.update(
        {
            "TRINO_RENDER_ONLY": "true",
            "TRINO_ETC_DIR": str(etc_dir),
            "TRINO_DATA_DIR": str(data_dir),
            "ICEBERG_CATALOG_NAME": "lake",
            "ICEBERG_CATALOG_URI": "http://object-storage:8181",
            "ICEBERG_WAREHOUSE": "s3://warehouse",
            "OBJECT_STORAGE_ENDPOINT": "http://object-storage:8333",
            "OBJECT_STORAGE_ACCESS_KEY": "test_key",
            "OBJECT_STORAGE_SECRET_KEY": "test_secret",
        }
    )
    subprocess.run(["bash", str(TRINO_ENTRYPOINT)], env=env, check=True)

    for name in ("node.properties", "jvm.config", "config.properties", "log.properties"):
        assert (etc_dir / name).is_file()

    cat_props = (etc_dir / "catalog" / "lake.properties").read_text(encoding="utf-8")
    assert "connector.name=iceberg" in cat_props
    assert "iceberg.catalog.type=rest" in cat_props
    assert "iceberg.rest-catalog.uri=http://object-storage:8181" in cat_props
    assert "fs.native-s3.enabled=true" in cat_props
    assert "s3.path-style-access=true" in cat_props
    assert "s3.endpoint=http://object-storage:8333" in cat_props
    assert "s3.aws-access-key=test_key" in cat_props


def test_superset_config_env_overrides_and_theme(monkeypatch) -> None:
    monkeypatch.setenv("SUPERSET_POSTGRES_USER", "bi_user")
    monkeypatch.setenv("SUPERSET_POSTGRES_PASSWORD", "s3cr3t@1")
    monkeypatch.setenv("SUPERSET_POSTGRES_HOST", "pg.internal")
    monkeypatch.setenv("SUPERSET_POSTGRES_PORT", "5433")
    monkeypatch.setenv("SUPERSET_POSTGRES_DB", "superset_meta")
    monkeypatch.setenv("SUPERSET_SECRET_KEY", "custom-secret")

    spec = importlib.util.spec_from_file_location("superset_config_test", SUPERSET_CONFIG_PATH)
    assert spec is not None and spec.loader is not None
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)

    assert mod.SQLALCHEMY_DATABASE_URI == (
        "postgresql+psycopg2://bi_user:s3cr3t%401@pg.internal:5433/superset_meta"
    )
    assert mod.SECRET_KEY == "custom-secret"
    assert mod.FEATURE_FLAGS["ENABLE_TEMPLATE_PROCESSING"] is True
    assert mod.DEFAULT_TIME_FILTER == "No filter"
    scheme_ids = {s["id"] for s in mod.EXTRA_CATEGORICAL_COLOR_SCHEMES}
    assert "procurement_enterprise" in scheme_ids
