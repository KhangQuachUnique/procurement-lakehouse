from datetime import date

import pytest
import yaml

from procurement.bi.superset_dashboard import SupersetBundleConfig
from procurement.bi.superset_v4 import COHORT, METRICS, MONTHLY, NATIONAL, PROVINCES, build_v4_files
from procurement.gold.annual_v4 import INPUTS, OUTPUTS, PLAN_INPUTS, RESULT_INPUTS, stage_key
from procurement.gold.control.releases import GoldRelease


def test_v4_release_assets():
    cfg = SupersetBundleConfig(
        gold_namespace="shadow_v4",
        release=GoldRelease(
            "test",
            {
                f"shadow_v4.{NATIONAL}": 11,
                f"shadow_v4.{PROVINCES}": 22,
                f"shadow_v4.{MONTHLY}": 33,
                f"shadow_v4.{COHORT}": 44,
            },
        ),
    )
    files = build_v4_files(cfg)
    datasets = [yaml.safe_load(v) for k, v in files.items() if k.startswith("datasets/")]
    assert len(datasets) == 4
    assert {d["sql"].rsplit(" ", 1)[1] for d in datasets} == {"11", "22", "33", "44"}
    charts = [yaml.safe_load(v) for k, v in files.items() if k.startswith("charts/")]
    assert len(charts) == len(METRICS) == 50
    for chart in charts:
        (ds,) = [d for d in datasets if d["uuid"] == chart["dataset_uuid"]]
        assert chart["params"]["metrics"][0] in {m["metric_name"] for m in ds["metrics"]}
    dashboard = next(yaml.safe_load(v) for k, v in files.items() if k.startswith("dashboards/"))
    assert len(dashboard["position"]["TABS-main"]["children"]) == 6
    filters = dashboard["metadata"]["native_filter_configuration"]
    assert filters[0]["defaultDataMask"]["extraFormData"]["filters"] == [
        {"col": "nam", "op": "IN", "val": ["2025"]}
    ]
    assert not filters[0]["controlValues"]["defaultToFirstItem"]
    assert [f["scope"]["rootPath"] for f in filters] == [
        ["TAB-v4-5"],
        ["TAB-v4-5"],
        *[[f"TAB-v4-{i}" for i in range(5)]] * 2,
    ]
    assert all(not c["params"]["show_value"] for c in charts if c["params"]["x_axis"] == "ky")
    with pytest.raises(ValueError):
        build_v4_files(SupersetBundleConfig())


def test_v4_invalidation():
    pins = dict.fromkeys(set(RESULT_INPUTS) | set(INPUTS) | set(PLAN_INPUTS), 1)

    def keys(refs):
        return {m: stage_key(m, refs, "lake", date(2025, 12, 31)) for m in OUTPUTS}

    baseline = keys(pins)
    for source, impacted in [
        ("notice_location", set(OUTPUTS) - {"plans"}),
        ("package_location", {"awards", "plans"}),
        ("opening_submission", {"dashboard", "rounds"}),
        ("award_lot", set(OUTPUTS) - {"plans"}),
    ]:
        changed = keys({**pins, source: 2})
        assert {m for m in OUTPUTS if baseline[m] != changed[m]} == impacted
    with pytest.raises(ValueError):
        keys({**pins, "notice_revision": None})


def test_serving_bundle_is_draft_on_dedicated_trino():
    tables = (NATIONAL, PROVINCES, MONTHLY, COHORT)
    cfg = SupersetBundleConfig(
        catalog="gold",
        gold_namespace="mart",
        release=GoldRelease("v4_" + "f" * 32, {f"mart.{t}": i for i, t in enumerate(tables, 1)}),
    )
    bundle = build_v4_files(cfg, default_year=2026)
    docs = {k: yaml.safe_load(v) for k, v in bundle.items()}
    (db,) = [v for k, v in docs.items() if k.startswith("databases/")]
    assert db["sqlalchemy_uri"] == "trino://superset@procurement-green-trino:8080/gold"
    (dash,) = [v for k, v in docs.items() if k.startswith("dashboards/")]
    assert dash["published"] is False and "Shadow" not in dash["description"]
    assert all(
        'FROM "gold"."mart".' in d["sql"] and " FOR VERSION AS OF " in d["sql"]
        for k, d in docs.items()
        if k.startswith("datasets/")
    )
    with pytest.raises(ValueError):
        build_v4_files(SupersetBundleConfig(gold_namespace="mart", release=cfg.release))


def test_market_grid_and_filter_defaults():
    tables = (NATIONAL, PROVINCES, MONTHLY, COHORT)
    cfg = SupersetBundleConfig(
        catalog="gold",
        gold_namespace="mart",
        release=GoldRelease("v4_" + "a" * 32, {f"mart.{t}": i for i, t in enumerate(tables, 1)}),
    )
    docs = {k: yaml.safe_load(v) for k, v in build_v4_files(cfg, default_year=2026).items()}
    (dash,) = (v for k, v in docs.items() if k.startswith("dashboards/"))
    charts = [v for k, v in docs.items() if k.startswith("charts/")]
    assert len(charts) == 51
    assert {c["viz_type"] for c in charts} == {
        "big_number_total",
        "table",
        "echarts_timeseries_line",
        "echarts_timeseries_bar",
    }
    assert {
        m for c in charts for m in c["params"].get("metrics", [c["params"].get("metric")])
    } == set(METRICS)
    pos = dash["position"]
    assert {v["meta"]["uuid"] for k, v in pos.items() if k.startswith("CHART-")} == {
        c["uuid"] for c in charts
    }
    for k, row in pos.items():
        if k.startswith("ROW-"):
            assert sum(pos[n]["meta"]["width"] for n in row["children"]) == 12
    market, month, local, province = dash["metadata"]["native_filter_configuration"]
    for f, year in ((market, "2026"), (local, "2025")):
        assert f["defaultDataMask"]["filterState"]["value"] == [year]
        assert not f["controlValues"]["multiSelect"]
    assert local["scope"] == province["scope"]
    assert month["scope"] == market["scope"]
    assert set(local["scope"]["rootPath"]).isdisjoint(market["scope"]["rootPath"])
