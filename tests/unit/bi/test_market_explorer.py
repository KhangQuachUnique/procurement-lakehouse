import re

import yaml

from procurement.bi.market_explorer import build_files
from procurement.bi.superset_v4 import COHORT, MONTHLY, NATIONAL, PROVINCES, build_v4_files, ui
from procurement.gold.control.releases import GoldRelease


def test_explorer_is_isolated_and_pinned():
    release = GoldRelease(
        "v4_" + "1" * 32,
        {f"mart.{t}": n for n, t in enumerate((MONTHLY, NATIONAL, PROVINCES, COHORT), 1)},
    )
    docs = [yaml.safe_load(v) for v in build_files(release).values()]
    old = build_v4_files(
        ui.SupersetBundleConfig(catalog="gold", gold_namespace="mart", release=release),
        default_year=2026,
    )
    existing = {
        yaml.safe_load(v)["uuid"]
        for k, v in old.items()
        if k.startswith(("datasets/", "charts/", "dashboards/"))
    }
    assert all(d.get("uuid") not in existing for d in docs)
    sources = {d["uuid"]: d for d in docs if "table_name" in d}
    charts = {d["uuid"]: d for d in docs if "viz_type" in d}
    (dashboard,) = (d for d in docs if "dashboard_title" in d)
    assert not dashboard["published"]
    assert len(sources) == 12 and len(charts) == 69
    for d in sources.values():
        refs = re.findall(r'"gold"\."mart"\."(\w+)" FOR VERSION AS OF (\d+)', d["sql"])
        assert refs and all(
            int(snapshot) == release.snapshots["mart." + table] for table, snapshot in refs
        )
    pos = dashboard["position"]
    assert len(pos["TABS-main"]["children"]) == 6
    assert {v["meta"]["uuid"] for k, v in pos.items() if k.startswith("CHART-")} == set(charts)
    for k, v in pos.items():
        if k.startswith("ROW-"):
            assert sum(pos[item]["meta"]["width"] for item in v["children"]) == 12
    end, start, *_ = dashboard["metadata"]["native_filter_configuration"]
    assert start["cascadeParentIds"] == [end["id"]]
    assert start["scope"] == end["scope"]
    assert start["defaultDataMask"]["filterState"]["value"] == ["Toàn thời gian · từ 2023-01"]
    assert end["defaultDataMask"]["filterState"]["value"] == ["2026-10"]
    assert dashboard["slug"].startswith("market-history-")
    for ds in sources.values():
        fields = {col["column_name"] for col in ds["columns"]}
        if "cutoff" in fields:
            assert "begin_month" in fields
            assert all(
                "count(DISTINCT (begin_month,cutoff))=1" in m["expression"] for m in ds["metrics"]
            )
    for f in dashboard["metadata"]["native_filter_configuration"]:
        target = f["targets"][0]
        assert target["column"]["name"] in {
            c["column_name"] for c in sources[target["datasetUuid"]]["columns"]
        }
        assert not f["controlValues"]["multiSelect"]
        assert all(pos[t]["type"] == "TAB" for t in f["scope"]["rootPath"])
    for c in charts.values():
        source = sources[c["dataset_uuid"]]
        p = c["params"]
        names = p.get("metrics", []) + [p[k] for k in ("x", "y", "metric", "size") if k in p]
        assert names and set(names) <= {m["metric_name"] for m in source["metrics"]}

    for key, label in {
        "plans_n": "Số kế hoạch lựa chọn nhà thầu",
        "lots": "Số lô có giá trúng hợp lệ",
        "posted": "Số thông báo mời thầu",
    }.items():
        card = charts[pos["CHART-history_1_" + key]["meta"]["uuid"]]
        assert card["slice_name"] == label
        assert card["params"]["metric"] == key
        assert card["params"]["y_axis_format"] == ",.0f"
    for card in charts.values():
        if card["viz_type"] == "big_number_total":
            assert card["params"]["subheader"]
            if card["params"]["metric"] in ("budget", "amount", "base", "matched", "saved"):
                assert "nghìn tỷ đồng" in card["params"]["subheader"]


def test_shadow_explorer_never_references_serving_snapshots():
    namespace = "shadow_star_bi"
    release = GoldRelease(
        "v4_preview",
        {f"{namespace}.{t}": n for n, t in enumerate((MONTHLY, NATIONAL, PROVINCES, COHORT), 1)},
    )
    files = build_files(release, namespace=namespace)
    data = [yaml.safe_load(v) for k, v in files.items() if k.startswith("datasets/")]
    assert len(data) == 12
    for d in data:
        assert '"mart"' not in d["sql"]
        assert f'"gold"."{namespace}"' in d["sql"]
        assert "FOR VERSION AS OF" in d["sql"]
