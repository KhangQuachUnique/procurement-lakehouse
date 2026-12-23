import json
import runpy
from pathlib import Path


def test_guard_only_rejects_old_filter_autosaves():
    config = Path(__file__).resolve().parents[3] / "infra/superset/superset_config.py"
    stale = runpy.run_path(str(config))["_stale_competition_save"]
    filters = [
        {"id": "NATIVE_FILTER-xp-" + key, "scope": {"rootPath": ["TAB-xp-2"]}}
        for key in ("cutoff", "begin_month", "nam", "bid_province", "vung", "dia_ban")
    ]

    def request():
        return {"json_metadata": json.dumps({"native_filter_configuration": filters})}

    assert stale(request())
    assert not stale({**request(), "position_json": "{}"})
    assert not stale({"json_metadata": "bad"})
    filters[0]["scope"]["rootPath"] = ["TAB-xp-0"]
    assert not stale(request())
    filters.extend({"id": "NATIVE_FILTER-xp-" + field} for field in ["comp_year", "comp_province"])
    assert not stale(request())
    for item in filters[-2:]:
        item["scope"] = {"rootPath": ["TAB-xp-2"]}
    assert stale(request())
    assert not stale({**request(), "position_json": "{}"})
    filters.append({"id": "NATIVE_FILTER-xp-profile_year"})
    assert not stale(request())
    filters[-1]["scope"] = {"rootPath": ["TAB-xp-5"]}
    assert stale(request())
    filters.append({"id": "NATIVE_FILTER-xp-saving_province"})
    assert not stale(request())
    filters[-1]["scope"] = {"rootPath": ["TAB-xp-3"]}
    assert stale(request())
    filters.extend({"id": "NATIVE_FILTER-xp-progress_" + key} for key in ("place", "field", "form"))
    assert stale(request())
    assert not stale({**request(), "position_json": "{}"})
    filters.append({"id": "NATIVE_FILTER-xp-tinh_so_sanh"})
    assert not stale(request())
