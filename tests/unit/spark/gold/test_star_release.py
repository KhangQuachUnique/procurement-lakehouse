import json
from types import SimpleNamespace
from unittest.mock import Mock

import pytest

from procurement.gold import star_release as release
from procurement.gold.annual_v4 import INPUTS, PLAN_INPUTS, RESULT_INPUTS
from procurement.gold.star_tables import TABLES

SNAPSHOTS = dict.fromkeys({*INPUTS, *PLAN_INPUTS, *RESULT_INPUTS}, 1)


def manifest(nso="a"):
    refs = dict.fromkeys(release.ORDER, 10)
    keys = {n: release.dependency(n, SNAPSHOTS, nso, refs) for n in release.ORDER}
    return {"release": "old", "silver": "s", "nso": nso, "inputs": refs, "dependencies": keys}


def test_every_table_has_a_key_and_is_built_after_its_inputs():
    assert set(release.ORDER) == set(TABLES) == set(release.KEYS)
    seen = set()
    for name in release.ORDER:
        assert set(release.UPSTREAM.get(name, ())) <= seen
        seen.add(name)


@pytest.fixture
def writer(monkeypatch):
    """Giả lập Iceberg: mỗi lần ghi nhánh trả về một snapshot mới."""
    built, ids = [], iter(range(100, 200))
    frame = Mock()
    frame.isEmpty.return_value = False
    monkeypatch.setattr(release, "F", Mock())
    monkeypatch.setattr(release, "disk", lambda f: f)
    monkeypatch.setattr(release, "head", lambda *a: next(ids))
    monkeypatch.setattr(release, "make", lambda spark, name, *a: built.append(name) or frame)
    return SimpleNamespace(built=built, frame=frame)


def test_unchanged_inputs_rebuild_nothing(writer, tmp_path):
    prior = manifest()
    refs, keys = release.rebuild(Mock(), tmp_path, SNAPSHOTS, {"nso": "a"}, prior)
    assert (refs, keys, writer.built) == (prior["inputs"], prior["dependencies"], [])


def test_changed_plan_rebuilds_only_its_descendants(writer, tmp_path):
    changed = {**SNAPSHOTS, "plan_revision": 2}
    release.rebuild(Mock(), tmp_path, changed, {"nso": "a"}, manifest())
    assert writer.built == [
        "fact_procurement_plan",
        "fact_tender_notice",
        "dim_sector",
        "dim_procurement_method",
        "mart_national_monthly",
        "mart_national_yearly",
        "mart_province_yearly",
        "mart_province_cluster",
    ]


def test_empty_refresh_is_refused(writer, tmp_path):
    writer.frame.isEmpty.return_value = True
    spark = Mock()
    with pytest.raises(ValueError, match="Empty refresh"):
        release.rebuild(spark, tmp_path, SNAPSHOTS, {"nso": "b"}, manifest())
    spark.sql.assert_not_called()


def test_changed_groups_keep_the_previous_clusters(monkeypatch, writer, tmp_path):
    def make(spark, name, *args):
        if name == "mart_province_cluster":
            raise ValueError("Clusters changed")
        return writer.frame

    monkeypatch.setattr(release, "make", make)
    prior = manifest()
    refs, keys = release.rebuild(Mock(), tmp_path, SNAPSHOTS, {"nso": "b"}, prior)
    assert refs["mart_province_cluster"] == 10 and refs["mart_province_yearly"] > 10
    assert keys["mart_province_cluster"] == prior["dependencies"]["mart_province_cluster"]


def test_interrupted_promotion_finishes_before_new_work(monkeypatch, tmp_path):
    doc = manifest()
    path = tmp_path / f"{release.MANIFEST}.json"
    path.write_text(json.dumps({**doc, "previous": {"x": 1}}))
    advance, guard = Mock(), Mock()
    monkeypatch.setattr(release, "advance", advance)

    def record(root, key, value):
        path.write_text(json.dumps(value))

    run, refs = release.refresh(Mock(), None, tmp_path, SNAPSHOTS, "s", "a", guard, record)
    assert (run, refs) == ("old", doc["inputs"])
    assert advance.call_args.args[1:] == ({"x": 1}, doc["inputs"])
    assert json.loads(path.read_text()) == doc
    guard.assert_called_once()
