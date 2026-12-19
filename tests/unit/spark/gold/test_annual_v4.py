from datetime import date

import pytest

from procurement.gold import annual_v4 as annual
from tests.unit.spark.gold import test_phase3a_demand_notice_award as phase3a

spark = phase3a.spark


def test_incremental_groups_equal_fresh_replay(spark, monkeypatch, tmp_path):
    refs = dict.fromkeys(
        set(annual.INPUTS) | set(annual.RESULT_INPUTS) | set(annual.PLAN_INPUTS), 1
    )
    calls = []

    def stage(session, catalog, pins, target, boundary, release, end, mode, *args):
        calls.append(mode)
        for name in annual.OUTPUTS[mode]:
            data = [
                (
                    release,
                    end,
                    pins["package_location"] if mode == "awards" else pins["opening_revision"],
                )
            ]
            session.createDataFrame(
                data, "release_id string,as_of date, amount long"
            ).write.parquet((target / name).as_posix())

    monkeypatch.setattr(annual, "run_awards", stage)
    monkeypatch.setattr(annual, "run_rounds", stage)

    def run(cache):
        return {
            k: v.collect()
            for k, v in annual.reduce_annual(
                spark, tmp_path / "Dự án" / cache, refs, end=date(2025, 12, 31)
            ).items()
        }

    original = run("inc")
    calls.clear()
    assert original == run("inc") and not calls
    refs["package_location"] = 2
    updated = run("inc")
    assert calls == ["awards", "plans"]
    assert updated != original and updated == run("full")
    refs.pop("award_lot")
    with pytest.raises(ValueError):
        run("inc")


def test_missing_stage_files_are_not_installed(monkeypatch, tmp_path):
    refs = dict.fromkeys(
        set(annual.INPUTS) | set(annual.RESULT_INPUTS) | set(annual.PLAN_INPUTS), 1
    )
    monkeypatch.setattr(annual, "run_awards", lambda *args: None)
    with pytest.raises(ValueError, match="Incomplete annual stage awards"):
        annual.reduce_annual(None, tmp_path, refs, end=date(2025, 12, 31))
    assert all(path.name.startswith(".stage-") for path in tmp_path.iterdir())
