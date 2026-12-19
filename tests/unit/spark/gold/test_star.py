from collections import Counter
from pathlib import Path

import pytest

from procurement.gold.period_v4 import START, YTD
from procurement.gold.star import REGIONS, TABLES, geographies
from tests.validation.star_check import KEYS, MONTHS
from tests.validation.star_shadow import NAMESPACE


def test_vn34_assigns_one_region_per_province():
    rows = geographies()
    assert len({r[0] for r in rows}) == len(rows) == 37
    assert sorted(Counter(r[3] for r in rows if r[4] == "PROVINCE").values()) == [3, 5, 5, 6, 6, 9]
    assert all(r[3] is None for r in rows if r[4] != "PROVINCE")
    assert {r[1] for r in rows if r[3] == "Đồng bằng sông Hồng"} == {
        "01",
        "22",
        "24",
        "31",
        "33",
        "37",
    }


def test_duplicate_region_rejected(monkeypatch):
    monkeypatch.setitem(REGIONS, "Đông Nam Bộ", "75 79 80 01")
    with pytest.raises(ValueError, match="coverage"):
        geographies()


def test_shadow_views_are_create_only_and_match_validation_contract():
    statements = (
        Path("src/procurement/gold/star_views.sql").read_text().strip().rstrip(";").split(";")
    )
    assert NAMESPACE.startswith("gold.shadow_")
    assert all(s.strip().startswith("CREATE VIEW " + NAMESPACE + ".") for s in statements)
    assert {s.split()[2].split(".")[-1] for s in statements} == set(KEYS) - set(TABLES)
    assert all(str(d) in statements[0] for d in (START, YTD))


def test_notice_metrics_keep_separate_event_clocks():
    assert {field for table, field, *_ in MONTHS if table == "fact_tender_notice"} == {
        "first_publication_date",
        "opening_date",
        "comparison_date",
    }


def test_star_comparison_tolerates_only_float_noise():
    from decimal import Decimal

    from procurement.gold.star_serving import compare

    row = {
        "observation_year": 2026,
        "release_id": "a",
        "amount": Decimal("500000000000000.00"),
        "share": 0.5,
    }
    compare([row], [dict(row, release_id="b", share=0.500000000000001)])
    for invalid in (
        [],
        [row, row],
        [dict(row, amount=row["amount"] + Decimal("0.01"))],
        [dict(row, share=None)],
        [dict(row, extra=1)],
    ):
        with pytest.raises(ValueError):
            compare([row], invalid)


def test_incremental_star_rebuilds_only_dependent_facts(tmp_path, monkeypatch):
    import json
    from unittest.mock import Mock

    from procurement.gold import star_serving as serving
    from procurement.gold.annual_v4 import INPUTS, PLAN_INPUTS, RESULT_INPUTS

    snapshots = dict.fromkeys(set(INPUTS + PLAN_INPUTS + RESULT_INPUTS), 1)
    keys = serving.dependencies(snapshots, "a")
    refs = dict.fromkeys(TABLES, 123)
    path = tmp_path / f"{serving.BI}.json"
    path.write_text(json.dumps({"inputs": refs, "dependencies": keys}))
    spark = Mock()
    build = Mock()
    monkeypatch.setattr(serving, "build", build)
    assert serving.prepare(spark, tmp_path, {"nso": "a"}, snapshots) == (refs, keys)
    spark.sql.assert_not_called()
    build.assert_not_called()
    for source, affected in [
        ("plan_revision", {"fact_procurement_plan"}),
        ("opening_revision", {"fact_tender_notice", "fact_bidder_activity"}),
        ("award_contractor", {"fact_tender_notice", "fact_bidder_activity", "fact_award"}),
    ]:
        changed = serving.dependencies({**snapshots, source: 2}, "a")
        assert {k for k in keys if keys[k] != changed[k]} == affected
    build.return_value.isEmpty.return_value = True
    with pytest.raises(ValueError, match="Empty refresh"):
        serving.prepare(spark, tmp_path, {"nso": "b"}, snapshots)
    assert build.call_args.args[1] == "fact_economic_indicator"
    spark.sql.assert_not_called()
    assert json.loads(path.read_text())["inputs"] == refs


def test_star_refuses_inactive_candidate_before_spark(tmp_path, monkeypatch):
    import json
    from unittest.mock import Mock

    from procurement.gold import star_serving as serving
    from procurement.gold.control.releases import GoldRelease

    (tmp_path / "gold.json").write_text(
        json.dumps({"release": "expected", "pins": {"mart.v4_country_month": 3}})
    )
    store = Mock()
    monkeypatch.setattr(serving, "GoldReleaseStore", lambda _: store)
    spark = Mock()
    for active in (
        None,
        GoldRelease("wrong", {"mart.v4_country_month": 3}),
        GoldRelease("expected", {"mart.v4_country_month": 4}),
    ):
        store.active.return_value = active
        with pytest.raises(ValueError, match="inactive"):
            serving.refresh(spark, None, tmp_path)
    assert not spark.mock_calls


def test_promotion_resumes_only_expected_descendants(monkeypatch):
    from types import SimpleNamespace

    from procurement.gold import star_serving as serving

    monkeypatch.setattr(serving, "TABLES", ("fact_award",))

    class Catalog:
        main = 13
        calls = 0

        def sql(self, sql):
            self.statement = sql
            if sql.startswith("CALL"):
                assert "gold.system.fast_forward('mart.fact_award', 'main', 'star_" in sql
                self.calls += 1
                self.main = 21
            return self

        def collect(self):
            return [
                SimpleNamespace(name="main", snapshot_id=self.main),
                SimpleNamespace(name="star_" + "a" * 32, snapshot_id=21),
            ]

        def first(self):
            return (self.main,)

    spark = Catalog()
    prior = {"fact_award": 13}
    target = {"fact_award": 21}
    serving.advance(spark, prior, target)
    serving.advance(spark, prior, target)
    assert spark.calls == 1
    spark.main = 34
    with pytest.raises(ValueError, match="Unexpected main"):
        serving.advance(spark, prior, target)
    assert spark.calls == 1
