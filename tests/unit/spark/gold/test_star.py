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
