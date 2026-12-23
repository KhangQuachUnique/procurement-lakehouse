import re

import pytest

from procurement.bi.star_sql import CLUSTER_COLUMNS, queries
from procurement.gold.marts.province_cluster import FEATURES, GROUPS
from procurement.gold.star_tables import TABLES

SQL = queries("gold.test")


@pytest.mark.parametrize("name", SQL)
def test_dashboard_reads_known_gold_tables_and_embeds_no_data(name):
    sql = SQL[name]
    used = set(re.findall(r"gold\.test\.(\w+)", sql))
    assert used and used <= set(TABLES)
    assert "json_parse" not in sql and "silver" not in sql and "{ns}" not in sql
    assert len(sql) < 6000


def test_clustered_columns_exist_in_the_mart():
    assert set(CLUSTER_COLUMNS.values()) <= set(FEATURES)


def test_group_names_come_from_code_not_from_stored_rows():
    for name in ("market_geography", "groups6_points"):
        assert "cluster_name" not in SQL[name]
        assert all(
            f"WHEN {number} THEN '{label}'" in SQL[name] for number, label in GROUPS.values()
        )


def test_every_fact_and_dimension_serves_the_dashboard():
    used = {t for sql in SQL.values() for t in re.findall(r"gold\.test\.(\w+)", sql)}
    assert {t for t in TABLES if t.startswith("dim_")} <= used
    assert set(TABLES) - used == {
        "fact_economic_indicator",  # đi vào dashboard qua mart năm và K-Means
        "mart_bidder_retention",
        "mart_national_monthly",
        "mart_province_yearly",
    }
