"""Read-only comparison with four pinned marts. Optional create-only Trino views."""

import argparse
import json
from pathlib import Path
from time import monotonic

from procurement.gold.star import TABLES
from tests.validation.gold_o01_shadow import trino_query
from tests.validation.star_shadow import NAMESPACE

KEYS = {
    "fact_procurement_plan": "plan_key",
    "fact_award": "result_id,award_lot_id",
    "fact_tender_notice": "notice_business_key",
    "fact_bidder_activity": "bidder_key,activity_month",
    "fact_economic_indicator": "geography_key,observation_year,indicator_code",
    "dim_geography": "geography_key",
    "dim_date": "date_key",
    "dim_sector": "sector_key",
    "dim_procurement_method": "method_key",
    "vw_bidder_cohort": "observation_year,first_year",
}
VIEWS = sorted(set(KEYS) - set(TABLES))
MONTHS = [
    (
        "fact_procurement_plan",
        "plan_publication_date",
        "plans,priced_plans,planned_vnd",
        "count(*),count(observed_planned_package_amount_vnd),sum(observed_planned_package_amount_vnd)",
    ),
    (
        "fact_award",
        "award_publication_date",
        "award_vnd,priced_scopes,all_scopes",
        "sum(award_amount_vnd),count(award_amount_vnd),count(*)",
    ),
    (
        "fact_tender_notice",
        "first_publication_date",
        "notices,opened,completed,successful,duration_total,duration_n,backlog",
        "count(*),count_if(verified_open),count_if(opened_complete),count_if(opened_successful),sum(duration_days),count(duration_days),count(backlog_type)",
    ),
    (
        "fact_tender_notice",
        "opening_date",
        "successful_rounds,known_rounds,total_bidders,single_rounds,three_plus_rounds",
        "count(*),count(eligible_bidder_count),sum(eligible_bidder_count),count_if(eligible_bidder_count=1),count_if(eligible_bidder_count>=3)",
    ),
    (
        "fact_tender_notice",
        "comparison_date",
        "baseline_vnd,matched_award_vnd,comparable_rounds,over_budget",
        "sum(baseline_vnd),sum(matched_award_vnd),count(*),count_if(difference_rate<0)",
    ),
    (
        "fact_bidder_activity",
        "activity_month",
        "active_month,participations,wins,losses,pending,unknown",
        "count(*),sum(participations),sum(wins),sum(losses),sum(pending),sum(unknown)",
    ),
]


def profile(query, table, key, release_id):
    nulls = " OR ".join(c + " IS NULL" for c in key.split(","))
    if not table.startswith("dim_"):
        nulls += f" OR release_id IS DISTINCT FROM '{release_id}'"
    # Equal keys always land together. Count original keys, never hash values.
    parts = {"fact_award": 8, "fact_procurement_plan": 2}.get(table, 1)
    totals = [0, 0, 0]
    for i in range(parts):
        where = ""
        if parts > 1:
            first = key.split(",")[0]
            where = f"WHERE mod(crc32(to_utf8(coalesce({first},''))),{parts})={i}"
        row = query(
            f"SELECT count(*),count(*)-count(distinct row({key})),count_if({nulls}) FROM @.{table} {where}"
        )[0]
        totals = [a + b for a, b in zip(totals, row, strict=True)]
    return totals


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--create-views", nargs="+", choices=VIEWS)
    parser.add_argument(
        "--mart",
        action="store_true",
        help="Check the promoted star or create missing views in gold.mart",
    )
    args = parser.parse_args()
    namespace = "gold.mart" if args.mart else NAMESPACE
    g = json.loads(Path("data/r6/serving.json").read_text())

    def query(sql):
        return trino_query("http://127.0.0.1:38085", sql.replace("@.", namespace + "."))

    def live(name):
        table = "mart.v4_" + name
        return f"gold.{table} FOR VERSION AS OF {int(g['pins'][table])}"

    if args.create_views:
        pending = set(args.create_views)
        for stmt in Path("src/procurement/gold/star_views.sql").read_text().split(";"):
            if stmt.strip() and stmt.split()[2] in {
                NAMESPACE + "." + name for name in args.create_views
            }:
                query(stmt.replace(NAMESPACE + ".", namespace + "."))
                pending.remove(stmt.split()[2].split(".")[-1])
        if pending:
            raise ValueError(f"Missing view SQL {pending}")
        return
    errors = []

    def check(label, sql):
        start = monotonic()
        rows = query(sql)
        print(label, rows[:2], round(monotonic() - start, 2), flush=True)
        if rows:
            errors.append(label)

    for table, key in KEYS.items():
        stats = profile(query, table, key, g["release"])
        if not stats[0] or any(stats[1:]):
            errors.append(table)
        size = (
            query(f'SELECT count(*),sum(file_size_in_bytes) FROM @."{table}$files"')
            if table in TABLES
            else []
        )
        print(table, stats, size, flush=True)
    check(
        "calendar",
        """
        SELECT count(*) FROM @.dim_date HAVING min(date_key) <> DATE '2022-01-01'
          OR max(date_key) <> DATE '2026-10-31' OR count(*) <> 1765 OR count_if(in_reporting_window) <> 1400""",
    )
    check(
        "date_fk",
        """
        WITH events AS (
            SELECT plan_publication_date AS d FROM @.fact_procurement_plan
            UNION SELECT award_publication_date FROM @.fact_award
            UNION SELECT activity_month FROM @.fact_bidder_activity
            UNION SELECT year_start FROM @.fact_economic_indicator
            UNION SELECT d FROM @.fact_tender_notice
                CROSS JOIN UNNEST(ARRAY[first_publication_date,opening_date,comparison_date,award_publication_date]) AS t(d)
        ) SELECT d FROM events LEFT JOIN @.dim_date ON date_key=d
          WHERE d IS NOT NULL AND date_key IS NULL""",
    )
    check(
        "activity_balance",
        """
        SELECT count(*) FROM @.fact_bidder_activity
        WHERE participations IS DISTINCT FROM wins+losses+pending+unknown HAVING count(*)>0""",
    )
    check(
        "geography_fk",
        """
       WITH fk AS (
          SELECT reporting_geography_key AS k FROM @.fact_procurement_plan
          UNION SELECT reporting_geography_key FROM @.fact_award
          UNION SELECT reporting_geography_key FROM @.fact_tender_notice
          UNION SELECT geography_key FROM @.fact_economic_indicator
       ) SELECT k FROM fk LEFT JOIN @.dim_geography ON k=geography_key WHERE geography_key IS NULL""",
    )
    check(
        "province_amounts",
        f"""
       WITH actual AS (
           SELECT reporting_geography_key, year(award_publication_date),count(*),count(award_amount_vnd),sum(award_amount_vnd)
           FROM @.fact_award WHERE reporting_geography_key LIKE 'GEO_VN34_%' GROUP BY 1,2
       ), expected AS (
           SELECT geography_key, observation_year, awarded_scopes,priced_scopes,award_vnd FROM {live("province_year")}
       )
       (TABLE actual EXCEPT ALL TABLE expected) UNION ALL (TABLE expected EXCEPT ALL TABLE actual)""",
    )
    for table, field, columns, expr in MONTHS:
        predicate = "AND successful_round" if field == "opening_date" else ""
        check(
            field,
            f"""WITH actual AS (
          SELECT date_trunc('month',{field}),{expr} FROM @.{table}
          WHERE {field} BETWEEN DATE '2023-01-01' AND DATE '2026-10-31' {predicate} GROUP BY 1
        ), expected AS (SELECT period,{columns} FROM {live("country_month")})
        (TABLE actual EXCEPT ALL TABLE expected) UNION ALL (TABLE expected EXCEPT ALL TABLE actual)""",
        )
    cols = "observation_year,first_year,cohort_size,active_in_cohort"
    check(
        "cohort",
        f"""WITH actual AS (SELECT {cols} FROM @.vw_bidder_cohort),
        expected AS (SELECT {cols} FROM {live("bidder_cohort")})
        (TABLE actual EXCEPT ALL TABLE expected) UNION ALL (TABLE expected EXCEPT ALL TABLE actual)""",
    )
    for level, fields in [
        (
            "country",
            [
                "public_investment_billion_vnd",
                "soe_other_billion_vnd",
                "budget_total_billion_vnd",
                "development_expenditure_billion_vnd",
                "investment_gdp_pct",
                "icor",
            ],
        ),
        ("province", ["grdp_growth_pct", "grdp_per_capita_estimate", "unemployment_pct"]),
    ]:
        pivot = ",".join(f"max(if(indicator_code='{field}',indicator_value))" for field in fields)
        check(
            level,
            f"""WITH actual AS (SELECT geography_key, observation_year,{pivot} FROM @.fact_economic_indicator
            WHERE geography_key {"=" if level == "country" else "<>"} 'VN' GROUP BY 1,2),
            expected AS (SELECT geography_key,observation_year,{",".join(fields)} FROM {live(level + "_year")} WHERE observation_year<=2025)
            (TABLE actual EXCEPT ALL TABLE expected) UNION ALL (TABLE expected EXCEPT ALL TABLE actual)""",
        )
    if errors:
        raise SystemExit(f"FAIL {errors}")
    print("PASS")


if __name__ == "__main__":
    main()
