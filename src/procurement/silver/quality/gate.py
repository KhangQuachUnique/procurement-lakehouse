"""Post-load Data Quality Gate running directly on an isolated Iceberg WAP branch."""

from __future__ import annotations

from collections import Counter
from dataclasses import dataclass
from datetime import date

from pyspark.sql import SparkSession


@dataclass(frozen=True)
class GateCheckResult:
    check_name: str
    passed: bool
    detail: str


def run_post_load_gate(
    spark: SparkSession,
    *,
    catalog: str,
    namespace: str,
    resource: str,
    primary_tables: tuple[tuple[str, str], ...],
    quarantine_table: str,
    branch_name: str,
    target_dates: list[date],
    expected_valid: dict[date, int],
    expected_quarantine: dict[date, int],
) -> tuple[bool, list[GateCheckResult]]:
    """Verify committed candidate data on WAP branch before fast-forwarding main."""
    checks: list[GateCheckResult] = []
    quar_ref = f"{catalog}.{namespace}.{quarantine_table}"
    in_dates_sql = ", ".join(f"DATE '{d.isoformat()}'" for d in target_dates)
    actual_valid: Counter[date] = Counter()

    # 1. Primary key non-null & uniqueness for every primary revision table on WAP branch
    for primary_table, pk_column in primary_tables:
        prim_ref = f"{catalog}.{namespace}.{primary_table}"
        rows = spark.sql(
            f"""
            SELECT
                source_date, COUNT(*) AS total_rows,
                COUNT({pk_column}) AS non_null_pks,
                COUNT(DISTINCT {pk_column}) AS distinct_pks
            FROM {prim_ref} VERSION AS OF '{branch_name}'
            WHERE source_date IN ({in_dates_sql})
            GROUP BY GROUPING SETS ((source_date), ())
            """
        ).collect()
        pk_row = next(row for row in rows if row["source_date"] is None)
        for row in rows:
            if row["source_date"] is not None:
                actual_valid[row["source_date"]] += int(row["total_rows"])
        valid_rows = int(pk_row["total_rows"])
        non_null_pks = int(pk_row["non_null_pks"])
        distinct_pks = int(pk_row["distinct_pks"])

        checks.append(
            GateCheckResult(
                check_name=f"{primary_table}:primary_key_not_null",
                passed=(valid_rows == non_null_pks),
                detail=f"rows={valid_rows}, non_null_pks={non_null_pks}",
            )
        )
        checks.append(
            GateCheckResult(
                check_name=f"{primary_table}:primary_key_unique",
                passed=(valid_rows == distinct_pks),
                detail=f"rows={valid_rows}, distinct_pks={distinct_pks}",
            )
        )

    # 2. Reconcile staged rows against the post-dedup selectors for every input day.
    quarantine_rows = spark.sql(
        f"""
        SELECT source_date, COUNT(*) AS q_rows
        FROM {quar_ref} VERSION AS OF '{branch_name}'
        WHERE resource = '{resource}'
          AND source_date IN ({in_dates_sql})
        GROUP BY source_date
        """
    ).collect()
    actual_quarantine = {row["source_date"]: int(row["q_rows"]) for row in quarantine_rows}
    for day in target_dates:
        valid = actual_valid[day]
        quarantine = actual_quarantine.get(day, 0)
        checks.append(
            GateCheckResult(
                check_name=f"staged_rows:{day}",
                passed=valid == expected_valid[day] and quarantine == expected_quarantine[day],
                detail=(
                    f"valid={valid}/{expected_valid[day]}, "
                    f"quarantined={quarantine}/{expected_quarantine[day]}"
                ),
            )
        )

    all_passed = all(c.passed for c in checks)
    return all_passed, checks
