"""Reconcile national metrics independently and export only the four serving aggregates."""

import csv
import hashlib
import io
import json
import math
import os
import sys
import zipfile
from collections import Counter, defaultdict
from decimal import Decimal
from pathlib import Path

import pyarrow.parquet as pq


def compare_shadow_backups(baseline: Path, candidate: Path):
    """Compare two fresh stacks. Their NSO manifests include different Iceberg IDs."""

    def read(path):
        tables = {}
        releases = set()
        with zipfile.ZipFile(path) as archive:
            manifest = json.loads(archive.read("manifest.json"))
            for name in (
                "v4_country_month",
                "v4_country_year",
                "v4_province_year",
                "v4_bidder_cohort",
            ):
                payload = archive.read(name + ".parquet")
                assert hashlib.sha256(payload).hexdigest() == manifest["sha256"][name]
                table = pq.read_table(io.BytesIO(payload), use_threads=False)
                releases.update(table.column("nso_release_id").to_pylist())
                records = table.drop(["nso_release_id"]).to_pylist()
                tables[name] = (table.schema, Counter(tuple(r.values()) for r in records))
        assert len(releases) == 1 and all(releases)
        return releases.pop(), tables

    old, reference = read(baseline)
    new, actual = read(candidate)
    for name in reference:
        assert reference[name] == actual[name], name
    return {
        "baseline_nso": old,
        "candidate_nso": new,
        "rows_equal_except_nso_release_id": {k: rows.total() for k, (_, rows) in actual.items()},
    }


def review(root: Path, output: Path, destination: Path, *, ytd: bool = False):
    by_year = defaultdict(Counter)
    amounts = Counter()
    scopes = Counter()
    for fragment in pq.ParquetDataset(root / "award_months").fragments:
        for batch in fragment.to_batches(
            columns=["period", "award_vnd", "recipient", "awarded_scopes"]
        ):
            for row in batch.to_pylist():
                year = row["period"].year
                scopes[year] += row["awarded_scopes"]
                amounts[year] += row["award_vnd"] or 0
                if row["recipient"] is not None:
                    by_year[year][row["recipient"]] += row["awarded_scopes"]

    tables = {}
    for table, size in (
        ("country_year", 4 if ytd else 3),
        ("province_year", 136 if ytd else 102),
        ("country_month", 46 if ytd else 36),
        ("bidder_cohort", 10 if ytd else 6),
    ):
        rows = json.loads((output / f"v4_{table}.json").read_text())
        assert len(rows) == size
        assert not any({"bidder_key", "recipient", "recipient_key"} & row.keys() for row in rows)
        tables[table] = sorted(
            rows,
            key=lambda r: (
                r["observation_year"],
                r.get("month_no"),
                r.get("province"),
                r.get("first_year"),
            ),
        )
    for row in tables["country_year"]:
        year = row["observation_year"]
        wins = by_year[year]
        n = sum(wins.values())
        assert row["identified_scopes"] == n and row["awarded_scopes"] == scopes[year]
        assert Decimal(row["award_vnd"]) == amounts[year]
        assert math.isclose(row["cr10_pct"], 100 * sum(v for _, v in wins.most_common(10)) / n)
        assert math.isclose(row["hhi"], 10000 * sum(v * v for v in wins.values()) / n**2)
    if ytd:
        active = {2025: set(), 2026: set()}
        for fragment in pq.ParquetDataset(root / "activity_months").fragments:
            for batch in fragment.to_batches(columns=["activity_month", "bidder_key"]):
                for row in batch.to_pylist():
                    day = row["activity_month"]
                    if day.year in active and day.month <= 10 and row["bidder_key"] is not None:
                        active[day.year].add(row["bidder_key"])
        last = tables["country_year"][-1]
        assert last["active_n"] == len(active[2026])
        assert math.isclose(
            last["active_yoy"], (len(active[2026]) - len(active[2025])) * 100 / len(active[2025])
        )
        print("BIDDER_YTD_OK", len(active[2025]), len(active[2026]))
        totals = {}
        for row in tables["country_month"]:
            y, m = row["observation_year"], row["month_no"]
            for field in ("plans", "award_vnd", "notices"):
                value = totals[y, m, field] = totals.get((y, m - 1, field), 0) + Decimal(row[field])
                assert Decimal(row[field + "_ytd"]) == value
                previous = totals.get((y - 1, m, field))
                actual = row[field + "_ytd_yoy"]
                if previous:
                    assert math.isclose(
                        actual, float((value - previous) * 100 / previous), abs_tol=1e-8
                    )
                else:
                    assert actual is None
        assert (2026, 10, "plans") in totals and (2026, 11, "plans") not in totals
        print("YTD_REVIEW_OK", len(totals))
    with zipfile.ZipFile(destination, "x", compression=zipfile.ZIP_DEFLATED) as archive:
        for name, rows in tables.items():
            buffer = io.StringIO(newline="")
            writer = csv.DictWriter(buffer, fieldnames=list(rows[0]))
            writer.writeheader()
            writer.writerows(rows)
            archive.writestr(f"v4_{name}.csv", buffer.getvalue().encode("utf-8-sig"))
    print("REVIEW_OK", {k: len(v) for k, v in tables.items()})


if __name__ == "__main__":
    review(
        Path(os.environ["ANNUAL_INPUTS"]),
        Path(sys.argv[1]),
        Path(sys.argv[2]),
        ytd=os.getenv("V4_YTD") == "1",
    )
