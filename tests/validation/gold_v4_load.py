"""Measure six read workloads against a restored pointer on the disposable V4 stack."""

import json
import math
import os
from concurrent.futures import ThreadPoolExecutor
from decimal import Decimal
from pathlib import Path
from time import perf_counter
from urllib.parse import urlparse
from urllib.request import Request, urlopen

from sqlalchemy.engine import make_url

from procurement.gold.control.releases import GoldReleaseStore
from procurement.silver.runner import _create_pg_engine

# Leading dimensions define a stable total ordering within each table.
WORKLOADS = {
    "market": ("country_month", "observation_year month_no plans award_vnd"),
    "retention": ("bidder_cohort", "observation_year first_year cohort_size active_in_cohort"),
    "competition": ("country_year", "observation_year identified_scopes cr10_pct hhi"),
    "prices": (
        "country_month",
        "observation_year month_no median_rate baseline_vnd matched_award_vnd",
    ),
    "lifecycle": ("country_month", "observation_year month_no notices opened completed backlog"),
    "province": (
        "province_year",
        "observation_year geography_key award_vnd grdp_growth_pct unemployment_pct",
    ),
}


def read(endpoint, sql):
    request = Request(endpoint + "/v1/statement", sql.encode(), {"X-Trino-User": "shadow_r52"})
    start = perf_counter()
    rows = []
    while True:
        with urlopen(request, timeout=90) as response:
            result = json.load(response, parse_float=Decimal)
        if "error" in result:
            raise RuntimeError((result["id"], result["error"]["message"]))
        rows.extend(result.get("data", []))
        if "nextUri" not in result:
            break
        request = Request(result["nextUri"])
    stats = result["stats"]
    return rows, {
        "id": result["id"],
        "ms": round((perf_counter() - start) * 1000, 2),
        **{
            k: stats.get(k)
            for k in ("cpuTimeMillis", "processedBytes", "peakMemoryBytes", "spilledBytes")
        },
    }


def percentile(samples, p):
    return sorted(samples)[math.ceil(p * len(samples)) - 1]


def main():
    url = make_url(os.environ["O01_DATABASE_URL"])
    endpoint = os.environ["O01_TRINO_URI"]
    root = Path(os.environ["O01_BUNDLE_DIR"])
    if url.host != "127.0.0.1" or urlparse(endpoint).hostname != "127.0.0.1":
        raise ValueError("Require isolated loopback databases")
    engine = _create_pg_engine(
        url.set(database="restored_postgres").render_as_string(hide_password=False)
    )
    try:
        release = GoldReleaseStore(engine).active("shadow_v4")
    finally:
        engine.dispose()
    assert release and len(release.snapshots) == 4
    queries = {}
    expected = {}
    for name, (suffix, columns) in WORKLOADS.items():
        table = "v4_" + suffix
        fields = columns.split()
        relation = release.trino_relation("lake", "shadow_v4", table)
        queries[name] = f"SELECT {', '.join(fields)} FROM {relation} ORDER BY 1,2"
        records = json.loads((root / (table + ".json")).read_text(), parse_float=Decimal)
        expected[name] = sorted([[r[c] for c in fields] for r in records])
        assert expected[name]

    def execute(name):
        rows, stats = read(endpoint, queries[name])
        assert len(rows) == len(expected[name]), name
        for actual, want in zip(rows, expected[name], strict=True):
            for a, b in zip(actual, want, strict=True):
                if isinstance(a, Decimal):
                    assert a == Decimal(str(b)), (name, a, b)
                else:
                    assert a == b, (name, a, b)
        return {"workload": name, **stats}

    if cold := os.environ.get("V4_COLD_RUN"):
        assert cold in ("1", "2", "3")
        start = perf_counter()
        batch = [execute(name) for name in queries]
        result = {
            "release": release.run_id,
            "samples": batch,
            "wall_s": round(perf_counter() - start, 3),
        }
        (root / f"cold-{cold}.json").write_text(json.dumps(result, indent=2) + "\n")
        print("COLD_OK", cold, result["wall_s"], flush=True)
        return

    runs = {}
    for readers in (1, 4, 8):
        start = perf_counter()
        with ThreadPoolExecutor(max_workers=readers) as pool:
            samples = list(pool.map(execute, list(queries) * 20))
        wall = round(perf_counter() - start, 3)
        elapsed = [s["ms"] for s in samples]
        summary = {
            "readers": readers,
            "queries": len(samples),
            "wall_s": wall,
            "p50_ms": percentile(elapsed, 0.50),
            "p95_ms": percentile(elapsed, 0.95),
            "p95_by_workload_ms": {
                k: percentile([s["ms"] for s in samples if s["workload"] == k], 0.95)
                for k in queries
            },
        }
        print("LOAD_OK", json.dumps(summary), flush=True)
        runs[str(readers)] = {"summary": summary, "samples": samples}
    (root / "load.json").write_text(
        json.dumps(
            {
                "release": release.run_id,
                "snapshots": release.snapshots,
                "sql": queries,
                "runs": runs,
            },
            indent=2,
        )
        + "\n"
    )


if __name__ == "__main__":
    main()
