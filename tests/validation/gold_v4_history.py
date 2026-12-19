"""Read-only screening for retained Silver changes hidden by identical row counts."""

import json
import os
from pathlib import Path
from urllib.request import Request, urlopen

ROOT = Path("docs/refactor/runtime")


def query(sql):
    url = os.getenv("TRINO_URI", "http://127.0.0.1:8085").rstrip("/") + "/v1/statement"
    request = Request(
        url, sql.encode(), {"X-Trino-User": "shadow_r51", "X-Trino-Session": "task_concurrency=1"}
    )
    rows = []
    while True:
        with urlopen(request, timeout=90) as response:
            result = json.load(response)
        if "error" in result:
            raise RuntimeError((result["id"], result["error"]["message"]))
        rows.extend(result.get("data", []))
        if "nextUri" not in result:
            return result["id"], rows
        request = Request(result["nextUri"])


def main():
    catalog = json.loads((ROOT / "runtime_catalog.json").read_text())["tables"]["silver_spark"]
    pins = json.loads((ROOT / "r5_complete.json").read_text())["silver_snapshots"]
    for table, pin in pins.items():
        history_id, history = query(
            f'SELECT snapshot_id FROM lake.silver_spark."{table}$history" ORDER BY made_current_at,snapshot_id'
        )
        retained = [r[0] for r in history]
        assert pin in retained, table
        columns = [f["name"] for f in catalog[table]["schemas"][0]["fields"]]
        fields = ", ".join(f'"{c}"' for c in columns)
        ids = list(dict.fromkeys([retained[0], pin, retained[-1]]))
        if table == "award_lot":
            ids.extend(
                s
                for s in (3245201549054950864, 4411272957855446284, 2825435893768884539)
                if s in retained and s not in ids
            )
        scans = [
            f"""SELECT {i} AS seq, count(*) AS n, to_hex(checksum("{columns[0]}")) AS keys_hash,
          to_hex(checksum(ROW({fields}))) AS rows_hash
          FROM lake.silver_spark.{table} FOR VERSION AS OF {sid}
          WHERE source_date BETWEEN DATE '2023-01-01' AND DATE '2025-12-31'"""
            for i, sid in enumerate(ids)
        ]
        q, rows = [], []
        for sql in scans:
            query_id, (row,) = query(sql)
            q.append(query_id)
            rows.append(row)
        assert len(rows) == len(ids)
        print(
            json.dumps(
                {
                    "table": table,
                    "history_id": history_id,
                    "history_size": len(retained),
                    "key": columns[0],
                    "snapshots": ids,
                    "query": q,
                    "rows": rows,
                    "equal": len({tuple(r[1:]) for r in rows}) == 1,
                }
            ),
            flush=True,
        )


if __name__ == "__main__":
    main()
