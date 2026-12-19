"""Check installed chart bindings and execute grouped metrics before publication."""

import json
import math
import sys
import zipfile

import yaml
from superset.app import create_app  # pyright: ignore[reportMissingImports]


def verify(dash, path):
    with zipfile.ZipFile(path) as z:
        docs = [yaml.safe_load(z.read(k)) for k in z.namelist()]
    charts = {c["uuid"]: c for c in docs if "viz_type" in c}
    sources = {s["uuid"]: s for s in docs if "table_name" in s}
    if {str(c.uuid) for c in dash.slices} != set(charts) or len(charts) != 69:
        raise ValueError("Chart inventory mismatch")
    filters = json.loads(dash.json_metadata)["native_filter_configuration"]
    defaults = {
        f["targets"][0]["column"]["name"]: f["defaultDataMask"]["filterState"]["value"][0]
        for f in filters
    }
    expected = next(
        d["metadata"]["native_filter_configuration"] for d in docs if "dashboard_title" in d
    )
    if (
        defaults
        != {
            f["targets"][0]["column"]["name"]: f["defaultDataMask"]["filterState"]["value"][0]
            for f in expected
        }
        or len(defaults) != 6
    ):
        raise ValueError("Incomplete filters")
    checked = set()
    for chart in dash.slices:
        ds = chart.datasource
        source = sources[str(ds.uuid)]
        spec = charts[str(chart.uuid)]
        params = json.loads(chart.params)
        if (
            spec["dataset_uuid"] != str(ds.uuid)
            or ds.database.database_name != "Trino V4 · mart"
            or ds.sql.strip() != source["sql"]
            or chart.viz_type != spec["viz_type"]
        ):
            raise ValueError("Unexpected source or chart " + chart.slice_name)
        metrics = {m.metric_name: m.expression for m in ds.metrics}
        if metrics != {m["metric_name"]: m["expression"] for m in source["metrics"]}:
            raise ValueError("Metric mismatch " + ds.table_name)
        for k in ("x_axis", "groupby", "entity", "series", "metrics", "metric", "x", "y", "size"):
            if params.get(k) != spec["params"].get(k):
                raise ValueError("Chart mapping mismatch " + chart.slice_name)
        p = spec["params"]
        cols = (
            ([p["x_axis"]] if "x_axis" in p else [])
            + p.get("groupby", [])
            + p.get("entity", [])
            + p.get("series", [])
        )
        names = p.get("metrics", []) + [p[k] for k in ("metric", "x", "y", "size") if k in p]
        fields = {c["column_name"] for c in source["columns"]}
        conditions = [
            k + "='" + val.replace("'", "''") + "'" for k, val in defaults.items() if k in fields
        ]
        sql = (
            "SELECT "
            + ",".join(cols + [metrics[k] for k in names])
            + " FROM ("
            + source["sql"]
            + ") d"
        )
        if conditions:
            sql += " WHERE " + " AND ".join(conditions)
        if cols:
            sql += " GROUP BY " + ",".join(cols)
        with ds.database.get_sqla_engine() as engine, engine.connect() as conn:
            rows = conn.exec_driver_sql(sql).fetchall()
        if not rows or ("thang" in cols and len(rows) != 46):
            raise ValueError("Missing rows " + chart.slice_name)
        for row in rows:
            for metric, value in zip(names, row[len(cols) :], strict=True):
                # The first year in the release has no prior-year observations.
                if (
                    "thang" in cols
                    and row[cols.index("thang")].startswith("2023-")
                    and (
                        metric == "previous"
                        or metric.startswith("old_")
                        or metric.endswith("_growth")
                    )
                ):
                    if value is not None:
                        raise ValueError("Unexpected comparison before 2023")
                    continue
                if value is None or not math.isfinite(float(value)):
                    raise ValueError("Invalid result " + chart.slice_name + " " + metric)
        checked.add(str(ds.uuid))
    if checked != set(sources):
        raise ValueError("Missing datasets")
    print("CHECK", len(charts), len(checked), defaults)


def main(mode, tag, path):
    with create_app().app_context():
        from superset.extensions import db  # pyright: ignore[reportMissingImports]
        from superset.models.dashboard import Dashboard  # pyright: ignore[reportMissingImports]

        q = db.session.query(Dashboard).filter_by(slug="market-history-" + tag)
        if mode == "exists":
            print("EXISTS", q.count())
            return
        dash = q.one()
        verify(dash, path)
        if mode == "publish":
            dash.published = True
            db.session.commit()
        print("DASHBOARD", dash.id, dash.published)


if __name__ == "__main__":
    main(*sys.argv[1:])
