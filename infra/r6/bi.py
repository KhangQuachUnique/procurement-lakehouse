"""Inspect and activate only the selected V4 release inside Superset."""

import json
import math
import re
import sys

from superset.app import create_app  # pyright: ignore[reportMissingImports]


def check(dash, tag):
    if len(dash.slices) != (51 if any(c.viz_type == "table" for c in dash.slices) else 50):
        raise ValueError("Require all V4 charts")
    sources = {}
    for chart in dash.slices:
        dataset = chart.datasource
        if (
            not dataset.table_name.endswith("__" + tag)
            or dataset.database.database_name != "Trino V4 · mart"
            or 'FROM "gold"."mart".' not in dataset.sql
            or " FOR VERSION AS OF " not in dataset.sql
        ):
            raise ValueError("Unexpected dataset")
        params = json.loads(chart.params)
        axis = {
            "v4_country_year": "nam",
            "v4_country_month": "ky",
            "v4_bidder_cohort": "nhom",
            "v4_province_year": "province",
        }[dataset.table_name.split("__")[0]]
        if params.get("x_axis", axis) != axis or params.get("groupby", [axis]) != [axis]:
            raise ValueError("Unexpected chart grain")
        keys = [params["metric"]] if chart.viz_type == "big_number_total" else params["metrics"]
        if not keys or not all(re.fullmatch("[a-z0-9_]+", key) for key in keys):
            raise ValueError("Unexpected chart")
        for metric in keys:
            sources.setdefault(dataset.id, (dataset, axis, {}))[2][metric] = next(
                m.expression for m in dataset.metrics if m.metric_name == metric
            )
    if len(sources) != 4 or sum(len(row[2]) for row in sources.values()) != 50:
        raise ValueError("Unexpected metric count")
    for dataset, axis, metrics in sources.values():
        selected = ", ".join(f'{expression} AS "{key}"' for key, expression in metrics.items())
        condition = "WHERE nam='2024'" if axis == "province" else ""
        sql = f"SELECT {axis}, {selected} FROM ({dataset.sql}) d {condition} GROUP BY 1"
        with dataset.database.get_sqla_engine() as engine, engine.connect() as conn:
            rows = conn.exec_driver_sql(sql).fetchall()
        if len(rows) != {"nam": 4, "ky": 46, "province": 34, "nhom": 10}[axis]:
            raise ValueError(f"Coverage mismatch {axis}")
        for row in rows:
            for key, value in zip(metrics, row[1:]):
                if key == "investment" and row[0] == "2026" and value is None:
                    continue
                if value is None or not math.isfinite(value):
                    raise ValueError(f"Invalid {key} at {row[0]}")
        print("CHECK", axis, len(rows), len(metrics))


def main(mode, tag):
    if not re.fullmatch("v4_[0-9a-f]{32}", tag):
        raise ValueError("Invalid release")
    app = create_app()
    with app.app_context():
        from superset.extensions import db  # pyright: ignore[reportMissingImports]
        from superset.models.dashboard import Dashboard  # pyright: ignore[reportMissingImports]

        query = db.session.query(Dashboard).filter_by(slug="procurement-v4-" + tag)
        if mode == "exists":
            print("EXISTS", query.count())
            return
        dash = query.one()
        if mode in ("verify", "publish"):
            check(dash, tag)
        elif mode != "hold":
            raise ValueError("Unsupported operation")
        if mode in ("hold", "publish"):
            target = query.with_for_update().one()
            if target.id != dash.id:
                raise ValueError("Changed dashboard")
            target.published = mode == "publish"
            db.session.commit()
        print("DASHBOARD", dash.id, dash.slug, dash.published)


if __name__ == "__main__":
    main(*sys.argv[1:])
