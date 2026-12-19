"""Query every V4 chart metric inside a disposable Superset container."""

import json
import math
import os

from superset.app import create_app  # pyright: ignore[reportMissingImports]


def main():
    ytd = os.getenv("V4_YTD") == "1"
    app = create_app()
    app.config["WTF_CSRF_ENABLED"] = False
    client = app.test_client()
    with app.app_context():
        from superset.extensions import (  # pyright: ignore[reportMissingImports]
            db,
            security_manager,
        )
        from superset.models.dashboard import Dashboard  # pyright: ignore[reportMissingImports]

        uid = security_manager.find_user(username="shadow").id
        dashboards = db.session.query(Dashboard).all()
        assert len(dashboards) == 3
        queries = []
        for dash in dashboards:
            assert len(dash.slices) == 50
            tag = dash.slug.split("-")[-1]
            for chart in dash.slices:
                dataset = chart.datasource
                assert (
                    dataset.table_name.endswith("__" + tag)
                    and ("VALUES " if tag.startswith("preview_") else "FOR VERSION AS OF")
                    in dataset.sql
                )
                params = json.loads(chart.params)
                queries.append((dataset.id, params["x_axis"], params["metrics"][0]))
    with client.session_transaction() as session:
        session["_user_id"] = uid
        session["_fresh"] = True
    sizes = set()
    for ds, axis, metric in queries:
        filters = [] if axis != "province" else [{"col": "nam", "op": "IN", "val": ["2024"]}]
        resp = client.post(
            "/api/v1/chart/data",
            json={
                "datasource": {"id": ds, "type": "table"},
                "queries": [
                    {"columns": [axis], "metrics": [metric], "filters": filters, "row_limit": 110}
                ],
                "result_format": "json",
                "result_type": "full",
            },
        )
        payload = resp.get_json()
        assert resp.status_code == 200, (metric, resp.status_code, payload)
        data = payload["result"][0]["data"]
        assert all(
            (ytd and metric == "investment" and r["nam"] == "2026" and r[metric] is None)
            or math.isfinite(r[metric])
            for r in data
        ), metric
        if axis == "nam":
            sizes.add(len(data))
            assert len(data) in (2, 4 if ytd else 3)
            if metric == "money":
                assert math.isclose(
                    next(r["money"] for r in data if r["nam"] == "2024"),
                    645.2954529049989 if ytd else 645.3072720349989,
                    rel_tol=1e-9,
                )
        elif axis == "ky":
            assert len(data) in (24, 46 if ytd else 36)
        elif axis == "nhom":
            assert len(data) in (3, 10 if ytd else 6)
        else:
            assert axis == "province" and len(data) == 34
    assert sizes == {2, 4 if ytd else 3}
    print("SUPERSET_V4_OK", len(queries), "chart queries, 2 releases + preview, 34 provinces")


if __name__ == "__main__":
    main()
