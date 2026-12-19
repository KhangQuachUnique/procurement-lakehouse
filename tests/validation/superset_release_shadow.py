"""Run inside a disposable Superset instance after importing the two shadow ZIP files."""

from __future__ import annotations

import math
from pathlib import Path
from zipfile import ZipFile

from superset.app import create_app  # pyright: ignore[reportMissingImports]


def dashboard_slug(bundle: str) -> str:
    with ZipFile(bundle) as archive:
        return next(Path(name).stem for name in archive.namelist() if "/dashboards/" in name)


def main() -> None:
    app = create_app()
    app.config["WTF_CSRF_ENABLED"] = False
    client = app.test_client()
    expected = {
        dashboard_slug("/bundles/old.zip"): 2.75,
        dashboard_slug("/bundles/new.zip"): 2.65,
    }

    with app.app_context():
        from superset.connectors.sqla.models import (
            SqlaTable,  # pyright: ignore[reportMissingImports]
        )
        from superset.extensions import (  # pyright: ignore[reportMissingImports]
            db,
            security_manager,
        )
        from superset.models.dashboard import Dashboard  # pyright: ignore[reportMissingImports]

        user = security_manager.find_user(username="shadow")
        assert user is not None
        user_id = str(user.id)
        dashboards = db.session.query(Dashboard).all()
        assert {dash.slug for dash in dashboards} == set(expected)
        ids = {}
        for dashboard in dashboards:
            release_id = dashboard.slug.split("-")[-1]
            assert len(dashboard.slices) == 44
            assert all(
                chart.datasource.table_name.endswith(f"__{release_id}") for chart in dashboard.slices
            )
            dataset = db.session.query(SqlaTable).filter_by(
                table_name=f"bi_award_daily__{release_id}"
            ).one()
            assert "FOR VERSION AS OF" in dataset.sql
            ids[dashboard.slug] = dataset.id
        assert db.session.query(SqlaTable).count() == 34
        assert len(set(ids.values())) == 2

    with client.session_transaction() as session:
        session["_user_id"] = user_id
        session["_fresh"] = True

    cache_keys = {}
    for slug in list(expected) * 2:
        response = client.post("/api/v1/chart/data", json={
            "datasource": {"id": ids[slug], "type": "table"},
            "force": False,
            "queries": [{"columns": [], "metrics": ["trung_thau_ty_vnd"], "filters": [],
                         "row_limit": 2}],
            "result_format": "json",
            "result_type": "full",
        })
        payload = response.get_json()
        assert response.status_code == 200, (response.status_code, payload)
        result = payload["result"][0]
        value = result["data"][0]["trung_thau_ty_vnd"]
        assert math.isclose(value, expected[slug]), (slug, value, expected[slug])
        if slug in cache_keys:
            assert result["is_cached"] and result["cache_key"] == cache_keys[slug]
        else:
            cache_keys[slug] = result["cache_key"]
    assert len(set(cache_keys.values())) == 2

    print("Superset imported both pinned bundles. All 88 charts reference their own release, "
          "and both cached chart API queries return the correct 2.75/2.65 billion VND.")


if __name__ == "__main__":
    main()
