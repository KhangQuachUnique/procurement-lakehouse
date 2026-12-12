"""Idempotent Apache Superset initialization and dashboard provisioning."""

from __future__ import annotations

import os
import subprocess
import time
from pathlib import Path

from procurement.bi.superset_dashboard import SupersetBundleConfig, export_bundle_zip


def _ensure_superset_postgres_db() -> None:
    """Create the Superset role and metadata DB on consolidated app-postgres if missing."""
    import psycopg2
    from psycopg2 import sql

    admin_user = os.getenv("APP_POSTGRES_USER", "procurement")
    admin_password = os.getenv("APP_POSTGRES_PASSWORD", "password")
    host = os.getenv("SUPERSET_POSTGRES_HOST", "app-postgres")
    port = int(os.getenv("SUPERSET_POSTGRES_PORT", "5432"))
    superset_user = os.getenv("SUPERSET_POSTGRES_USER", "superset")
    superset_password = os.getenv("SUPERSET_POSTGRES_PASSWORD", "superset")
    superset_db = os.getenv("SUPERSET_POSTGRES_DB", "superset")

    deadline = time.monotonic() + 30.0
    last_exc: Exception | None = None
    conn = None
    while time.monotonic() < deadline:
        try:
            conn = psycopg2.connect(
                host=host,
                port=port,
                dbname="postgres",
                user=admin_user,
                password=admin_password,
            )
            break
        except Exception as exc:
            last_exc = exc
            time.sleep(2.0)

    if conn is None:
        raise RuntimeError(f"Could not connect to PostgreSQL at {host}:{port}: {last_exc}")

    try:
        conn.autocommit = True
        with conn.cursor() as cur:
            cur.execute("SELECT 1 FROM pg_roles WHERE rolname = %s", (superset_user,))
            if cur.fetchone() is None:
                cur.execute(
                    sql.SQL("CREATE USER {} WITH PASSWORD %s").format(
                        sql.Identifier(superset_user)
                    ),
                    (superset_password,),
                )
            else:
                cur.execute(
                    sql.SQL("ALTER USER {} WITH PASSWORD %s").format(
                        sql.Identifier(superset_user)
                    ),
                    (superset_password,),
                )

            cur.execute("SELECT 1 FROM pg_database WHERE datname = %s", (superset_db,))
            if cur.fetchone() is None:
                cur.execute(
                    sql.SQL("CREATE DATABASE {} OWNER {}").format(
                        sql.Identifier(superset_db),
                        sql.Identifier(superset_user),
                    )
                )
    finally:
        conn.close()


def _run_cmd(args: list[str], *, allow_already_exists: bool = False) -> None:
    res = subprocess.run(args, capture_output=True, text=True, check=False)
    if res.returncode == 0:
        if res.stdout:
            print(res.stdout, end="")
        return
    combined = f"{res.stdout}\n{res.stderr}".lower()
    if allow_already_exists and "already exists" in combined:
        print(f"Skipping existing entity for {' '.join(args[:3])}")
        return
    raise RuntimeError(
        f"Command {' '.join(args)} failed with exit code {res.returncode}:\n{res.stderr or res.stdout}"
    )


def _import_bundles(bundle_paths: list[Path], admin_user: str) -> None:
    from zipfile import ZipFile

    try:
        from flask import g  # pyright: ignore[reportMissingImports]
        from superset.app import create_app  # pyright: ignore[reportMissingImports]
    except ImportError:
        for bundle_path in bundle_paths:
            _run_cmd(["superset", "import-dashboards", "-p", str(bundle_path), "-u", admin_user])
        return

    app = create_app()
    with app.app_context():
        try:
            from superset.commands.dashboard.importers.dispatcher import (  # pyright: ignore[reportMissingImports]
                ImportDashboardsCommand,
            )
            from superset.commands.importers.v1.utils import (  # pyright: ignore[reportMissingImports]
                get_contents_from_bundle,
            )
            from superset.connectors.sqla.models import (  # pyright: ignore[reportMissingImports]
                SqlaTable,
            )
            from superset.extensions import (  # pyright: ignore[reportMissingImports]
                db,
                security_manager,
            )
            from superset.models.dashboard import (  # pyright: ignore[reportMissingImports]
                Dashboard,
            )
            from superset.models.slice import (  # pyright: ignore[reportMissingImports]
                Slice,
            )
        except ImportError:
            for bundle_path in bundle_paths:
                _run_cmd(["superset", "import-dashboards", "-p", str(bundle_path), "-u", admin_user])
            return

        user = security_manager.find_user(username=admin_user)
        if user is None:
            raise RuntimeError(f"Superset admin user {admin_user!r} not found during bootstrap")
        g.user = user

        # Superset's ImportDashboardsCommand(overwrite=True) only overwrites the
        # Dashboard row itself and skips existing Charts/Datasets by UUID, which
        # can also leave removed charts dangling at the bottom of a dashboard.
        # Purge our 3 managed dashboards, their slices, and bi_* virtual datasets
        # cleanly before re-importing so every chart/dataset update takes effect.
        managed_slugs = (
            "procurement-vietnam-market",
            "procurement-market-development",
            "procurement-lifecycle-market",
        )
        managed_dashboards = db.session.query(Dashboard).filter(Dashboard.slug.in_(managed_slugs)).all()
        slice_ids: set[int] = set()
        for dash in managed_dashboards:
            for slc in list(dash.slices):
                slice_ids.add(slc.id)
            dash.slices = []
            db.session.delete(dash)
        db.session.flush()
        if slice_ids:
            db.session.query(Slice).filter(Slice.id.in_(slice_ids)).delete(synchronize_session=False)
        for tbl in db.session.query(SqlaTable).filter(SqlaTable.table_name.like("bi_%")).all():
            db.session.delete(tbl)
        db.session.commit()

        for bundle_path in bundle_paths:
            with ZipFile(bundle_path) as bundle:
                contents = get_contents_from_bundle(bundle)
            try:
                ImportDashboardsCommand(contents, overwrite=True).run()
            except Exception as exc:
                norm = getattr(exc, "normalized_messages", None)
                if callable(norm):
                    print(f"ImportDashboardsCommand validation errors ({bundle_path}): {norm()}", flush=True)
                raise


def main() -> int:
    _ensure_superset_postgres_db()

    admin_user = os.getenv("SUPERSET_ADMIN_USER", "admin")
    admin_password = os.getenv("SUPERSET_ADMIN_PASSWORD", "admin")
    admin_email = os.getenv("SUPERSET_ADMIN_EMAIL", "admin@procurement.local")

    _run_cmd(["superset", "db", "upgrade"])
    _run_cmd(
        [
            "superset",
            "fab",
            "create-admin",
            "--username",
            admin_user,
            "--firstname",
            "Procurement",
            "--lastname",
            "Admin",
            "--email",
            admin_email,
            "--password",
            admin_password,
        ],
        allow_already_exists=True,
    )
    _run_cmd(["superset", "init"])

    bundle_cfg = SupersetBundleConfig(
        trino_uri=os.getenv("SUPERSET_TRINO_URI", "trino://superset@trino:8080/lake"),
        catalog=os.getenv("ICEBERG_CATALOG_NAME", "lake"),
        gold_namespace=os.getenv("GOLD_SPARK_NAMESPACE", "gold_spark"),
    )
    bundle_path = export_bundle_zip("/tmp/procurement_dashboard.zip", bundle_cfg)
    _import_bundles([bundle_path], admin_user)
    print(
        "Superset bootstrap completed: imported Procurement Overview (6 tabs, 44 charts) dashboard."
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
