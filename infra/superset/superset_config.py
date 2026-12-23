"""Apache Superset runtime configuration for Procurement Lakehouse (Trino + Iceberg)."""

from __future__ import annotations

import os
from urllib.parse import quote_plus

_PG_USER = os.getenv("SUPERSET_POSTGRES_USER", "superset")
_PG_PASSWORD = os.getenv("SUPERSET_POSTGRES_PASSWORD", "superset")
_PG_HOST = os.getenv("SUPERSET_POSTGRES_HOST", "app-postgres")
_PG_PORT = os.getenv("SUPERSET_POSTGRES_PORT", "5432")
_PG_DB = os.getenv("SUPERSET_POSTGRES_DB", "superset")

SQLALCHEMY_DATABASE_URI = (
    f"postgresql+psycopg2://{quote_plus(_PG_USER)}:{quote_plus(_PG_PASSWORD)}"
    f"@{_PG_HOST}:{_PG_PORT}/{_PG_DB}"
)

SECRET_KEY = os.getenv(
    "SUPERSET_SECRET_KEY",
    "procurement-lakehouse-dev-superset-secret-change-me",
)

FEATURE_FLAGS = {
    "ENABLE_TEMPLATE_PROCESSING": True,
    "DASHBOARD_NATIVE_FILTERS": True,
    "DASHBOARD_CROSS_FILTERS": True,
    "DASHBOARD_VIRTUALIZATION": True,
    "ALERT_REPORTS": False,
    "ESCAPE_MARKDOWN_HTML": False,
    "HTML_SANITIZATION": True,
}

HTML_SANITIZATION_SCHEMA_EXTENSIONS = {
    "tagNames": ["style"],
    "attributes": {
        "*": ["style", "className"],
    },
}

DEFAULT_TIME_FILTER = "No filter"

TALISMAN_ENABLED = False
WTF_CSRF_ENABLED = True

ROW_LIMIT = 50000
SQL_MAX_ROW = 100000
SQLLAB_CTAS_NO_LIMIT = True
SUPERSET_WEBSERVER_TIMEOUT = 120

_CACHE_DIR = os.getenv("SUPERSET_CACHE_DIR", "/app/superset_home/cache")

CACHE_CONFIG = {
    "CACHE_TYPE": "FileSystemCache",
    "CACHE_DIR": os.path.join(_CACHE_DIR, "metadata"),
    "CACHE_DEFAULT_TIMEOUT": 300,
    "CACHE_THRESHOLD": 1000,
}

DATA_CACHE_CONFIG = {
    "CACHE_TYPE": "FileSystemCache",
    "CACHE_DIR": os.path.join(_CACHE_DIR, "data"),
    "CACHE_DEFAULT_TIMEOUT": 300,
    "CACHE_THRESHOLD": 2000,
}

FILTER_STATE_CACHE_CONFIG = {
    "CACHE_TYPE": "FileSystemCache",
    "CACHE_DIR": os.path.join(_CACHE_DIR, "filter_state"),
    "CACHE_DEFAULT_TIMEOUT": 86400,
    "CACHE_THRESHOLD": 1000,
}

EXPLORE_FORM_DATA_CACHE_CONFIG = {
    "CACHE_TYPE": "FileSystemCache",
    "CACHE_DIR": os.path.join(_CACHE_DIR, "explore_form"),
    "CACHE_DEFAULT_TIMEOUT": 86400,
    "CACHE_THRESHOLD": 1000,
}

EXTRA_CATEGORICAL_COLOR_SCHEMES = [
    {
        "id": "procurement_enterprise",
        "description": "Enterprise Light palette matching PowerBI ProcurementDashboard.",
        "label": "Procurement Enterprise",
        "isDefault": True,
        "colors": [
            "#174EA6",
            "#4385E8",
            "#A8CDF5",
            "#D97706",
            "#719ED7",
            "#CBD5E1",
            "#6283AE",
            "#0F172A",
        ],
    }
]


def _stale_competition_save(payload):
    """Recognize the pre-migration color autosave, not explicit dashboard edits."""
    import json

    if not isinstance(payload, dict) or set(payload) != {"json_metadata"}:
        return False
    try:
        metadata = json.loads(payload["json_metadata"])
        filters = {f["id"]: f for f in metadata["native_filter_configuration"]}
        old = ("cutoff", "begin_month", "nam", "bid_province", "vung", "dia_ban")
        previous = (*old, "comp_year", "comp_province")
        savings = (*previous, "profile_year", "saving_province")
        progress = {"NATIVE_FILTER-xp-progress_" + key for key in ("place", "field")}
        # Sessions opened before the four-group tab replaced the portrait tab.
        if progress <= set(filters) and "NATIVE_FILTER-xp-tinh_so_sanh" not in filters:
            return True
        if set(filters) == {"NATIVE_FILTER-xp-" + key for key in savings}:
            return filters["NATIVE_FILTER-xp-saving_province"]["scope"]["rootPath"] == ["TAB-xp-3"]
        if set(filters) == {"NATIVE_FILTER-xp-" + key for key in (*previous, "profile_year")}:
            return filters["NATIVE_FILTER-xp-profile_year"]["scope"]["rootPath"] == ["TAB-xp-5"]
        if set(filters) == {"NATIVE_FILTER-xp-" + key for key in previous}:
            return all(
                filters["NATIVE_FILTER-xp-" + key]["scope"]["rootPath"] == ["TAB-xp-2"]
                for key in ("comp_year", "comp_province")
            )
        return set(filters) == {"NATIVE_FILTER-xp-" + key for key in old} and all(
            "TAB-xp-2" in filters["NATIVE_FILTER-xp-" + key]["scope"]["rootPath"]
            for key in ("cutoff", "begin_month")
        )
    except (TypeError, ValueError, KeyError):
        return False


def FLASK_APP_MUTATOR(app):
    """Prevent an old tab's unload PUT from rolling back dashboard 27."""
    from flask import request

    @app.before_request
    def protect_competition_filters():
        if (
            request.method == "PUT"
            and request.path.rstrip("/") == "/api/v1/dashboard/27"
            and _stale_competition_save(request.get_json(silent=True))
        ):
            return {"message": "Bố cục và bộ lọc đã thay đổi. Vui lòng tải lại trang."}, 409
        return None
