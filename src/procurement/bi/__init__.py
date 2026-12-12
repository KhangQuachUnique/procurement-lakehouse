"""BI serving and Apache Superset dashboard bundle generation."""

from __future__ import annotations

from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from procurement.bi.superset_dashboard import (
        SupersetBundleConfig,
        build_bundle_files,
        export_bundle_zip,
    )

__all__ = [
    "SupersetBundleConfig",
    "build_bundle_files",
    "export_bundle_zip",
]


def __getattr__(name: str) -> Any:
    if name in __all__:
        from procurement.bi import superset_dashboard

        return getattr(superset_dashboard, name)
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")
