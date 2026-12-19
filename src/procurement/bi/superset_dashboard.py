"""Generate an importable Apache Superset V1 dashboard bundle mirroring Power BI Gold V3.

The generated bundle defines a Trino connection to Iceberg (`lake.gold_spark`),
17 SQL virtual datasets (5 shared filter dimensions + 12 analytical/insight views),
49 charts plus 1 methodology markdown panel, and a 6-tab Enterprise Light dashboard
matching ``PowerBI/ProcurementDashboard/tools/gold_v3_dashboard.py``.
"""

from __future__ import annotations

import argparse
import json
import os
import re
import uuid
import zipfile
from dataclasses import dataclass, replace
from datetime import datetime, timezone
from pathlib import Path
from typing import TYPE_CHECKING, Any

import yaml

if TYPE_CHECKING:
    from procurement.gold.control.releases import GoldRelease

SUPPORTED_DURATION_METRICS: tuple[str, ...] = (
    "plan_to_notice_days",
    "notice_to_close_hours",
    "close_to_first_award_days",
    "close_to_open_hours",
    "open_to_award_days",
)

DURATION_METRIC_LABELS: dict[str, str] = {
    "plan_to_notice_days": "Kế hoạch → thông báo",
    "notice_to_close_hours": "Thông báo → đóng thầu",
    "close_to_first_award_days": "Đóng thầu → kết quả đầu",
    "close_to_open_hours": "Đóng thầu → mở thầu",
    "open_to_award_days": "Mở thầu → kết quả",
}

DEFAULT_DURATION_METRIC_LABEL = DURATION_METRIC_LABELS["plan_to_notice_days"]

COLOR_SCHEME_NAME = "procurement_enterprise"

ENTERPRISE_CSS = """
.dashboard-content { background-color: #F5F6F8; }
.dashboard-component-chart-holder {
  border: 1px solid #E2E8F0;
  border-radius: 8px;
  background-color: #FFFFFF;
}
.dashboard-component-tabs .nav-tabs > li.active > a {
  color: #174EA6;
  font-weight: 600;
  border-bottom: 2px solid #174EA6;
}
""".strip()

LABEL_COLORS: dict[str, str] = {
    "ke_hoach_ty_vnd": "#174EA6",
    "trung_thau_ty_vnd": "#4385E8",
    "phan_bo_ty_vnd": "#4385E8",
    "do_phu_gia_trung": "#4385E8",
    "do_phu_mau_mo_ta": "#174EA6",
    "ty_trong_gia_ke_hoach_vnd": "#174EA6",
    "ty_trong_goi_vnd": "#A8CDF5",
    "mau_mo_ta": "#4385E8",
    "mau_ngoai_so_sanh": "#CBD5E1",
    "mau_thoi_gian": "#4385E8",
    "mau_thoi_gian_bi_loai": "#CBD5E1",
    "doi_sanh_tap_chon": "#D97706",
    "ty_le_mot_nha_thau": "#174EA6",
    "ty_trong_top10_nguoi_nhan": "#4385E8",
    "Hàng hóa": "#4385E8",
    "Xây lắp": "#174EA6",
    "Phi tư vấn": "#A8CDF5",
    "Tư vấn": "#6283AE",
    "Hỗn hợp": "#719ED7",
    "Chưa xác định": "#CBD5E1",
}


@dataclass(frozen=True)
class SupersetBundleConfig:
    """Target Trino + Iceberg Gold endpoints for the generated Superset ZIP bundle."""

    database_name: str = "Trino Lakehouse"
    trino_uri: str = "trino://superset@trino:8080/lake"
    catalog: str = "lake"
    gold_namespace: str = "gold_spark"
    dashboard_title: str = "Phân tích thị trường mua sắm công Việt Nam"
    dashboard_slug: str = "procurement-vietnam-market"
    release: GoldRelease | None = None

    def relation(self, table: str) -> str:
        if self.release is not None:
            return self.release.trino_relation(self.catalog, self.gold_namespace, table)
        return f'"{self.catalog}"."{self.gold_namespace}"."{table}"'

    def asset_key(self, key: str) -> str:
        if self.release is not None:
            return f"{self.catalog}/{self.gold_namespace}/{self.release.run_id}/{key}"
        return key


def _uid(kind: str, key: str) -> str:
    return str(uuid.uuid5(uuid.NAMESPACE_URL, f"procurement-superset/{kind}/{key}"))


def _safe_filename(name: str) -> str:
    return re.sub(r"[^A-Za-z0-9._-]+", "_", name).strip("_") or "item"


def _jinja_in_clause(filter_name: str, column_expr: str) -> str:
    return (
        f"{{% set vals = filter_values('{filter_name}') %}}"
        f"{{% if vals %}} AND {column_expr} IN ("
        "{% for v in vals %}'{{ v | replace(\"'\", \"''\") }}'"
        "{% if not loop.last %}, {% endif %}{% endfor %}){% endif %}"
    )


def _col(
    name: str,
    col_type: str = "STRING",
    *,
    verbose_name: str | None = None,
    is_dttm: bool = False,
    groupby: bool = True,
    filterable: bool = True,
) -> dict[str, Any]:
    return {
        "column_name": name,
        "verbose_name": verbose_name,
        "is_dttm": is_dttm,
        "is_active": True,
        "type": col_type,
        "advanced_data_type": None,
        "groupby": groupby,
        "filterable": filterable,
        "expression": None,
        "description": None,
        "python_date_format": None,
        "extra": None,
    }


def _metric(
    name: str,
    expression: str,
    *,
    verbose_name: str | None = None,
    d3format: str | None = ",.2f",
    description: str | None = None,
) -> dict[str, Any]:
    return {
        "metric_name": name,
        "verbose_name": verbose_name or name,
        "metric_type": None,
        "expression": expression,
        "description": description,
        "d3format": d3format,
        "currency": None,
        "extra": None,
        "warning_text": None,
    }


def _dataset_doc(
    *,
    name: str,
    description: str,
    sql: str,
    columns: list[dict[str, Any]],
    metrics: list[dict[str, Any]],
    main_dttm_col: str | None,
    config: SupersetBundleConfig,
    database_uuid: str,
) -> dict[str, Any]:
    return {
        "table_name": f"{name}__{config.release.run_id}" if config.release else name,
        "main_dttm_col": main_dttm_col,
        "description": description,
        "default_endpoint": None,
        "offset": 0,
        "cache_timeout": None,
        "schema": config.gold_namespace,
        "sql": sql.strip(),
        "params": None,
        "template_params": None,
        "filter_select_enabled": True,
        "fetch_values_predicate": None,
        "extra": None,
        "normalize_columns": False,
        "always_filter_main_dttm": False,
        "uuid": _uid("dataset", config.asset_key(name)),
        "metrics": metrics,
        "columns": columns,
        "version": "1.0.0",
        "database_uuid": database_uuid,
    }


def _build_filter_dim_datasets(
    config: SupersetBundleConfig,
    database_uuid: str,
) -> dict[str, dict[str, Any]]:
    fact_tables = (
        "fact_demand_daily",
        "fact_award_daily",
        "fact_savings_daily",
        "fact_duration_daily",
        "fact_supplier_daily",
        "fact_notice_daily",
        "fact_status_daily",
        "fact_bidding_competition_daily",
    )
    obs_union = "\n    UNION\n    ".join(
        f"SELECT report_date FROM {config.relation(t)}" for t in fact_tables
    )
    date_sql = f"""
SELECT
    d.date_key,
    CAST(DATE_TRUNC('month', d.date_key) AS DATE) AS month_start,
    d.year_month,
    d.year,
    d.year_quarter
FROM {config.relation("dim_date")} d
INNER JOIN (
    {obs_union}
) obs ON d.date_key = obs.report_date
"""
    sector_sql = f"""
SELECT
    sector_key,
    sector_code,
    sector_name,
    sector_group
FROM {config.relation("dim_sector")}
"""
    geo_sql = f"""
SELECT
    geography_key,
    province_name,
    region_name,
    COALESCE(NULLIF(TRIM(province_name), ''), geography_key)
      || CASE WHEN NULLIF(TRIM(geography_version), '') IS NOT NULL THEN ' · ' || TRIM(geography_version) ELSE '' END
      || CASE WHEN NULLIF(TRIM(province_code), '') IS NOT NULL THEN ' · ' || TRIM(province_code) ELSE '' END AS province_display
FROM {config.relation("dim_geography")}
"""
    method_sql = f"""
SELECT DISTINCT method_category
FROM {config.relation("dim_procurement_method")}
WHERE method_category IS NOT NULL
"""
    metric_case = "\n        ".join(
        f"WHEN metric_key = '{k}' THEN '{v}'" for k, v in DURATION_METRIC_LABELS.items()
    )
    metric_keys_in = ", ".join(f"'{k}'" for k in SUPPORTED_DURATION_METRICS)
    metric_sql = f"""
SELECT
    metric_key,
    CASE
        {metric_case}
        ELSE metric_name
    END AS metric_label,
    duration_unit,
    CASE WHEN duration_unit = 'hours' THEN 'giờ' ELSE 'ngày' END AS unit_vn
FROM {config.relation("dim_duration_metric")}
WHERE metric_key IN ({metric_keys_in})
"""

    return {
        "bi_dim_date": _dataset_doc(
            name="bi_dim_date",
            description="Lịch chuẩn hóa chỉ gồm các ngày có quan sát trong Gold marts.",
            sql=date_sql,
            main_dttm_col="month_start",
            columns=[
                _col("date_key", "DATE", verbose_name="Ngày", is_dttm=True),
                _col("month_start", "DATE", verbose_name="Đầu tháng", is_dttm=True),
                _col("year_month", "STRING", verbose_name="Tháng"),
                _col("year", "BIGINT", verbose_name="Năm"),
                _col("year_quarter", "STRING", verbose_name="Quý"),
            ],
            metrics=[_metric("count", "COUNT(*)", verbose_name="Số ngày", d3format=",d")],
            config=config,
            database_uuid=database_uuid,
        ),
        "bi_dim_sector": _dataset_doc(
            name="bi_dim_sector",
            description="Danh mục lĩnh vực đấu thầu cho bộ lọc đồng bộ.",
            sql=sector_sql,
            main_dttm_col=None,
            columns=[
                _col("sector_key", "STRING"),
                _col("sector_code", "STRING", verbose_name="Mã lĩnh vực"),
                _col("sector_name", "STRING", verbose_name="Lĩnh vực"),
                _col("sector_group", "STRING", verbose_name="Nhóm lĩnh vực"),
            ],
            metrics=[_metric("count", "COUNT(*)", d3format=",d")],
            config=config,
            database_uuid=database_uuid,
        ),
        "bi_dim_geography": _dataset_doc(
            name="bi_dim_geography",
            description="Danh mục địa phương theo nguồn cho bộ lọc.",
            sql=geo_sql,
            main_dttm_col=None,
            columns=[
                _col("geography_key", "STRING"),
                _col("province_name", "STRING", verbose_name="Địa phương"),
                _col("region_name", "STRING", verbose_name="Vùng"),
                _col("province_display", "STRING", verbose_name="Địa phương · phiên bản"),
            ],
            metrics=[_metric("count", "COUNT(*)", d3format=",d")],
            config=config,
            database_uuid=database_uuid,
        ),
        "bi_dim_method": _dataset_doc(
            name="bi_dim_method",
            description="Danh mục phương thức lựa chọn nhà thầu.",
            sql=method_sql,
            main_dttm_col=None,
            columns=[_col("method_category", "STRING", verbose_name="Phương thức")],
            metrics=[_metric("count", "COUNT(*)", d3format=",d")],
            config=config,
            database_uuid=database_uuid,
        ),
        "bi_dim_duration_metric": _dataset_doc(
            name="bi_dim_duration_metric",
            description="Danh mục 5 chỉ số thời gian quy trình được hỗ trợ.",
            sql=metric_sql,
            main_dttm_col=None,
            columns=[
                _col("metric_key", "STRING"),
                _col("metric_label", "STRING", verbose_name="Chỉ số thời gian"),
                _col("duration_unit", "STRING"),
                _col("unit_vn", "STRING", verbose_name="Đơn vị"),
            ],
            metrics=[_metric("count", "COUNT(*)", d3format=",d")],
            config=config,
            database_uuid=database_uuid,
        ),
    }


def _build_overview_and_demand_datasets(
    config: SupersetBundleConfig,
    database_uuid: str,
) -> dict[str, dict[str, Any]]:

    demand_sql = f"""
SELECT
    f.report_date,
    CAST(DATE_TRUNC('month', d.date_key) AS DATE) AS month_start,
    d.year_month,
    s.sector_name,
    g.province_name,
    vb.band_label,
    CASE WHEN vb.band_order IS NOT NULL
         THEN CAST(vb.band_order AS VARCHAR) || '. ' || vb.band_label
         ELSE vb.band_label END AS band_display,
    vb.band_order,
    c.currency_code,
    f.package_count,
    CASE WHEN c.currency_code = 'VND' THEN f.package_count ELSE CAST(0 AS BIGINT) END AS vnd_package_count,
    CASE WHEN c.currency_code = 'VND' THEN f.eligible_amount_count ELSE CAST(0 AS BIGINT) END AS vnd_eligible_amount_count,
    CASE WHEN c.currency_code = 'VND' AND f.eligible_amount_count > 0
         THEN CAST(f.planned_amount_sum AS DOUBLE) / 1000000000.0
         ELSE 0.0 END AS vnd_planned_amount_bn,
    CASE WHEN vb.band_label = 'Từ 100 tỷ VND trở lên' THEN 1 ELSE 0 END AS is_band_ge_100b
FROM {config.relation("fact_demand_daily")} f
LEFT JOIN {config.relation("dim_date")} d ON f.report_date = d.date_key
LEFT JOIN {config.relation("dim_sector")} s ON f.sector_key = s.sector_key
LEFT JOIN {config.relation("dim_geography")} g ON f.geography_key = g.geography_key
LEFT JOIN {config.relation("dim_value_band")} vb ON f.value_band_key = vb.band_key
LEFT JOIN {config.relation("dim_currency")} c ON f.currency_key = c.currency_key
"""

    award_sql = f"""
SELECT
    f.report_date,
    CAST(DATE_TRUNC('month', d.date_key) AS DATE) AS month_start,
    d.year_month,
    s.sector_name,
    g.province_name,
    COALESCE(NULLIF(TRIM(g.province_name), ''), g.geography_key)
      || CASE WHEN NULLIF(TRIM(g.geography_version), '') IS NOT NULL THEN ' · ' || TRIM(g.geography_version) ELSE '' END
      || CASE WHEN NULLIF(TRIM(g.province_code), '') IS NOT NULL THEN ' · ' || TRIM(g.province_code) ELSE '' END AS province_display,
    g.geography_key,
    CASE WHEN g.geography_key NOT IN ('GEO_UNKNOWN', 'GEO_MULTI_UNALLOCATED') THEN 'true' ELSE 'false' END AS is_known_geography,
    m.method_category,
    c.currency_code,
    f.award_scope_count,
    f.effective_award_scope_count,
    f.eligible_amount_count,
    CASE WHEN c.currency_code = 'VND' THEN f.eligible_amount_count ELSE CAST(0 AS BIGINT) END AS vnd_eligible_amount_count,
    CASE WHEN c.currency_code = 'VND' AND f.eligible_amount_count > 0
         THEN CAST(f.award_amount_sum AS DOUBLE) / 1000000000.0
         ELSE 0.0 END AS vnd_award_amount_bn,
    CASE WHEN c.currency_code = 'VND' AND f.eligible_amount_count > 0
              AND g.geography_key IN ('GEO_UNKNOWN', 'GEO_MULTI_UNALLOCATED')
         THEN CAST(f.award_amount_sum AS DOUBLE) / 1000000000.0
         ELSE 0.0 END AS missing_geo_award_bn
FROM {config.relation("fact_award_daily")} f
LEFT JOIN {config.relation("dim_date")} d ON f.report_date = d.date_key
LEFT JOIN {config.relation("dim_sector")} s ON f.sector_key = s.sector_key
LEFT JOIN {config.relation("dim_geography")} g ON f.geography_key = g.geography_key
LEFT JOIN {config.relation("dim_procurement_method")} m ON f.method_key = m.method_key
LEFT JOIN {config.relation("dim_currency")} c ON f.currency_key = c.currency_key
"""

    overview_sql = f"""
SELECT
    f.report_date,
    CAST(DATE_TRUNC('month', d.date_key) AS DATE) AS month_start,
    d.year_month,
    s.sector_name,
    g.province_name,
    CAST(f.planned_amount_sum AS DOUBLE) / 1000000000.0 AS planned_bn,
    0.0 AS award_bn
FROM {config.relation("fact_demand_daily")} f
LEFT JOIN {config.relation("dim_date")} d ON f.report_date = d.date_key
LEFT JOIN {config.relation("dim_sector")} s ON f.sector_key = s.sector_key
LEFT JOIN {config.relation("dim_geography")} g ON f.geography_key = g.geography_key
INNER JOIN {config.relation("dim_currency")} c ON f.currency_key = c.currency_key AND c.currency_code = 'VND'
WHERE f.eligible_amount_count > 0
UNION ALL
SELECT
    f.report_date,
    CAST(DATE_TRUNC('month', d.date_key) AS DATE) AS month_start,
    d.year_month,
    s.sector_name,
    g.province_name,
    0.0 AS planned_bn,
    CAST(f.award_amount_sum AS DOUBLE) / 1000000000.0 AS award_bn
FROM {config.relation("fact_award_daily")} f
LEFT JOIN {config.relation("dim_date")} d ON f.report_date = d.date_key
LEFT JOIN {config.relation("dim_sector")} s ON f.sector_key = s.sector_key
LEFT JOIN {config.relation("dim_geography")} g ON f.geography_key = g.geography_key
INNER JOIN {config.relation("dim_currency")} c ON f.currency_key = c.currency_key AND c.currency_code = 'VND'
WHERE f.eligible_amount_count > 0
"""

    overview_insight_expr = (
        "COALESCE("
        "'Nhóm từ 100 tỷ VND chiếm ' || "
        "CAST(ROUND(100.0 * CAST(SUM(CASE WHEN is_band_ge_100b = 1 THEN vnd_package_count ELSE 0 END) AS DOUBLE) "
        "/ NULLIF(CAST(SUM(vnd_package_count) AS DOUBLE), 0.0), 2) AS VARCHAR) || "
        "'% số gói và ' || "
        "CAST(ROUND(100.0 * SUM(CASE WHEN is_band_ge_100b = 1 THEN vnd_planned_amount_bn ELSE 0.0 END) "
        "/ NULLIF(SUM(vnd_planned_amount_bn), 0.0), 2) AS VARCHAR) || "
        "'% giá trị kế hoạch.', "
        "'Chưa đủ quan sát để diễn giải trong phạm vi đã chọn.')"
    )

    return {
        "bi_demand_daily": _dataset_doc(
            name="bi_demand_daily",
            description="Nhu cầu kế hoạch theo ngày, địa phương, lĩnh vực và quy mô gói.",
            sql=demand_sql,
            main_dttm_col="month_start",
            columns=[
                _col("report_date", "DATE", is_dttm=True),
                _col("month_start", "DATE", verbose_name="Tháng", is_dttm=True),
                _col("year_month", "STRING", verbose_name="Tháng"),
                _col("sector_name", "STRING", verbose_name="Lĩnh vực"),
                _col("province_name", "STRING", verbose_name="Địa phương"),
                _col("band_label", "STRING", verbose_name="Quy mô gói"),
                _col("band_display", "STRING", verbose_name="Quy mô gói"),
                _col("band_order", "BIGINT", groupby=False),
                _col("currency_code", "STRING", verbose_name="Tiền tệ"),
                _col("package_count", "BIGINT", groupby=False, filterable=False),
                _col("vnd_package_count", "BIGINT", groupby=False, filterable=False),
                _col("vnd_eligible_amount_count", "BIGINT", groupby=False, filterable=False),
                _col("vnd_planned_amount_bn", "DOUBLE", groupby=False, filterable=False),
                _col("is_band_ge_100b", "INTEGER", groupby=False),
            ],
            metrics=[
                _metric("so_goi_ke_hoach", "SUM(package_count)", verbose_name="Số gói kế hoạch", d3format=",d"),
                _metric("ke_hoach_ty_vnd", "SUM(vnd_planned_amount_bn)", verbose_name="Kế hoạch · tỷ VND", d3format=",.1f"),
                _metric(
                    "ty_trong_gia_ke_hoach_vnd",
                    "SUM(vnd_planned_amount_bn) / NULLIF(SUM(SUM(vnd_planned_amount_bn)) OVER (), 0.0)",
                    verbose_name="Tỷ trọng giá kế hoạch VND",
                    d3format=",.2%",
                ),
                _metric(
                    "ty_trong_goi_vnd",
                    "CAST(SUM(vnd_package_count) AS DOUBLE) / NULLIF(CAST(SUM(SUM(vnd_package_count)) OVER () AS DOUBLE), 0.0)",
                    verbose_name="Tỷ trọng gói VND",
                    d3format=",.2%",
                ),
                _metric(
                    "ty_trong_goi_100b",
                    "CAST(SUM(CASE WHEN is_band_ge_100b = 1 THEN vnd_package_count ELSE 0 END) AS DOUBLE) "
                    "/ NULLIF(CAST(SUM(vnd_package_count) AS DOUBLE), 0.0)",
                    verbose_name="Số gói nhóm từ 100 tỷ",
                    d3format=",.2%",
                ),
                _metric(
                    "ty_trong_gia_100b",
                    "SUM(CASE WHEN is_band_ge_100b = 1 THEN vnd_planned_amount_bn ELSE 0.0 END) "
                    "/ NULLIF(SUM(vnd_planned_amount_bn), 0.0)",
                    verbose_name="Giá trị nhóm từ 100 tỷ",
                    d3format=",.2%",
                ),
                _metric(
                    "nhan_dinh_tong_quan",
                    overview_insight_expr,
                    verbose_name="Nhận định tổng quan",
                    d3format=None,
                ),
            ],
            config=config,
            database_uuid=database_uuid,
        ),
        "bi_award_daily": _dataset_doc(
            name="bi_award_daily",
            description="Kết quả lựa chọn nhà thầu theo ngày, lĩnh vực và địa phương.",
            sql=award_sql,
            main_dttm_col="month_start",
            columns=[
                _col("report_date", "DATE", is_dttm=True),
                _col("month_start", "DATE", verbose_name="Tháng", is_dttm=True),
                _col("year_month", "STRING", verbose_name="Tháng"),
                _col("sector_name", "STRING", verbose_name="Lĩnh vực"),
                _col("province_name", "STRING", verbose_name="Địa phương"),
                _col("province_display", "STRING", verbose_name="Địa phương · phiên bản"),
                _col("geography_key", "STRING"),
                _col("is_known_geography", "STRING"),
                _col("method_category", "STRING", verbose_name="Phương thức"),
                _col("currency_code", "STRING", verbose_name="Tiền tệ"),
                _col("award_scope_count", "BIGINT", groupby=False, filterable=False),
                _col("effective_award_scope_count", "BIGINT", groupby=False, filterable=False),
                _col("eligible_amount_count", "BIGINT", groupby=False, filterable=False),
                _col("vnd_eligible_amount_count", "BIGINT", groupby=False, filterable=False),
                _col("vnd_award_amount_bn", "DOUBLE", groupby=False, filterable=False),
                _col("missing_geo_award_bn", "DOUBLE", groupby=False, filterable=False),
            ],
            metrics=[
                _metric("luot_ket_qua_hieu_luc", "SUM(effective_award_scope_count)", verbose_name="Lượt kết quả hiệu lực", d3format=",d"),
                _metric("trung_thau_ty_vnd", "SUM(vnd_award_amount_bn)", verbose_name="Trúng thầu · tỷ VND", d3format=",.1f"),
                _metric("mau_gia_trung_vnd", "SUM(vnd_eligible_amount_count)", verbose_name="Mẫu giá trúng VND", d3format=",d"),
                _metric(
                    "do_phu_gia_trung",
                    "CAST(SUM(eligible_amount_count) AS DOUBLE) / NULLIF(CAST(SUM(effective_award_scope_count) AS DOUBLE), 0.0)",
                    verbose_name="Độ phủ giá trúng",
                    d3format=",.2%",
                ),
                _metric(
                    "gia_trung_thieu_dia_phuong",
                    "SUM(missing_geo_award_bn)",
                    verbose_name="Giá trúng thiếu địa phương · tỷ VND",
                    d3format=",.1f",
                ),
            ],
            config=config,
            database_uuid=database_uuid,
        ),
        "bi_overview_monthly": _dataset_doc(
            name="bi_overview_monthly",
            description="Đối chiếu giá trị kế hoạch và giá trúng VND theo tháng.",
            sql=overview_sql,
            main_dttm_col="month_start",
            columns=[
                _col("report_date", "DATE", is_dttm=True),
                _col("month_start", "DATE", verbose_name="Tháng", is_dttm=True),
                _col("year_month", "STRING", verbose_name="Tháng"),
                _col("sector_name", "STRING", verbose_name="Lĩnh vực"),
                _col("province_name", "STRING", verbose_name="Địa phương"),
                _col("planned_bn", "DOUBLE", groupby=False, filterable=False),
                _col("award_bn", "DOUBLE", groupby=False, filterable=False),
            ],
            metrics=[
                _metric("ke_hoach_ty_vnd", "SUM(planned_bn)", verbose_name="Kế hoạch · tỷ VND", d3format=",.1f"),
                _metric("trung_thau_ty_vnd", "SUM(award_bn)", verbose_name="Trúng thầu · tỷ VND", d3format=",.1f"),
            ],
            config=config,
            database_uuid=database_uuid,
        ),
    }


def _build_competition_and_savings_datasets(
    config: SupersetBundleConfig,
    database_uuid: str,
) -> dict[str, dict[str, Any]]:

    comp_sql = f"""
SELECT
    f.report_date,
    CAST(DATE_TRUNC('month', d.date_key) AS DATE) AS month_start,
    d.year_month,
    s.sector_name,
    g.province_name,
    CASE WHEN g.geography_key NOT IN ('GEO_UNKNOWN', 'GEO_MULTI_UNALLOCATED') THEN 'true' ELSE 'false' END AS is_known_geography,
    m.method_category,
    vb.band_label,
    CASE WHEN vb.band_order IS NOT NULL
         THEN CAST(vb.band_order AS VARCHAR) || '. ' || vb.band_label
         ELSE vb.band_label END AS band_display,
    vb.band_order,
    f.opening_count,
    f.total_bidders,
    f.single_bidder_count,
    f.multi_bidder_count,
    f.tech_passed_count,
    f.tech_failed_count
FROM {config.relation("fact_bidding_competition_daily")} f
LEFT JOIN {config.relation("dim_date")} d ON f.report_date = d.date_key
LEFT JOIN {config.relation("dim_sector")} s ON f.sector_key = s.sector_key
LEFT JOIN {config.relation("dim_geography")} g ON f.geography_key = g.geography_key
LEFT JOIN {config.relation("dim_procurement_method")} m ON f.method_key = m.method_key
LEFT JOIN {config.relation("dim_value_band")} vb ON f.value_band_key = vb.band_key
"""

    comp_insight_sql = f"""
WITH filtered AS (
    SELECT
        s.sector_name,
        f.opening_count,
        f.single_bidder_count
    FROM {config.relation("fact_bidding_competition_daily")} f
    LEFT JOIN {config.relation("dim_date")} d ON f.report_date = d.date_key
    LEFT JOIN {config.relation("dim_sector")} s ON f.sector_key = s.sector_key
    LEFT JOIN {config.relation("dim_geography")} g ON f.geography_key = g.geography_key
    LEFT JOIN {config.relation("dim_procurement_method")} m ON f.method_key = m.method_key
    WHERE 1=1
      {_jinja_in_clause("year_month", "d.year_month")}
      {_jinja_in_clause("sector_name", "s.sector_name")}
      {_jinja_in_clause("province_name", "g.province_name")}
      {_jinja_in_clause("method_category", "m.method_category")}
),
by_sector AS (
    SELECT
        sector_name,
        SUM(opening_count) AS sector_openings,
        CAST(SUM(single_bidder_count) AS DOUBLE) / NULLIF(CAST(SUM(opening_count) AS DOUBLE), 0.0) AS single_rate
    FROM filtered
    GROUP BY sector_name
)
SELECT
    CASE WHEN COUNT(*) FILTER (WHERE sector_openings >= 30) > 1
         THEN (MAX(CASE WHEN sector_openings >= 30 THEN single_rate END)
               - MIN(CASE WHEN sector_openings >= 30 THEN single_rate END)) * 100.0
         ELSE NULL END AS spread_pct_points,
    COUNT(*) FILTER (WHERE sector_openings >= 30) AS qualifying_sector_count,
    COALESCE(SUM(sector_openings), 0) AS total_openings
FROM by_sector
"""

    savings_sql = f"""
SELECT
    f.report_date,
    CAST(DATE_TRUNC('month', d.date_key) AS DATE) AS month_start,
    d.year_month,
    s.sector_name,
    g.province_name,
    CASE WHEN g.geography_key NOT IN ('GEO_UNKNOWN', 'GEO_MULTI_UNALLOCATED') THEN 'true' ELSE 'false' END AS is_known_geography,
    m.method_category,
    vb.band_label,
    CASE WHEN vb.band_order IS NOT NULL
         THEN CAST(vb.band_order AS VARCHAR) || '. ' || vb.band_label
         ELSE vb.band_label END AS band_display,
    vb.band_order,
    c.currency_code,
    f.scope_count,
    f.descriptive_sample_count,
    GREATEST(f.scope_count - f.descriptive_sample_count, CAST(0 AS BIGINT)) AS excluded_sample_count,
    CAST(f.descriptive_baseline_sum AS DOUBLE) / 1000000000.0 AS descriptive_baseline_bn,
    CAST(f.descriptive_award_sum AS DOUBLE) / 1000000000.0 AS descriptive_award_bn,
    CAST(f.descriptive_difference_sum AS DOUBLE) / 1000000000.0 AS descriptive_difference_bn
FROM {config.relation("fact_savings_daily")} f
LEFT JOIN {config.relation("dim_date")} d ON f.report_date = d.date_key
LEFT JOIN {config.relation("dim_sector")} s ON f.sector_key = s.sector_key
LEFT JOIN {config.relation("dim_geography")} g ON f.geography_key = g.geography_key
LEFT JOIN {config.relation("dim_procurement_method")} m ON f.method_key = m.method_key
LEFT JOIN {config.relation("dim_value_band")} vb ON f.value_band_key = vb.band_key
LEFT JOIN {config.relation("dim_currency")} c ON f.currency_key = c.currency_key
"""

    comp_insight_expr = (
        "COALESCE("
        "'Biên độ tỷ lệ một nhà thầu: ' || CAST(ROUND(MAX(spread_pct_points), 1) AS VARCHAR) || ' điểm phần trăm.', "
        "'Chưa đủ quan sát (>= 30 lượt mở ở ít nhất 2 lĩnh vực) trong phạm vi đã chọn.')"
    )
    savings_insight_expr = (
        "CASE WHEN SUM(descriptive_sample_count) > 0 AND SUM(descriptive_baseline_bn) <> 0 THEN "
        "'Mẫu đủ điều kiện: ' || CAST(SUM(descriptive_sample_count) AS VARCHAR) || "
        "'; chênh lệch: ' || CAST(ROUND(100.0 * SUM(descriptive_difference_bn) / SUM(descriptive_baseline_bn), 2) AS VARCHAR) || '% dự toán.' "
        "ELSE 'Chưa đủ quan sát để diễn giải trong phạm vi đã chọn.' END"
    )

    return {
        "bi_competition_daily": _dataset_doc(
            name="bi_competition_daily",
            description="Mức độ cạnh tranh và tỷ lệ một nhà thầu theo mở thầu.",
            sql=comp_sql,
            main_dttm_col="month_start",
            columns=[
                _col("report_date", "DATE", is_dttm=True),
                _col("month_start", "DATE", verbose_name="Tháng", is_dttm=True),
                _col("year_month", "STRING", verbose_name="Tháng"),
                _col("sector_name", "STRING", verbose_name="Lĩnh vực"),
                _col("province_name", "STRING", verbose_name="Địa phương"),
                _col("is_known_geography", "STRING", groupby=False),
                _col("method_category", "STRING", verbose_name="Phương thức"),
                _col("band_label", "STRING", verbose_name="Quy mô gói"),
                _col("band_display", "STRING", verbose_name="Quy mô gói"),
                _col("band_order", "BIGINT", groupby=False),
                _col("opening_count", "BIGINT", groupby=False, filterable=False),
                _col("total_bidders", "BIGINT", groupby=False, filterable=False),
                _col("single_bidder_count", "BIGINT", groupby=False, filterable=False),
                _col("multi_bidder_count", "BIGINT", groupby=False, filterable=False),
                _col("tech_passed_count", "BIGINT", groupby=False, filterable=False),
                _col("tech_failed_count", "BIGINT", groupby=False, filterable=False),
            ],
            metrics=[
                _metric("luot_mo_thau", "SUM(opening_count)", verbose_name="Số lượt mở", d3format=",d"),
                _metric("luot_mot_nha_thau", "SUM(single_bidder_count)", verbose_name="Lượt một nhà thầu", d3format=",d"),
                _metric(
                    "nha_thau_binh_quan",
                    "CAST(SUM(total_bidders) AS DOUBLE) / NULLIF(CAST(SUM(opening_count) AS DOUBLE), 0.0)",
                    verbose_name="TB nhà thầu/gói",
                    d3format=",.2f",
                ),
                _metric(
                    "ty_le_mot_nha_thau",
                    "CAST(SUM(single_bidder_count) AS DOUBLE) / NULLIF(CAST(SUM(opening_count) AS DOUBLE), 0.0)",
                    verbose_name="Tỷ lệ 1 nhà thầu (%)",
                    d3format=",.2%",
                ),
                _metric(
                    "ty_le_loai_ky_thuat",
                    "CAST(SUM(tech_failed_count) AS DOUBLE) "
                    "/ NULLIF(CAST(SUM(tech_passed_count + tech_failed_count) AS DOUBLE), 0.0)",
                    verbose_name="Tỷ lệ loại kỹ thuật (%)",
                    d3format=",.2%",
                ),
                _metric(
                    "doi_sanh_tap_chon",
                    "CAST(SUM(SUM(single_bidder_count)) OVER () AS DOUBLE) "
                    "/ NULLIF(CAST(SUM(SUM(opening_count)) OVER () AS DOUBLE), 0.0)",
                    verbose_name="Đối sánh tập chọn",
                    d3format=",.2%",
                ),
            ],
            config=config,
            database_uuid=database_uuid,
        ),
        "bi_competition_insight": _dataset_doc(
            name="bi_competition_insight",
            description="Nhận định biên độ cạnh tranh giữa các lĩnh vực (>= 30 lượt mở).",
            sql=comp_insight_sql,
            main_dttm_col=None,
            columns=[
                _col("spread_pct_points", "DOUBLE", groupby=False, filterable=False),
                _col("qualifying_sector_count", "BIGINT", groupby=False, filterable=False),
                _col("total_openings", "BIGINT", groupby=False, filterable=False),
            ],
            metrics=[
                _metric("bien_do_canh_tranh", "MAX(spread_pct_points)", verbose_name="Biên độ cạnh tranh (đpt)", d3format=",.1f"),
                _metric("nhan_dinh_canh_tranh", comp_insight_expr, verbose_name="Nhận định cạnh tranh", d3format=None),
            ],
            config=config,
            database_uuid=database_uuid,
        ),
        "bi_savings_daily": _dataset_doc(
            name="bi_savings_daily",
            description="Đối chiếu dự toán và giá trúng mô tả trên phạm vi so sánh.",
            sql=savings_sql,
            main_dttm_col="month_start",
            columns=[
                _col("report_date", "DATE", is_dttm=True),
                _col("month_start", "DATE", verbose_name="Tháng", is_dttm=True),
                _col("year_month", "STRING", verbose_name="Tháng"),
                _col("sector_name", "STRING", verbose_name="Lĩnh vực"),
                _col("province_name", "STRING", verbose_name="Địa phương"),
                _col("is_known_geography", "STRING", groupby=False),
                _col("method_category", "STRING", verbose_name="Phương thức"),
                _col("band_label", "STRING", verbose_name="Quy mô gói"),
                _col("band_display", "STRING", verbose_name="Quy mô gói"),
                _col("band_order", "BIGINT", groupby=False),
                _col("currency_code", "STRING", verbose_name="Tiền tệ"),
                _col("scope_count", "BIGINT", groupby=False, filterable=False),
                _col("descriptive_sample_count", "BIGINT", groupby=False, filterable=False),
                _col("excluded_sample_count", "BIGINT", groupby=False, filterable=False),
                _col("descriptive_baseline_bn", "DOUBLE", groupby=False, filterable=False),
                _col("descriptive_award_bn", "DOUBLE", groupby=False, filterable=False),
                _col("descriptive_difference_bn", "DOUBLE", groupby=False, filterable=False),
            ],
            metrics=[
                _metric("du_toan_mo_ta_ty_vnd", "SUM(descriptive_baseline_bn)", verbose_name="Giá dự toán · tỷ VND", d3format=",.1f"),
                _metric("gia_trung_mo_ta_ty_vnd", "SUM(descriptive_award_bn)", verbose_name="Giá trúng thực tế · tỷ VND", d3format=",.1f"),
                _metric("chenh_lech_mo_ta_ty_vnd", "SUM(descriptive_difference_bn)", verbose_name="Tiền tiết kiệm · tỷ VND", d3format=",.1f"),
                _metric(
                    "ty_le_chenh_lech_mo_ta",
                    "SUM(descriptive_difference_bn) / NULLIF(SUM(descriptive_baseline_bn), 0.0)",
                    verbose_name="Tỷ lệ tiết kiệm (%)",
                    d3format=",.2%",
                ),
                _metric("mau_mo_ta", "SUM(descriptive_sample_count)", verbose_name="Số gói so sánh", d3format=",d"),
                _metric("mau_ngoai_so_sanh", "SUM(excluded_sample_count)", verbose_name="Gói ngoài so sánh", d3format=",d"),
                _metric("pham_vi_so_sanh", "SUM(scope_count)", verbose_name="Tổng số gói", d3format=",d"),
                _metric(
                    "do_phu_mau_mo_ta",
                    "CAST(SUM(descriptive_sample_count) AS DOUBLE) / NULLIF(CAST(SUM(scope_count) AS DOUBLE), 0.0)",
                    verbose_name="Độ phủ dữ liệu so sánh",
                    d3format=",.2%",
                ),
                _metric("nhan_dinh_savings", savings_insight_expr, verbose_name="Nhận định so sánh giá", d3format=None),
            ],
            config=config,
            database_uuid=database_uuid,
        ),
    }


def _build_duration_supplier_and_quality_datasets(
    config: SupersetBundleConfig,
    database_uuid: str,
) -> dict[str, dict[str, Any]]:

    metric_case = "\n        ".join(
        f"WHEN dm.metric_key = '{k}' THEN '{v}'" for k, v in DURATION_METRIC_LABELS.items()
    )
    metric_keys_in = ", ".join(f"'{k}'" for k in SUPPORTED_DURATION_METRICS)
    duration_sql = f"""
SELECT
    f.report_date,
    CAST(DATE_TRUNC('month', d.date_key) AS DATE) AS month_start,
    d.year_month,
    s.sector_name,
    m.method_category,
    dm.metric_key,
    CASE
        {metric_case}
        ELSE dm.metric_name
    END AS metric_label,
    dm.duration_unit,
    CASE WHEN dm.duration_unit = 'hours' THEN 'giờ' ELSE 'ngày' END AS unit_vn,
    f.interval_count,
    f.excluded_sample_count,
    CAST(f.duration_sum AS DOUBLE) AS duration_sum,
    f.sample_count
FROM {config.relation("fact_duration_daily")} f
LEFT JOIN {config.relation("dim_date")} d ON f.report_date = d.date_key
LEFT JOIN {config.relation("dim_sector")} s ON f.sector_key = s.sector_key
LEFT JOIN {config.relation("dim_procurement_method")} m ON f.method_key = m.method_key
INNER JOIN {config.relation("dim_duration_metric")} dm
    ON f.metric_key = dm.metric_key AND dm.metric_key IN ({metric_keys_in})
"""

    supplier_sql = f"""
SELECT
    f.report_date,
    CAST(DATE_TRUNC('month', d.date_key) AS DATE) AS month_start,
    d.year_month,
    s.sector_name,
    g.province_name,
    CASE WHEN g.geography_key NOT IN ('GEO_UNKNOWN', 'GEO_MULTI_UNALLOCATED') THEN 'true' ELSE 'false' END AS is_known_geography,
    c.currency_code,
    f.party_key,
    COALESCE(NULLIF(TRIM(p.party_name), ''), 'Chưa có tên') AS party_name,
    p.party_kind,
    f.recipient_allocation_state,
    CASE f.recipient_allocation_state
        WHEN 'single_recipient' THEN 'Một người nhận'
        WHEN 'unallocated_consortium' THEN 'Liên danh chưa phân bổ'
        WHEN 'independent_winners' THEN 'Nhiều người nhận độc lập'
        WHEN 'no_winner' THEN 'Chưa có người trúng'
        ELSE f.recipient_allocation_state
    END AS allocation_label,
    CASE WHEN f.recipient_allocation_state = 'single_recipient'
              AND f.eligible_amount_count > 0
              AND p.party_kind <> 'UNKNOWN'
              AND c.currency_code = 'VND'
         THEN 'true' ELSE 'false' END AS is_eligible_recipient,
    f.eligible_amount_count,
    CASE WHEN f.recipient_allocation_state = 'single_recipient'
              AND f.eligible_amount_count > 0
              AND p.party_kind <> 'UNKNOWN'
              AND c.currency_code = 'VND'
         THEN CAST(f.award_amount_sum AS DOUBLE) / 1000000000.0
         ELSE 0.0 END AS vnd_recipient_bn,
    CASE WHEN c.currency_code = 'VND' AND f.eligible_amount_count > 0
         THEN CAST(f.award_amount_sum AS DOUBLE) / 1000000000.0
         ELSE 0.0 END AS vnd_allocation_bn,
    CASE WHEN c.currency_code = 'VND' AND f.eligible_amount_count > 0
              AND f.recipient_allocation_state <> 'single_recipient'
         THEN CAST(f.award_amount_sum AS DOUBLE) / 1000000000.0
         ELSE 0.0 END AS vnd_unallocated_bn
FROM {config.relation("fact_supplier_daily")} f
LEFT JOIN {config.relation("dim_date")} d ON f.report_date = d.date_key
LEFT JOIN {config.relation("dim_sector")} s ON f.sector_key = s.sector_key
LEFT JOIN {config.relation("dim_geography")} g ON f.geography_key = g.geography_key
LEFT JOIN {config.relation("dim_currency")} c ON f.currency_key = c.currency_key
LEFT JOIN {config.relation("dim_party")} p ON f.party_key = p.party_key
"""

    supplier_cte = f"""
WITH filtered AS (
    SELECT
        s.sector_name,
        f.party_key,
        p.party_kind,
        f.recipient_allocation_state,
        f.eligible_amount_count,
        CAST(f.award_amount_sum AS DOUBLE) / 1000000000.0 AS amount_bn
    FROM {config.relation("fact_supplier_daily")} f
    LEFT JOIN {config.relation("dim_date")} d ON f.report_date = d.date_key
    LEFT JOIN {config.relation("dim_sector")} s ON f.sector_key = s.sector_key
    LEFT JOIN {config.relation("dim_geography")} g ON f.geography_key = g.geography_key
    INNER JOIN {config.relation("dim_currency")} c ON f.currency_key = c.currency_key AND c.currency_code = 'VND'
    LEFT JOIN {config.relation("dim_party")} p ON f.party_key = p.party_key
    WHERE f.eligible_amount_count > 0
      {_jinja_in_clause("year_month", "d.year_month")}
      {_jinja_in_clause("sector_name", "s.sector_name")}
      {_jinja_in_clause("province_name", "g.province_name")}
)"""

    cr10_overall_sql = f"""
{supplier_cte},
party_totals AS (
    SELECT
        party_key,
        SUM(amount_bn) AS recipient_bn
    FROM filtered
    WHERE recipient_allocation_state = 'single_recipient' AND party_kind <> 'UNKNOWN'
    GROUP BY party_key
),
ranked AS (
    SELECT
        party_key,
        recipient_bn,
        ROW_NUMBER() OVER (ORDER BY recipient_bn DESC, party_key ASC) AS rn
    FROM party_totals
),
alloc_totals AS (
    SELECT SUM(amount_bn) AS total_allocation_bn FROM filtered
)
SELECT
    COUNT(*) AS distinct_recipients,
    COALESCE(SUM(recipient_bn), 0.0) AS total_recipient_bn,
    COALESCE(SUM(CASE WHEN rn <= 10 THEN recipient_bn ELSE 0.0 END), 0.0) AS top10_recipient_bn,
    MAX(alloc_totals.total_allocation_bn) AS total_allocation_bn,
    SUM(CASE WHEN rn <= 10 THEN recipient_bn ELSE 0.0 END) / NULLIF(SUM(recipient_bn), 0.0) AS top10_share,
    SUM(recipient_bn) / NULLIF(MAX(alloc_totals.total_allocation_bn), 0.0) AS recipient_coverage
FROM ranked
CROSS JOIN alloc_totals
"""

    cr10_sector_sql = f"""
{supplier_cte},
party_sector_totals AS (
    SELECT
        sector_name,
        party_key,
        SUM(amount_bn) AS recipient_bn
    FROM filtered
    WHERE recipient_allocation_state = 'single_recipient' AND party_kind <> 'UNKNOWN'
    GROUP BY sector_name, party_key
),
ranked AS (
    SELECT
        sector_name,
        party_key,
        recipient_bn,
        ROW_NUMBER() OVER (PARTITION BY sector_name ORDER BY recipient_bn DESC, party_key ASC) AS rn
    FROM party_sector_totals
)
SELECT
    sector_name,
    COUNT(*) AS distinct_recipients,
    COALESCE(SUM(recipient_bn), 0.0) AS total_recipient_bn,
    COALESCE(SUM(CASE WHEN rn <= 10 THEN recipient_bn ELSE 0.0 END), 0.0) AS top10_recipient_bn,
    SUM(CASE WHEN rn <= 10 THEN recipient_bn ELSE 0.0 END) / NULLIF(SUM(recipient_bn), 0.0) AS top10_share
FROM ranked
GROUP BY sector_name
"""

    streams = (
        ("fact_demand_daily", "Nhu cầu", 1),
        ("fact_award_daily", "Kết quả", 2),
        ("fact_savings_daily", "So giá", 3),
        ("fact_bidding_competition_daily", "Mở thầu", 4),
        ("fact_duration_daily", "Thời gian", 5),
        ("fact_supplier_daily", "Người nhận", 6),
        ("fact_notice_daily", "Thông báo", 7),
        ("fact_status_daily", "Trạng thái", 8),
    )
    quality_cov_sql = "\nUNION ALL\n".join(
        f"""SELECT
    f.report_date,
    CAST(DATE_TRUNC('month', d.date_key) AS DATE) AS month_start,
    d.year_month,
    s.sector_name,
    '{label}' AS stream_label,
    {order} AS stream_order,
    CAST(1 AS BIGINT) AS record_count
FROM {config.relation(table)} f
LEFT JOIN {config.relation("dim_date")} d ON f.report_date = d.date_key
LEFT JOIN {config.relation("dim_sector")} s ON f.sector_key = s.sector_key"""
        for table, label, order in streams
    )

    quality_rates_sql = f"""
SELECT
    f.report_date,
    CAST(DATE_TRUNC('month', d.date_key) AS DATE) AS month_start,
    d.year_month,
    s.sector_name,
    f.eligible_amount_count AS award_eligible_cnt,
    f.effective_award_scope_count AS award_effective_cnt,
    CAST(0 AS BIGINT) AS savings_desc_cnt,
    CAST(0 AS BIGINT) AS savings_scope_cnt
FROM {config.relation("fact_award_daily")} f
LEFT JOIN {config.relation("dim_date")} d ON f.report_date = d.date_key
LEFT JOIN {config.relation("dim_sector")} s ON f.sector_key = s.sector_key
UNION ALL
SELECT
    f.report_date,
    CAST(DATE_TRUNC('month', d.date_key) AS DATE) AS month_start,
    d.year_month,
    s.sector_name,
    CAST(0 AS BIGINT) AS award_eligible_cnt,
    CAST(0 AS BIGINT) AS award_effective_cnt,
    f.descriptive_sample_count AS savings_desc_cnt,
    f.scope_count AS savings_scope_cnt
FROM {config.relation("fact_savings_daily")} f
LEFT JOIN {config.relation("dim_date")} d ON f.report_date = d.date_key
LEFT JOIN {config.relation("dim_sector")} s ON f.sector_key = s.sector_key
"""

    duration_guard = "COUNT(DISTINCT metric_key) = 1"
    duration_insight_expr = (
        f"CASE WHEN {duration_guard} AND SUM(sample_count) > 0 THEN "
        "'Bình quân ' || CAST(ROUND(CAST(SUM(duration_sum) AS DOUBLE) / NULLIF(CAST(SUM(sample_count) AS DOUBLE), 0.0), 1) AS VARCHAR) "
        "|| ' ' || MAX(unit_vn) || ' dựa trên ' || CAST(SUM(sample_count) AS VARCHAR) "
        "|| ' khoảng hợp lệ. Tỷ lệ bị loại là ' || "
        "CAST(ROUND(100.0 * CAST(SUM(excluded_sample_count) AS DOUBLE) / NULLIF(CAST(SUM(interval_count) AS DOUBLE), 0.0), 2) AS VARCHAR) || '%.' "
        "ELSE 'Chọn đúng một chỉ số thời gian để xem nhận định trong phạm vi đã chọn.' END"
    )
    cr10_insight_expr = (
        "COALESCE("
        "'Top 10 chiếm ' || CAST(ROUND(100.0 * MAX(top10_share), 2) AS VARCHAR) || "
        "'% giá trị; định danh đạt ' || CAST(ROUND(100.0 * MAX(recipient_coverage), 2) AS VARCHAR) || '% tổng phân bổ.', "
        "'Chưa đủ quan sát để diễn giải trong phạm vi đã chọn.')"
    )
    quality_insight_expr = (
        "CASE WHEN SUM(savings_scope_cnt) > 0 AND SUM(award_effective_cnt) > 0 THEN "
        "'Mẫu đủ điều kiện so giá: ' || CAST(ROUND(100.0 * CAST(SUM(savings_desc_cnt) AS DOUBLE) / SUM(savings_scope_cnt), 2) AS VARCHAR) || "
        "'%. Độ phủ giá trúng: ' || CAST(ROUND(100.0 * CAST(SUM(award_eligible_cnt) AS DOUBLE) / SUM(award_effective_cnt), 2) AS VARCHAR) || '%.' "
        "ELSE 'Chưa đủ quan sát để diễn giải trong phạm vi đã chọn.' END"
    )

    return {
        "bi_duration_daily": _dataset_doc(
            name="bi_duration_daily",
            description="Thời gian quy trình theo ngày, chỉ số, lĩnh vực và phương thức.",
            sql=duration_sql,
            main_dttm_col="month_start",
            columns=[
                _col("report_date", "DATE", is_dttm=True),
                _col("month_start", "DATE", verbose_name="Tháng", is_dttm=True),
                _col("year_month", "STRING", verbose_name="Tháng"),
                _col("sector_name", "STRING", verbose_name="Lĩnh vực"),
                _col("method_category", "STRING", verbose_name="Phương thức"),
                _col("metric_key", "STRING"),
                _col("metric_label", "STRING", verbose_name="Chỉ số thời gian"),
                _col("duration_unit", "STRING"),
                _col("unit_vn", "STRING", verbose_name="Đơn vị"),
                _col("interval_count", "BIGINT", groupby=False, filterable=False),
                _col("excluded_sample_count", "BIGINT", groupby=False, filterable=False),
                _col("duration_sum", "DOUBLE", groupby=False, filterable=False),
                _col("sample_count", "BIGINT", groupby=False, filterable=False),
            ],
            metrics=[
                _metric(
                    "thoi_gian_binh_quan",
                    f"CASE WHEN {duration_guard} THEN CAST(SUM(duration_sum) AS DOUBLE) "
                    "/ NULLIF(CAST(SUM(sample_count) AS DOUBLE), 0.0) ELSE NULL END",
                    verbose_name="Thời gian bình quân",
                    d3format=",.1f",
                ),
                _metric(
                    "mau_thoi_gian",
                    f"CASE WHEN {duration_guard} THEN SUM(sample_count) ELSE NULL END",
                    verbose_name="Mẫu thời gian",
                    d3format=",d",
                ),
                _metric(
                    "mau_thoi_gian_bi_loai",
                    f"CASE WHEN {duration_guard} THEN SUM(excluded_sample_count) ELSE NULL END",
                    verbose_name="Mẫu thời gian bị loại",
                    d3format=",d",
                ),
                _metric(
                    "ty_le_mau_bi_loai",
                    f"CASE WHEN {duration_guard} THEN CAST(SUM(excluded_sample_count) AS DOUBLE) "
                    "/ NULLIF(CAST(SUM(interval_count) AS DOUBLE), 0.0) ELSE NULL END",
                    verbose_name="Tỷ lệ mẫu bị loại",
                    d3format=",.2%",
                ),
                _metric(
                    "don_vi_thoi_gian",
                    f"CASE WHEN {duration_guard} THEN MAX(unit_vn) ELSE NULL END",
                    verbose_name="Đơn vị thời gian",
                    d3format=None,
                ),
                _metric("nhan_dinh_duration", duration_insight_expr, verbose_name="Nhận định thời gian", d3format=None),
            ],
            config=config,
            database_uuid=database_uuid,
        ),
        "bi_supplier_daily": _dataset_doc(
            name="bi_supplier_daily",
            description="Phân bổ giá trị trúng thầu theo đơn vị nhận thầu và trạng thái phân bổ.",
            sql=supplier_sql,
            main_dttm_col="month_start",
            columns=[
                _col("report_date", "DATE", is_dttm=True),
                _col("month_start", "DATE", verbose_name="Tháng", is_dttm=True),
                _col("year_month", "STRING", verbose_name="Tháng"),
                _col("sector_name", "STRING", verbose_name="Lĩnh vực"),
                _col("province_name", "STRING", verbose_name="Địa phương"),
                _col("is_known_geography", "STRING", groupby=False),
                _col("currency_code", "STRING", verbose_name="Tiền tệ"),
                _col("party_key", "STRING", verbose_name="Mã định danh"),
                _col("party_name", "STRING", verbose_name="Nhà cung cấp"),
                _col("party_kind", "STRING", verbose_name="Loại định danh"),
                _col("recipient_allocation_state", "STRING"),
                _col("allocation_label", "STRING", verbose_name="Trạng thái phân bổ"),
                _col("is_eligible_recipient", "STRING"),
                _col("eligible_amount_count", "BIGINT", groupby=False, filterable=False),
                _col("vnd_recipient_bn", "DOUBLE", groupby=False, filterable=False),
                _col("vnd_allocation_bn", "DOUBLE", groupby=False, filterable=False),
                _col("vnd_unallocated_bn", "DOUBLE", groupby=False, filterable=False),
            ],
            metrics=[
                _metric("nguoi_nhan_ty_vnd", "SUM(vnd_recipient_bn)", verbose_name="Giá trị trúng thầu · tỷ VND", d3format=",.1f"),
                _metric(
                    "so_khoa_nguoi_nhan",
                    "COUNT(DISTINCT CASE WHEN is_eligible_recipient = 'true' THEN party_key END)",
                    verbose_name="Số nhà cung cấp",
                    d3format=",d",
                ),
                _metric(
                    "mau_gia_nguoi_nhan",
                    "SUM(CASE WHEN is_eligible_recipient = 'true' THEN eligible_amount_count ELSE CAST(0 AS BIGINT) END)",
                    verbose_name="Số gói/lô trúng",
                    d3format=",d",
                ),
                _metric(
                    "gia_tri_tb_goi",
                    "SUM(vnd_recipient_bn) / NULLIF(CAST(SUM(CASE WHEN is_eligible_recipient = 'true' THEN eligible_amount_count ELSE CAST(0 AS BIGINT) END) AS DOUBLE), 0.0)",
                    verbose_name="TB / gói · tỷ VND",
                    d3format=",.2f",
                ),
                _metric(
                    "gia_tri_tb_ncc",
                    "SUM(vnd_recipient_bn) / NULLIF(CAST(COUNT(DISTINCT CASE WHEN is_eligible_recipient = 'true' THEN party_key END) AS DOUBLE), 0.0)",
                    verbose_name="TB / nhà cung cấp · tỷ VND",
                    d3format=",.2f",
                ),
                _metric("phan_bo_ty_vnd", "SUM(vnd_allocation_bn)", verbose_name="Phân bổ · tỷ VND", d3format=",.1f"),
                _metric(
                    "do_phu_gia_tri_nguoi_nhan",
                    "SUM(vnd_recipient_bn) / NULLIF(SUM(vnd_allocation_bn), 0.0)",
                    verbose_name="Độ phủ giá trị người nhận",
                    d3format=",.2%",
                ),
                _metric("gia_chua_phan_bo", "SUM(vnd_unallocated_bn)", verbose_name="Giá chưa phân bổ · tỷ VND", d3format=",.1f"),
            ],
            config=config,
            database_uuid=database_uuid,
        ),
        "bi_supplier_cr10_overall": _dataset_doc(
            name="bi_supplier_cr10_overall",
            description="Tỷ trọng Top 10 người nhận (CR10) tổng thể đáp ứng theo bộ lọc dashboard.",
            sql=cr10_overall_sql,
            main_dttm_col=None,
            columns=[
                _col("distinct_recipients", "BIGINT", groupby=False, filterable=False),
                _col("total_recipient_bn", "DOUBLE", groupby=False, filterable=False),
                _col("top10_recipient_bn", "DOUBLE", groupby=False, filterable=False),
                _col("total_allocation_bn", "DOUBLE", groupby=False, filterable=False),
                _col("top10_share", "DOUBLE", groupby=False, filterable=False),
                _col("recipient_coverage", "DOUBLE", groupby=False, filterable=False),
            ],
            metrics=[
                _metric("ty_trong_top10_nguoi_nhan", "MAX(top10_share)", verbose_name="Tỷ trọng Top 10 người nhận", d3format=",.2%"),
                _metric("do_phu_gia_tri_nguoi_nhan", "MAX(recipient_coverage)", verbose_name="Độ phủ giá trị người nhận", d3format=",.2%"),
                _metric("nhan_dinh_suppliers", cr10_insight_expr, verbose_name="Nhận định nhà cung cấp", d3format=None),
            ],
            config=config,
            database_uuid=database_uuid,
        ),
        "bi_supplier_cr10_by_sector": _dataset_doc(
            name="bi_supplier_cr10_by_sector",
            description="Tỷ trọng Top 10 người nhận (CR10) trong từng lĩnh vực.",
            sql=cr10_sector_sql,
            main_dttm_col=None,
            columns=[
                _col("sector_name", "STRING", verbose_name="Lĩnh vực"),
                _col("distinct_recipients", "BIGINT", groupby=False, filterable=False),
                _col("total_recipient_bn", "DOUBLE", groupby=False, filterable=False),
                _col("top10_recipient_bn", "DOUBLE", groupby=False, filterable=False),
                _col("top10_share", "DOUBLE", groupby=False, filterable=False),
            ],
            metrics=[
                _metric("ty_trong_top10_nguoi_nhan", "MAX(top10_share)", verbose_name="Tỷ trọng Top 10 người nhận", d3format=",.2%"),
            ],
            config=config,
            database_uuid=database_uuid,
        ),
        "bi_quality_coverage_monthly": _dataset_doc(
            name="bi_quality_coverage_monthly",
            description="Số nhóm bản ghi quan sát theo tháng trên 8 luồng dữ liệu Gold.",
            sql=quality_cov_sql,
            main_dttm_col="month_start",
            columns=[
                _col("report_date", "DATE", is_dttm=True),
                _col("month_start", "DATE", verbose_name="Tháng", is_dttm=True),
                _col("year_month", "STRING", verbose_name="Tháng"),
                _col("sector_name", "STRING", verbose_name="Lĩnh vực"),
                _col("stream_label", "STRING", verbose_name="Luồng dữ liệu"),
                _col("stream_order", "INTEGER", groupby=False),
                _col("record_count", "BIGINT", groupby=False, filterable=False),
            ],
            metrics=[
                _metric("so_nhom_ban_ghi", "SUM(record_count)", verbose_name="Số nhóm bản ghi", d3format=",d"),
            ],
            config=config,
            database_uuid=database_uuid,
        ),
        "bi_quality_sector_rates": _dataset_doc(
            name="bi_quality_sector_rates",
            description="Độ phủ giá trúng và độ phủ mẫu mô tả theo lĩnh vực.",
            sql=quality_rates_sql,
            main_dttm_col="month_start",
            columns=[
                _col("report_date", "DATE", is_dttm=True),
                _col("month_start", "DATE", verbose_name="Tháng", is_dttm=True),
                _col("year_month", "STRING", verbose_name="Tháng"),
                _col("sector_name", "STRING", verbose_name="Lĩnh vực"),
                _col("award_eligible_cnt", "BIGINT", groupby=False, filterable=False),
                _col("award_effective_cnt", "BIGINT", groupby=False, filterable=False),
                _col("savings_desc_cnt", "BIGINT", groupby=False, filterable=False),
                _col("savings_scope_cnt", "BIGINT", groupby=False, filterable=False),
            ],
            metrics=[
                _metric(
                    "do_phu_gia_trung",
                    "CAST(SUM(award_eligible_cnt) AS DOUBLE) / NULLIF(CAST(SUM(award_effective_cnt) AS DOUBLE), 0.0)",
                    verbose_name="Độ phủ giá trúng",
                    d3format=",.2%",
                ),
                _metric(
                    "do_phu_mau_mo_ta",
                    "CAST(SUM(savings_desc_cnt) AS DOUBLE) / NULLIF(CAST(SUM(savings_scope_cnt) AS DOUBLE), 0.0)",
                    verbose_name="Độ phủ mẫu mô tả",
                    d3format=",.2%",
                ),
                _metric("nhan_dinh_quality", quality_insight_expr, verbose_name="Nhận định chất lượng", d3format=None),
            ],
            config=config,
            database_uuid=database_uuid,
        ),
    }


def _build_virtual_datasets(
    config: SupersetBundleConfig,
    database_uuid: str,
) -> dict[str, dict[str, Any]]:
    datasets: dict[str, dict[str, Any]] = {}
    datasets.update(_build_filter_dim_datasets(config, database_uuid))
    datasets.update(_build_overview_and_demand_datasets(config, database_uuid))
    datasets.update(_build_competition_and_savings_datasets(config, database_uuid))
    datasets.update(_build_duration_supplier_and_quality_datasets(config, database_uuid))
    return datasets


def _eq_filter(col: str, value: str) -> dict[str, Any]:
    return {
        "clause": "WHERE",
        "expressionType": "SIMPLE",
        "operator": "==",
        "subject": col,
        "comparator": value,
    }


def _chart_doc(
    *,
    key: str,
    slice_name: str,
    viz_type: str,
    dataset_name: str,
    params: dict[str, Any],
    description: str = "",
) -> dict[str, Any]:
    full_params = {
        "viz_type": viz_type,
        "time_range": "No filter",
        "color_scheme": COLOR_SCHEME_NAME,
        **params,
    }
    return {
        "slice_name": slice_name,
        "description": description or slice_name,
        "certified_by": None,
        "certification_details": None,
        "viz_type": viz_type,
        "params": full_params,
        "query_context": None,
        "cache_timeout": None,
        "uuid": _uid("chart", key),
        "version": "1.0.0",
        "dataset_uuid": _uid("dataset", dataset_name),
        "_key": key,
    }


def _big_number_chart(
    key: str,
    title: str,
    dataset: str,
    metric_name: str,
    *,
    subtitle: str,
    y_axis_format: str = ",.2f",
    adhoc_filters: list[dict[str, Any]] | None = None,
) -> dict[str, Any]:
    return _chart_doc(
        key=key,
        slice_name=title,
        viz_type="big_number_total",
        dataset_name=dataset,
        params={
            "metric": metric_name,
            "subheader": subtitle,
            "header_font_size": 0.4,
            "subheader_font_size": 0.15,
            "y_axis_format": y_axis_format,
            "adhoc_filters": adhoc_filters or [],
        },
    )


def _line_chart(
    key: str,
    title: str,
    dataset: str,
    x_axis: str,
    metrics: list[str],
    *,
    y_axis_format: str = ",.1f",
    adhoc_filters: list[dict[str, Any]] | None = None,
) -> dict[str, Any]:
    return _chart_doc(
        key=key,
        slice_name=title,
        viz_type="echarts_timeseries_line",
        dataset_name=dataset,
        params={
            "x_axis": x_axis,
            "time_grain_sqla": "P1M",
            "x_axis_sort_asc": True,
            "metrics": metrics,
            "adhoc_filters": adhoc_filters or [],
            "row_limit": 10000,
            "show_legend": len(metrics) > 1,
            "legendType": "scroll",
            "legendOrientation": "top",
            "rich_tooltip": True,
            "show_value": False,
            "markerEnabled": True,
            "markerSize": 5,
            "y_axis_format": y_axis_format,
        },
    )


def _bar_chart(
    key: str,
    title: str,
    dataset: str,
    x_axis: str,
    metrics: list[str],
    *,
    orientation: str = "horizontal",
    y_axis_format: str = ",.1f",
    stack: str | None = None,
    contribution_mode: str | None = None,
    sort_asc: bool | None = None,
    sort_metric: str | None = None,
    row_limit: int = 100,
    adhoc_filters: list[dict[str, Any]] | None = None,
    is_timeseries: bool = False,
) -> dict[str, Any]:
    params: dict[str, Any] = {
        "x_axis": x_axis,
        "metrics": metrics,
        "orientation": orientation,
        "adhoc_filters": adhoc_filters or [],
        "row_limit": row_limit,
        "show_legend": len(metrics) > 1,
        "legendType": "scroll",
        "legendOrientation": "top",
        "rich_tooltip": True,
        "show_value": len(metrics) == 1 and stack is None,
        "y_axis_format": y_axis_format,
        "x_axis_sort_asc": sort_asc if sort_asc is not None else is_timeseries,
    }
    if is_timeseries:
        params["time_grain_sqla"] = "P1M"
    else:
        params["x_axis_sort"] = sort_metric or metrics[0]
        params["order_desc"] = True
    if stack:
        params["stack"] = stack
    if contribution_mode:
        params["contributionMode"] = contribution_mode
    return _chart_doc(
        key=key,
        slice_name=title,
        viz_type="echarts_timeseries_bar",
        dataset_name=dataset,
        params=params,
    )


def _insight_chart(
    key: str,
    headline: str,
    note: str,
    dataset: str,
    metric_name: str,
    *,
    adhoc_filters: list[dict[str, Any]] | None = None,
) -> dict[str, Any]:
    template = (
        '<div style="background:#FFF8ED;border:1px solid #FDE68A;border-radius:8px;'
        'padding:14px 16px;font-family:Segoe UI,sans-serif;height:100%;box-sizing:border-box;">'
        f'<div style="color:#935009;font-size:13px;font-weight:700;margin-bottom:8px;">{headline}</div>'
        '{{#each data}}'
        f'<div style="color:#0F172A;font-size:15px;font-weight:600;line-height:1.45;margin-bottom:10px;">{{{{{metric_name}}}}}</div>'
        '{{/each}}'
        f'<div style="color:#64748B;font-size:11px;line-height:1.4;">{note}</div>'
        '</div>'
    )
    return _chart_doc(
        key=key,
        slice_name=headline,
        viz_type="handlebars",
        dataset_name=dataset,
        params={
            "query_mode": "aggregate",
            "groupby": [],
            "metrics": [metric_name],
            "adhoc_filters": adhoc_filters or [],
            "row_limit": 1,
            "handlebarsTemplate": template,
            "styleTemplate": "",
        },
    )


def _build_all_charts() -> dict[str, dict[str, Any]]:
    vnd_only = [_eq_filter("currency_code", "VND")]
    known_geo_vnd = [_eq_filter("currency_code", "VND"), _eq_filter("is_known_geography", "true")]
    eligible_supplier = [_eq_filter("is_eligible_recipient", "true")]

    charts: list[dict[str, Any]] = [
        # --- Tab 1: Overview ---
        _big_number_chart("ov_so_goi_ke_hoach", "Số gói kế hoạch", "bi_demand_daily", "so_goi_ke_hoach", subtitle="Thị trường đang chọn", y_axis_format=",d"),
        _big_number_chart("ov_ke_hoach_ty_vnd", "Kế hoạch · tỷ VND", "bi_demand_daily", "ke_hoach_ty_vnd", subtitle="Thị trường đang chọn", y_axis_format=",.1f"),
        _big_number_chart("ov_luot_ket_qua", "Lượt kết quả hiệu lực", "bi_award_daily", "luot_ket_qua_hieu_luc", subtitle="Thị trường đang chọn", y_axis_format=",d"),
        _big_number_chart("ov_trung_thau_ty_vnd", "Trúng thầu · tỷ VND", "bi_award_daily", "trung_thau_ty_vnd", subtitle="Thị trường đang chọn", y_axis_format=",.1f"),
        _line_chart("ov_trend", "Giá trị kế hoạch và giá trúng theo tháng · tỷ VND", "bi_overview_monthly", "month_start", ["ke_hoach_ty_vnd", "trung_thau_ty_vnd"], y_axis_format=",.1f"),
        _chart_doc(
            key="ov_sectors",
            slice_name="Cơ cấu giá trị trúng theo lĩnh vực · tỷ VND",
            viz_type="pie",
            dataset_name="bi_award_daily",
            params={
                "groupby": ["sector_name"],
                "metric": "trung_thau_ty_vnd",
                "adhoc_filters": vnd_only,
                "donut": True,
                "innerRadius": 55,
                "outerRadius": 75,
                "show_labels": True,
                "label_type": "key_percent",
                "number_format": ",.1f",
                "show_legend": True,
                "legendOrientation": "right",
            },
        ),
        _bar_chart("ov_bands", "Quy mô gói · tỷ trọng giá trị và số gói VND", "bi_demand_daily", "band_display", ["ty_trong_gia_ke_hoach_vnd", "ty_trong_goi_vnd"], y_axis_format=",.1%", sort_metric="band_display", sort_asc=False),
        _bar_chart("ov_geo_top5", "5 địa phương có giá trúng cao nhất · tỷ VND", "bi_award_daily", "province_display", ["trung_thau_ty_vnd"], row_limit=5, sort_asc=True, adhoc_filters=known_geo_vnd),

        # --- Tab 2: Competition ---
        _big_number_chart("cp_luot_mo_thau", "Tổng lượt mở thầu", "bi_competition_daily", "luot_mo_thau", subtitle="Các gói mở thầu có dữ liệu", y_axis_format=",d"),
        _big_number_chart("cp_nha_thau_binh_quan", "Nhà thầu bình quân / gói", "bi_competition_daily", "nha_thau_binh_quan", subtitle="Số nhà thầu dự thầu trung bình", y_axis_format=",.2f"),
        _big_number_chart("cp_ty_le_mot_nha_thau", "Tỷ lệ mở thầu chỉ 1 nhà thầu", "bi_competition_daily", "ty_le_mot_nha_thau", subtitle="% Gói mở thầu thiếu cạnh tranh", y_axis_format=",.2%"),
        _big_number_chart("cp_ty_le_loai_ky_thuat", "Tỷ lệ hồ sơ bị loại kỹ thuật", "bi_competition_daily", "ty_le_loai_ky_thuat", subtitle="% Hồ sơ trượt vòng đánh giá kỹ thuật", y_axis_format=",.2%"),
        _chart_doc(
            key="cp_sector",
            slice_name="Đối chiếu mức độ cạnh tranh theo lĩnh vực",
            viz_type="table",
            dataset_name="bi_competition_daily",
            params={
                "query_mode": "aggregate",
                "groupby": ["sector_name"],
                "metrics": ["luot_mo_thau", "nha_thau_binh_quan", "ty_le_mot_nha_thau", "ty_le_loai_ky_thuat"],
                "timeseries_limit_metric": "luot_mo_thau",
                "order_desc": True,
                "row_limit": 20,
                "show_cell_bars": True,
                "align_pn": True,
                "color_pn": False,
                "adhoc_filters": [],
            },
        ),
        _line_chart("cp_trend", "Diễn biến tỷ lệ 1 nhà thầu (%) theo tháng", "bi_competition_daily", "month_start", ["ty_le_mot_nha_thau"], y_axis_format=",.1%"),
        _chart_doc(
            key="cp_matrix",
            slice_name="Heatmap tỷ lệ 1 nhà thầu (%) theo quy mô gói (1→6) × lĩnh vực",
            viz_type="heatmap_v2",
            dataset_name="bi_competition_daily",
            params={
                "x_axis": "band_display",
                "groupby": "sector_name",
                "metric": "ty_le_mot_nha_thau",
                "linear_color_scheme": "superset_seq_1",
                "show_values": True,
                "show_legend": True,
                "show_percentage": False,
                "y_axis_format": ",.1%",
                "xscale_interval": -1,
                "yscale_interval": -1,
                "sort_x_axis": "alpha_asc",
                "sort_y_axis": "alpha_asc",
                "adhoc_filters": [],
                "row_limit": 500,
            },
        ),
        _chart_doc(
            key="cp_geo_low",
            slice_name="Top 12 địa phương ít cạnh tranh nhất (≥ 500 lượt mở)",
            viz_type="table",
            dataset_name="bi_competition_daily",
            params={
                "query_mode": "aggregate",
                "groupby": ["province_name"],
                "metrics": ["ty_le_mot_nha_thau", "nha_thau_binh_quan", "ty_le_loai_ky_thuat", "luot_mo_thau"],
                "timeseries_limit_metric": "ty_le_mot_nha_thau",
                "order_desc": True,
                "row_limit": 12,
                "show_cell_bars": True,
                "align_pn": True,
                "color_pn": False,
                "adhoc_filters": [
                    _eq_filter("is_known_geography", "true"),
                    {
                        "clause": "HAVING",
                        "expressionType": "SQL",
                        "sqlExpression": "SUM(opening_count) >= 500",
                    },
                ],
            },
        ),

        # --- Tab 3: Savings ---
        _big_number_chart("sv_du_toan", "Giá gói thầu (Dự toán) · tỷ VND", "bi_savings_daily", "du_toan_mo_ta_ty_vnd", subtitle="Tổng dự toán các gói có đối chiếu VND", y_axis_format=",.1f", adhoc_filters=vnd_only),
        _big_number_chart("sv_gia_trung", "Giá trúng thầu thực tế · tỷ VND", "bi_savings_daily", "gia_trung_mo_ta_ty_vnd", subtitle="Tổng giá trúng thực tế VND", y_axis_format=",.1f", adhoc_filters=vnd_only),
        _big_number_chart("sv_chenh_lech", "Tổng tiền tiết kiệm · tỷ VND", "bi_savings_daily", "chenh_lech_mo_ta_ty_vnd", subtitle="Giá dự toán trừ giá trúng thực tế", y_axis_format=",.1f", adhoc_filters=vnd_only),
        _big_number_chart("sv_ty_le_chenh_lech", "Tỷ lệ tiết kiệm bình quân", "bi_savings_daily", "ty_le_chenh_lech_mo_ta", subtitle="% Tiết kiệm trên tổng giá dự toán VND", y_axis_format=",.2%", adhoc_filters=vnd_only),
        _bar_chart("sv_sectors", "Tiền tiết kiệm theo lĩnh vực · tỷ VND", "bi_savings_daily", "sector_name", ["chenh_lech_mo_ta_ty_vnd"], y_axis_format=",.1f", sort_asc=True, adhoc_filters=vnd_only),
        _bar_chart("sv_sectors_rate", "Tỷ lệ tiết kiệm (%) theo lĩnh vực", "bi_savings_daily", "sector_name", ["ty_le_chenh_lech_mo_ta"], y_axis_format=",.2%", sort_asc=True, adhoc_filters=vnd_only),
        _chart_doc(
            key="sv_geo_top",
            slice_name="Top 12 địa phương tiết kiệm nhiều nhất (Giá trị & Tỷ lệ %)",
            viz_type="table",
            dataset_name="bi_savings_daily",
            params={
                "query_mode": "aggregate",
                "groupby": ["province_name"],
                "metrics": ["chenh_lech_mo_ta_ty_vnd", "ty_le_chenh_lech_mo_ta", "du_toan_mo_ta_ty_vnd", "mau_mo_ta"],
                "timeseries_limit_metric": "chenh_lech_mo_ta_ty_vnd",
                "order_desc": True,
                "row_limit": 12,
                "show_cell_bars": True,
                "align_pn": True,
                "color_pn": False,
                "adhoc_filters": known_geo_vnd,
            },
        ),
        _bar_chart("sv_bands", "Tỷ lệ tiết kiệm (%) theo quy mô gói (Thấp → Cao)", "bi_savings_daily", "band_display", ["ty_le_chenh_lech_mo_ta"], y_axis_format=",.2%", sort_metric="band_display", sort_asc=False, adhoc_filters=vnd_only),

        # --- Tab 4: Duration ---
        _big_number_chart("du_binh_quan", "Thời gian bình quân", "bi_duration_daily", "thoi_gian_binh_quan", subtitle="Theo chỉ số thời gian đang chọn", y_axis_format=",.1f"),
        _big_number_chart("du_mau_hop_le", "Số gói hợp lệ", "bi_duration_daily", "mau_thoi_gian", subtitle="Khoảng thời gian đo hợp lệ", y_axis_format=",d"),
        _big_number_chart("du_mau_bi_loai", "Số gói ngoài ngưỡng", "bi_duration_daily", "mau_thoi_gian_bi_loai", subtitle="Bị loại do bất thường mốc thời gian", y_axis_format=",d"),
        _big_number_chart("du_ty_le_bi_loai", "Tỷ lệ ngoài ngưỡng", "bi_duration_daily", "ty_le_mau_bi_loai", subtitle="% Gói ngoài ngưỡng hợp lệ", y_axis_format=",.2%"),
        _line_chart("du_trend", "Thời gian quy trình bình quân theo tháng", "bi_duration_daily", "month_start", ["thoi_gian_binh_quan"], y_axis_format=",.1f"),
        _bar_chart("du_sectors", "Thời gian bình quân theo lĩnh vực", "bi_duration_daily", "sector_name", ["thoi_gian_binh_quan"], y_axis_format=",.1f", sort_asc=True),
        _bar_chart("du_months", "Số gói hợp lệ và ngoài ngưỡng theo tháng", "bi_duration_daily", "month_start", ["mau_thoi_gian", "mau_thoi_gian_bi_loai"], orientation="vertical", y_axis_format=",d", stack="Stack", is_timeseries=True),

        # --- Tab 5: Suppliers ---
        _big_number_chart("sp_nguoi_nhan", "Tổng giá trị trúng thầu · tỷ VND", "bi_supplier_daily", "nguoi_nhan_ty_vnd", subtitle="Xác định đích danh 1 nhà cung cấp (VND)", y_axis_format=",.1f"),
        _big_number_chart("sp_so_khoa", "Tổng số nhà cung cấp", "bi_supplier_daily", "so_khoa_nguoi_nhan", subtitle="Doanh nghiệp trúng thầu độc lập", y_axis_format=",d"),
        _big_number_chart("sp_tb_ncc", "Giá trị TB / nhà cung cấp · tỷ VND", "bi_supplier_daily", "gia_tri_tb_ncc", subtitle="Doanh thu trúng thầu bình quân mỗi NCC", y_axis_format=",.2f"),
        _big_number_chart("sp_cr10", "Thị phần Top 10 nhà cung cấp (CR10)", "bi_supplier_cr10_overall", "ty_trong_top10_nguoi_nhan", subtitle="% Giá trị tập trung vào 10 NCC lớn nhất", y_axis_format=",.2%"),
        _chart_doc(
            key="sp_top10_table",
            slice_name="Top 15 nhà cung cấp trúng thầu lớn nhất · tỷ VND",
            viz_type="table",
            dataset_name="bi_supplier_daily",
            params={
                "query_mode": "aggregate",
                "groupby": ["party_name"],
                "metrics": ["nguoi_nhan_ty_vnd", "mau_gia_nguoi_nhan", "gia_tri_tb_goi"],
                "timeseries_limit_metric": "nguoi_nhan_ty_vnd",
                "order_desc": True,
                "row_limit": 15,
                "show_cell_bars": True,
                "align_pn": True,
                "color_pn": False,
                "adhoc_filters": eligible_supplier,
            },
        ),
        _bar_chart("sp_cr10_sector", "Thị phần Top 10 nhà cung cấp (CR10) theo lĩnh vực", "bi_supplier_cr10_by_sector", "sector_name", ["ty_trong_top10_nguoi_nhan"], y_axis_format=",.1%", sort_asc=True),
        _chart_doc(
            key="sp_geo_active",
            slice_name="Top 12 địa phương có nhiều nhà cung cấp trúng thầu nhất",
            viz_type="table",
            dataset_name="bi_supplier_daily",
            params={
                "query_mode": "aggregate",
                "groupby": ["province_name"],
                "metrics": ["so_khoa_nguoi_nhan", "nguoi_nhan_ty_vnd", "gia_tri_tb_ncc"],
                "timeseries_limit_metric": "so_khoa_nguoi_nhan",
                "order_desc": True,
                "row_limit": 12,
                "show_cell_bars": True,
                "align_pn": True,
                "color_pn": False,
                "adhoc_filters": [
                    _eq_filter("is_eligible_recipient", "true"),
                    _eq_filter("is_known_geography", "true"),
                ],
            },
        ),

        # --- Tab 6: Quality ---
        _big_number_chart("ql_thieu_dia_phuong", "Giá trúng thiếu địa phương · tỷ VND", "bi_award_daily", "gia_trung_thieu_dia_phuong", subtitle="Giá trị trúng bằng VND chưa gắn tỉnh", y_axis_format=",.1f"),
        _big_number_chart("ql_chua_phan_bo", "Giá chưa phân bổ · tỷ VND", "bi_supplier_daily", "gia_chua_phan_bo", subtitle="Ngoài trạng thái một người nhận", y_axis_format=",.1f"),
        _chart_doc(
            key="ql_matrix",
            slice_name="Quan sát theo tháng · số nhóm bản ghi trên 8 luồng",
            viz_type="pivot_table_v2",
            dataset_name="bi_quality_coverage_monthly",
            params={
                "groupbyRows": ["year_month"],
                "groupbyColumns": ["stream_label"],
                "metrics": ["so_nhom_ban_ghi"],
                "aggregateFunction": "Sum",
                "valueFormat": ",d",
                "rowTotals": False,
                "colTotals": False,
                "adhoc_filters": [],
                "row_limit": 2000,
            },
        ),
        _insight_chart(
            "ql_insight",
            "Khả năng sử dụng dữ liệu",
            "Độ phủ dùng mẫu số riêng cho từng chỉ tiêu.",
            "bi_quality_sector_rates",
            "nhan_dinh_quality",
        ),
        _bar_chart("ql_coverage_rates", "Độ phủ trong từng tập mẫu · %", "bi_quality_sector_rates", "sector_name", ["do_phu_gia_trung", "do_phu_mau_mo_ta"], y_axis_format=",.1%"),
        _bar_chart("ql_samples", "Phạm vi so sánh theo lĩnh vực · lượt", "bi_savings_daily", "sector_name", ["mau_mo_ta", "mau_ngoai_so_sanh"], y_axis_format=",d", stack="Stack"),
    ]
    return {c["_key"]: c for c in charts}


def _grid_nodes(
    tab_id: str,
    rows_spec: list[tuple[str, list[tuple[str, int, str]]]],
    charts: dict[str, dict[str, Any]],
) -> tuple[list[str], dict[str, dict[str, Any]]]:
    """Build grid ROW/CHART/MARKDOWN nodes for one dashboard tab."""
    nodes: dict[str, dict[str, Any]] = {}
    row_ids: list[str] = []
    for row_id, items in rows_spec:
        row_ids.append(row_id)
        child_ids: list[str] = []
        for comp_id, width, height, kind, key_or_md in (
            (
                f"MARKDOWN-{item_key}" if item_kind == "MARKDOWN" else f"CHART-{item_key}",
                item_width,
                16 if row_id.endswith("-1") else 52,
                item_kind,
                item_key,
            )
            for item_key, item_width, item_kind in items
        ):
            child_ids.append(comp_id)
            parents = ["ROOT_ID", "TABS-main", tab_id, row_id]
            if kind == "MARKDOWN":
                nodes[comp_id] = {
                    "type": "MARKDOWN",
                    "id": comp_id,
                    "children": [],
                    "parents": parents,
                    "meta": {
                        "width": width,
                        "height": height,
                        "code": (
                            "### GIỚI HẠN CẦN BIẾT\n\n"
                            "- Có bản ghi chưa chứng minh thu thập đầy đủ.\n"
                            "- Kỹ thuật và tiền dự thầu: cần xác minh cách tổng hợp.\n"
                            "- Ô trống biểu thị thiếu quan sát hoặc thiếu mẫu hợp lệ."
                        ),
                    },
                }
            else:
                ch = charts[key_or_md]
                nodes[comp_id] = {
                    "type": "CHART",
                    "id": comp_id,
                    "children": [],
                    "parents": parents,
                    "meta": {
                        "chartId": 0,
                        "height": height,
                        "width": width,
                        "sliceName": ch["slice_name"],
                        "uuid": ch["uuid"],
                    },
                }
        nodes[row_id] = {
            "type": "ROW",
            "id": row_id,
            "children": child_ids,
            "parents": ["ROOT_ID", "TABS-main", tab_id],
            "meta": {"background": "BACKGROUND_TRANSPARENT"},
        }
    return row_ids, nodes


def _build_native_filters(config: SupersetBundleConfig) -> list[dict[str, Any]]:
    return [
        {
            "id": "NATIVE_FILTER-month",
            "name": "Tháng",
            "filterType": "filter_select",
            "targets": [{"datasetUuid": _uid("dataset", config.asset_key("bi_dim_date")), "column": {"name": "year_month"}}],
            "defaultDataMask": {"extraFormData": {}, "filterState": {}, "ownState": {}},
            "cascadeParentIds": [],
            "scope": {"rootPath": ["ROOT_ID"], "excluded": []},
            "type": "NATIVE_FILTER",
            "description": "Bộ lọc tháng đồng bộ toàn dashboard.",
            "controlValues": {
                "enableEmptyFilter": False,
                "defaultToFirstItem": False,
                "multiSelect": True,
                "searchAllOptions": True,
                "inverseSelection": False,
                "sortAscending": True,
            },
        },
        {
            "id": "NATIVE_FILTER-sector",
            "name": "Lĩnh vực",
            "filterType": "filter_select",
            "targets": [{"datasetUuid": _uid("dataset", config.asset_key("bi_dim_sector")), "column": {"name": "sector_name"}}],
            "defaultDataMask": {"extraFormData": {}, "filterState": {}, "ownState": {}},
            "cascadeParentIds": [],
            "scope": {"rootPath": ["ROOT_ID"], "excluded": []},
            "type": "NATIVE_FILTER",
            "description": "Bộ lọc lĩnh vực đồng bộ toàn dashboard.",
            "controlValues": {
                "enableEmptyFilter": False,
                "defaultToFirstItem": False,
                "multiSelect": True,
                "searchAllOptions": True,
                "inverseSelection": False,
                "sortAscending": True,
            },
        },
        {
            "id": "NATIVE_FILTER-geography",
            "name": "Địa phương theo nguồn",
            "filterType": "filter_select",
            "targets": [{"datasetUuid": _uid("dataset", config.asset_key("bi_dim_geography")), "column": {"name": "province_name"}}],
            "defaultDataMask": {"extraFormData": {}, "filterState": {}, "ownState": {}},
            "cascadeParentIds": [],
            "scope": {
                "rootPath": ["TAB-overview", "TAB-competition", "TAB-savings", "TAB-suppliers"],
                "excluded": [],
            },
            "type": "NATIVE_FILTER",
            "description": "Áp dụng cho Tổng quan, Cạnh tranh, Chênh lệch và Nhà cung cấp.",
            "controlValues": {
                "enableEmptyFilter": False,
                "defaultToFirstItem": False,
                "multiSelect": True,
                "searchAllOptions": True,
                "inverseSelection": False,
                "sortAscending": True,
            },
        },
        {
            "id": "NATIVE_FILTER-method",
            "name": "Phương thức",
            "filterType": "filter_select",
            "targets": [{"datasetUuid": _uid("dataset", config.asset_key("bi_dim_method")), "column": {"name": "method_category"}}],
            "defaultDataMask": {"extraFormData": {}, "filterState": {}, "ownState": {}},
            "cascadeParentIds": [],
            "scope": {
                "rootPath": ["TAB-competition", "TAB-savings", "TAB-duration"],
                "excluded": [],
            },
            "type": "NATIVE_FILTER",
            "description": "Áp dụng cho Cạnh tranh, Chênh lệch và Thời gian quy trình.",
            "controlValues": {
                "enableEmptyFilter": False,
                "defaultToFirstItem": False,
                "multiSelect": True,
                "searchAllOptions": True,
                "inverseSelection": False,
                "sortAscending": True,
            },
        },
        {
            "id": "NATIVE_FILTER-duration-metric",
            "name": "Chỉ số thời gian (chọn một)",
            "filterType": "filter_select",
            "targets": [{"datasetUuid": _uid("dataset", config.asset_key("bi_dim_duration_metric")), "column": {"name": "metric_label"}}],
            "defaultDataMask": {
                "extraFormData": {
                    "filters": [
                        {"col": "metric_label", "op": "IN", "val": [DEFAULT_DURATION_METRIC_LABEL]}
                    ]
                },
                "filterState": {"value": [DEFAULT_DURATION_METRIC_LABEL]},
                "ownState": {},
            },
            "cascadeParentIds": [],
            "scope": {"rootPath": ["TAB-duration"], "excluded": []},
            "type": "NATIVE_FILTER",
            "description": "Chọn đúng một chỉ số thời gian trên tab Thời gian quy trình.",
            "controlValues": {
                "enableEmptyFilter": True,
                "defaultToFirstItem": True,
                "multiSelect": False,
                "searchAllOptions": False,
                "inverseSelection": False,
                "sortAscending": True,
            },
        },
    ]


def _build_dashboard_spec(
    config: SupersetBundleConfig,
    charts: dict[str, dict[str, Any]],
) -> dict[str, Any]:
    tabs_layout: list[tuple[str, str, list[tuple[str, list[tuple[str, int, str]]]]]] = [
        (
            "TAB-overview",
            "Tổng quan thị trường",
            [
                ("ROW-ov-1", [("ov_so_goi_ke_hoach", 3, "CHART"), ("ov_ke_hoach_ty_vnd", 3, "CHART"), ("ov_luot_ket_qua", 3, "CHART"), ("ov_trung_thau_ty_vnd", 3, "CHART")]),
                ("ROW-ov-2", [("ov_trend", 7, "CHART"), ("ov_sectors", 5, "CHART")]),
                ("ROW-ov-3", [("ov_bands", 6, "CHART"), ("ov_geo_top5", 6, "CHART")]),
            ],
        ),
        (
            "TAB-competition",
            "Mức độ cạnh tranh",
            [
                ("ROW-cp-1", [("cp_luot_mo_thau", 3, "CHART"), ("cp_nha_thau_binh_quan", 3, "CHART"), ("cp_ty_le_mot_nha_thau", 3, "CHART"), ("cp_ty_le_loai_ky_thuat", 3, "CHART")]),
                ("ROW-cp-2", [("cp_sector", 6, "CHART"), ("cp_trend", 6, "CHART")]),
                ("ROW-cp-3", [("cp_matrix", 6, "CHART"), ("cp_geo_low", 6, "CHART")]),
            ],
        ),
        (
            "TAB-savings",
            "Tiết kiệm & Chênh lệch giá",
            [
                ("ROW-sv-1", [("sv_du_toan", 3, "CHART"), ("sv_gia_trung", 3, "CHART"), ("sv_chenh_lech", 3, "CHART"), ("sv_ty_le_chenh_lech", 3, "CHART")]),
                ("ROW-sv-2", [("sv_sectors", 6, "CHART"), ("sv_sectors_rate", 6, "CHART")]),
                ("ROW-sv-3", [("sv_geo_top", 6, "CHART"), ("sv_bands", 6, "CHART")]),
            ],
        ),
        (
            "TAB-duration",
            "Thời gian quy trình",
            [
                ("ROW-du-1", [("du_binh_quan", 3, "CHART"), ("du_mau_hop_le", 3, "CHART"), ("du_mau_bi_loai", 3, "CHART"), ("du_ty_le_bi_loai", 3, "CHART")]),
                ("ROW-du-2", [("du_trend", 7, "CHART"), ("du_sectors", 5, "CHART")]),
                ("ROW-du-3", [("du_months", 12, "CHART")]),
            ],
        ),
        (
            "TAB-suppliers",
            "Thị trường nhà cung cấp",
            [
                ("ROW-sp-1", [("sp_nguoi_nhan", 3, "CHART"), ("sp_so_khoa", 3, "CHART"), ("sp_tb_ncc", 3, "CHART"), ("sp_cr10", 3, "CHART")]),
                ("ROW-sp-2", [("sp_top10_table", 7, "CHART"), ("sp_cr10_sector", 5, "CHART")]),
                ("ROW-sp-3", [("sp_geo_active", 12, "CHART")]),
            ],
        ),
        (
            "TAB-quality",
            "Chất lượng dữ liệu",
            [
                ("ROW-ql-1", [("ql_thieu_dia_phuong", 6, "CHART"), ("ql_chua_phan_bo", 6, "CHART")]),
                ("ROW-ql-2", [("ql_matrix", 9, "CHART"), ("ql_insight", 3, "CHART")]),
                ("ROW-ql-3", [("ql_coverage_rates", 4, "CHART"), ("ql_samples", 5, "CHART"), ("ql-limits", 3, "MARKDOWN")]),
            ],
        ),
    ]

    return _dashboard_layout(config,charts,tabs_layout,_build_native_filters(config))


def _dashboard_layout(config,charts,tabs_layout,filters):
    tab_ids: list[str] = []
    position: dict[str, Any] = {
        "DASHBOARD_VERSION_KEY": "v2",
        "ROOT_ID": {"type": "ROOT", "id": "ROOT_ID", "children": ["TABS-main"]},
        "HEADER_ID": {
            "id": "HEADER_ID",
            "type": "HEADER",
            "meta": {"text": config.dashboard_title},
        },
        "TABS-main": {
            "type": "TABS",
            "id": "TABS-main",
            "children": tab_ids,
            "parents": ["ROOT_ID"],
            "meta": {},
        },
    }

    for tab_id, tab_title, rows_spec in tabs_layout:
        tab_ids.append(tab_id)
        row_ids, tab_nodes = _grid_nodes(tab_id, rows_spec, charts)
        position[tab_id] = {
            "type": "TAB",
            "id": tab_id,
            "children": row_ids,
            "parents": ["ROOT_ID", "TABS-main"],
            "meta": {
                "text": tab_title,
                "defaultText": tab_title,
                "placeholder": tab_title,
            },
        }
        position.update(tab_nodes)

    metadata: dict[str, Any] = {
        "color_scheme": COLOR_SCHEME_NAME,
        "label_colors": LABEL_COLORS,
        "shared_label_colors": LABEL_COLORS,
        "cross_filters_enabled": True,
        "native_filter_configuration": filters,
        "default_filters": json.dumps({}),
        "chart_configuration": {},
    }

    return {
        "dashboard_title": config.dashboard_title,
        "description": "Báo cáo 6 trang phân tích thị trường đấu thầu công Việt Nam trên Apache Iceberg Gold marts qua Trino.",
        "css": ENTERPRISE_CSS,
        "slug": config.dashboard_slug,
        "certified_by": None,
        "certification_details": None,
        "published": True,
        "uuid": _uid("dashboard", config.dashboard_slug),
        "position": position,
        "metadata": metadata,
        "version": "1.0.0",
    }


def _dump_yaml(payload: dict[str, Any]) -> str:
    return yaml.safe_dump(payload, allow_unicode=True, sort_keys=False)


def build_bundle_files(config: SupersetBundleConfig | None = None) -> dict[str, str]:
    """Generate the complete Superset V1 dashboard import file mapping."""
    cfg = config or SupersetBundleConfig()
    if cfg.release is not None:
        cfg = replace(
            cfg,
            database_name=f"{cfg.database_name} ({cfg.catalog}.{cfg.gold_namespace})",
            dashboard_title=f"{cfg.dashboard_title} · {cfg.release.run_id}",
            dashboard_slug=f"{cfg.dashboard_slug}-{cfg.release.run_id}",
        )
    return _assemble_files(cfg, _build_virtual_datasets, _build_all_charts, _build_dashboard_spec)


def _assemble_files(cfg,make_datasets,make_charts,make_dashboard):
    db_uuid = _uid("database", cfg.database_name)
    db_dir = _safe_filename(cfg.database_name)

    files: dict[str, str] = {
        "metadata.yaml": _dump_yaml(
            {
                "version": "1.0.0",
                "type": "Dashboard",
                # apache/superset:4.1.2 runs Python 3.10 (no datetime.UTC)
                "timestamp": datetime.now(timezone.utc).isoformat(),  # noqa: UP017
            }
        ),
        f"databases/{db_dir}.yaml": _dump_yaml(
            {
                "database_name": cfg.database_name,
                "sqlalchemy_uri": cfg.trino_uri,
                "cache_timeout": None,
                "expose_in_sqllab": True,
                "allow_run_async": False,
                "allow_ctas": False,
                "allow_cvas": False,
                "allow_dml": False,
                "allow_file_upload": False,
                "extra": {
                    "allows_virtual_table_explore": True,
                    "metadata_params": {},
                    "engine_params": {},
                },
                "uuid": db_uuid,
                "version": "1.0.0",
            }
        ),
    }

    datasets = make_datasets(cfg, db_uuid)
    for ds_name, ds_doc in datasets.items():
        files[f"datasets/{db_dir}/{_safe_filename(ds_name)}.yaml"] = _dump_yaml(ds_doc)

    charts = make_charts()
    if cfg.release is not None:
        dataset_uuids = {_uid("dataset", name): doc["uuid"] for name, doc in datasets.items()}
        for ch_key, ch_doc in charts.items():
            ch_doc["uuid"] = _uid("chart", cfg.asset_key(ch_key))
            ch_doc["dataset_uuid"] = dataset_uuids[ch_doc["dataset_uuid"]]

    for ch_key, ch_doc in charts.items():
        clean_chart = {k: v for k, v in ch_doc.items() if k != "_key"}
        files[f"charts/{_safe_filename(ch_key)}.yaml"] = _dump_yaml(clean_chart)

    dashboard = make_dashboard(cfg, charts)
    files[f"dashboards/{_safe_filename(cfg.dashboard_slug)}.yaml"] = _dump_yaml(dashboard)
    return files


def export_bundle_zip(
    output_path: str | Path,
    config: SupersetBundleConfig | None = None,
) -> Path:
    """Write the generated Superset V1 asset bundle to a ZIP archive.

    Superset's ``get_contents_from_bundle`` strips the top-level folder prefix from
    every archive member, so all files are written under ``<dashboard_slug>/``.
    """
    cfg = config or SupersetBundleConfig()
    return _write_bundle(output_path, build_bundle_files(cfg))


def _write_bundle(output_path: str | Path, files: dict[str,str]) -> Path:
    out = Path(output_path)
    out.parent.mkdir(parents=True, exist_ok=True)
    root_dir = next(Path(name).stem for name in files if name.startswith("dashboards/"))
    with zipfile.ZipFile(out, "w", compression=zipfile.ZIP_DEFLATED) as zf:
        for rel_path, content in sorted(files.items()):
            info = zipfile.ZipInfo(f"{root_dir}/{rel_path}", date_time=(2026, 1, 1, 0, 0, 0))
            zf.writestr(info, content.encode("utf-8"))
    return out


def _build_arg_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="procurement-superset-bundle",
        description="Generate an Apache Superset V1 dashboard ZIP bundle backed by Trino + Iceberg Gold.",
    )
    parser.add_argument(
        "--output",
        default="artifacts/superset/procurement_dashboard.zip",
        help="Target ZIP bundle output path.",
    )
    parser.add_argument(
        "--trino-uri",
        default=os.getenv("SUPERSET_TRINO_URI", "trino://superset@trino:8080/lake"),
        help="Trino SQLAlchemy URI.",
    )
    parser.add_argument(
        "--catalog",
        default=os.getenv("ICEBERG_CATALOG_NAME", "lake"),
        help="Iceberg catalog name registered in Trino.",
    )
    parser.add_argument(
        "--gold-namespace",
        default=os.getenv("GOLD_SPARK_NAMESPACE", "gold_spark"),
        help="Iceberg Gold mart namespace.",
    )
    parser.add_argument(
        "--database-name",
        default="Trino Lakehouse",
        help="Display name for the Trino database connection in Superset.",
    )
    parser.add_argument(
        "--pin-active-release",
        action="store_true",
        help="Read the active Gold manifest from APP_DATABASE_URL and export a release-specific ZIP.",
    )
    return parser


def main(argv: list[str] | None = None) -> int:
    args = _build_arg_parser().parse_args(argv)
    cfg = SupersetBundleConfig(
        database_name=args.database_name,
        trino_uri=args.trino_uri,
        catalog=args.catalog,
        gold_namespace=args.gold_namespace,
    )
    if args.pin_active_release:
        from procurement.gold.control.releases import GoldReleaseStore
        from procurement.infrastructure.database import create_application_engine

        engine = create_application_engine()
        try:
            release = GoldReleaseStore(engine).active(cfg.gold_namespace)
            if release is None:
                raise SystemExit(f"No active Gold release for {cfg.gold_namespace}")
            cfg = replace(cfg, release=release)
        finally:
            engine.dispose()

    out = export_bundle_zip(args.output, cfg)
    with zipfile.ZipFile(out) as bundle:
        names = [name.partition("/")[2] for name in bundle.namelist()]
    n_datasets = sum(1 for name in names if name.startswith("datasets/"))
    n_charts = sum(1 for name in names if name.startswith("charts/"))
    print(f"Generated {out} ({n_datasets} datasets, {n_charts} charts, 6 tabs)")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
