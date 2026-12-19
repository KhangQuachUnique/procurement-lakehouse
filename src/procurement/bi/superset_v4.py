"""Superset V4 monthly and annual shadow. One immutable release per import."""

from dataclasses import replace
from pathlib import Path

from procurement.bi import superset_dashboard as ui
from procurement.gold.control.releases import GoldRelease

NATIONAL = "v4_country_year"
PROVINCES = "v4_province_year"
MONTHLY = "v4_country_month"
COHORT = "v4_bidder_cohort"
# Never add distinct bidders or average percentages across different years.
METRICS = {
    "money": ("Giá trị trúng thầu · nghìn tỷ đồng", "SUM(award_vnd)/1E12"),
    "lots": ("Lô có giá", "SUM(priced_scopes)"),
    "recovered": ("Giá trị gán tỉnh từ TBMT · nghìn tỷ đồng", "SUM(notice_location_vnd)/1E12"),
    "investment": ("Đầu tư công · nghìn tỷ đồng", "SUM(public_investment_billion_vnd)/1E3"),
    "active": ("Nhà thầu có tham gia", "MAX(bidders)"),
    "events": ("Lượt tham gia", "SUM(participations)"),
    "win": ("Tỷ lệ thắng khi biết kết quả · %", "100E0*SUM(wins)/NULLIF(SUM(wins+losses),0)"),
    "awaiting": ("Lượt đang chờ kết quả", "SUM(pending)"),
    "avg_bids": ("Nhà thầu bình quân mỗi vòng", "MAX(mean_bidders)"),
    "single": ("Vòng chỉ có một nhà thầu · %", "100E0*MAX(single_bidder_rate)"),
    "known": ("Vòng xác định được số nhà thầu", "SUM(known_rounds)"),
    "coverage": (
        "Độ phủ số nhà thầu · %",
        "100E0*SUM(known_rounds)/NULLIF(SUM(successful_rounds),0)",
    ),
    "base": ("Giá đối chiếu · nghìn tỷ đồng", "SUM(baseline_vnd)/1E12"),
    "matched": ("Giá trúng cùng mẫu · nghìn tỷ đồng", "SUM(matched_award_vnd)/1E12"),
    "delta": (
        "Chênh lệch giá · %",
        "100E0*(SUM(baseline_vnd)-SUM(matched_award_vnd))/NULLIF(SUM(baseline_vnd),0)",
    ),
    "sample": ("Vòng có cặp giá hợp lệ", "SUM(comparable_rounds)"),
    "published": ("Thông báo mời thầu", "SUM(notices)"),
    "opened_n": ("Thông báo đã mở thầu", "SUM(opened)"),
    "finished": ("Đã mở và đủ kết quả", "SUM(completed)"),
    "duration": (
        "Từ công bố đến kết quả · ngày",
        "1E0*SUM(duration_total)/NULLIF(SUM(duration_n),0)",
    ),
    "local_money": ("Giá trị trúng thầu · nghìn tỷ đồng", "SUM(award_vnd)/1E12"),
    "growth": ("Tăng GRDP · % · có ước tính mốc 2020", "MAX(grdp_growth_pct)"),
    "unemployment": ("Thất nghiệp trong độ tuổi · %", "MAX(unemployment_pct)"),
    "local_single": ("Vòng một nhà thầu · %", "100E0*MAX(single_bidder_rate)"),
    "monthly_money": ("Trúng thầu theo tháng · nghìn tỷ đồng", "SUM(award_vnd)/1E12"),
    "monthly_plans": ("Kế hoạch công bố theo tháng", "SUM(plans)"),
    "monthly_budget": (
        "Giá trị gói quan sát trong kế hoạch · nghìn tỷ đồng",
        "SUM(planned_vnd)/1E12",
    ),
    "monthly_notices": ("Thông báo công bố theo tháng", "SUM(notices)"),
    "first_seen_n": ("Nhà thầu mới quan sát từ 2023", "MAX(first_seen)"),
    "returning_n": ("Hoạt động cả năm trước và năm hiện tại", "MAX(returning_bidders)"),
    "reactivated_n": ("Hoạt động lại sau ít nhất một năm vắng mặt", "MAX(reactivated)"),
    "cohort_retention": (
        "Tỷ lệ còn tham gia · năm đầu → năm quan sát · %",
        "100E0*SUM(active_in_cohort)/NULLIF(SUM(cohort_size),0)",
    ),
    "monthly_active": ("Nhà thầu hoạt động theo tháng", "MAX(active_month)"),
    "monthly_win": (
        "Tỷ lệ thắng theo tháng mở thầu · %",
        "100E0*SUM(wins)/NULLIF(SUM(wins+losses),0)",
    ),
    "cr10": ("CR10 toàn quốc theo lượt trúng · %", "MAX(cr10_pct)"),
    "concentration": ("HHI toàn quốc theo lượt trúng · thang 10.000", "MAX(hhi)"),
    "identified": (
        "Lượt trúng xác định được bên nhận · %",
        "100E0*SUM(identified_scopes)/NULLIF(SUM(all_scopes),0)",
    ),
    "monthly_three": (
        "Vòng có ít nhất ba nhà thầu theo tháng · %",
        "100E0*SUM(three_plus_rounds)/NULLIF(SUM(known_rounds),0)",
    ),
    "monthly_single": (
        "Vòng một nhà thầu theo tháng · %",
        "100E0*SUM(single_rounds)/NULLIF(SUM(known_rounds),0)",
    ),
    "monthly_avg": (
        "Nhà thầu mỗi vòng theo tháng",
        "1E0*SUM(total_bidders)/NULLIF(SUM(known_rounds),0)",
    ),
    "monthly_gap": (
        "Chênh lệch theo tháng · %",
        "100E0*(SUM(baseline_vnd)-SUM(matched_award_vnd))/NULLIF(SUM(baseline_vnd),0)",
    ),
    "monthly_median": ("Trung vị chênh lệch từng vòng trong tháng · %", "100E0*MAX(median_rate)"),
    "monthly_over": ("Số vòng có giá trúng cao hơn giá đối chiếu", "SUM(over_budget)"),
    "monthly_amount": (
        "Chênh lệch tuyệt đối theo tháng · nghìn tỷ đồng",
        "(SUM(baseline_vnd)-SUM(matched_award_vnd))/1E12",
    ),
    "success_n": ("Thông báo có kết quả thành công", "SUM(successful)"),
    "completion": ("Tỷ lệ có kết quả đầy đủ · %", "100E0*SUM(completed)/NULLIF(SUM(notices),0)"),
    "monthly_complete": (
        "Hoàn tất theo tháng đăng TBMT · %",
        "100E0*SUM(completed)/NULLIF(SUM(notices),0)",
    ),
    "monthly_waiting": ("Đã mở, đang chờ kết quả theo tháng đăng TBMT", "SUM(backlog)"),
    "local_gap": ("Chênh lệch giá theo tỉnh · %", "100E0*MAX(difference_rate)"),
    "local_avg": ("Nhà thầu mỗi vòng theo tỉnh", "MAX(mean_bidders)"),
}
TABS = [
    (
        "Thị trường",
        (
            "money",
            "lots",
            "recovered",
            "investment",
            "monthly_money",
            "monthly_plans",
            "monthly_budget",
            "monthly_notices",
        ),
    ),
    (
        "Nhà thầu",
        (
            "active",
            "events",
            "win",
            "awaiting",
            "first_seen_n",
            "returning_n",
            "reactivated_n",
            "cohort_retention",
            "monthly_active",
            "monthly_win",
        ),
    ),
    (
        "Cạnh tranh",
        (
            "avg_bids",
            "single",
            "known",
            "coverage",
            "cr10",
            "concentration",
            "identified",
            "monthly_three",
            "monthly_single",
            "monthly_avg",
        ),
    ),
    (
        "Chênh lệch giá",
        (
            "base",
            "matched",
            "delta",
            "sample",
            "monthly_gap",
            "monthly_median",
            "monthly_over",
            "monthly_amount",
        ),
    ),
    (
        "Vòng đời TBMT",
        (
            "published",
            "opened_n",
            "finished",
            "duration",
            "success_n",
            "completion",
            "monthly_complete",
            "monthly_waiting",
        ),
    ),
    (
        "Tỉnh và kinh tế",
        ("local_money", "growth", "unemployment", "local_single", "local_gap", "local_avg"),
    ),
]
LOCAL_KEYS = TABS[-1][1]


def _table(key):
    if key in LOCAL_KEYS:
        return PROVINCES
    if key.startswith("monthly_"):
        return MONTHLY
    return COHORT if key == "cohort_retention" else NATIONAL


def build_v4_files(
    config: ui.SupersetBundleConfig,
    *,
    default_year: int = 2025,
    frozen_sql: dict[str, str] | None = None,
) -> dict[str, str]:
    green = (config.catalog, config.gold_namespace) == ("gold", "mart")
    if not config.release or (not green and not config.gold_namespace.startswith("shadow_")):
        raise ValueError("V4 requires a pinned release")
    tag = config.release.run_id
    cfg = replace(
        config,
        database_name="Trino V4 · " + config.gold_namespace,
        trino_uri="trino://superset@procurement-green-trino:8080/gold"
        if green
        else config.trino_uri,
        dashboard_title="Thị trường đấu thầu công Việt Nam"
        + (" · 2026 đến 31/10 · chưa có NSO 2026" if default_year == 2026 else "")
        + (" · Bản tĩnh" if frozen_sql else ""),
        dashboard_slug="procurement-v4-" + tag,
    )

    def datasets(c, db):
        result = {}
        for table in (NATIONAL, PROVINCES, MONTHLY, COHORT):
            local = table == PROVINCES
            fields = [ui._col("nam", "VARCHAR", verbose_name="Năm")]
            if local:
                fields.append(ui._col("province", "VARCHAR", verbose_name="Địa phương"))
            extra = ""
            if table == MONTHLY:
                fields.extend(
                    [
                        ui._col("ky_year", "VARCHAR"),
                        ui._col("ky", "VARCHAR", verbose_name="Năm tháng"),
                        ui._col("thang", "VARCHAR", verbose_name="Tháng"),
                    ]
                )
                extra = ", CAST(observation_year AS VARCHAR) AS ky_year, lpad(CAST(month_no AS VARCHAR),2,'0') AS thang, concat(CAST(observation_year AS VARCHAR),'-',lpad(CAST(month_no AS VARCHAR),2,'0')) AS ky"
            if table == COHORT:
                fields.append(ui._col("nhom", "VARCHAR", verbose_name="Cohort"))
                extra = ", concat(CAST(first_year AS VARCHAR),' → ',CAST(observation_year AS VARCHAR)) AS nhom"
            relation = c.relation(table) if frozen_sql is None else frozen_sql[table]
            result[table] = ui._dataset_doc(
                name=table,
                description="Năm công bố kết quả, mở thầu hoặc công bố TBMT theo chỉ tiêu",
                sql=f"SELECT *, CAST(observation_year AS VARCHAR) AS nam{extra} FROM {relation}",
                columns=fields,
                metrics=[
                    ui._metric(
                        k,
                        f"CASE WHEN COUNT(DISTINCT nam)=1 THEN {expr} END"
                        if local or (green and table == NATIONAL)
                        else expr,
                        verbose_name=label,
                    )
                    for k, (label, expr) in METRICS.items()
                    if _table(k) == table
                ],
                main_dttm_col=None,
                config=c,
                database_uuid=db,
            )
        return result

    def charts():
        result = {}
        for key, (label, _) in METRICS.items():
            local = key in LOCAL_KEYS
            chart = ui._bar_chart(
                key,
                label,
                _table(key),
                {PROVINCES: "province", MONTHLY: "ky", COHORT: "nhom", NATIONAL: "nam"}[
                    _table(key)
                ],
                [key],
                orientation="horizontal" if local else "vertical",
                y_axis_format=",.2f"
                if "%" in label
                or "nghìn tỷ" in label
                or key in ("duration", "avg_bids", "monthly_avg", "local_avg", "concentration")
                else ",.0f",
            )
            if _table(key) == MONTHLY:
                chart["params"]["show_value"] = False
            if not local:
                chart["params"].update(x_axis_sort="name", x_axis_sort_asc=True, order_desc=False)
            chart["params"]["color_scheme"] = "supersetColors"
            result[key] = chart
        if green:
            _style_charts(result)
        return result

    def dashboard(c, charts):
        layout = []
        for i, (name, keys) in enumerate(TABS):
            layout.append(
                (
                    f"TAB-v4-{i}",
                    name,
                    [
                        (
                            f"ROW-v4-{i}-{j + 2}",
                            [(key, 6, "CHART") for key in keys[j * 2 : j * 2 + 2]],
                        )
                        for j in range(len(keys) // 2)
                    ],
                )
            )
        filters = [
            {
                "id": "NATIVE_FILTER-v4-year",
                "name": "Năm phân tích tỉnh",
                "filterType": "filter_select",
                "targets": [
                    {
                        "datasetUuid": ui._uid("dataset", c.asset_key(PROVINCES)),
                        "column": {"name": "nam"},
                    }
                ],
                "scope": {"rootPath": ["TAB-v4-5"], "excluded": []},
                "type": "NATIVE_FILTER",
                "cascadeParentIds": [],
                "defaultDataMask": {
                    "extraFormData": {
                        "filters": [{"col": "nam", "op": "IN", "val": [str(default_year)]}]
                    },
                    "filterState": {"value": [str(default_year)], "label": str(default_year)},
                    "ownState": {},
                },
                "controlValues": {
                    "multiSelect": False,
                    "enableEmptyFilter": False,
                    "defaultToFirstItem": False,
                    "sortAscending": False,
                    "searchAllOptions": True,
                },
            }
        ]
        for key, title, table, col, tabs in [
            ("province", "Địa phương", PROVINCES, "province", [5]),
            ("month", "Tháng · biểu đồ theo tháng", MONTHLY, "thang", list(range(5))),
            ("period", "Năm · biểu đồ theo tháng", MONTHLY, "ky_year", list(range(5))),
        ]:
            filters.append(
                {
                    "id": "NATIVE_FILTER-v4-" + key,
                    "name": title,
                    "filterType": "filter_select",
                    "targets": [
                        {
                            "datasetUuid": ui._uid("dataset", c.asset_key(table)),
                            "column": {"name": col},
                        }
                    ],
                    "scope": {
                        "rootPath": [f"TAB-v4-{i}" for i in tabs],
                        "excluded": [],
                    },
                    "type": "NATIVE_FILTER",
                    "cascadeParentIds": [],
                    "defaultDataMask": {"extraFormData": {}, "filterState": {}, "ownState": {}},
                    "controlValues": {
                        "multiSelect": True,
                        "enableEmptyFilter": False,
                        "defaultToFirstItem": False,
                        "sortAscending": True,
                        "searchAllOptions": True,
                    },
                }
            )
        if green:
            return _market_dashboard(c, charts, filters, default_year)
        doc = ui._dashboard_layout(c, charts, layout, filters)
        for key in TABS[5][1]:
            doc["position"]["CHART-" + key]["meta"]["height"] = 85
        doc["metadata"].update(color_scheme="supersetColors", cross_filters_enabled=False)
        doc["description"] = (
            ("" if green else "Shadow. ")
            + "Nhà thầu và cạnh tranh theo ngày mở. Vòng đời theo năm công bố TBMT. Giá trị theo ngày công bố kết quả. GRDP tỉnh hợp nhất là ước tính. Số NSO 2025 có thể điều chỉnh."
        )
        doc["published"] = False
        return doc

    return ui._assemble_files(cfg, datasets, charts, dashboard)


def export_v4(
    path: Path, release: GoldRelease, namespace: str, *, default_year: int, catalog: str = "lake"
) -> Path:
    return ui._write_bundle(
        path,
        build_v4_files(
            ui.SupersetBundleConfig(gold_namespace=namespace, release=release, catalog=catalog),
            default_year=default_year,
        ),
    )


def export_preview(directory: Path, destination: Path) -> Path:
    """Freeze only public aggregates for review after the temporary catalog goes away."""
    import hashlib
    import json
    from decimal import Decimal

    fields = {
        NATIONAL: "observation_year award_vnd priced_scopes notice_location_vnd public_investment_billion_vnd bidders participations wins losses pending mean_bidders single_bidder_rate known_rounds successful_rounds baseline_vnd matched_award_vnd comparable_rounds notices opened completed duration_total duration_n first_seen returning_bidders reactivated cr10_pct hhi identified_scopes all_scopes successful",
        PROVINCES: "observation_year province award_vnd grdp_growth_pct unemployment_pct single_bidder_rate difference_rate mean_bidders",
        MONTHLY: "observation_year month_no award_vnd plans planned_vnd notices active_month wins losses three_plus_rounds known_rounds single_rounds total_bidders baseline_vnd matched_award_vnd median_rate over_budget completed backlog",
        COHORT: "observation_year first_year active_in_cohort cohort_size",
    }

    def literal(key, value):
        if value is None:
            return "NULL"
        if key == "province":
            return "'" + value.replace("'", "''") + "'"
        number = Decimal(str(value))
        if not number.is_finite() or abs(number) > 10**27:
            raise ValueError("Invalid preview number")
        return format(number, "f")

    relations = {}
    default_year = max(
        r["observation_year"] for r in json.loads((directory / (PROVINCES + ".json")).read_text())
    )
    for name, columns in fields.items():
        records = json.loads((directory / (name + ".json")).read_text())
        keys = columns.split()
        tuples = ["(" + ",".join(literal(k, r[k]) for k in keys) + ")" for r in records]
        relations[name] = (
            "(VALUES " + ",\n".join(sorted(tuples)) + ") AS observations(" + ",".join(keys) + ")"
        )
    tag = (
        "preview_" + hashlib.sha256(json.dumps(relations, sort_keys=True).encode()).hexdigest()[:16]
    )
    cfg = ui.SupersetBundleConfig(gold_namespace="shadow_preview", release=GoldRelease(tag, {}))
    return ui._write_bundle(
        destination, build_v4_files(cfg, default_year=default_year, frozen_sql=relations)
    )


# A row is a list of chart keys. Widths are in Superset's 12-column grid.
PANELS = [
    (
        "Thị trường",
        "Tổng quan thị trường",
        "Giá trị theo ngày công bố kết quả. Phần gán từ TBMT đã nằm trong tổng giá trị.",
        [
            ("money", "lots", "recovered", "overview_notices"),
            ("monthly_money", "monthly_budget"),
            ("monthly_plans", "monthly_notices"),
        ],
    ),
    (
        "Nhà thầu",
        "Hệ sinh thái nhà thầu",
        "Theo ngày mở thầu. Năm đầu là năm đầu quan sát từ 2023. Tỷ lệ thắng chỉ tính lượt đã biết kết quả.",
        [
            ("active", "events", "win", "awaiting"),
            ("monthly_active", "monthly_win"),
            ("first_seen_n", "returning_n", "reactivated_n"),
            ("cohort_retention",),
        ],
    ),
    (
        "Cạnh tranh",
        "Mức độ cạnh tranh",
        "Số nhà thầu tính trên vòng có thông tin. CR10 và HHI đo mức tập trung theo lượt trúng toàn quốc.",
        [
            ("avg_bids", "single", "known", "coverage"),
            ("monthly_single", "monthly_avg"),
            ("cr10", "concentration", "identified"),
        ],
    ),
    (
        "Tiết kiệm",
        "Chênh lệch giá đấu thầu",
        "Chỉ so sánh trên các vòng có cặp giá hợp lệ. Giá trị âm cho biết giá trúng cao hơn giá đối chiếu.",
        [
            ("base", "matched", "delta", "sample"),
            ("monthly_gap", "monthly_amount"),
            ("monthly_over", "prices"),
        ],
    ),
    (
        "Tiến độ",
        "Tiến độ triển khai",
        "Nhóm theo ngày công bố thông báo mời thầu. Các tháng gần nhất có ít thời gian quan sát hơn.",
        [
            ("published", "opened_n", "finished", "duration"),
            ("monthly_complete", "monthly_waiting"),
            ("success_n", "completion"),
        ],
    ),
    (
        "Địa phương",
        "Đấu thầu và kinh tế địa phương",
        "34 tỉnh, thành. GRDP hợp nhất ước tính từ mốc 2020. NSO 2025 có thể điều chỉnh, 2026 chưa có. Đầu tư công là số toàn quốc.",
        [
            ("investment", "local_table"),
            ("local_money", "growth"),
            ("local_avg", "local_single"),
            ("local_gap", "unemployment"),
        ],
    ),
]

CARDS = {
    "money": ("Giá trị trúng", "nghìn tỷ đồng"),
    "lots": ("Lô có giá", "lô trúng thầu"),
    "recovered": ("Gán tỉnh từ TBMT", "nghìn tỷ đồng"),
    "overview_notices": ("Mời thầu", "thông báo"),
    "active": ("Tham gia", "nhà thầu"),
    "events": ("Dự thầu", "lượt tham gia"),
    "win": ("Tỷ lệ thắng", "% đã có kết quả"),
    "awaiting": ("Đang chờ", "lượt chưa có kết quả"),
    "first_seen_n": ("Lần đầu quan sát", "nhà thầu"),
    "returning_n": ("Tham gia liên tiếp", "nhà thầu từ năm trước"),
    "reactivated_n": ("Quay lại", "sau ≥ 1 năm vắng mặt"),
    "avg_bids": ("Bình quân", "nhà thầu / vòng"),
    "single": ("Một nhà thầu", "% vòng biết số lượng"),
    "known": ("Biết số nhà thầu", "vòng"),
    "coverage": ("Độ phủ", "% vòng thành công"),
    "cr10": ("Thị phần top 10", "% lượt trúng"),
    "concentration": ("HHI", "thang 10.000"),
    "identified": ("Biết bên nhận", "% lượt trúng"),
    "base": ("Giá đối chiếu", "nghìn tỷ đồng"),
    "matched": ("Giá trúng cùng mẫu", "nghìn tỷ đồng"),
    "delta": ("Chênh lệch", "% giá đối chiếu"),
    "sample": ("Mẫu so sánh", "vòng có đủ giá"),
    "published": ("Công bố", "thông báo"),
    "opened_n": ("Đã mở thầu", "thông báo"),
    "finished": ("Đủ kết quả", "thông báo đã mở"),
    "duration": ("Thời gian bình quân", "ngày đến kết quả"),
    "success_n": ("Có kết quả thành công", "thông báo"),
    "completion": ("Đủ kết quả", "% tổng thông báo"),
    "investment": ("Đầu tư công cả nước", "nghìn tỷ đồng"),
}


def _style_charts(charts):
    for key, (title, unit) in CARDS.items():
        metric = "published" if key == "overview_notices" else key
        charts[key] = ui._big_number_chart(
            key,
            title,
            NATIONAL,
            metric,
            subtitle=unit,
            y_axis_format=charts[metric]["params"]["y_axis_format"],
        )
    for key, title, second in [
        ("monthly_money", "Diễn biến giá trị trúng · nghìn tỷ đồng", None),
        ("monthly_active", "Nhà thầu hoạt động theo tháng", None),
        ("monthly_win", "Tỷ lệ thắng theo tháng mở thầu · %", None),
        ("monthly_single", "Cơ cấu cạnh tranh · % vòng biết số nhà thầu", "monthly_three"),
        ("monthly_avg", "Số nhà thầu bình quân mỗi vòng", None),
        ("monthly_gap", "Chênh lệch tổng và trung vị từng vòng · %", "monthly_median"),
        ("monthly_complete", "Hoàn tất theo tháng công bố · %", None),
    ]:
        metrics = [key]
        if second:
            metrics.append(second)
            del charts[second]
        charts[key] = ui._line_chart(
            key, title, MONTHLY, "ky", metrics, y_axis_format=charts[key]["params"]["y_axis_format"]
        )
        charts[key]["params"].update(x_axis_sort="name", order_desc=False)
        charts[key]["params"].pop("time_grain_sqla", None)
    for key, title, table, axis, metrics in [
        (
            "prices",
            "Chi tiết chênh lệch theo tháng",
            MONTHLY,
            "ky",
            ["monthly_amount", "monthly_gap", "monthly_median", "monthly_over"],
        ),
        ("local_table", "So sánh địa phương", PROVINCES, "province", list(LOCAL_KEYS)),
    ]:
        charts[key] = ui._chart_doc(
            key=key,
            slice_name=title,
            viz_type="table",
            dataset_name=table,
            params={
                "query_mode": "aggregate",
                "groupby": [axis],
                "metrics": metrics,
                "row_limit": 1000,
                "adhoc_filters": [],
                "page_length": 10,
                "include_search": True,
                "show_cell_bars": True,
                "column_config": {m: {"d3NumberFormat": ",.2f"} for m in metrics},
            },
        )
    for chart in charts.values():
        chart["params"]["color_scheme"] = "supersetColors"


def _market_dashboard(cfg, charts, filters, year):
    from copy import deepcopy

    national = deepcopy(filters[0])
    national.update(
        id="NATIVE_FILTER-market",
        name="Năm thị trường",
        scope={"rootPath": [f"TAB-v4-{i}" for i in range(5)], "excluded": []},
    )
    national["targets"][0]["datasetUuid"] = ui._uid("dataset", cfg.asset_key(NATIONAL))
    local = filters[0]
    local["name"] = "Năm địa phương"
    value = str(min(year, 2025))
    local["defaultDataMask"]["filterState"].update(value=[value], label=value)
    local["defaultDataMask"]["extraFormData"]["filters"][0]["val"] = [value]
    layout = []
    for i, (name, _, _, rows) in enumerate(PANELS):
        grid = [(f"ROW-v4-{i}-1", [(f"note{i}", 12, "MARKDOWN")])]
        for j, row in enumerate(rows, 2):
            grid.append((f"ROW-v4-{i}-{j}", [(key, 12 // len(row), "CHART") for key in row]))
        layout.append((f"TAB-v4-{i}", name, grid))
    doc = ui._dashboard_layout(cfg, charts, layout, [national, filters[2], local, filters[1]])
    pos = doc["position"]
    for i, (_, title, note, _) in enumerate(PANELS):
        pos[f"MARKDOWN-note{i}"]["meta"].update(
            height=12, code=f"### {i + 1:02}  ·  {title}\n\n{note}"
        )
    for key in CARDS:
        pos["CHART-" + key]["meta"]["height"] = 20
    for key in LOCAL_KEYS:
        pos["CHART-" + key]["meta"]["height"] = 84
    pos["CHART-investment"]["meta"].update(width=3, height=44)
    pos["CHART-local_table"]["meta"].update(width=9, height=44)
    doc["metadata"].update(
        color_scheme="supersetColors",
        cross_filters_enabled=False,
        label_colors={
            k: (
                "#bc883c"
                if k in ("monthly_three", "monthly_median", "monthly_over", "monthly_waiting")
                else "#446a92"
                if k in ("monthly_budget", "monthly_avg", "growth", "monthly_win")
                else "#087f8c"
            )
            for k in METRICS
        },
        shared_label_colors={},
    )
    doc.update(
        published=False,
        description="VNEPS và NSO · Chọn một năm. Bộ lọc tháng chỉ áp dụng cho biểu đồ theo tháng. Ô trống là thiếu dữ liệu.",
        css=MARKET_CSS,
    )
    return doc


MARKET_CSS = """
.dashboard-content, .dashboard-grid {background:#f1f5f7;color:#183443}
.dashboard-header {background:#133746;padding:12px 20px}
.dashboard-header .editable-title, .dashboard-header .editable-title span {color:white}
.dashboard-content .ant-tabs-tab {font-weight:600;padding:14px 8px}
.dashboard-content .ant-tabs-tab-active .ant-tabs-tab-btn {color:#087f8c}
.dashboard-content .ant-tabs-ink-bar {background:#087f8c}
.dashboard-component-chart-holder {border:1px solid #dde6e9;border-radius:12px;box-shadow:0 2px 5px #13374608}
.dashboard-component-chart-holder:has(.big_number_total) {border-top:3px solid #087f8c}
.dashboard-component-chart-holder:nth-child(even):has(.big_number_total) {border-top-color:#446a92}
.dashboard-component-chart-holder .header-title {font-weight:600;color:#183443}
.dashboard-component-chart-holder .big_number_total .header-line {color:#087f8c!important;font-weight:700}
.dashboard-component-chart-holder .subheader-line {color:#617583!important}
.dashboard-component-markdown h3 {color:#133746;font-weight:700;margin:0 0 6px}
.dashboard-component-markdown p {color:#617583;font-size:14px}
"""
