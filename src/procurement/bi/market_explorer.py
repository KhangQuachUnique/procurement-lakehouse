"""Native market dashboard, independent of the reference V4 dashboard on the same pins."""

from procurement.bi import market_views as v
from procurement.bi import superset_dashboard as ui
from procurement.bi.superset_v4 import MARKET_CSS
from procurement.gold.period_v4 import NSO_LAST_YEAR, YTD

NOTES = [
    (
        "Thị trường",
        "Quy mô thị trường",
        "Một gói thầu có thể chia thành nhiều lô. Tổng giá trúng chỉ cộng các lô có giá trúng hợp lệ bằng đồng Việt Nam, theo ngày công bố kết quả.\n\nKHLCNT là kế hoạch lựa chọn nhà thầu. Tổng giá các gói trong kế hoạch chỉ gồm những gói có giá liên kết được với kế hoạch đã công bố.",
    ),
    (
        "Nhà thầu",
        "Hệ sinh thái nhà thầu",
        "Đếm mỗi nhà thầu một lần theo mã, dựa trên ngày mở thầu. Năm 2026 tính đến hết tháng 10. Số toàn kỳ luôn tính từ tháng 1/2023.\n\nTỷ lệ quay lại tính trên tất cả nhà thầu tham gia năm trước. Tỷ lệ thắng tính trên số lượt dự thầu đã biết kết quả thắng hoặc thua.",
    ),
    (
        "Cạnh tranh",
        "Mức độ cạnh tranh",
        "Mỗi vòng là một lần tổ chức lựa chọn nhà thầu. Ba tỷ lệ theo số nhà thầu chỉ tính trên các vòng thành công biết số người tham gia.\n\nCR10 là tỷ trọng lượt trúng của 10 bên trúng nhiều nhất. HHI càng cao, lượt trúng càng tập trung vào ít bên. Cả hai chỉ tính các lượt xác định được bên trúng.",
    ),
    (
        "Tiết kiệm",
        "Chênh lệch giá đấu thầu",
        "Chỉ so sánh các vòng có đủ giá gói hoặc lô và giá trúng hợp lệ. Số tiền chênh lệch bằng tổng giá đối chiếu trừ tổng giá trúng của chính các vòng này.\n\nTỷ lệ chênh lệch bằng số tiền chênh lệch chia cho tổng giá đối chiếu. Số âm cho biết giá trúng cao hơn giá đối chiếu.",
    ),
    (
        "Tiến độ",
        "Vòng đời thông báo",
        "Mỗi thông báo mời thầu được xếp theo tháng đăng. Các bước tiếp theo cho biết bao nhiêu thông báo trong nhóm đó đã mở thầu, có đủ kết quả và chọn được nhà thầu.\n\nTrạng thái chốt ngày 31/10/2026. Tuổi của thông báo chưa có kết quả tính từ tháng đăng đến ngày chốt, kể cả khi chọn kỳ cũ.",
    ),
    (
        "Địa phương",
        "Đấu thầu và kinh tế địa phương",
        "Chọn một chỉ tiêu đấu thầu (X) và một chỉ tiêu kinh tế (Y). Mỗi điểm là một tỉnh hoặc thành phố. Nhóm cao có giá trị từ trung vị trở lên.\n\nHệ số tương quan từ −1 đến +1. Dấu âm cho thấy hai chỉ tiêu có xu hướng ngược chiều. Tương quan không chứng minh quan hệ nhân quả. GRDP có dùng số ước tính.",
    ),
]


def native_filter(cfg, key, title, table, options, tabs):
    return {
        "id": "NATIVE_FILTER-xp-" + key,
        "name": title,
        "filterType": "filter_select",
        "targets": [
            {"datasetUuid": ui._uid("dataset", cfg.asset_key(table)), "column": {"name": key}}
        ],
        "scope": {"rootPath": [f"TAB-xp-{i}" for i in tabs], "excluded": []},
        "type": "NATIVE_FILTER",
        "cascadeParentIds": [],
        "defaultDataMask": {
            "extraFormData": {"filters": [{"col": key, "op": "IN", "val": [options]}]},
            "filterState": {"value": [options], "label": options},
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


def build_files(release, *, namespace="mart"):
    if namespace not in {"mart", "shadow_star_bi"}:
        raise ValueError("Unsupported dashboard namespace")
    preview = "" if namespace == "mart" else "[Shadow] "

    cfg = ui.SupersetBundleConfig(
        database_name=f"Trino V4 · {namespace}",
        trino_uri="trino://superset@procurement-green-trino:8080/gold",
        catalog="gold",
        gold_namespace=namespace,
        dashboard_title=f"{preview}Thị trường đấu thầu Việt Nam  ·  2023 – {YTD:%m/%Y}",
        dashboard_slug="market-history-" + release.run_id,
        release=release,
    )
    charts = {}
    layout = []
    heights = {}

    def row(*items):
        rows = layout[-1][2]
        rows.append((f"ROW-xp-{len(layout)}-{len(rows) + 1}", list(items)))

    def chart(key, title, table, viz, width=6, height=43, **params):
        key = "history_" + key
        if key in charts:
            raise ValueError(key)
        charts[key] = ui._chart_doc(
            key=key,
            slice_name=title,
            dataset_name=table,
            viz_type=viz,
            params={
                "adhoc_filters": [],
                "row_limit": 1000,
                "color_scheme": "supersetColors",
                **params,
            },
        )
        heights[key] = height
        return (key, width, "CHART")

    def cards(table, *items):
        for offset in range(0, len(items), 3):
            row(
                *(
                    chart(
                        f"{len(layout)}_{metric}",
                        label,
                        table,
                        "big_number_total",
                        4,
                        18,
                        metric=metric,
                        subheader=unit.removeprefix("# "),
                        header_font_size=0.38,
                        subheader_font_size=0.14,
                        y_axis_format=",.0f"
                        if unit.startswith("#")
                        else "+,.2f"
                        if metric == "growth"
                        else ",.2f",
                    )
                    for metric, label, unit in items[offset : offset + 3]
                )
            )

    def trend(key, title, metrics, table=v.MONTH, axis="thang", bar=False, width=6):
        return chart(
            key,
            title,
            table,
            "echarts_timeseries_bar" if bar else "echarts_timeseries_line",
            width,
            x_axis=axis,
            metrics=metrics.split(),
            x_axis_sort="name",
            x_axis_sort_asc=True,
            order_desc=False,
            show_legend=len(metrics.split()) > 1,
            show_value=False,
            markerEnabled=True,
            markerSize=6,
            rich_tooltip=True,
            legendOrientation="top",
            legendType="scroll",
            y_axis_format=",.2f",
            orientation="vertical",
        )

    def pie(key, title, table, axis="category", measure="volume", width=6):
        return chart(
            key,
            title,
            table,
            "pie",
            width,
            groupby=[axis],
            metric=measure,
            donut=True,
            show_labels=True,
            label_type="key_percent",
            show_legend=True,
            legendOrientation="bottom",
            legendType="scroll",
            labels_outside=True,
            number_format=",.0f",
            percent_format=".1%",
        )

    def table(key, title, source, axis, metrics, width=12):
        return chart(
            key,
            title,
            source,
            "table",
            width,
            46,
            query_mode="aggregate",
            groupby=[axis],
            metrics=metrics.split(),
            page_length=12,
            include_search=True,
            show_cell_bars=True,
            column_config={
                m: {"d3NumberFormat": ",.0f" if m in v.COUNTS else ",.2f"} for m in metrics.split()
            },
        )

    def matrix(key, title, source, x, y, metric, scheme):
        return chart(
            key,
            title,
            source,
            "heatmap_v2",
            x_axis=x,
            groupby=[y],
            metric=metric,
            sort_x_axis="alpha_asc",
            sort_y_axis="alpha_desc",
            normalize_across="heatmap",
            normalized=False,
            show_percentage=False,
            show_values=True,
            show_legend=True,
            linear_color_scheme=scheme,
            y_axis_format=".2f",
            value_format=".2f",
            bottom_margin="auto",
            left_margin="auto",
            xscale_interval=1,
            yscale_interval=1,
        )

    def tab():
        i = len(layout)
        layout.append((f"TAB-xp-{i}", NOTES[i][0], []))
        row((f"xp-note-{i}", 12, "MARKDOWN"))

    tab()
    cards(
        v.MONTH,
        ("amount", "Tổng giá trị trúng thầu", "nghìn tỷ đồng"),
        ("lots", "Số lô có giá trúng hợp lệ", "# lô thầu"),
        ("plans_n", "Số kế hoạch lựa chọn nhà thầu", "# kế hoạch đã công bố"),
        ("budget", "Tổng giá các gói trong kế hoạch", "nghìn tỷ đồng · gói có giá"),
        ("posted", "Số thông báo mời thầu", "# thông báo đã đăng"),
        ("opened_n", "Số thông báo đã mở thầu", "# trong số đã đăng trong kỳ"),
    )
    row(
        trend("total_value", "Giá trị trúng lũy kế · nghìn tỷ đồng", "cum_amount"),
        trend("total_flow", "Lũy kế số kế hoạch và thông báo", "cum_plans cum_notices"),
    )
    row(
        trend("award", "Giá trị trúng theo tháng · nghìn tỷ đồng", "amount previous", width=7),
        trend(
            "notices", "Số thông báo mời thầu theo tháng", "posted old_posted", bar=True, width=5
        ),
    )
    row(
        trend(
            "plan",
            "Số kế hoạch lựa chọn nhà thầu công bố mỗi tháng",
            "plans_n old_plans_n",
            bar=True,
        ),
        trend(
            "capital",
            "Giá trị trúng thầu và đầu tư công theo năm · nghìn tỷ đồng",
            "annual_award public_inv development",
            "history_macro",
            "full_year",
        ),
    )
    row(
        table(
            "market",
            "Theo tháng · Tiền tính bằng nghìn tỷ đồng, tăng trưởng so với cùng tháng năm trước",
            v.MONTH,
            "thang",
            "amount money_growth plans_n plan_growth budget posted notice_growth",
            7,
        ),
        table(
            "macro",
            "Đầu tư và chi ngân sách cả nước · nghìn tỷ đồng",
            "history_macro",
            "full_year",
            "public_inv development total_budget soe",
            5,
        ),
    )

    tab()
    cards(
        v.YEAR,
        ("active", "Số nhà thầu tham gia", "# nhà thầu trong năm chọn"),
        ("growth", "Tăng trưởng số nhà thầu", "% so với cùng kỳ năm trước"),
        ("new_n", "Số nhà thầu lần đầu xuất hiện", "# trong dữ liệu từ 2023"),
        ("back", "Số nhà thầu tham gia liên tiếp", "# cả năm trước và năm chọn"),
        ("return_rate", "Tỷ lệ nhà thầu quay lại", "% nhà thầu của năm trước"),
        ("win", "Tỷ lệ thắng thầu", "% lượt đã biết kết quả"),
    )
    row(
        chart(
            "unique",
            "Số nhà thầu khác nhau trong toàn kỳ",
            v.RETENTION,
            "big_number_total",
            4,
            31,
            metric="all_bidders",
            subheader="nhà thầu · 01/2023 – 10/2026",
            y_axis_format=",.0f",
        ),
        trend(
            "first",
            "Số nhà thầu xuất hiện lần đầu theo năm",
            "all_bidders",
            v.RETENTION,
            "first_seen_year",
            True,
            8,
        ),
    )
    row(
        pie("cycle", "Cơ cấu nhà thầu theo lịch sử tham gia", v.LIFE),
        pie("freq", "Số nhà thầu theo số lượt dự thầu trong năm", v.FREQUENCY),
    )
    row(
        matrix(
            "cohort",
            "Tỷ lệ còn tham gia theo năm dự thầu đầu tiên (%)",
            v.RETENTION,
            "activity_year",
            "first_seen_year",
            "retained",
            "schemeBlues",
        ),
        table(
            "activity",
            "Hoạt động trong năm chọn",
            v.YEAR,
            "nam",
            "events awaiting again return_rate",
            6,
        ),
    )

    tab()
    cards(
        v.MONTH,
        ("average", "Số nhà thầu trung bình", "nhà thầu mỗi vòng"),
        ("one", "Vòng có 1 nhà thầu", "% vòng biết số nhà thầu"),
        ("two", "Vòng có 2 nhà thầu", "% vòng biết số nhà thầu"),
        ("three", "Vòng có từ 3 nhà thầu", "% vòng biết số nhà thầu"),
        ("known", "Số vòng biết số nhà thầu", "# vòng thành công"),
        ("coverage", "Tỷ lệ vòng biết số nhà thầu", "% tổng số vòng thành công"),
    )
    row(
        trend("avg", "Số nhà thầu trung bình mỗi vòng so với năm trước", "average old_average"),
        pie("mix", "Số vòng theo số nhà thầu tham gia", v.MIX),
    )
    row(
        trend("one", "Tỷ lệ vòng chỉ có một nhà thầu (%)", "one old_one"),
        trend(
            "concentration", "Tỷ trọng lượt trúng của 10 bên trúng nhiều nhất (%)", "cr", bar=True
        ),
    )
    row(
        table(
            "structure",
            "Cạnh tranh và tập trung theo tháng · HHI trên thang 10.000",
            v.MONTH,
            "thang",
            "known average one two three cr hh",
        )
    )

    tab()
    cards(
        v.MONTH,
        ("base", "Tổng giá dùng để đối chiếu", "nghìn tỷ đồng"),
        ("matched", "Tổng giá trúng của các vòng này", "nghìn tỷ đồng"),
        ("saved", "Số tiền chênh lệch", "nghìn tỷ đồng"),
        ("rate", "Tỷ lệ chênh lệch giá", "% tổng giá đối chiếu"),
        ("paired", "Số vòng có đủ hai mức giá", "# vòng được so sánh"),
        ("over", "Số vòng có giá trúng cao hơn", "# vòng vượt giá đối chiếu"),
    )
    row(
        trend("gap", "Tỷ lệ chênh lệch giá so với cùng tháng năm trước (%)", "rate old_rate"),
        trend("price", "Tổng giá đối chiếu và giá trúng · nghìn tỷ đồng", "base matched", bar=True),
    )
    row(
        trend("median", "Chênh lệch trên tổng giá và trung vị từng vòng (%)", "rate median_gap"),
        trend("saved", "Chênh lệch · nghìn tỷ đồng", "saved", bar=True),
    )
    row(
        table(
            "detail",
            "Số vòng đủ giá để so sánh và số vòng vượt giá",
            v.MONTH,
            "thang",
            "paired over rate median_gap",
            7,
        ),
        table(
            "icor",
            "Hệ số sử dụng vốn (ICOR) và chênh lệch giá theo năm",
            "history_macro",
            "full_year",
            "icor_n gap",
            5,
        ),
    )

    tab()
    cards(
        v.MONTH,
        ("posted", "Số thông báo đã đăng", "# thông báo mời thầu"),
        ("opened_n", "Số thông báo đã mở thầu", "# thông báo"),
        ("done", "Số thông báo có đủ kết quả", "# thông báo đã mở thầu"),
        ("won", "Số thông báo chọn được nhà thầu", "# thông báo"),
        ("waiting", "Số thông báo chờ kết quả", "# đang nhận hồ sơ hoặc đã mở"),
        ("duration", "Thời gian chờ trung bình", "ngày từ khi đăng đến kết quả"),
    )
    row(
        chart(
            "steps",
            "Từ công bố đến lựa chọn thành công",
            v.STAGES,
            "funnel",
            groupby=["category"],
            metric="volume",
            sort="descending",
            show_labels=True,
            label_type="key_value",
            number_format=",.0f",
            show_legend=False,
        ),
        trend(
            "age",
            "Số thông báo chờ kết quả theo thời gian từ khi đăng",
            "waiting",
            axis="age_band",
            bar=True,
        ),
    )
    row(
        trend("progress", "Tỷ lệ thông báo có đủ kết quả theo tháng đăng (%)", "complete"),
        trend(
            "duration", "Số ngày trung bình từ khi đăng đến khi có kết quả", "duration", bar=True
        ),
    )
    row(
        table(
            "progress_table",
            "Số thông báo ở từng bước theo tháng đăng",
            v.MONTH,
            "thang",
            "posted opened_n done won waiting complete duration",
        )
    )

    tab()
    cards(
        v.PAIRS,
        ("n_provinces", "Số tỉnh, thành có đủ hai chỉ tiêu", "# tỉnh, thành phố"),
        ("same_year", "Tương quan giữa hai chỉ tiêu", "hệ số Pearson trong năm chọn"),
        ("high_high", "Số tỉnh, thành cao ở cả hai chỉ tiêu", "# từ trung vị trở lên"),
    )
    row(
        chart(
            "scatter",
            "Đấu thầu × kinh tế · mỗi điểm là một tỉnh",
            v.PAIRS,
            "bubble_v2",
            entity=["province"],
            series=["segment"],
            x="x_value",
            y="y_value",
            size="point_size",
            max_bubble_size=16,
            opacity=0.8,
            show_legend=True,
            x_axis_label="Đấu thầu",
            y_axis_label="Kinh tế",
            xAxisFormat=",.2f",
            y_axis_format=",.2f",
        ),
        matrix(
            "matrix",
            "Tương quan của 15 cặp chỉ tiêu trong năm chọn",
            "history_matrix",
            "economy",
            "factor",
            "pearson",
            "schemeRdBu",
        ),
    )
    row(
        pie(
            "groups",
            "Số tỉnh theo mức đấu thầu (X) và kinh tế (Y)",
            v.PAIRS,
            "segment",
            "n_provinces",
        ),
        trend(
            "lag",
            "Tương quan với kinh tế cùng năm và năm kế tiếp",
            "now_r later_r",
            "history_lag",
            "base_year",
            True,
        ),
    )
    row(
        chart(
            "ranking",
            "Top 10 địa phương theo giá trị trúng · nghìn tỷ đồng",
            v.LOCAL,
            "echarts_timeseries_bar",
            12,
            x_axis="province",
            metrics=["local_money"],
            orientation="horizontal",
            row_limit=10,
            order_desc=True,
            x_axis_sort="local_money",
            x_axis_sort_asc=False,
            show_value=True,
            y_axis_format=",.2f",
        )
    )
    row(
        table(
            "provinces",
            "Theo tỉnh, thành · Chỉ tính giá trị trúng xác định được địa phương",
            v.LOCAL,
            "province",
            "local_money local_packages local_rate local_bids local_single grdp per_capita jobless",
        )
    )

    def dashboard(c, items):
        filters = [
            native_filter(
                c, "cutoff", "Đến hết tháng", v.MONTH, YTD.strftime("%Y-%m"), [0, 2, 3, 4]
            ),
            native_filter(c, "begin_month", "Bắt đầu", v.MONTH, v.ALL_TIME, [0, 2, 3, 4]),
            native_filter(c, "nam", "Năm tham gia dự thầu", v.YEAR, str(YTD.year), [1]),
            native_filter(
                c, "eco_year", "Năm so sánh tỉnh, thành", v.PAIRS, str(NSO_LAST_YEAR), [5]
            ),
            native_filter(
                c, "indicator", "Chỉ tiêu đấu thầu (X)", v.PAIRS, "Trúng · nghìn tỷ", [5]
            ),
            native_filter(c, "outcome", "Chỉ tiêu kinh tế (Y)", v.PAIRS, "Tăng GRDP · %", [5]),
        ]
        filters[1]["cascadeParentIds"] = [filters[0]["id"]]
        doc = ui._dashboard_layout(c, items, layout, filters)
        pos = doc["position"]
        for i, (_, title, note) in enumerate(NOTES):
            pos[f"MARKDOWN-xp-note-{i}"]["meta"].update(
                code=f"### 0{i + 1}  ·  {title}\n\n{note}", height=19
            )
        for key, h in heights.items():
            pos["CHART-" + key]["meta"]["height"] = h
        doc["metadata"].update(
            color_scheme="supersetColors",
            cross_filters_enabled=False,
            shared_label_colors={},
            label_colors={
                "Cùng kỳ": "#bc883c",
                "Trúng thầu": "#087f8c",
                "KHLCNT cùng kỳ": "#bc883c",
                "TBMT cùng kỳ": "#bc883c",
                "Cao / Cao": "#087f8c",
                "Thấp / Thấp": "#b56550",
                "Cao / Thấp": "#446a92",
                "Thấp / Cao": "#bc883c",
            },
        )
        doc.update(
            published=False,
            css=MARKET_CSS,
            description="Bộ lọc kỳ áp dụng cho thị trường, cạnh tranh, tiết kiệm và tiến độ. Trống khi thiếu kỳ so sánh. VNEPS × NSO.",
        )
        return doc

    return ui._assemble_files(cfg, v.datasets, lambda: charts, dashboard)
