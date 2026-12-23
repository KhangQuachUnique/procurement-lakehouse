"""Gold gồm 14 bảng Iceberg: 4 dim, 5 fact, 5 mart. Mart chỉ đọc fact và dim của Gold."""

from datetime import date
from decimal import Decimal

from pyspark.sql import functions as F

from procurement.common.boundaries import VN34
from procurement.gold.marts.economy import KEYS, annual_awards, annual_competition, annual_economy
from procurement.gold.marts.serving_v4 import COUNTRY, LOCAL, _checked_rows, serving_frames
from procurement.gold.marts.trends_v4 import COHORT, MONTHLY, YEAR, trend_frames
from procurement.gold.period_v4 import FULL_MONTH, FULL_YEAR, START, YTD

DIMS = ("dim_date", "dim_geography", "dim_sector", "dim_procurement_method")
FACTS = (
    "fact_procurement_plan",
    "fact_award",
    "fact_tender_notice",
    "fact_bidder_monthly",
    "fact_economic_indicator",
)
MART_NAMES = {
    MONTHLY: "mart_national_monthly",
    COUNTRY: "mart_national_yearly",
    LOCAL: "mart_province_yearly",
    COHORT: "mart_bidder_retention",
}
MARTS = (*MART_NAMES.values(), "mart_province_cluster")
TABLES = (*DIMS, *FACTS, *MARTS)
YEARS = tuple(range(START.year, YTD.year + 1))

SECTORS = {
    "HH": "Hàng hóa",
    "XL": "Xây lắp",
    "TV": "Tư vấn",
    "PTV": "Phi tư vấn",
    "HON_HOP": "Hỗn hợp",
    "KHAC": "Khác",
    "UNKNOWN": "Chưa xác định",
}
METHODS = {
    "DTRR": "Đấu thầu rộng rãi",
    "DTHC": "Đấu thầu hạn chế",
    "CHCT": "Chào hàng cạnh tranh",
    "CHCTRG": "Chào hàng cạnh tranh rút gọn",
    "CDT": "Chỉ định thầu",
    "CDTRG": "Chỉ định thầu rút gọn",
    "CGTT": "Chào giá trực tuyến",
    "CGTTRG": "Chào giá trực tuyến rút gọn",
    "MSTT": "Mua sắm trực tiếp",
    "TTH": "Tự thực hiện",
    "LCNT_DB": "Lựa chọn nhà thầu trong trường hợp đặc biệt",
    "TGTHCD": "Tham gia thực hiện của cộng đồng",
    "TVCN": "Tư vấn cá nhân",
    "TVCNRG": "Tư vấn cá nhân rút gọn",
    "TCTVCN": "Tuyển chọn tư vấn cá nhân",
    "DPG": "Đàm phán giá",
    "DH": "Đặt hàng",
    "GNV": "Giao nhiệm vụ",
    "DH_GNV": "Đặt hàng, giao nhiệm vụ",
    "QCBS": "Tư vấn: dựa trên chất lượng và chi phí",
    "CQS": "Tư vấn: dựa trên năng lực",
    "FBS": "Tư vấn: ngân sách cố định",
    "KHAC": "Khác",
    "UNKNOWN": "Chưa xác định",
}


def code_keys(frame):
    """Khóa sạch ngay khi nạp để mọi phép nối sang dim chỉ là so bằng."""

    def key(column):
        return F.coalesce(F.nullif(F.trim(column), F.lit("")), F.lit("UNKNOWN"))

    return frame.withColumns({c: key(c) for c in ("bid_field", "bid_form")}).withColumnsRenamed(
        {"bid_field": "sector_key", "bid_form": "method_key"}
    )


def plan_dates(notices, packages, plans):
    """Ngày công bố kế hoạch của gói. Mỗi thông báo khớp tối đa một kế hoạch."""
    pk = packages.where(F.col("public_date") <= F.lit(YTD)).select(
        F.concat(F.lit("PKG:"), "entity_id").alias("package_key"),
        F.nullif(F.trim("plan_id"), F.lit("")).alias("_ref"),
        F.nullif(F.trim("plan_no"), F.lit("")).alias("_code"),
    )
    pl = plans.select(
        F.trim("source_id").alias("_ref"),
        F.nullif(F.trim("plan_no"), F.lit("")).alias("_no"),
        F.col("public_date").alias("_published"),
    )
    same = F.col("_code").isNull() | F.col("_no").isNull() | (F.col("_code") == F.col("_no"))
    return (
        notices.join(pk, "package_key", "left")
        .join(pl, "_ref", "left")
        .withColumn("plan_publication_date", F.when(same, F.col("_published")))
        .select(*notices.columns, "plan_publication_date")
    )


def bidder_monthly(frames):
    """Một nhà thầu, một tỉnh, một tháng. Mỗi vòng thầu chỉ thuộc một địa bàn nên cộng được."""
    place = frames["fact_selection_round"].select("round_key", "reporting_geography_key")
    state = F.col("award_match_state")
    return (
        frames["vw_package_participation"]
        .join(place, "round_key", "left")
        .where(F.col("participation_date").between(F.lit(START), F.lit(YTD)))
        .where("bidder_key IS NOT NULL AND package_key IS NOT NULL AND round_key IS NOT NULL")
        .groupBy(
            "release_id",
            "as_of",
            F.sha2("bidder_key", 256).alias("bidder_key"),
            "reporting_geography_key",
            F.trunc("participation_date", "month").cast("date").alias("activity_month"),
        )
        .agg(
            F.count("*").alias("participations"),
            F.count_if(state == "WON").alias("wins"),
            F.count_if(state == "LOST").alias("losses"),
            F.count_if(state == "PENDING").alias("pending"),
            F.count_if(state.isNull() | ~state.isin("WON", "LOST", "PENDING")).alias("unknown"),
        )
    )


def geography_statistics(raw):
    """Dân số và diện tích NSO V02.01, cộng 63 tỉnh cũ về 34 tỉnh."""
    from procurement.silver.nso.supplements import parse_supplement
    from procurement.silver.nso.workbook import _cells

    cells = _cells(raw, "V02.01")
    area_column = {2022: "AI", 2023: "AL", 2024: "AO", 2025: "AR"}
    for year, col in area_column.items():
        if cells[col + "3"] != str(year) or cells[col + "4"] != "Diện tích(Km2)(*)":
            raise ValueError("Unexpected area column")
    seen = {}
    for o in parse_supplement("V02.01", raw):
        if o.year in area_column:
            # Hàng của tỉnh nằm sau tên cột hai chữ cái, dùng chung cho mọi năm.
            area = Decimal(str(cells[area_column[o.year] + o.source_cell[2:]]))
            seen[o.year, o.geo_code] = (o.value, area, o.publication_status)
    rows = []
    for year in area_column:
        for code, (_, members) in VN34.items():
            part = [seen[year, c] for c in members]
            if len({p[2] for p in part}) != 1 or any(p[0] <= 0 or p[1] <= 0 for p in part):
                raise ValueError(f"Invalid population or area {code} {year}")
            method = "DIRECT" if len(part) == 1 else "SUM"
            for i, (name, unit) in enumerate(
                [("population_thousand", "THOUSAND_PERSONS"), ("area_km2", "KM2")]
            ):
                value = sum((p[i] for p in part), Decimal(0))
                rows.append(("GEO_VN34_" + code, year, name, value, unit, part[0][2], method))
    return rows


def economic_indicators(spark, current, raw):
    first = current.first()
    added = spark.createDataFrame(
        [
            (first.nso_release_id, *r, first.release_id, first.as_of, date(r[1], 1, 1))
            for r in geography_statistics(raw)
        ],
        current.schema,
    )
    return current.unionByName(added)


def calendar(spark):
    return spark.sql(
        "SELECT explode(sequence(DATE '2022-01-01', DATE '2026-10-31')) AS date_key"
    ).selectExpr(
        "date_key",
        "year(date_key) AS calendar_year",
        "quarter(date_key) AS calendar_quarter",
        "month(date_key) AS calendar_month",
        "cast(trunc(date_key,'month') AS date) AS month_start",
        f"date_key >= DATE '{START}' AS in_reporting_window",
    )


def lookup(spark, facts, key, names):
    """Danh mục tên cố định. Mã mới từ nguồn tạm hiện nguyên mã để không chặn lần chạy hằng ngày."""
    codes = {r[0] for f in facts for r in f.select(key).distinct().collect()}
    if codes - set(names):
        print("MISSING_NAME", key, sorted(codes - set(names)), flush=True)
    label = key.replace("_key", "_name")
    return spark.createDataFrame(
        [(c, names.get(c, c)) for c in sorted(codes | {"UNKNOWN"})], f"{key} string, {label} string"
    )


def economy_wide(facts):
    """Quay fact kinh tế về dạng cột cho mart năm."""
    local = {
        "grdp_growth_pct": "growth_method",
        "grdp_per_capita_estimate": "per_capita_method",
        "unemployment_pct": "unemployment_method",
        "population_thousand": None,
        "area_km2": None,
    }
    country = [
        "public_investment_billion_vnd",
        "soe_other_billion_vnd",
        "budget_total_billion_vnd",
        "development_expenditure_billion_vnd",
        "investment_gdp_pct",
        "icor",
    ]

    def wide(where, columns):
        out = []
        for c, method in columns.items():
            hit = F.col("indicator_code") == c
            out.append(F.max(F.when(hit, F.col("indicator_value"))).cast("decimal(24,6)").alias(c))
            status = "grdp_per_capita_status" if c == "grdp_per_capita_estimate" else c + "_status"
            if c not in ("population_thousand", "area_km2"):
                out.append(F.max(F.when(hit, F.col("publication_status"))).alias(status))
            if method:
                out.append(F.max(F.when(hit, F.col("calculation_method"))).alias(method))
        return (
            facts.where(where)
            .groupBy(
                F.col("nso_release_id").alias("release_id"), "geography_key", "observation_year"
            )
            .agg(*out)
        )

    national = wide("geography_key='VN'", dict.fromkeys(country))
    members = F.create_map(
        *[F.lit(v) for k, (_, m) in VN34.items() for v in ("GEO_VN34_" + k, len(m))]
    )
    provinces = wide("geography_key<>'VN'", local).withColumns(
        {
            "boundary_version": F.lit("VN_34"),
            "predecessor_count": members[F.col("geography_key")],
            "anchor_year": F.lit(2020),
            "per_capita_price_basis": F.lit("UNKNOWN"),
        }
    )
    return national, provinces


# Tháng chưa có hệ thống đấu thầu vẫn có kế hoạch. Số lượng ở các bước sau là 0, không phải thiếu.
MONTH_COUNTS = [
    *("active_month", "participations", "wins", "losses", "pending", "unknown"),
    *("notices", "opened", "completed", "successful", "backlog", "duration_n"),
    *("successful_rounds", "known_rounds", "total_bidders", "single_rounds", "three_plus_rounds"),
    *("award_vnd", "baseline_vnd", "matched_award_vnd", "duration_total"),
    *("comparable_rounds", "over_budget", "priced_scopes", "all_scopes", "identified_scopes"),
]


def drop_partial_base(frame, period):
    """Bỏ các tỷ lệ tăng trưởng có kỳ gốc nằm trong giai đoạn chưa đủ dữ liệu."""
    year = F.col("observation_year")
    first = F.add_months(F.lit(FULL_MONTH), 12)
    whole = year > FULL_YEAR
    return frame.withColumns(
        {
            c: F.when(
                whole if period != "period" or "_ytd_" in c else F.col(period) >= first, F.col(c)
            )
            for c in frame.columns
            if c.endswith("_yoy")
        }
    )


def mart_frames(read, stage):
    """Bốn mart tổng hợp. `read(tên)` trả về một bảng fact của Gold."""

    def month(frame, event):
        return frame.where(F.col(event).between(START, YTD)).groupBy(
            "release_id", "as_of", F.trunc(event, "month").alias("period")
        )

    awards = read("fact_award").withColumn("award_state", F.lit("AWARDED"))
    yearly_awards = stage(annual_awards(awards))
    plan = "observed_planned_package_amount_vnd"
    activity = read("fact_bidder_monthly")
    notices = read("fact_tender_notice")
    opened = notices.where("successful_round").where(F.col("opening_date").between(START, YTD))
    prices = notices.where(F.col("comparison_date").between(START, YTD))
    n = F.col("eligible_bidder_count")
    totals = [
        F.sum("baseline_vnd").alias("baseline_vnd"),
        F.sum("matched_award_vnd").alias("matched_award_vnd"),
        F.count("*").alias("comparable_rounds"),
    ]
    inputs = {
        "award_months": awards.groupBy(
            "release_id",
            "as_of",
            F.trunc("award_publication_date", "month").alias("period"),
            F.col("recipient_key").alias("recipient"),
        ).agg(
            F.count("*").alias("awarded_scopes"),
            F.count("award_amount_vnd").alias("priced_scopes"),
            F.sum("award_amount_vnd").alias("award_vnd"),
        ),
        "plan_months": month(read("fact_procurement_plan"), "plan_publication_date").agg(
            F.count("*").alias("plans"),
            F.count(plan).alias("priced_plans"),
            F.sum(plan).alias("planned_vnd"),
        ),
        "activity_months": activity,
        "bidders": activity.groupBy(
            "release_id", "as_of", F.year("activity_month").alias("observation_year")
        ).agg(
            F.count_distinct("bidder_key").alias("bidders"),
            *[
                F.sum(c).alias(c)
                for c in ("participations", "wins", "losses", "pending", "unknown")
            ],
        ),
        "lifecycle": month(notices, "first_publication_date")
        .agg(
            F.count("*").alias("notices"),
            F.count_if("verified_open").alias("opened"),
            F.count_if("opened_complete").alias("completed"),
            F.count_if("opened_successful").alias("successful"),
            F.count("backlog_type").alias("backlog"),
            F.sum("duration_days").alias("duration_total"),
            F.count("duration_days").alias("duration_n"),
        )
        .withColumn("observation_year", F.year("period")),
        "competition": annual_competition(opened),
        "competition_months": month(opened, "opening_date").agg(
            F.count("*").alias("successful_rounds"),
            F.count(n).alias("known_rounds"),
            F.sum(n).alias("total_bidders"),
            F.count_if(n == 1).alias("single_rounds"),
            F.count_if(n >= 3).alias("three_plus_rounds"),
        ),
        "price_months": month(prices, "comparison_date").agg(
            *totals,
            F.median("difference_rate").alias("median_rate"),
            F.count_if(F.col("difference_rate") < 0).alias("over_budget"),
        ),
        "prices": prices.withColumn("observation_year", F.year("comparison_date"))
        .withColumn(
            "geography_key", F.explode(F.array(F.lit("VN"), F.col("reporting_geography_key")))
        )
        .groupBy(*KEYS)
        .agg(
            *totals,
            F.try_divide(F.sum("difference_vnd"), F.sum("baseline_vnd")).alias("difference_rate"),
        ),
    }
    inputs = {k: v if k == "activity_months" else stage(v) for k, v in inputs.items()}
    economy = stage(read("fact_economic_indicator"))
    national, local = annual_economy(
        yearly_awards,
        inputs["prices"],
        inputs["competition"],
        *economy_wide(economy),
        years=YEARS,
        boundary_version="VN_34",
    )
    monthly, stats, cohort = trend_frames(inputs, YEARS)
    monthly = drop_partial_base(monthly.fillna(0, subset=MONTH_COUNTS), "period")
    stats = drop_partial_base(stats, "observation_year")
    output = serving_frames(
        national.join(stats, YEAR, "full"), local, inputs["bidders"], inputs["lifecycle"]
    )
    nso = economy.first().nso_release_id
    output[MONTHLY] = monthly.withColumn("nso_release_id", F.lit(nso))
    output[COHORT] = cohort.withColumn("nso_release_id", F.lit(nso))
    # Chốt bốn khung nhỏ rồi kiểm đủ kỳ, đủ tỉnh và tổng tỉnh khớp tổng cả nước.
    output = {k: stage(v) for k, v in output.items()}
    _checked_rows(output, YEARS)
    output = {MART_NAMES[k]: v for k, v in output.items()}
    for name in ("mart_national_yearly", "mart_province_yearly"):
        # Chỉ dùng để kiểm độ phủ ở trên. `results` đếm từ lô đã trúng nên không công bố.
        output[name] = output[name].drop("publication_days", "results")
    output["mart_province_yearly"] = output["mart_province_yearly"].withColumns(
        {
            "population_density": F.try_divide(
                F.col("population_thousand") * 1000, "area_km2"
            ).cast("double"),
            "award_per_person_million": F.try_divide(
                F.col("award_vnd") / 1000000000, "population_thousand"
            ).cast("double"),
        }
    )
    return output
