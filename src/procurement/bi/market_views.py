"""Read-only Trino SQL for Superset. All sources come from one approved release."""

from procurement.bi import superset_dashboard as ui
from procurement.bi.superset_v4 import COHORT, MONTHLY, NATIONAL, PROVINCES
from procurement.gold.period_v4 import FROZEN_START as START

ALL_TIME = "Toàn thời gian · từ " + START.strftime("%Y-%m")
YTD_MODE = "Lũy kế từ đầu năm"

MONTH = "history_month"
YEAR = "history_year"
RETENTION = "history_cohort"
LOCAL = "history_local"
PAIRS = "history_pairs"
LIFE = "history_lifecycle"
MIX = "history_mix"
FREQUENCY = "history_frequency"
STAGES = "history_stages"


COUNTS = {
    "lots",
    "plans_n",
    "old_plans_n",
    "posted",
    "old_posted",
    "opened_n",
    "known",
    "over",
    "paired",
    "done",
    "won",
    "waiting",
    "events",
    "awaiting",
    "again",
    "local_packages",
    "cum_plans",
    "cum_notices",
    "all_bidders",
    "n_provinces",
    "high_high",
    "active",
    "new_n",
    "back",
    "volume",
}
DIMENSIONS = {
    "thang": "Tháng",
    "age_band": "Thời gian từ khi đăng",
    "nam": "Năm tham gia",
    "full_year": "Năm",
    "first_seen_year": "Năm tham gia đầu tiên",
    "activity_year": "Năm theo dõi",
    "eco_year": "Năm",
    "province": "Tỉnh, thành phố",
    "category": "Nhóm",
    "factor": "Chỉ tiêu đấu thầu",
    "economy": "Chỉ tiêu kinh tế",
    "base_year": "Năm đấu thầu",
    "indicator": "Chỉ tiêu đấu thầu",
    "outcome": "Chỉ tiêu kinh tế",
    "segment": "Nhóm tỉnh",
    "cutoff": "Đến hết tháng",
    "begin_month": "Bắt đầu",
}


def datasets(cfg, database_uuid):
    docs = {}

    def add(name, sql, dimensions, measures, scope=None):
        def metric(key, definition):
            label, expr = definition
            if scope:
                expr = f"CASE WHEN count(DISTINCT {scope})=1 THEN {expr} END"
            return ui._metric(
                key, expr, verbose_name=label, d3format=",.0f" if key in COUNTS else ",.2f"
            )

        docs[name] = ui._dataset_doc(
            name=name,
            description="VNEPS × NSO · " + name,
            sql=sql,
            columns=[
                ui._col(c, "VARCHAR", verbose_name=DIMENSIONS.get(c)) for c in dimensions.split()
            ],
            metrics=[metric(k, v) for k, v in measures.items()],
            main_dttm_col=None,
            config=cfg,
            database_uuid=database_uuid,
        )

    # Expand only 46 monthly aggregates, never individual bids. Each (start, end)
    # contains exactly one row per calendar month. Cleared selectors fail closed.
    monthly = f"""
    WITH m AS (SELECT * FROM {cfg.relation(MONTHLY)}),
    spans AS (
    SELECT a.*, begin_month,
        substr(cast(ending AS varchar),1,7) AS cutoff,
        substr(cast(a.period AS varchar),1,7) AS thang,
        CASE WHEN date_diff('month',a.period,a.as_of)<3 THEN '01 · 0–2 tháng'
             WHEN date_diff('month',a.period,a.as_of)<6 THEN '02 · 3–5 tháng'
             WHEN date_diff('month',a.period,a.as_of)<12 THEN '03 · 6–11 tháng'
             ELSE '04 · 12+ tháng' END AS age_band,
        b.award_vnd AS old_award,b.notices AS old_notices,b.plans AS old_plans,
        b.known_rounds AS old_known,b.total_bidders AS old_bidders,
        b.single_rounds AS old_single,b.baseline_vnd AS old_base,
        b.matched_award_vnd AS old_matched
    FROM m a LEFT JOIN m b ON b.observation_year=a.observation_year-1 AND b.month_no=a.month_no
    CROSS JOIN UNNEST(sequence(a.period,cast(date_trunc('month',a.as_of) AS date),interval '1' month)) AS ends(ending)
    CROSS JOIN UNNEST(concat(
        ARRAY['{ALL_TIME}'],
        IF(year(a.period)=year(ending),ARRAY['{YTD_MODE}'],CAST(ARRAY[] AS ARRAY(varchar))),
        transform(sequence(DATE '{START}',a.period,interval '1' month),d->substr(cast(d AS varchar),1,7))
    )) AS starts(begin_month))
    SELECT *,sum(award_vnd) OVER w AS cumulative_award,
        sum(plans) OVER w AS cumulative_plans,sum(notices) OVER w AS cumulative_notices
    FROM spans WINDOW w AS (PARTITION BY begin_month,cutoff ORDER BY period ROWS UNBOUNDED PRECEDING)
    """
    price = "sum(baseline_vnd)-sum(matched_award_vnd)"
    old_price = "sum(old_base)-sum(old_matched)"
    measures = {
        "cum_amount": ("Tổng giá trúng lũy kế", "max(cumulative_award)/1E12"),
        "cum_plans": ("Số kế hoạch lựa chọn nhà thầu", "max(cumulative_plans)"),
        "cum_notices": ("Số thông báo mời thầu", "max(cumulative_notices)"),
        "lots": ("Số lô có giá trúng hợp lệ", "sum(priced_scopes)"),
        "two": (
            "Vòng có 2 nhà thầu (%)",
            "100E0*sum(known_rounds-single_rounds-three_plus_rounds)/nullif(sum(known_rounds),0)",
        ),
        "amount": ("Giá trị trúng (nghìn tỷ đồng)", "sum(award_vnd)/1E12"),
        "previous": ("Giá trị trúng cùng kỳ năm trước", "sum(old_award)/1E12"),
        "plans_n": ("Số kế hoạch", "sum(plans)"),
        "old_plans_n": ("Số kế hoạch cùng kỳ năm trước", "sum(old_plans)"),
        "budget": ("Tổng giá gói trong kế hoạch (nghìn tỷ đồng)", "sum(planned_vnd)/1E12"),
        "posted": ("Số thông báo mời thầu", "sum(notices)"),
        "old_posted": ("Số thông báo cùng kỳ năm trước", "sum(old_notices)"),
        "average": ("Nhà thầu mỗi vòng", "1E0*sum(total_bidders)/nullif(sum(known_rounds),0)"),
        "old_average": ("Cùng kỳ", "1E0*sum(old_bidders)/nullif(sum(old_known),0)"),
        "one": ("Vòng có 1 nhà thầu (%)", "100E0*sum(single_rounds)/nullif(sum(known_rounds),0)"),
        "old_one": ("Cùng kỳ", "100E0*sum(old_single)/nullif(sum(old_known),0)"),
        "three": (
            "Vòng có từ 3 nhà thầu (%)",
            "100E0*sum(three_plus_rounds)/nullif(sum(known_rounds),0)",
        ),
        "known": ("Số vòng biết số nhà thầu", "sum(known_rounds)"),
        "coverage": (
            "Tỷ lệ biết số nhà thầu (%)",
            "100E0*sum(known_rounds)/nullif(sum(successful_rounds),0)",
        ),
        "cr": ("Tỷ trọng của 10 bên đứng đầu (%)", "max(cr10_pct)"),
        "hh": ("Chỉ số tập trung HHI", "max(hhi)"),
        "base": ("Giá đối chiếu", "sum(baseline_vnd)/1E12"),
        "matched": ("Giá trúng tương ứng", "sum(matched_award_vnd)/1E12"),
        "saved": ("Chênh lệch", f"({price})/1E12"),
        "rate": ("Chênh lệch giá (%)", f"100E0*({price})/nullif(sum(baseline_vnd),0)"),
        "old_rate": ("Cùng kỳ", f"100E0*({old_price})/nullif(sum(old_base),0)"),
        "median_gap": ("Trung vị chênh lệch (%)", "100E0*max(median_rate)"),
        "over": ("Số vòng vượt giá", "sum(over_budget)"),
        "paired": ("Số vòng đủ hai giá", "sum(comparable_rounds)"),
        "opened_n": ("Số đã mở thầu", "sum(opened)"),
        "done": ("Số có đủ kết quả", "sum(completed)"),
        "won": ("Số đã chọn được nhà thầu", "sum(successful)"),
        "waiting": ("Số chờ kết quả", "sum(backlog)"),
        "duration": ("Số ngày trung bình", "1E0*sum(duration_total)/nullif(sum(duration_n),0)"),
        "complete": ("Tỷ lệ đủ kết quả (%)", "100E0*sum(completed)/nullif(sum(notices),0)"),
    }
    for key, field, prior, label in [
        ("money", "award_vnd", "old_award", "Giá trị"),
        ("plan", "plans", "old_plans", "Số kế hoạch"),
        ("notice", "notices", "old_notices", "Số thông báo"),
    ]:
        measures[key + "_growth"] = (
            label + " so với cùng kỳ (%)",
            f"100E0*(sum({field})/nullif(1E0*sum({prior}),0)-1)",
        )
    for key in (
        "previous",
        "old_posted",
        "old_plans_n",
        "old_one",
        "old_average",
        "old_rate",
        "money_growth",
        "plan_growth",
        "notice_growth",
    ):
        label, expr = measures[key]
        measures[key] = (label, f"IF(count(old_notices)=count(*),{expr},NULL)")
    add(MONTH, monthly, "begin_month cutoff thang age_band", measures, "(begin_month,cutoff)")

    annual = f"SELECT *,cast(observation_year AS varchar) AS nam FROM {cfg.relation(NATIONAL)}"
    add(
        YEAR,
        annual,
        "nam",
        {
            "active": ("Nhà thầu", "max(active_n)"),
            "growth": ("Tăng trưởng", "max(active_yoy)"),
            "new_n": ("Lần đầu", "max(first_seen)"),
            "back": ("Liên tiếp", "max(returning_bidders)"),
            "return_rate": ("Tỷ lệ quay lại (%)", "max(return_pct)"),
            "again": ("Số nhà thầu trở lại sau gián đoạn", "max(reactivated)"),
            "win": ("Tỷ lệ thắng", "100E0*sum(wins)/nullif(sum(wins+losses),0)"),
            "events": ("Số lượt dự thầu", "sum(participations)"),
            "awaiting": ("Số lượt chờ kết quả", "sum(pending)"),
        },
        "nam",
    )
    add(
        "history_macro",
        f"SELECT *, cast(observation_year AS varchar) AS full_year FROM {cfg.relation(NATIONAL)} WHERE observation_year<year(as_of)",
        "full_year",
        {
            "public_inv": ("Đầu tư công", "max(public_investment_billion_vnd)/1E3"),
            "development": (
                "Chi đầu tư phát triển",
                "max(development_expenditure_billion_vnd)/1E3",
            ),
            "total_budget": ("Chi ngân sách", "max(budget_total_billion_vnd)/1E3"),
            "soe": ("Vốn doanh nghiệp nhà nước và khác", "max(soe_other_billion_vnd)/1E3"),
            "annual_award": ("Trúng thầu", "max(award_vnd)/1E12"),
            "icor_n": ("ICOR", "max(icor)"),
            "gap": ("Chênh lệch · %", "100E0*max(difference_rate)"),
        },
    )
    for name, source, scope, labels, fields in [
        (
            MIX,
            monthly,
            "cutoff",
            "1 nhà thầu,2 nhà thầu,3+ nhà thầu",
            "single_rounds,known_rounds-single_rounds-three_plus_rounds,three_plus_rounds",
        ),
        (
            STAGES,
            monthly,
            "cutoff",
            "01 · Công bố,02 · Mở thầu,03 · Đủ kết quả,04 · Thành công",
            "notices,opened,completed,successful",
        ),
        (
            LIFE,
            annual,
            "nam",
            "Mới quan sát,Liên tiếp,Tái hoạt động",
            "first_seen,returning_bidders,reactivated",
        ),
        (
            FREQUENCY,
            annual,
            "nam",
            "1 lượt,2–5 lượt,6–10 lượt,11+ lượt",
            "once_n,two_five_n,six_ten_n,frequent_n",
        ),
    ]:
        columns = "begin_month,cutoff" if scope == "cutoff" else scope
        add(
            name,
            f"""SELECT {columns},category,qty FROM ({source}) d
            CROSS JOIN UNNEST(ARRAY{labels.split(",")},ARRAY[{fields}]) AS u(category,qty)""",
            columns.replace(",", " ") + " category",
            {"volume": ("Số lượng", "sum(qty)")},
            f"({columns})" if scope == "cutoff" else scope,
        )

    add(
        RETENTION,
        f"""SELECT *,cast(first_year AS varchar) AS first_seen_year,
        cast(observation_year AS varchar) AS activity_year FROM {cfg.relation(COHORT)}""",
        "first_seen_year activity_year",
        {
            "all_bidders": (
                "Số nhà thầu khác nhau",
                "sum(if(first_year=observation_year,cohort_size,0))",
            ),
            "retained": (
                "Tỷ lệ tiếp tục tham gia (%)",
                "100E0*sum(active_in_cohort)/nullif(sum(cohort_size),0)",
            ),
        },
    )

    local = (
        f"""SELECT *,cast(observation_year AS varchar) AS eco_year FROM {cfg.relation(PROVINCES)}"""
    )
    add(
        LOCAL,
        local,
        "eco_year province",
        {
            "local_money": ("Giá trị trúng (nghìn tỷ đồng)", "sum(award_vnd)/1E12"),
            "local_packages": ("Số gói có nhà thầu trúng", "sum(awarded_packages)"),
            "local_rate": ("Chênh lệch · %", "100E0*max(difference_rate)"),
            "local_bids": ("Nhà thầu mỗi vòng", "max(mean_bidders)"),
            "local_single": ("Vòng có 1 nhà thầu (%)", "100E0*max(single_bidder_rate)"),
            "grdp": ("Tăng GRDP · %", "max(grdp_growth_pct)"),
            "per_capita": ("GRDP/người ước tính (triệu đồng)", "max(grdp_per_capita_estimate)"),
            "jobless": ("Thất nghiệp · %", "max(unemployment_pct)"),
        },
        "eco_year",
    )
    # One observation per province, year and selected pair. Align t+1 on the same VN34 key.
    pairs = f"""WITH p AS ({local})
    SELECT a.eco_year,a.province,indicator,outcome,x,y,y_next
    FROM p a LEFT JOIN p b ON a.geography_key=b.geography_key AND b.observation_year=a.observation_year+1
    CROSS JOIN UNNEST(ARRAY['Trúng · nghìn tỷ','Gói trúng','Chênh lệch · %','NT/vòng','Một NT · %'],
        ARRAY[a.award_vnd/1E12,a.awarded_packages,100E0*a.difference_rate,a.mean_bidders,100E0*a.single_bidder_rate]) AS u(indicator,x)
    CROSS JOIN UNNEST(ARRAY['Tăng GRDP · %','GRDP/người','Thất nghiệp · %'],
        ARRAY[1E0*a.grdp_growth_pct,a.grdp_per_capita_estimate,a.unemployment_pct],
        ARRAY[1E0*b.grdp_growth_pct,b.grdp_per_capita_estimate,b.unemployment_pct]) AS v(outcome,y,y_next)
    WHERE x IS NOT NULL AND y IS NOT NULL"""
    add(
        "history_matrix",
        f"SELECT eco_year,indicator AS factor,outcome AS economy,x,y FROM ({pairs}) p",
        "eco_year factor economy",
        {"pearson": ("Pearson r", "corr(y,x)")},
        "eco_year",
    )
    add(
        "history_lag",
        f"SELECT eco_year AS base_year,indicator,outcome,x,y,y_next FROM ({pairs}) p WHERE y_next IS NOT NULL",
        "base_year indicator outcome",
        {"now_r": ("Cùng năm", "corr(y,x)"), "later_r": ("Sau 1 năm", "corr(y_next,x)")},
        "(indicator,outcome)",
    )
    # With 34 provinces, the exact median is the mean of observations 17 and 18.
    add(
        PAIRS,
        f"""WITH points AS ({pairs}), ranked AS (
        SELECT *,row_number() OVER (PARTITION BY eco_year,indicator,outcome ORDER BY x) AS rx,
        row_number() OVER (PARTITION BY eco_year,indicator,outcome ORDER BY y) AS ry,
        count(*) OVER (PARTITION BY eco_year,indicator,outcome) AS n FROM points),
        halves AS (SELECT *,avg(IF(rx IN ((n+1)/2,(n+2)/2),x,NULL)) OVER w AS mx,
        avg(IF(ry IN ((n+1)/2,(n+2)/2),y,NULL)) OVER w AS my
        FROM ranked WINDOW w AS (PARTITION BY eco_year,indicator,outcome))
        SELECT *,if(x>=mx,'Cao','Thấp') || ' / ' || if(y>=my,'Cao','Thấp') AS segment FROM halves""",
        "eco_year province indicator outcome segment",
        {
            "x_value": ("Đấu thầu", "max(x)"),
            "y_value": ("Kinh tế", "max(y)"),
            "point_size": ("Tỉnh", "count(*)"),
            "n_provinces": ("Số tỉnh", "count(*)"),
            "same_year": ("Cùng năm", "corr(y,x)"),
            "high_high": ("Cao / Cao", "count_if(segment='Cao / Cao')"),
        },
        "(eco_year,indicator,outcome)",
    )
    return docs
