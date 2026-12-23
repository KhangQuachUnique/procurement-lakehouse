"""SQL của Dashboard 27 đọc thẳng fact, dim và mart trong Gold. Không nhúng số liệu."""

from procurement.bi import market_views as v
from procurement.gold.marts.province_cluster import GROUPS
from procurement.gold.period_v4 import FULL_MONTH, FULL_YEAR, START, YTD

COMP_YEAR, COMP_PLACE = "comp_year", "comp_province"
STAGES = {
    "planning": "Kế hoạch → Mời thầu",
    "bidding": "Mời thầu → Đóng thầu",
    "opening": "Đóng thầu → Mở thầu",
    "evaluation": "Mở thầu → Kết quả",
}
# Tên ngắn trên biểu đồ, đơn vị trong bảng số thật, cột, số chữ số thập phân.
FIELDS = [
    ("GRDP/người", "triệu đồng", "grdp_per_capita_estimate", 1),
    ("Tăng trưởng GRDP", "%", "grdp_growth_pct", 1),
    ("Số gói trúng/năm", "gói", "awarded_packages", 0),
    ("Giá trị trúng/người", "triệu đồng", "award_per_person", 1),
    ("Tiết kiệm", "%", "difference_rate", 1),
    ("Vòng một nhà thầu", "%", "single_bidder_rate", 1),
]
# Tên lấy theo số nhóm nên đổi tên không phải tính lại Gold.
CLUSTER_NAME = "CASE cluster_no {} END".format(
    " ".join(f"WHEN {number} THEN '{name}'" for number, name in GROUPS.values())
)
COUNTRY = "Toàn quốc"
ALL_TIME = f"Toàn thời gian · từ {START:%Y-%m}"
FIRST, LAST = START, YTD.replace(day=1)
# Kỳ gốc trước tháng này chưa đủ dữ liệu nên không hiện đường "năm trước".
COMPARED = f"DATE '{FULL_MONTH.replace(year=FULL_MONTH.year + 1)}'"
WINDOW = f"BETWEEN DATE '{START}' AND DATE '{YTD}'"
# Hai chỉ số được đổi tên trong mart so với file phân tích.
CLUSTER_COLUMNS = {
    "award_per_person": "award_per_person_million",
    "difference_rate": "savings_pct",
    "single_bidder_rate": "single_bidder_pct",
}

SPANS = f"""
    CROSS JOIN UNNEST(sequence(period,DATE '{LAST}',interval '1' month)) AS ends(ending)
    CROSS JOIN UNNEST(concat(ARRAY['{ALL_TIME}'],
       IF(year(period)=year(ending),ARRAY['{v.YTD_MODE}'],CAST(ARRAY[] AS ARRAY(varchar))),
       transform(sequence(DATE '{FIRST}',period,interval '1' month),d->substr(cast(d AS varchar),1,7))
    )) AS starts(begin_month)"""
MONTHS = "SELECT DISTINCT month_start AS period FROM {ns}.dim_date WHERE in_reporting_window"
KEYS = "substr(cast(period AS varchar),1,7) AS thang,substr(cast(ending AS varchar),1,7) AS cutoff"


def year_label(y):
    if y < FULL_YEAR:
        return f"{y} · T9–T12"
    return f"{y} · T1–T{YTD.month}" if y == YTD.year else str(y)


def ranked(name, rank):
    """Tiền tố vô hình để biểu đồ xếp nhãn đúng thứ tự: càng nhiều càng đứng sau."""
    return "\u200b" * rank + name


def default_scope(local=True):
    # Phiên dashboard cũ có thể gửi thiếu bộ lọc. Chỉ áp mặc định cho biểu đồ, còn danh sách
    # của bộ lọc vẫn phải đủ mọi năm và tỉnh.
    clauses = [
        "WHERE true",
        "{% if metrics %}",
        "{% set keys = (filter or []) | map(attribute='col') | list %}",
    ]
    for key, value in [(COMP_YEAR, year_label(YTD.year)), (COMP_PLACE, COUNTRY)]:
        if local or key == COMP_YEAR:
            clauses.append(
                "{% if '" + key + "' not in keys %} AND " + key + " = '" + value + "' {% endif %}"
            )
    return "\n".join([*clauses, "{% endif %}"])


def places(alias="g"):
    return f"IF({alias}.geography_key='VN','{COUNTRY}',{alias}.geography_name)"


def periods():
    return f"""SELECT DISTINCT begin_month,substr(cast(ending AS varchar),1,7) AS cutoff
    FROM ({MONTHS}) m {SPANS}"""


def market():
    # Mỗi fact có ngày sự kiện riêng: gộp từng fact về tỉnh-tháng rồi mới nối.
    return f"""
    WITH a AS (
      SELECT date_trunc('month',award_publication_date) period,reporting_geography_key geo,
        sum(award_amount_vnd) award_vnd,count(award_amount_vnd) priced_scopes
      FROM {{ns}}.fact_award GROUP BY 1,2
    ), p AS (
      SELECT date_trunc('month',plan_publication_date) period,reporting_geography_key geo,
        count(*) plans,sum(observed_planned_package_amount_vnd) planned_vnd
      FROM {{ns}}.fact_procurement_plan GROUP BY 1,2
    ), n AS (
      SELECT date_trunc('month',first_publication_date) period,reporting_geography_key geo,
        count(*) notices,count_if(verified_open) opened
      FROM {{ns}}.fact_tender_notice GROUP BY 1,2
    ), months AS (
      SELECT g.geography_name dia_ban,coalesce(g.region_name,'Chưa phân bổ') vung,
        coalesce({CLUSTER_NAME},'Chưa phân bổ') cum_thi_truong,m.period,
        coalesce(a.award_vnd,0) award_vnd,coalesce(a.priced_scopes,0) priced_scopes,
        coalesce(p.plans,0) plans,coalesce(p.planned_vnd,0) planned_vnd,
        coalesce(n.notices,0) notices,coalesce(n.opened,0) opened
      FROM ({MONTHS}) m
      JOIN {{ns}}.dim_geography g ON g.geography_level<>'COUNTRY'
      LEFT JOIN {{ns}}.mart_province_cluster c ON c.geography_key=g.geography_key
      LEFT JOIN a ON a.period=m.period AND a.geo=g.geography_key
      LEFT JOIN p ON p.period=m.period AND p.geo=g.geography_key
      LEFT JOIN n ON n.period=m.period AND n.geo=g.geography_key
    ), prior AS (
      SELECT *,IF(period>={COMPARED},lag(award_vnd,12) OVER w) AS old_award,
        IF(period>={COMPARED},lag(notices,12) OVER w) AS old_notices,
        IF(period>={COMPARED},lag(plans,12) OVER w) AS old_plans
      FROM months WINDOW w AS (PARTITION BY dia_ban ORDER BY period)
    )
    SELECT *,IF(vung='Chưa phân bổ','Khác','Một tỉnh') AS phan_bo,{KEYS}
    FROM prior{SPANS}"""


YEARS = range(START.year, YTD.year + 1)


def level(field):
    both = "IF(grouping(reporting_geography_key)=1,'VN',reporting_geography_key)"
    only = f"{{% if filter_values('{field}') == ['{COUNTRY}'] %}}'VN'"
    return f"{only}{{% else %}}{both}{{% endif %}} geo"


def scopes(field, *keys):
    """Chỉ gộp cấp địa bàn đang xem. Chưa chọn gì thì gộp cả tỉnh lẫn cả nước."""
    group = ",".join(keys)
    return f"""{{% set chosen = filter_values('{field}') %}}
      GROUP BY GROUPING SETS (
        {{% if chosen != ['{COUNTRY}'] %}}(reporting_geography_key,{group}){{% endif %}}
        {{% if not chosen %}},{{% elif chosen != ['{COUNTRY}'] and '{COUNTRY}' in chosen %}},{{% endif %}}
        {{% if not chosen or '{COUNTRY}' in chosen %}}({group}){{% endif %}}
      )"""


def _bidder_source():
    """Một nhà thầu đếm một lần mỗi năm ở từng tỉnh, và đếm lại độc lập ở cấp cả nước.

    Trải các năm thành cột trong một lần gộp, tránh sắp xếp hàng trăm nghìn mã nhà thầu.
    """
    names = {"n": "participations", "w": "wins", "l": "losses", "p": "pending"}
    sums = [
        f"sum({column}) FILTER(WHERE y={y}) {key}{y}"
        for key, column in names.items()
        for y in YEARS
    ]
    sums += [f"count_if(y={y} AND month(activity_month)<={YTD.month}) t{y}" for y in YEARS]
    return f"""
    WITH bidders AS (
      SELECT {level("bid_province")},
        min(y) first_year,{",".join(sums)}
      FROM (SELECT *,year(activity_month) y FROM {{ns}}.fact_bidder_monthly)
      {scopes("bid_province", "bidder_key")}
    )"""


BIDDERS = _bidder_source()


def bidder_years():
    def by_year(key):
        return "ARRAY[" + ",".join(f"{key}{y}" for y in YEARS) + "]"

    previous = "ARRAY[" + ",".join(["NULL", *[f"n{y}" for y in YEARS][:-1]]) + "]"
    return f"""{BIDDERS}, yearly AS (
      SELECT geo,y observation_year,count_if(first_year=y) first_seen,count(*) active_n,
        sum(n) participations,sum(w) wins,sum(l) losses,sum(p) pending,
        count_if(prev>0) returning_bidders,count_if(first_year<y AND prev IS NULL) reactivated,
        count_if(n=1) once_n,count_if(n BETWEEN 2 AND 5) two_five_n,
        count_if(n BETWEEN 6 AND 10) six_ten_n,count_if(n>=11) frequent_n,
        count_if(t>0) partial_active
      FROM bidders CROSS JOIN UNNEST(ARRAY{list(YEARS)},{",".join(map(by_year, "nwlpt"))},{previous})
        AS u(y,n,w,l,p,t,prev)
      WHERE n>0 GROUP BY 1,2
    ), compared AS (
      SELECT *,lag(active_n) OVER w prior_active,
        CASE WHEN observation_year={YTD.year} THEN lag(partial_active) OVER w
          WHEN observation_year>{FULL_YEAR} THEN lag(active_n) OVER w END yoy_base
      FROM yearly WINDOW w AS (PARTITION BY geo ORDER BY observation_year)
    )
    SELECT {places()} bid_province,c.*,cast(observation_year AS varchar) AS nam,
      (active_n-yoy_base)*100E0/nullif(yoy_base,0) active_yoy,
      returning_bidders*100E0/nullif(prior_active,0) return_pct
    FROM compared c JOIN {{ns}}.dim_geography g ON g.geography_key=c.geo
    WHERE g.geography_level IN ('COUNTRY','PROVINCE')"""


def bidder_split(labels, columns):
    return f"""SELECT bid_province,nam,category,qty FROM ({bidder_years()}) d
    CROSS JOIN UNNEST(ARRAY{labels},ARRAY[{columns}]) AS u(category,qty)"""


def bidder_cohort():
    counts = ",".join(f"count_if(n{y}>0) a{y}" for y in YEARS)
    active = ",".join(f"a{y}" for y in YEARS)
    size = "CASE first_year " + " ".join(f"WHEN {y} THEN a{y}" for y in YEARS) + " END"
    return f"""{BIDDERS}, cohorts AS (
      SELECT geo,first_year,{counts} FROM bidders GROUP BY 1,2
    )
    SELECT {places()} bid_province,first_year,y observation_year,{size} cohort_size,
      a active_in_cohort,cast(first_year AS varchar) first_seen_year,cast(y AS varchar) activity_year
    FROM cohorts c CROSS JOIN UNNEST(ARRAY{list(YEARS)},ARRAY[{active}]) u(y,a)
    JOIN {{ns}}.dim_geography g ON g.geography_key=c.geo
    WHERE y>=first_year AND g.geography_level IN ('COUNTRY','PROVINCE')"""


LABEL = "CASE " + " ".join(f"WHEN y={y} THEN '{year_label(y)}'" for y in YEARS) + " END"
ROUNDS = f"""rounds AS (
      SELECT {level(COMP_PLACE)},period,
        count(eligible_bidder_count) known_rounds,sum(eligible_bidder_count) total_bidders,
        count_if(eligible_bidder_count=1) single_rounds,
        count_if(eligible_bidder_count>=3) three_plus_rounds
      FROM (SELECT *,date_trunc('month',opening_date) period FROM {{ns}}.fact_tender_notice)
      WHERE successful_round AND opening_date {WINDOW}
      {scopes(COMP_PLACE, "period")}
    )"""


def winners(field=None):
    group = scopes(field, "y", "recipient_key") if field else "GROUP BY 1,2,3"
    geo = level(field) if field else "reporting_geography_key geo"
    return f"""wins AS (
      SELECT {geo},y,
        recipient_key,count(*) n
      FROM (SELECT *,year(award_publication_date) y FROM {{ns}}.fact_award)
      WHERE recipient_key IS NOT NULL AND award_publication_date {WINDOW}
      {group}
    ), concentration AS (
      SELECT geo,y,100E0*sum(n) FILTER(WHERE pos<=10)/sum(n) cr10_pct,
        10000E0*sum(n*n)/(sum(n)*sum(n)) hhi
      FROM (SELECT *,row_number() OVER (PARTITION BY geo,y ORDER BY n DESC,recipient_key) pos FROM wins)
      GROUP BY 1,2
    )"""


def competition_months():
    need = "{% if ['cr','hh'] | select('in', metrics or []) | list %}"
    return f"""WITH {ROUNDS}{need}, {winners(COMP_PLACE)}{{% endif %}}, prior AS (
      -- Nối theo đúng tháng năm trước vì vài tỉnh chưa có vòng nào ở những tháng đầu.
      SELECT r.*,year(r.period) y,o.known_rounds old_known,o.total_bidders old_bidders,
        o.single_rounds old_single
      FROM rounds r LEFT JOIN rounds o ON o.geo=r.geo AND r.period>={COMPARED}
        AND o.period=date_add('month',-12,r.period)
    )
    SELECT * FROM (
      SELECT {LABEL.replace("y=", "p.y=")} {COMP_YEAR},{places()} {COMP_PLACE},
        substr(cast(period AS varchar),1,7) thang,known_rounds,total_bidders,single_rounds,
        old_known,old_bidders,old_single,
        {need}cr10_pct,hhi{{% else %}}CAST(NULL AS double) cr10_pct,CAST(NULL AS double) hhi{{% endif %}}
      FROM prior p {need}JOIN concentration c ON c.geo=p.geo AND c.y=p.y{{% endif %}}
      JOIN {{ns}}.dim_geography g ON g.geography_key=p.geo
      WHERE g.geography_level IN ('COUNTRY','PROVINCE')
    ) d
    """ + default_scope()


def competition_mix():
    return f"""WITH {ROUNDS}, yearly AS (
      SELECT geo,year(period) y,sum(single_rounds) one,sum(three_plus_rounds) three,
        sum(known_rounds)-sum(single_rounds)-sum(three_plus_rounds) two
      FROM rounds GROUP BY 1,2
    )
    SELECT * FROM (
      SELECT {LABEL} {COMP_YEAR},{places()} {COMP_PLACE},category,qty
      FROM yearly n JOIN {{ns}}.dim_geography g ON g.geography_key=n.geo
      CROSS JOIN UNNEST(ARRAY['1 nhà thầu','2 nhà thầu','3+ nhà thầu'],ARRAY[one,two,three]) u(category,qty)
      WHERE g.geography_level IN ('COUNTRY','PROVINCE')
    ) d
    """ + default_scope()


def competition_extremes():
    return f"""WITH {winners()}, places AS (
      SELECT y,geography_name,hhi,row_number() OVER (PARTITION BY y ORDER BY hhi DESC,geography_name) pos,
        count(*) OVER (PARTITION BY y) total
      FROM concentration c JOIN {{ns}}.dim_geography g ON g.geography_key=c.geo
      WHERE g.geography_level='PROVINCE'
    )
    SELECT * FROM (
      SELECT {LABEL} {COMP_YEAR},concat(lpad(cast(pos AS varchar),2,'0'),'. ',geography_name) rank_name,hhi
      FROM places WHERE pos<=5 OR pos>total-5
    ) d
    """ + default_scope(local=False)


PRICES = f"""
    WITH prices AS (
      SELECT {places()} saving_province,period,baseline_vnd,matched_award_vnd
      FROM (
        SELECT IF(grouping(reporting_geography_key)=1,'VN',reporting_geography_key) geo,period,
          sum(baseline_vnd) baseline_vnd,sum(matched_award_vnd) matched_award_vnd
        FROM (SELECT *,date_trunc('month',comparison_date) period FROM {{ns}}.fact_tender_notice)
        WHERE comparison_date {WINDOW}
        GROUP BY GROUPING SETS ((reporting_geography_key,period),(period))
      ) f JOIN {{ns}}.dim_geography g ON g.geography_key=f.geo
      WHERE g.geography_level IN ('COUNTRY','PROVINCE')
    ), spans AS (
      SELECT *,{KEYS} FROM prices{SPANS}
    )"""


def savings_months():
    return (
        PRICES
        + f"""
    SELECT * FROM spans
    {{% if metrics %}}
    {{% if 'saving_province' not in ((filter or []) | map(attribute='col') | list) %}}
    WHERE saving_province='{COUNTRY}'
    {{% endif %}}
    {{% endif %}}"""
    )


def savings_extremes():
    return (
        PRICES
        + f""", rates AS (
      SELECT begin_month,cutoff,saving_province,
        100E0*(sum(baseline_vnd)-sum(matched_award_vnd))/nullif(sum(baseline_vnd),0) pct
      FROM spans WHERE saving_province<>'{COUNTRY}' GROUP BY 1,2,3
    ), ranked AS (
      SELECT *,row_number() OVER (PARTITION BY begin_month,cutoff ORDER BY pct DESC,saving_province) pos,
        count(*) OVER (PARTITION BY begin_month,cutoff) total
      FROM rates WHERE pct IS NOT NULL
    )
    SELECT begin_month,cutoff,concat(lpad(cast(pos AS varchar),2,'0'),'. ',saving_province) rank_name,pct
    FROM ranked WHERE pos<=5 OR pos>total-5"""
    )


def progress():
    labels = (
        "g.geography_name progress_place,s.sector_name progress_field,m.method_name progress_form"
    )
    joins = """JOIN {ns}.dim_geography g ON g.geography_key=f.reporting_geography_key
      JOIN {ns}.dim_sector s ON s.sector_key=f.sector_key
      JOIN {ns}.dim_procurement_method m ON m.method_key=f.method_key"""
    counts = "n,o,c,w,b,d,dn,samples,planning,bidding,opening,evaluation"
    return f"""
    {{% if metrics %}}
    WITH notices AS (
      SELECT *,date_trunc('month',first_publication_date) period,
        cast(actual_open_at AT TIME ZONE 'Asia/Ho_Chi_Minh' AS date) opened_date
      FROM {{ns}}.fact_tender_notice WHERE first_publication_date {WINDOW}
    ), sample AS (
      -- Chỉ đo từng giai đoạn trên thông báo có đủ mốc và đúng thứ tự thời gian.
      SELECT *,coalesce(opened_complete AND plan_publication_date<=first_publication_date
        AND first_published_at<=close_at AND close_at<=actual_open_at
        AND opened_date<=award_publication_date,false) ok FROM notices
    ), f AS (
      SELECT reporting_geography_key,sector_key,method_key,period,count(*) n,
        count_if(verified_open) o,count_if(opened_complete) c,count_if(opened_successful) w,
        count(backlog_type) b,coalesce(sum(duration_days),0) d,count(duration_days) dn,count_if(ok) samples,
        coalesce(sum(date_diff('day',plan_publication_date,first_publication_date)) FILTER(WHERE ok),0) planning,
        coalesce(sum(date_diff('second',first_published_at,close_at)) FILTER(WHERE ok),0) bidding,
        coalesce(sum(date_diff('second',close_at,actual_open_at)) FILTER(WHERE ok),0) opening,
        coalesce(sum(date_diff('day',opened_date,award_publication_date)) FILTER(WHERE ok),0) evaluation
      FROM sample GROUP BY 1,2,3,4
    ), local AS (
      SELECT {labels},period,{counts} FROM f {joins}
    ), facts AS (
      {{% if filter_values('progress_place') %}}
      SELECT * FROM local UNION ALL
      {{% endif %}}
      SELECT '{COUNTRY}' progress_place,progress_field,progress_form,period,{",".join(f"sum({k}) {k}" for k in counts.split(","))}
      FROM local GROUP BY 2,3,4
    ), calendar AS (
      SELECT period,{KEYS},begin_month,
        CASE WHEN date_diff('month',period,DATE '{YTD}')<3 THEN '01 · 0–2 tháng'
             WHEN date_diff('month',period,DATE '{YTD}')<6 THEN '02 · 3–5 tháng'
             WHEN date_diff('month',period,DATE '{YTD}')<12 THEN '03 · 6–11 tháng'
             ELSE '04 · 12+ tháng' END age_band
      FROM ({MONTHS}) x{SPANS}
    )
    SELECT progress_place,progress_field,progress_form,thang,cutoff,begin_month,age_band,
           n,w,b,d,dn,samples,category,qty,stage,stage_days,step
    FROM facts JOIN calendar USING(period)
    CROSS JOIN UNNEST(
      ARRAY['01 · Công bố','02 · Mở thầu','03 · Đủ kết quả','04 · Thành công'],ARRAY[n,o,c,w],
      ARRAY{list(STAGES.values())},ARRAY[planning,bidding/86400E0,opening/86400E0,evaluation]
    ) WITH ORDINALITY AS u(category,qty,stage,stage_days,step)
    {{% else %}}
    SELECT DISTINCT {labels} FROM {{ns}}.fact_tender_notice f {joins}
    WHERE first_publication_date {WINDOW}
    {{% endif %}}"""


def macro():
    # Vốn đầu tư là số cả năm, nên chỉ đặt cạnh những năm đấu thầu trọn vẹn.
    return f"""SELECT *,cast(observation_year AS varchar) AS full_year
    FROM {{ns}}.mart_national_yearly
    WHERE observation_year>={FULL_YEAR} AND observation_year<year(as_of)"""


def group_points():
    return f"""SELECT province,{CLUSTER_NAME} AS nhom,{CLUSTER_NAME} AS ten_nhom,pc1,pc2,
      grdp_per_capita_estimate,awarded_packages FROM {{ns}}.mart_province_cluster"""


def group_compare():
    rows = []
    for i, (name, unit, col, digits) in enumerate(FIELDS):
        label, detail = ranked(name, len(FIELDS) - i), ranked(f"{name} ({unit})", i + 1)
        rows.append((f"'{label}'", f"'{detail}'", str(digits), CLUSTER_COLUMNS.get(col, col)))

    arrays = ",".join(f"ARRAY[{','.join(part)}]" for part in zip(*rows, strict=True))

    def text(value):
        shown = f"IF(digits=0,format('%,.0f',{value}),format('%,.1f',{value}))"
        return f"translate({shown},',.','.,')"

    return f"""WITH long AS (
      SELECT province,cluster_no,chi_tieu,don_vi,digits,value
      FROM {{ns}}.mart_province_cluster CROSS JOIN UNNEST({arrays}) u(chi_tieu,don_vi,digits,value)
    ), averages AS (
      SELECT *,avg(value) OVER (PARTITION BY chi_tieu) nation,
        avg(value) OVER (PARTITION BY chi_tieu,cluster_no) members FROM long
    )
    SELECT * FROM (
      SELECT province tinh_so_sanh,chi_tieu,don_vi,{text("value")} so_tinh,{text("members")} so_nhom,
        {text("nation")} so_nuoc,value/nation tinh,members/nation cum
      FROM averages
    ) d
    {{% if (columns or []) != ['tinh_so_sanh'] %}}WHERE true
    {{% if 'tinh_so_sanh' not in ((filter or []) | map(attribute='col') | list) %}}AND tinh_so_sanh = 'Hồ Chí Minh'{{% endif %}}
    {{% endif %}}"""


def queries(namespace):
    """Khóa là tên dataset hiện có trên Dashboard 27 (phần trước dấu __)."""
    result = {
        "market_geography": market(),
        v.YEAR: bidder_years(),
        v.RETENTION: bidder_cohort(),
        v.LIFE: bidder_split(
            ["Mới quan sát", "Liên tiếp", "Tái hoạt động"],
            "first_seen,returning_bidders,reactivated",
        ),
        v.FREQUENCY: bidder_split(
            ["1 lượt", "2–5 lượt", "6–10 lượt", "11+ lượt"],
            "once_n,two_five_n,six_ten_n,frequent_n",
        ),
        v.MIX: competition_mix(),
        "competition_months": competition_months(),
        "competition_extremes": competition_extremes(),
        "savings_months": savings_months(),
        "savings_extremes": savings_extremes(),
        "progress_months": progress(),
        "history_macro": macro(),
        "groups6_points": group_points(),
        "groups6_compare": group_compare(),
        "periods": periods(),
    }
    return {k: sql.replace("{ns}", namespace) for k, sql in result.items()}
