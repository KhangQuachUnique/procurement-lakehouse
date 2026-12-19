CREATE VIEW gold.shadow_star_v1.dim_date AS
SELECT d AS date_key, year(d) AS calendar_year, quarter(d) AS calendar_quarter,
       month(d) AS calendar_month, date_trunc('month', d) AS month_start,
       d >= DATE '2023-01-01' AS in_reporting_window
FROM UNNEST(sequence(DATE '2022-01-01', DATE '2026-10-31')) AS t(d);

CREATE VIEW gold.shadow_star_v1.dim_sector AS
WITH codes AS (
    SELECT coalesce(nullif(trim(bid_field), ''), 'UNKNOWN') AS bid_field FROM gold.shadow_star_v1.fact_award
    UNION SELECT coalesce(nullif(trim(bid_field), ''), 'UNKNOWN') AS bid_field FROM gold.shadow_star_v1.fact_tender_notice
)
SELECT bid_field AS sector_key,
       CASE bid_field
           WHEN 'HH' THEN 'Hàng hóa'
           WHEN 'XL' THEN 'Xây lắp'
           WHEN 'TV' THEN 'Tư vấn'
           WHEN 'PTV' THEN 'Phi tư vấn'
           WHEN 'HON_HOP' THEN 'Hỗn hợp'
           WHEN 'UNKNOWN' THEN 'Chưa xác định'
           ELSE bid_field
       END AS sector_name
FROM codes;

CREATE VIEW gold.shadow_star_v1.dim_procurement_method AS
WITH codes AS (
    SELECT coalesce(nullif(trim(bid_form), ''), 'UNKNOWN') AS bid_form FROM gold.shadow_star_v1.fact_award
    UNION SELECT coalesce(nullif(trim(bid_form), ''), 'UNKNOWN') AS bid_form FROM gold.shadow_star_v1.fact_tender_notice
)
SELECT bid_form AS method_key,
       CASE bid_form
           WHEN 'DTRR' THEN 'Đấu thầu rộng rãi'
           WHEN 'DTR' THEN 'Đấu thầu rộng rãi'
           WHEN 'CHCT' THEN 'Chào hàng cạnh tranh'
           WHEN 'CHCTRG' THEN 'Chào hàng cạnh tranh rút gọn'
           WHEN 'CDT' THEN 'Chỉ định thầu'
           WHEN 'CDTRG' THEN 'Chỉ định thầu rút gọn'
           WHEN 'CGTTRG' THEN 'Chào giá trực tuyến rút gọn'
           WHEN 'CGTT' THEN 'Chào giá trực tuyến'
           WHEN 'MSONL' THEN 'Mua sắm trực tuyến'
           WHEN 'DTHC' THEN 'Đấu thầu hạn chế'
           WHEN 'TT' THEN 'Tự thực hiện'
           WHEN 'TTH' THEN 'Tự thực hiện'
           WHEN 'LCNT_DB' THEN 'Lựa chọn nhà thầu trong trường hợp đặc biệt'
           WHEN 'DPTT' THEN 'Đàm phán trực tiếp'
           WHEN 'MSTT' THEN 'Mua sắm trực tiếp'
           WHEN 'UNKNOWN' THEN 'Chưa xác định'
           ELSE bid_form
       END AS method_name
FROM codes;

CREATE VIEW gold.shadow_star_v1.vw_bidder_cohort AS
WITH active AS (
    SELECT DISTINCT release_id, as_of, bidder_key, year(activity_month) AS observation_year
    FROM gold.shadow_star_v1.fact_bidder_activity
), grouped AS (
    SELECT *, min(observation_year) OVER (PARTITION BY release_id, as_of, bidder_key) AS first_year
    FROM active
), counts AS (
    SELECT release_id, as_of, first_year, observation_year, count(*) AS active_in_cohort
    FROM grouped GROUP BY 1,2,3,4
)
SELECT c.release_id, c.as_of, c.first_year, y AS observation_year,
       c.active_in_cohort AS cohort_size, coalesce(a.active_in_cohort, 0) AS active_in_cohort
FROM counts c CROSS JOIN UNNEST(sequence(c.first_year, year(c.as_of))) AS years(y)
LEFT JOIN counts a ON c.release_id=a.release_id AND c.as_of=a.as_of
    AND c.first_year=a.first_year AND a.observation_year=y
WHERE c.first_year=c.observation_year;
