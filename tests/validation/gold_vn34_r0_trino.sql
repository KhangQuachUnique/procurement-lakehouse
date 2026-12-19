-- package_location: coverage of observed location codes, not package or notice counts.
SELECT CASE WHEN source_date < DATE '2025-07-01' THEN 'H1'
            WHEN source_date < DATE '2026-01-01' THEN 'H2'
            ELSE '2026' END AS period_group,
       province_code, province_name, count(*) AS location_rows,
       min(source_date) AS first_seen, max(source_date) AS last_seen
FROM lake.silver_spark.package_location FOR VERSION AS OF 2254692868309985497
WHERE source_date >= DATE '2025-01-01'
GROUP BY 1,2,3 ORDER BY 4 DESC;

-- notice_location: coverage of observed location codes, not package or notice counts.
SELECT CASE WHEN source_date < DATE '2025-07-01' THEN 'H1'
            WHEN source_date < DATE '2026-01-01' THEN 'H2'
            ELSE '2026' END AS period_group,
       province_code, province_name, count(*) AS location_rows,
       min(source_date) AS first_seen, max(source_date) AS last_seen
FROM lake.silver_spark.notice_location FOR VERSION AS OF 3604608815077802967
WHERE source_date >= DATE '2025-01-01'
GROUP BY 1,2,3 ORDER BY 4 DESC;
