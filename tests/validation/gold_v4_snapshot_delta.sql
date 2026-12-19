-- Read-only. Compare retained history by source date, including collections outside Dashboard coverage.
WITH totals AS (
SELECT source_date, count(*) old_rows, 0 withdrawn_rows, 0 refreshed_rows
FROM lake.silver_spark.award_lot FOR VERSION AS OF 3245201549054950864 GROUP BY 1
UNION ALL
SELECT source_date, 0, count(*), 0
FROM lake.silver_spark.award_lot FOR VERSION AS OF 4411272957855446284 GROUP BY 1
UNION ALL
SELECT source_date, 0, 0, count(*)
FROM lake.silver_spark.award_lot FOR VERSION AS OF 2825435893768884539 GROUP BY 1
)
SELECT source_date, sum(old_rows),sum(withdrawn_rows),sum(refreshed_rows)
FROM totals GROUP BY 1
HAVING sum(old_rows)<>sum(withdrawn_rows) OR sum(old_rows)<>sum(refreshed_rows) ORDER BY 1
