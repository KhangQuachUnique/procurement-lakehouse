-- R0 only. Prior lot checks found no missing or duplicate scope IDs.
WITH conflicts AS (
 SELECT notify_no FROM lake.silver_spark.result_revision FOR VERSION AS OF 4577728139447988446
 WHERE public_date<=date'2024-12-31' AND notify_no IS NOT NULL
 GROUP BY 1 HAVING min(result_id)<>max(result_id)
)
SELECT year(r.public_date),count(*),sum(l.winning_price)
FROM lake.silver_spark.award_lot FOR VERSION AS OF 6589089784434973786 l
JOIN lake.silver_spark.result_revision FOR VERSION AS OF 4577728139447988446 r ON l.revision_id=r.revision_id
LEFT JOIN conflicts c ON r.notify_no=c.notify_no
WHERE r.public_date BETWEEN date'2023-01-01' AND date'2024-12-31' AND c.notify_no IS NULL
AND r.status_raw='IS_PUBLISH' AND (l.status IS NULL OR l.status='1')
AND l.currency='VND' AND l.winning_price>0 AND l.winning_price<=50000000000000
AND (l.lot_price IS NULL OR l.lot_price<=0 OR l.winning_price<=2*l.lot_price)
GROUP BY 1 ORDER BY 1;
