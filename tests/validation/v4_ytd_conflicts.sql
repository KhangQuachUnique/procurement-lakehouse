-- R0 diagnostic only. Count previously unique notices that acquire another result_id in 2026.
WITH fresh AS (
    SELECT notify_no, min(result_id) AS lo, max(result_id) AS hi
    FROM lake.silver_spark.result_revision FOR VERSION AS OF 4577728139447988446
    WHERE public_date BETWEEN DATE '2026-01-01' AND DATE '2026-10-31' AND notify_no IS NOT NULL
    GROUP BY 1
), affected AS (
    SELECT r.notify_no
    FROM lake.silver_spark.result_revision FOR VERSION AS OF 4577728139447988446 r
    JOIN fresh f ON r.notify_no = f.notify_no
    WHERE r.public_date < DATE '2026-01-01'
    GROUP BY 1
    HAVING min(r.result_id)=max(r.result_id)
       AND (min(r.result_id)<>min(f.lo) OR max(r.result_id)<>max(f.hi))
)
, old_results AS (
SELECT r.revision_id, r.public_date
FROM lake.silver_spark.result_revision FOR VERSION AS OF 4577728139447988446 r
JOIN affected a ON a.notify_no = r.notify_no
WHERE r.public_date BETWEEN DATE '2023-01-01' AND DATE '2025-12-31'
AND r.status_raw='IS_PUBLISH'
)
SELECT year(r.public_date), count(*), sum(l.winning_price)
FROM lake.silver_spark.award_lot FOR VERSION AS OF 6589089784434973786 l
JOIN old_results r ON l.revision_id=r.revision_id
WHERE (l.status IS NULL OR l.status='1')
AND l.currency='VND' AND l.winning_price>0 AND l.winning_price<=50000000000000
AND (l.lot_price IS NULL OR l.lot_price<=0 OR l.winning_price<=2*l.lot_price)
GROUP BY 1 ORDER BY 1
