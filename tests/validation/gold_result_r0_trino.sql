WITH ranked AS (
 SELECT revision_id, result_id, notify_no, public_date,
 row_number() over(partition by result_id order by try_cast(coalesce(result_version,source_version) as bigint) desc nulls last,public_date desc,ingested_at desc nulls last,revision_id desc) rn
 FROM lake.silver_spark.result_revision FOR VERSION AS OF 4577728139447988446 WHERE public_date<=date'2026-10-31'
), current_results AS (
 SELECT *,count(*) over(partition by notify_no) candidates FROM ranked WHERE rn=1
)
SELECT count(*),max(candidates),count_if(candidates>1) FROM current_results WHERE public_date>=date'2026-05-01';

WITH per_result AS (
 SELECT r.revision_id,count(l.award_lot_id) n,count(distinct l.source_lot_id) ids,count(distinct l.lot_no) codes
 FROM lake.silver_spark.award_lot FOR VERSION AS OF 6589089784434973786 l RIGHT JOIN lake.silver_spark.result_revision FOR VERSION AS OF 4577728139447988446 r ON l.revision_id=r.revision_id
 WHERE r.public_date BETWEEN date'2026-05-01' AND date'2026-10-31' GROUP BY 1
)
SELECT count(*),sum(n),count_if(n<>ids OR n<>codes) FROM per_result;

SELECT min(source_date),max(source_date),count(distinct result_id),count_if((public_date<date'2026-08-01')<>(source_date<date'2026-08-01')) FROM lake.silver_spark.result_revision FOR VERSION AS OF 4577728139447988446 WHERE public_date between date'2026-05-01' and date'2026-10-31';

WITH winners AS (
 SELECT DISTINCT revision_id,award_lot_id FROM lake.silver_spark.award_contractor FOR VERSION AS OF 3393829771057955658 WHERE bid_result=1 AND source_date BETWEEN date'2026-05-01' AND date'2026-07-31'
), scopes AS (
 SELECT r.*,l.source_lot_id,l.lot_no,l.award_lot_id,
    CASE WHEN r.notify_no NOT IN (SELECT notify_no FROM lake.silver_spark.result_revision FOR VERSION AS OF 4577728139447988446 WHERE public_date<=date'2026-10-31' AND notify_no IS NOT NULL GROUP BY notify_no HAVING min(result_id)<>max(result_id)) AND r.status_raw='IS_PUBLISH' AND (l.status IS NULL OR l.status='1')
      AND w.award_lot_id IS NOT NULL THEN true ELSE false END won,
    CASE WHEN l.currency='VND' AND l.winning_price>0 AND l.winning_price<=50000000000000
        AND (l.lot_price IS NULL OR l.lot_price<=0 OR l.winning_price<=2*l.lot_price)
        THEN l.winning_price END AS amount
 FROM lake.silver_spark.result_revision FOR VERSION AS OF 4577728139447988446 r LEFT JOIN lake.silver_spark.award_lot FOR VERSION AS OF 6589089784434973786 l ON r.revision_id=l.revision_id AND l.source_date BETWEEN date'2026-05-01' AND date'2026-07-31'
 LEFT JOIN winners w ON w.revision_id=l.revision_id AND w.award_lot_id=l.award_lot_id
 WHERE public_date BETWEEN date'2026-05-01' AND date'2026-07-31'
)
SELECT month(public_date),count(*),count_if(won),count(amount) FILTER (WHERE won),
 sum(amount) FILTER (WHERE won) FROM scopes GROUP BY 1 ORDER BY 1;

WITH winners AS (
 SELECT DISTINCT revision_id,award_lot_id FROM lake.silver_spark.award_contractor FOR VERSION AS OF 3393829771057955658 WHERE bid_result=1 AND source_date BETWEEN date'2026-08-01' AND date'2026-10-31'
), scopes AS (
 SELECT r.*,l.source_lot_id,l.lot_no,l.award_lot_id,
    CASE WHEN r.notify_no NOT IN (SELECT notify_no FROM lake.silver_spark.result_revision FOR VERSION AS OF 4577728139447988446 WHERE public_date<=date'2026-10-31' AND notify_no IS NOT NULL GROUP BY notify_no HAVING min(result_id)<>max(result_id)) AND r.status_raw='IS_PUBLISH' AND (l.status IS NULL OR l.status='1')
      AND w.award_lot_id IS NOT NULL THEN true ELSE false END won,
    CASE WHEN l.currency='VND' AND l.winning_price>0 AND l.winning_price<=50000000000000
        AND (l.lot_price IS NULL OR l.lot_price<=0 OR l.winning_price<=2*l.lot_price)
        THEN l.winning_price END AS amount
 FROM lake.silver_spark.result_revision FOR VERSION AS OF 4577728139447988446 r LEFT JOIN lake.silver_spark.award_lot FOR VERSION AS OF 6589089784434973786 l ON r.revision_id=l.revision_id AND l.source_date BETWEEN date'2026-08-01' AND date'2026-10-31'
 LEFT JOIN winners w ON w.revision_id=l.revision_id AND w.award_lot_id=l.award_lot_id
 WHERE public_date BETWEEN date'2026-08-01' AND date'2026-10-31'
)
SELECT month(public_date),count(*),count_if(won),count(amount) FILTER (WHERE won),
 sum(amount) FILTER (WHERE won) FROM scopes GROUP BY 1 ORDER BY 1;
