WITH cohort AS (select * from lake.silver_spark.notice_revision FOR VERSION AS OF 7659926017216566459 where notification_type='TBMT' and public_date<=date'2026-10-31' and date(at_timezone(original_published_at,'Asia/Ho_Chi_Minh')) between date'2026-05-01' and date'2026-10-31')
SELECT count(*) AS published_in_window,
       count_if(n.notify_no IS NOT NULL) AS in_notice_cohort,
       count_if(n.notify_no IS NULL) AS outside_cohort
FROM lake.silver_spark.result_revision FOR VERSION AS OF 4577728139447988446 r LEFT JOIN cohort n ON r.notify_no=n.notify_no AND r.bid_id=n.package_id
WHERE r.public_date BETWEEN DATE '2026-05-01' AND DATE '2026-10-31';

WITH cohort AS (select * from lake.silver_spark.notice_revision FOR VERSION AS OF 7659926017216566459 where notification_type='TBMT' and public_date<=date'2026-10-31' and date(at_timezone(original_published_at,'Asia/Ho_Chi_Minh')) between date'2026-05-01' and date'2026-10-31')
SELECT count(*) AS joined_openings,
       count_if(date(at_timezone(o.actual_open_date,'Asia/Ho_Chi_Minh'))<=date'2026-10-31') AS opened_by_cutoff,
       count_if(date(at_timezone(o.actual_open_date,'Asia/Ho_Chi_Minh'))>date'2026-10-31') AS later_openings
FROM lake.silver_spark.opening_revision FOR VERSION AS OF 4620510003619304024 o JOIN cohort n ON o.notify_no=n.notify_no AND o.package_id=n.package_id;

WITH cohort AS (select * from lake.silver_spark.notice_revision FOR VERSION AS OF 7659926017216566459 where notification_type='TBMT' and public_date<=date'2026-10-31' and date(at_timezone(original_published_at,'Asia/Ho_Chi_Minh')) between date'2026-05-01' and date'2026-10-31')
SELECT n.is_multi_lot,count(DISTINCT r.revision_id) AS result_count,count(*) AS award_items,
       count_if(a.winning_price>2*n.bid_price AND n.bid_price>0 AND n.currency='VND' AND a.currency='VND') AS high_price,
       count_if(a.status is null) AS null_status
FROM lake.silver_spark.result_revision FOR VERSION AS OF 4577728139447988446 r JOIN cohort n ON r.notify_no=n.notify_no AND r.bid_id=n.package_id
LEFT JOIN lake.silver_spark.award_lot FOR VERSION AS OF 6589089784434973786 a ON r.revision_id=a.revision_id
WHERE r.public_date<=date'2026-10-31'
GROUP BY 1;

WITH r AS (
SELECT notify_no,bid_id,package_no,plan_no FROM lake.silver_spark.result_revision FOR VERSION AS OF 4577728139447988446 WHERE public_date BETWEEN DATE '2026-05-01' AND DATE '2026-10-31')
SELECT coalesce(n.notification_type,'NO_NOTICE') AS kind,count(*),
count_if(n.package_id=r.bid_id) AS matched_id,
count_if(date(at_timezone(n.original_published_at,'Asia/Ho_Chi_Minh'))<date'2026-05-01') AS previous_period,
count_if(n.public_date>date'2026-10-31') AS future_notice,
count_if(r.notify_no=r.package_no) AS uses_package_number
FROM lake.silver_spark.notice_revision FOR VERSION AS OF 7659926017216566459 n RIGHT JOIN r ON r.notify_no=n.notify_no GROUP BY 1;

WITH cohort AS (select * from lake.silver_spark.notice_revision FOR VERSION AS OF 7659926017216566459 where notification_type='TBMT' and public_date<=date'2026-10-31' and date(at_timezone(original_published_at,'Asia/Ho_Chi_Minh')) between date'2026-05-01' and date'2026-10-31'), eligible AS (
SELECT n.package_id, n.bid_price AS baseline, a.winning_price AS awarded
FROM lake.silver_spark.result_revision FOR VERSION AS OF 4577728139447988446 r
JOIN cohort n ON r.notify_no=n.notify_no AND r.bid_id=n.package_id
JOIN lake.silver_spark.award_lot FOR VERSION AS OF 6589089784434973786 a ON r.revision_id=a.revision_id
WHERE NOT n.is_multi_lot AND r.status_raw='IS_PUBLISH'
  AND r.public_date<=date'2026-10-31' AND n.public_date<r.public_date
  AND (r.decision_date IS NULL OR n.public_date<r.decision_date)
  AND n.currency='VND' AND a.currency='VND'
  AND n.bid_price>0 AND a.winning_price>0 AND a.winning_price<=2*n.bid_price
  AND a.winning_price<=50000000000000 AND (a.status='1' OR a.status IS NULL)
  AND (n.cancelled_at IS NULL OR date(at_timezone(n.cancelled_at,'Asia/Ho_Chi_Minh'))>date'2026-10-31')
  AND (n.cancel_decision_date IS NULL OR n.cancel_decision_date>date'2026-10-31')
  AND n.cancel_reason is null
)
SELECT count(*),sum(baseline),sum(awarded),sum(baseline-awarded),count_if(awarded>baseline)
FROM eligible e WHERE e.package_id IN (
SELECT source_id FROM lake.silver_spark.package_revision FOR VERSION AS OF 9197855423406081496 WHERE public_date<=date'2026-10-31'
);

WITH cohort AS (select * from lake.silver_spark.notice_revision FOR VERSION AS OF 7659926017216566459 where notification_type='TBMT' and public_date<=date'2026-10-31' and date(at_timezone(original_published_at,'Asia/Ho_Chi_Minh')) between date'2026-05-01' and date'2026-10-31'), openings AS (
 SELECT o.revision_id,o.package_id,o.total_bidders,o.collection_status,o.financial_open_date
 FROM lake.silver_spark.opening_revision FOR VERSION AS OF 4620510003619304024 o INNER JOIN cohort n
 ON o.notify_no=n.notify_no AND o.package_id=n.package_id
 WHERE date(at_timezone(o.actual_open_date,'Asia/Ho_Chi_Minh'))<=date'2026-10-31'
), participants AS (
 SELECT o.revision_id,o.total_bidders,o.collection_status,o.financial_open_date,
 count(distinct CASE WHEN s.venture_code is not null THEN concat('JV:',s.venture_code)
 WHEN s.venture_name is null THEN concat('ORG:',s.contractor_code) END) observed
 FROM lake.silver_spark.opening_submission FOR VERSION AS OF 7309031126162642440 s RIGHT JOIN openings o ON s.revision_id=o.revision_id
 AND (s.phase IN ('technical','single') OR (s.phase='financial' AND
 date(at_timezone(o.financial_open_date,'Asia/Ho_Chi_Minh'))<=date'2026-10-31'))
 GROUP BY 1,2,3,4
)
SELECT count(*),count_if(collection_status='complete' AND total_bidders=observed AND
 (financial_open_date IS NULL OR date(at_timezone(financial_open_date,'Asia/Ho_Chi_Minh'))<=date'2026-10-31')),
 count_if(collection_status='complete' AND total_bidders<>observed),
 count_if(observed=0),count_if(total_bidders=0)
FROM participants;

WITH r AS (
 SELECT notify_no,bid_id FROM lake.silver_spark.result_revision FOR VERSION AS OF 4577728139447988446
 WHERE public_date BETWEEN DATE '2026-05-01' AND DATE '2026-10-31'
), unlinked AS (
 SELECT r.* FROM lake.silver_spark.notice_revision FOR VERSION AS OF 7659926017216566459 n RIGHT JOIN r ON r.notify_no=n.notify_no
 WHERE n.notify_no IS NULL
), package_matches AS (
 SELECT u.notify_no,count(distinct p.entity_id) AS candidates
 FROM lake.silver_spark.package_revision FOR VERSION AS OF 9197855423406081496 p RIGHT JOIN unlinked u ON u.bid_id=p.source_id
 AND p.public_date<=date'2026-10-31' GROUP BY u.notify_no
)
SELECT count(*),count_if(candidates=1),count_if(candidates=0),count_if(candidates>1)
FROM package_matches;
