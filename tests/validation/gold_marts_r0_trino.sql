-- Independent DM04 event totals for R0. First publication may precede the window.
WITH openings AS (
 SELECT o.revision_id,o.notify_no,o.package_id,n.is_multi_lot,
        date(at_timezone(o.actual_open_date,'Asia/Ho_Chi_Minh')) opened,
        date(at_timezone(o.financial_open_date,'Asia/Ho_Chi_Minh')) financial,
        date(at_timezone(n.original_published_at,'Asia/Ho_Chi_Minh')) published
 FROM lake.silver_spark.notice_revision FOR VERSION AS OF 7659926017216566459 n
 JOIN lake.silver_spark.opening_revision FOR VERSION AS OF 4620510003619304024 o
 ON n.notify_no=o.notify_no AND n.package_id=o.package_id
 AND try_cast(n.notify_version AS bigint)=try_cast(o.notify_version AS bigint)
 WHERE n.notification_type='TBMT' AND n.public_date<=date'2026-10-31' AND o.public_date<=date'2026-10-31'
 AND date(at_timezone(o.actual_open_date,'Asia/Ho_Chi_Minh')) BETWEEN date'2026-05-01' AND date'2026-10-31'
), events AS (
 SELECT DISTINCT o.package_id,o.notify_no,o.opened,o.published,
        CASE WHEN nullif(trim(s.venture_code),'') IS NOT NULL THEN concat('JV:',trim(s.venture_code))
             WHEN nullif(trim(s.venture_name),'') IS NULL THEN concat('ORG:',nullif(trim(s.contractor_code),'')) END bidder
 FROM lake.silver_spark.opening_lot_submission FOR VERSION AS OF 3240486328948323515 l
 RIGHT JOIN (lake.silver_spark.opening_submission FOR VERSION AS OF 7309031126162642440 s
 JOIN openings o ON s.revision_id=o.revision_id)
 ON s.revision_id=l.revision_id AND s.submission_id=l.submission_id AND s.phase=l.phase AND o.is_multi_lot
 WHERE (s.phase IN ('technical','single') OR (s.phase='financial' AND o.financial<=date'2026-10-31'))
 AND (NOT o.is_multi_lot OR nullif(trim(l.lot_no),'') IS NOT NULL) AND o.opened>=o.published
)
SELECT count(*),count(distinct bidder),count(distinct row(bidder,month(opened))),
       count_if(published<date'2026-05-01')
FROM lake.silver_spark.package_revision FOR VERSION AS OF 9197855423406081496 p
JOIN events e ON p.source_id=e.package_id
WHERE p.public_date<=date'2026-10-31' AND bidder IS NOT NULL;

-- V02 population, independent of notice availability and the reporting period.
SELECT count(*),count(distinct entity_id),min(public_date),max(public_date)
FROM lake.silver_spark.package_revision FOR VERSION AS OF 9197855423406081496
WHERE public_date<=date'2026-10-31' AND nullif(trim(entity_id),'') IS NOT NULL;

-- Check the evidence before allowing a notice status to imply accepting bids.
SELECT status_raw,count(*),
       count_if(cancelled_at is not null or cancel_decision_date is not null or cancel_reason is not null),
       count_if(notify_version='00'),
       count_if(date(at_timezone(bid_close_date,'Asia/Ho_Chi_Minh'))>date'2026-10-31'
               AND cancelled_at is null AND cancel_decision_date is null)
FROM lake.silver_spark.notice_revision FOR VERSION AS OF 7659926017216566459
WHERE public_date<=date'2026-10-31' AND notification_type='TBMT' GROUP BY 1;
