-- R0 diagnostic only. Count result revisions, not lots or eligible award money.
WITH p AS (
 SELECT source_id, min(package_no) package_no, min(plan_no) plan_no, min(public_date) published
 FROM lake.silver_spark.package_revision FOR VERSION AS OF 9197855423406081496
 WHERE public_date<=date'2025-12-31' GROUP BY source_id HAVING count(*)=1
), n AS (
 SELECT notify_no, min(revision_id) rev, min(package_no) package_no, min(plan_no) plan_no,
        min(public_date) published, min(notify_version) ver
 FROM lake.silver_spark.notice_revision FOR VERSION AS OF 7659926017216566459
 WHERE source_family<>'reoffer' AND public_date<=date'2025-12-31' AND trim(notify_no)<>''
 GROUP BY notify_no HAVING count(*)=1
), loc AS (
 SELECT revision_id, min(province_code) code
 FROM lake.silver_spark.notice_location FOR VERSION AS OF 3604608815077802967
 GROUP BY revision_id HAVING count(province_code)=count(*) AND min(province_code)=max(province_code)
)
SELECT year(r.public_date), count(*) unlinked, count(n.rev) unique_notice,
 count_if(loc.code NOT IN ('824','825','999','UNKNOWN','') AND n.package_no=r.package_no
 AND n.plan_no=r.plan_no AND n.ver=r.notify_version) candidates
FROM lake.silver_spark.result_revision FOR VERSION AS OF 4577728139447988446 r
LEFT JOIN p ON r.bid_id=p.source_id AND p.published<=r.public_date
 AND (p.package_no IS NULL OR r.package_no IS NULL OR p.package_no=r.package_no)
 AND (p.plan_no IS NULL OR r.plan_no IS NULL OR p.plan_no=r.plan_no)
LEFT JOIN n ON n.notify_no=r.notify_no AND n.published<=r.public_date
LEFT JOIN loc ON loc.revision_id=n.rev
WHERE r.public_date BETWEEN date'2023-01-01' AND date'2025-12-31'
 AND r.status_raw='IS_PUBLISH' AND p.source_id IS NULL
GROUP BY 1 ORDER BY 1
