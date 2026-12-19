-- Independent F03 check on the frozen R0 snapshots. Verify uniqueness before raw counts.
WITH history AS (
    SELECT source_family,
           CASE WHEN source_family='reoffer' THEN reoffer_no ELSE notify_no END AS business_no,
           count(*) AS revisions
    FROM lake.silver_spark.notice_revision FOR VERSION AS OF 7659926017216566459
    WHERE public_date <= DATE '2026-10-31'
    GROUP BY 1,2
)
SELECT source_family, count(*), count_if(revisions>1)
FROM history GROUP BY 1;

SELECT source_family, notification_type, count(*) AS notices,
       count_if(original_published_at>published_at) AS time_conflicts,
       count_if(date(at_timezone(original_published_at,'Asia/Ho_Chi_Minh'))>public_date) AS date_conflicts,
       count_if(try_cast(notify_version AS integer)>0) AS amended
FROM lake.silver_spark.notice_revision FOR VERSION AS OF 7659926017216566459
WHERE public_date <= DATE '2026-10-31'
  AND date(at_timezone(original_published_at,'Asia/Ho_Chi_Minh'))
      BETWEEN DATE '2026-05-01' AND DATE '2026-10-31'
GROUP BY 1,2;

-- Candidate linkage diagnostic only. Do not use this fallback for attribution.
WITH selected AS (
    SELECT notify_no, package_id, package_no, plan_no
    FROM lake.silver_spark.notice_revision FOR VERSION AS OF 7659926017216566459
    WHERE notification_type='TBMT' AND public_date <= DATE '2026-10-31'
      AND date(at_timezone(original_published_at,'Asia/Ho_Chi_Minh'))
          BETWEEN DATE '2026-05-01' AND DATE '2026-10-31'
), packages AS (
    SELECT source_id, package_no, plan_no, public_date, entity_id
    FROM lake.silver_spark.package_revision FOR VERSION AS OF 9197855423406081496
), missing AS (
    SELECT n.* FROM packages p RIGHT JOIN selected n ON p.source_id=n.package_id
    WHERE p.source_id IS NULL
), candidates AS (
    SELECT n.notify_no, count(DISTINCT p.entity_id) AS matches,
           count_if(p.plan_no=n.plan_no) AS shared_plan
    FROM packages p RIGHT JOIN missing n
        ON p.package_no=n.package_no AND p.public_date<=DATE '2026-10-31'
    GROUP BY 1
)
SELECT count(*), count_if(matches=1 AND shared_plan>0), count_if(matches=0), count_if(matches>1)
FROM candidates;
