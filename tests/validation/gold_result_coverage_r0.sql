-- Package flag and code consistency
WITH results AS (
 SELECT r.notify_no,r.bid_id,r.package_no,r.plan_no,r.status_raw,r.public_date,r.notify_version,
        coalesce(n.notification_type,'NO_NOTICE') AS kind
 FROM lake.silver_spark.result_revision FOR VERSION AS OF 4577728139447988446 r
 LEFT JOIN lake.silver_spark.notice_revision FOR VERSION AS OF 7659926017216566459 n ON r.notify_no=n.notify_no
 WHERE r.public_date BETWEEN DATE '2026-05-01' AND DATE '2026-10-31'
), linked AS (
 SELECT r.*,p.source_id,p.bid_form,p.is_internet,p.process_apply,p.public_date AS package_date,
        p.package_no AS linked_no,p.plan_no AS linked_plan
 FROM lake.silver_spark.package_revision FOR VERSION AS OF 9197855423406081496 p RIGHT JOIN results r ON p.source_id=r.bid_id AND p.public_date<=date'2026-10-31'
)
SELECT kind,is_internet,count(*) n,count_if(package_no=linked_no),count_if(plan_no=linked_plan),
 count_if(package_date>public_date),count_if(source_id is null)
FROM linked GROUP BY 1,2 ORDER BY 3 DESC;

-- Opening coverage
WITH results AS (
 SELECT r.notify_no,r.bid_id,r.package_no,r.plan_no,r.status_raw,r.public_date,r.notify_version,
        coalesce(n.notification_type,'NO_NOTICE') AS kind
 FROM lake.silver_spark.result_revision FOR VERSION AS OF 4577728139447988446 r
 LEFT JOIN lake.silver_spark.notice_revision FOR VERSION AS OF 7659926017216566459 n ON r.notify_no=n.notify_no
 WHERE r.public_date BETWEEN DATE '2026-05-01' AND DATE '2026-10-31'
)
SELECT r.kind,count(distinct r.notify_no) AS with_opening
FROM lake.silver_spark.opening_revision FOR VERSION AS OF 4620510003619304024 o INNER JOIN results r ON o.notify_no=r.notify_no
GROUP BY 1;

-- Alternative notice link by package ID
WITH results AS (
 SELECT r.notify_no,r.bid_id,r.package_no,r.plan_no,r.status_raw,r.public_date,r.notify_version,
        coalesce(n.notification_type,'NO_NOTICE') AS kind
 FROM lake.silver_spark.result_revision FOR VERSION AS OF 4577728139447988446 r
 LEFT JOIN lake.silver_spark.notice_revision FOR VERSION AS OF 7659926017216566459 n ON r.notify_no=n.notify_no
 WHERE r.public_date BETWEEN DATE '2026-05-01' AND DATE '2026-10-31'
)
SELECT count(distinct r.notify_no),count(distinct if(n.notification_type='TBMT',r.notify_no,null))
FROM results r INNER JOIN lake.silver_spark.notice_revision FOR VERSION AS OF 7659926017216566459 n ON n.package_id=r.bid_id
WHERE kind='NO_NOTICE';

-- Code candidates across full snapshot, diagnostic only
WITH results AS (
 SELECT r.notify_no,r.bid_id,r.package_no,r.plan_no,r.status_raw,r.public_date,r.notify_version,
        coalesce(n.notification_type,'NO_NOTICE') AS kind
 FROM lake.silver_spark.result_revision FOR VERSION AS OF 4577728139447988446 r
 LEFT JOIN lake.silver_spark.notice_revision FOR VERSION AS OF 7659926017216566459 n ON r.notify_no=n.notify_no
 WHERE r.public_date BETWEEN DATE '2026-05-01' AND DATE '2026-10-31'
), linked AS (
 SELECT r.*,p.source_id,p.bid_form,p.is_internet,p.process_apply,p.public_date AS package_date,
        p.package_no AS linked_no,p.plan_no AS linked_plan
 FROM lake.silver_spark.package_revision FOR VERSION AS OF 9197855423406081496 p RIGHT JOIN results r ON p.source_id=r.bid_id AND p.public_date<=date'2026-10-31'
), candidates AS (
 SELECT l.notify_no,count(p.source_id) AS matches,count_if(p.is_internet) AS online,
 count_if(not p.is_internet) AS offline,count_if(p.source_id=l.bid_id) AS same_id
 FROM lake.silver_spark.package_revision FOR VERSION AS OF 9197855423406081496 p RIGHT JOIN linked l ON l.package_no=p.package_no AND l.plan_no=p.plan_no
 WHERE l.kind='NO_NOTICE' AND l.source_id IS NULL GROUP BY 1
)
SELECT substr(notify_no,1,2),matches,count(*),sum(online),sum(offline),sum(same_id)
FROM candidates GROUP BY 1,2 ORDER BY 3 DESC LIMIT 20;

-- Monthly coverage
WITH results AS (
 SELECT r.notify_no,r.bid_id,r.package_no,r.plan_no,r.status_raw,r.public_date,r.notify_version,
        coalesce(n.notification_type,'NO_NOTICE') AS kind
 FROM lake.silver_spark.result_revision FOR VERSION AS OF 4577728139447988446 r
 LEFT JOIN lake.silver_spark.notice_revision FOR VERSION AS OF 7659926017216566459 n ON r.notify_no=n.notify_no
 WHERE r.public_date BETWEEN DATE '2026-05-01' AND DATE '2026-10-31'
), linked AS (
 SELECT r.*,p.source_id,p.bid_form,p.is_internet,p.process_apply,p.public_date AS package_date,
        p.package_no AS linked_no,p.plan_no AS linked_plan
 FROM lake.silver_spark.package_revision FOR VERSION AS OF 9197855423406081496 p RIGHT JOIN results r ON p.source_id=r.bid_id AND p.public_date<=date'2026-10-31'
)
SELECT month(public_date),count(*),count_if(is_internet=false),count_if(is_internet=true),count_if(source_id is null),count_if(package_no is null),count_if(plan_no is null)
FROM linked WHERE kind='NO_NOTICE' GROUP BY 1 ORDER BY 1;

-- Silver keys for in-memory Bronze reconciliation
WITH results AS (
 SELECT r.result_id,r.result_version,r.notify_no,r.bid_id,r.package_no,r.plan_no,r.status_raw,r.public_date,r.notify_version,
        coalesce(n.notification_type,'NO_NOTICE') AS kind
 FROM lake.silver_spark.result_revision FOR VERSION AS OF 4577728139447988446 r
 LEFT JOIN lake.silver_spark.notice_revision FOR VERSION AS OF 7659926017216566459 n ON r.notify_no=n.notify_no
 WHERE r.public_date BETWEEN DATE '2026-05-01' AND DATE '2026-10-31'
), linked AS (
 SELECT r.*,p.source_id,p.bid_form,p.is_internet,p.process_apply,p.public_date AS package_date,
        p.package_no AS linked_no,p.plan_no AS linked_plan
 FROM lake.silver_spark.package_revision FOR VERSION AS OF 9197855423406081496 p RIGHT JOIN results r ON p.source_id=r.bid_id AND p.public_date<=date'2026-10-31'
) SELECT result_id,result_version,notify_no,kind,is_internet,bid_form FROM linked;
