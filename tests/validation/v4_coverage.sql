-- psql, read-only. Compare current Bronze to the operational Silver receipts.
WITH calendar AS (
 SELECT d::date AS source_date, r.resource
 FROM generate_series(date '2026-01-01',date '2026-10-31',interval '1 day') d
 CROSS JOIN unnest(ARRAY['khlcnt','notify_contractor','contractor_result','bid_opening','project','contract_performance']) r(resource)
)
SELECT k.resource, count(c.id) AS days, count(*) filter(where c.record_count=0) AS empty,
       sum(c.record_count) AS records,
       count(*) filter(where r.status='PUBLISHED' AND r.input_commit_id=c.id::text) AS matched,
       count(*) filter(where r.status='SKIPPED_EMPTY' AND c.record_count=0 AND r.input_commit_id=c.id::text) AS skipped,
       count(*) filter(where c.record_count>0 AND (r.status IS DISTINCT FROM 'PUBLISHED' OR r.input_commit_id IS DISTINCT FROM c.id::text)) AS stale_nonempty
FROM calendar k
LEFT JOIN bronze_meta.partitions p ON p.resource=k.resource AND p.source_date=k.source_date AND p.source='muasamcong'
LEFT JOIN bronze_meta.commits c ON c.id=p.current_commit_id
LEFT JOIN silver_spark_meta.receipts r ON r.namespace='silver_spark' AND r.source_date=k.source_date
 AND r.resource=CASE WHEN k.resource='notify_contractor' THEN 'notice' ELSE k.resource END
GROUP BY 1 ORDER BY 1;
