-- Independent reconciliation only for the frozen R0 slice.
-- Check unique entity IDs and all-positive VND prices before comparing the simple join.
SELECT count(*) AS plans, count(DISTINCT entity_id) AS plan_keys,
       count_if(public_date IS NULL) AS missing_dates, count_if(bid_pack IS NULL) AS missing_counts
FROM lake.silver_spark.plan_revision FOR VERSION AS OF 3675229737812987655
WHERE source_date BETWEEN DATE '2026-05-01' AND DATE '2026-10-31';

SELECT count(*) AS packages, count(DISTINCT entity_id) AS package_keys,
       count_if(public_date IS NULL) AS missing_dates, count_if(plan_id IS NULL) AS missing_plan_ids,
       count_if(bid_price > 0 AND upper(trim(currency)) = 'VND') AS eligible
FROM lake.silver_spark.package_revision FOR VERSION AS OF 9197855423406081496
WHERE source_date BETWEEN DATE '2026-05-01' AND DATE '2026-10-31';

WITH plans AS (
    SELECT source_id, plan_no, bid_pack
    FROM lake.silver_spark.plan_revision FOR VERSION AS OF 3675229737812987655
    WHERE source_date BETWEEN DATE '2026-05-01' AND DATE '2026-10-31'
      AND public_date <= DATE '2026-10-31'
), packages AS (
    SELECT plan_id, plan_no, bid_price
    FROM lake.silver_spark.package_revision FOR VERSION AS OF 9197855423406081496
    WHERE source_date BETWEEN DATE '2026-05-01' AND DATE '2026-10-31'
      AND public_date <= DATE '2026-10-31'
), totals AS (
    SELECT p.source_id, p.bid_pack, count(b.plan_id) AS n, sum(b.bid_price) AS amount
    FROM plans p LEFT JOIN packages b ON p.source_id = b.plan_id
        AND (p.plan_no IS NULL OR b.plan_no IS NULL OR p.plan_no = b.plan_no)
    GROUP BY 1, 2
)
SELECT count(*) AS plans, sum(n) AS packages, sum(amount) AS observed_amount,
       count_if(n = bid_pack AND n > 0) AS matched, count_if(n = 0) AS unlinked
FROM totals;
