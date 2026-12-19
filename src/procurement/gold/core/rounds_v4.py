"""F04/F05 and F08 SQL for the pinned TBMT cohort. No scheduled-open fallback."""

# A single notice is only a candidate round. Keep competing IDs visible as conflicts.
ROUND_INPUT = """
WITH openings AS (
    SELECT o.*, count(*) OVER (PARTITION BY notify_no) AS candidates
    FROM v4_opening_revision o WHERE public_date<=:cutoff
      AND (actual_open_date IS NULL OR date(actual_open_date)<=:cutoff)
), ranked AS (
    SELECT r.*,
           row_number() OVER (PARTITION BY result_id ORDER BY
               try_cast(coalesce(result_version,source_version) AS bigint) DESC NULLS LAST, public_date DESC,
               ingested_at DESC NULLS LAST, revision_id DESC) AS rn,
           count(*) OVER (PARTITION BY result_id,try_cast(coalesce(result_version,source_version) AS bigint),
                         public_date,ingested_at) AS ties
    FROM v4_result_revision r
    WHERE public_date<=:cutoff AND nullif(trim(result_id),'') IS NOT NULL
), results AS (
    SELECT *, count(*) OVER (PARTITION BY notify_no) AS candidates FROM ranked WHERE rn=1
), o_ref AS (
    SELECT notify_no,max(candidates) AS n FROM openings GROUP BY notify_no
), r_ref AS (
    SELECT notify_no,max(candidates) AS n FROM results GROUP BY notify_no
)
SELECT n.*, concat('RND:',n.notice_business_key) AS round_key,
       o.revision_id AS opening_revision_id, o.actual_open_date AS actual_open_at,
       o.total_bidders AS reported_bidder_count, o.collection_status,
       CASE WHEN date(o.financial_open_date)<=:cutoff THEN o.financial_open_date END AS financial_open_at,
       coalesce(date(o.financial_open_date)>:cutoff,false) AS financial_after_cutoff,
       CASE WHEN oc.n IS NULL THEN 'NOT_OBSERVED'
            WHEN o.revision_id IS NULL THEN 'LINK_CONFLICT'
            WHEN o.actual_open_date IS NULL THEN 'NO_ACTUAL_OPEN'
            WHEN date(o.actual_open_date)<n.first_publication_date THEN 'INVALID_ORDER'
            ELSE 'OPENED' END AS opening_state,
       r.revision_id AS result_revision_id, r.result_id, r.public_date AS award_publication_date,
       r.decision_date, upper(trim(r.status_raw)) AS result_status,
       r.total_winning_price AS parent_amount, upper(trim(r.currency)) AS parent_currency,
       CASE WHEN rc.n IS NULL THEN 'NOT_OBSERVED'
            WHEN r.revision_id IS NULL THEN 'LINK_CONFLICT' ELSE 'MATCHED' END AS result_link_state
FROM _v4_notices n
LEFT JOIN o_ref oc ON oc.notify_no=n.notify_no
LEFT JOIN openings o ON o.notify_no=n.notify_no AND o.candidates=1
    AND o.package_id=n.source_package_id AND try_cast(o.notify_version AS bigint)=n.current_version

LEFT JOIN r_ref rc ON rc.notify_no=n.notify_no
LEFT JOIN results r ON r.notify_no=n.notify_no AND r.candidates=1 AND r.ties=1
    AND r.bid_id=n.source_package_id AND try_cast(r.notify_version AS bigint)=n.current_version
    AND r.public_date>=n.first_publication_date
"""

# Compare expected scope IDs as a set. Never substitute a parent for incomplete lot evidence.
EXPECTED = """
SELECT b.round_key, 'PACKAGE' AS scope_key, b.notice_budget_amount AS baseline_amount,
       b.currency_key AS baseline_currency, 1 AS occurrences
FROM _v4_input b WHERE NOT b.is_multi_lot
UNION ALL
SELECT b.round_key, concat('LOT:',nullif(trim(l.lot_no),'')),
       min(l.lot_price),min(upper(trim(l.currency))),count(*)
FROM _v4_input b JOIN v4_notice_lot l ON b.revision_id=l.revision_id
WHERE b.is_multi_lot GROUP BY b.round_key,nullif(trim(l.lot_no),'')
"""

AWARDS = """
WITH winners AS (
    SELECT c.revision_id,c.award_lot_id,
           CASE WHEN nullif(trim(c.venture_code),'') IS NOT NULL THEN concat('JV:',trim(c.venture_code))
                WHEN NOT coalesce(c.is_consortium,false) AND nullif(trim(c.venture_name),'') IS NULL
                THEN concat('ORG:',nullif(trim(c.contractor_code),'')) END AS bidder
    FROM v4_award_contractor c JOIN _v4_input b ON c.revision_id=b.result_revision_id
    WHERE c.bid_result=1
), recipients AS (
    SELECT revision_id,award_lot_id,count(*) AS winners,
           CASE WHEN count(bidder)=count(*) AND min(bidder)=max(bidder) THEN min(bidder) END AS recipient_key
    FROM winners GROUP BY revision_id,award_lot_id
), items AS (
    SELECT b.round_key,b.result_revision_id,
           CASE WHEN NOT b.is_multi_lot THEN 'PACKAGE'
                WHEN b.is_multi_lot THEN concat('LOT:',nullif(trim(l.lot_no),'')) END AS scope_key,
           l.award_lot_id,l.status AS lot_status,
           CASE WHEN l.revision_id IS NULL AND NOT b.is_multi_lot THEN b.parent_amount
                ELSE l.winning_price END AS amount,
           CASE WHEN l.revision_id IS NULL AND NOT b.is_multi_lot THEN b.parent_currency
                ELSE upper(trim(l.currency)) END AS currency
    FROM _v4_input b LEFT JOIN v4_award_lot l ON b.result_revision_id=l.revision_id
    WHERE b.result_revision_id IS NOT NULL
), scopes AS (
    SELECT i.round_key,i.scope_key,count(*) AS occurrences,
           min(i.amount) AS amount,min(i.currency) AS currency,min(i.lot_status) AS lot_status,
           min(w.recipient_key) AS recipient_key,max(w.winners) AS winners
    FROM items i LEFT JOIN recipients w ON w.revision_id=i.result_revision_id
        AND w.award_lot_id <=> i.award_lot_id
    GROUP BY i.round_key,i.scope_key
), classified AS (
    SELECT b.release_id,b.as_of,b.round_key,b.package_key,b.notice_business_key,b.result_id,
           b.result_revision_id,b.award_publication_date,b.decision_date,b.reporting_geography_key,
           s.scope_key,s.currency,s.lot_status,
           CASE WHEN s.occurrences=1 THEN s.amount END AS raw_award_amount,
           coalesce(e.baseline_currency='VND' AND e.baseline_amount>0
                    AND s.currency='VND' AND s.amount>2*e.baseline_amount,false) AS price_outlier,
           CASE WHEN s.occurrences=1 THEN s.recipient_key END AS recipient_key,
           coalesce(e.occurrences=1,false) AS is_expected,
           CASE WHEN s.scope_key IS NULL OR s.occurrences<>1 THEN 'AMBIGUOUS_SCOPE'
                WHEN b.result_status IN ('CANCELED','CANCELLED','REVOKED') THEN 'CANCELLED'
                WHEN coalesce(b.result_status,'') NOT IN ('IS_PUBLISH','PUBLISHED','EFFECTIVE')
                  OR b.cancellation_state<>'NO_CANCELLATION_OBSERVED' THEN 'UNRESOLVED_STATUS'
                WHEN s.lot_status IS NOT NULL AND s.lot_status<>'1' THEN 'UNRESOLVED_LOT'
                WHEN s.winners IS NULL THEN 'NO_WINNER_EVIDENCE'
                ELSE 'AWARDED' END AS award_state
    FROM scopes s JOIN _v4_input b USING(round_key)
    LEFT JOIN _v4_expected e ON e.round_key=s.round_key AND e.scope_key=s.scope_key
)
SELECT *,concat(round_key,':',scope_key) AS award_key,
       CASE WHEN award_state='AWARDED' AND is_expected AND currency='VND'
            AND NOT price_outlier AND raw_award_amount>0 AND raw_award_amount<=50000000000000
            THEN raw_award_amount END AS award_amount_vnd
FROM classified
"""

ROUNDS = """
WITH expected AS (
    SELECT round_key,count(*) AS n FROM _v4_expected GROUP BY round_key
), observed AS (
    SELECT round_key,count(*) AS n,
           count_if(is_expected AND award_state IN ('AWARDED','CANCELLED')) AS terminal,
           count_if(is_expected AND award_state='AWARDED') AS won
    FROM _v4_award GROUP BY round_key
), checked AS (
    SELECT b.*,coalesce(e.n,0) AS expected_scope_count,coalesce(o.terminal,0) AS terminal_scope_count,
           coalesce(o.won,0) AS awarded_scope_count,
           coalesce(e.n>0 AND o.n=e.n AND o.terminal=e.n,false) AS result_complete
    FROM _v4_input b LEFT JOIN expected e USING(round_key) LEFT JOIN observed o USING(round_key)
)
SELECT *, CASE WHEN result_complete THEN award_publication_date END AS result_complete_date,
       result_complete AND awarded_scope_count>0 AS successful_round,
       CASE WHEN result_complete AND opening_state='OPENED'
                 AND date(actual_open_at)<=award_publication_date
            THEN datediff(award_publication_date,first_publication_date) END AS lifecycle_days,
       CASE WHEN result_link_state='LINK_CONFLICT' OR opening_state IN ('LINK_CONFLICT','INVALID_ORDER')
                 THEN 'CONFLICT'
            WHEN result_complete AND awarded_scope_count=0 THEN 'CANCELLED'
            WHEN result_complete AND opening_state<>'OPENED' THEN 'RESULT_WITHOUT_OPEN'
            WHEN result_complete AND date(actual_open_at)>award_publication_date THEN 'CONFLICT'
            WHEN result_complete AND awarded_scope_count>0 THEN 'SUCCESS'
            WHEN result_complete OR cancellation_state='CANCELLED' THEN 'CANCELLED'
            WHEN result_revision_id IS NOT NULL THEN 'PARTIAL_RESULT'
            WHEN opening_state='OPENED' THEN 'OPENED'
            ELSE 'UNKNOWN' END AS lifecycle_state
FROM checked
"""

# Require a strictly earlier date because result/decision times are only day-grained.
SAVINGS = """
WITH history AS (
    SELECT b.round_key,n.revision_id,n.public_date,n.bid_price,n.currency,n.is_multi_lot,
           row_number() OVER (PARTITION BY b.round_key ORDER BY n.published_at DESC,
                              n.ingested_at DESC NULLS LAST,n.revision_id DESC) AS rn,
           count(*) OVER (PARTITION BY b.round_key,n.published_at,n.ingested_at) AS ties
    FROM _v4_round b JOIN v4_notice_revision n
      ON n.notify_no=b.notify_no AND n.source_family=b.source_family AND n.package_id=b.source_package_id
    WHERE b.result_complete AND n.notification_type='TBMT'
      AND n.public_date=date(n.published_at)
      AND n.public_date<least(b.award_publication_date,b.decision_date)
), prior AS (
    SELECT * FROM history WHERE rn=1 AND ties=1
), lot_prices AS (
    SELECT p.round_key,concat('LOT:',trim(l.lot_no)) AS scope_key,
           min(l.lot_price) AS amount,min(l.currency) AS currency
    FROM prior p JOIN v4_notice_lot l ON p.revision_id=l.revision_id
    WHERE p.is_multi_lot GROUP BY p.round_key,trim(l.lot_no) HAVING count(*)=1
), priced AS (
    SELECT a.*,p.revision_id AS baseline_revision_id,p.public_date AS baseline_date,
           CASE WHEN p.is_multi_lot THEN l.amount ELSE p.bid_price END AS baseline_amount,
           upper(trim(CASE WHEN p.is_multi_lot THEN l.currency ELSE p.currency END)) AS baseline_currency,
           b.result_complete
    FROM _v4_award a JOIN _v4_round b USING(round_key)
    LEFT JOIN prior p ON p.round_key=b.round_key AND p.is_multi_lot=b.is_multi_lot
    LEFT JOIN lot_prices l ON l.round_key=a.round_key AND l.scope_key=a.scope_key
), compared AS (
    SELECT *,CASE WHEN NOT result_complete THEN 'INCOMPLETE_ROUND'
                WHEN award_amount_vnd IS NULL THEN 'NO_ELIGIBLE_AWARD'
                WHEN baseline_revision_id IS NULL THEN 'NO_PRIOR_BASELINE'
                WHEN coalesce(baseline_currency,'')<>'VND' THEN 'UNPROVEN_CURRENCY'
                WHEN baseline_amount IS NULL OR baseline_amount<=0 THEN 'NO_BASELINE'
                WHEN award_amount_vnd>2*baseline_amount THEN 'PRICE_OUTLIER'
                ELSE 'DESCRIPTIVE' END AS comparison_state
    FROM priced
)
SELECT *, CASE WHEN comparison_state='DESCRIPTIVE' THEN baseline_amount-award_amount_vnd END
           AS descriptive_difference_amount,
       cast(NULL AS decimal(38,6)) AS verified_saving_amount,
       'UNVERIFIED_TAX_AND_PRICE_BASIS' AS verified_exclusion_reason
FROM compared
"""

PACKAGE_SAVINGS = """
SELECT release_id,as_of,package_key,round_key,max(award_publication_date) AS comparison_date,
       sum(baseline_amount) AS baseline_vnd,sum(award_amount_vnd) AS award_vnd,
       sum(descriptive_difference_amount) AS difference_vnd,
       try_divide(sum(descriptive_difference_amount),sum(baseline_amount)) AS difference_rate
FROM _v4_savings WHERE package_key IS NOT NULL
GROUP BY release_id,as_of,package_key,round_key
HAVING count(*)=count_if(comparison_state='DESCRIPTIVE')
"""
