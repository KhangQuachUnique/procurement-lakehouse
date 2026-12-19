"""F06/F07. A bidder can have several phases and lots within a single event."""

SUBMISSIONS = """
WITH entrants AS (
    SELECT b.round_key,b.is_multi_lot,s.revision_id,s.phase,s.submission_id,s.submission_time,
           CASE WHEN nullif(trim(s.venture_code),'') IS NOT NULL THEN concat('JV:',trim(s.venture_code))
                WHEN nullif(trim(s.venture_name),'') IS NULL
                THEN concat('ORG:',nullif(trim(s.contractor_code),'')) END AS bidder_key
    FROM _v4_round b JOIN v4_opening_submission s ON b.opening_revision_id=s.revision_id
    WHERE b.opening_state='OPENED' AND s.phase IN ('single','technical','financial')
      AND (s.phase<>'financial' OR date(b.financial_open_at)<=b.as_of)
), scoped AS (
    SELECT s.round_key,s.bidder_key,s.phase,s.submission_time,
           CASE WHEN NOT s.is_multi_lot THEN 'PACKAGE'
                WHEN s.is_multi_lot THEN concat('LOT:',nullif(trim(l.lot_no),'')) END AS scope_key
    FROM entrants s LEFT JOIN v4_opening_lot_submission l ON s.is_multi_lot
      AND l.revision_id=s.revision_id AND l.phase=s.phase AND l.submission_id=s.submission_id
)
SELECT round_key,bidder_key,scope_key,min(submission_time) AS reported_submission_time,
       bool_or(phase='technical') AS has_technical,bool_or(phase='financial') AS has_financial
FROM scoped GROUP BY round_key,bidder_key,scope_key
"""

BIDS = """
WITH evidence AS (
    SELECT s.*,b.release_id,b.as_of,b.package_key,b.actual_open_at,
           b.reporting_geography_key,b.result_link_state,b.result_complete,b.lifecycle_state,
           a.award_state,a.recipient_key,coalesce(e.occurrences=1,false) AS expected_scope,
           bool_or(s.bidder_key=a.recipient_key) OVER (PARTITION BY s.round_key,s.scope_key) AS winner_seen
    FROM _v4_submissions s JOIN _v4_round b USING(round_key)
    LEFT JOIN _v4_award a ON s.round_key=a.round_key AND s.scope_key=a.scope_key
    LEFT JOIN _v4_expected e ON s.round_key=e.round_key AND s.scope_key=e.scope_key
)
SELECT *, date(actual_open_at) AS participation_date,
       CASE WHEN NOT expected_scope OR lifecycle_state IN ('CONFLICT','CANCELLED') THEN 'UNKNOWN'
            WHEN result_link_state='NOT_OBSERVED' THEN 'PENDING'
            WHEN award_state='AWARDED' AND winner_seen AND bidder_key=recipient_key THEN 'WON'
            WHEN award_state='AWARDED' AND winner_seen AND result_complete THEN 'LOST'
            ELSE 'UNKNOWN' END AS award_match_state
FROM evidence WHERE bidder_key IS NOT NULL AND scope_key IS NOT NULL
"""

PARTICIPATION = """
SELECT release_id,as_of,package_key,round_key,bidder_key,participation_date,
       CASE WHEN bool_or(award_match_state='WON') THEN 'WON'
            WHEN bool_and(award_match_state='LOST') THEN 'LOST'
            WHEN bool_and(award_match_state='PENDING') THEN 'PENDING'
            ELSE 'UNKNOWN' END AS award_match_state
FROM _v4_bid WHERE package_key IS NOT NULL
GROUP BY release_id,as_of,package_key,round_key,bidder_key,participation_date
"""

COMPETITION = """
WITH counts AS (
    SELECT round_key,count(DISTINCT bidder_key) AS observed,
           count_if(bidder_key IS NULL OR scope_key IS NULL) AS unresolved
    FROM _v4_submissions GROUP BY round_key
), phase AS (
    SELECT p.revision_id, bool_or(p.submission_shape='list' AND p.phase IN ('single','technical')
           AND p.reported_contractor_count=0) AS explicit_zero
    FROM v4_opening_phase p JOIN _v4_round b ON p.revision_id=b.opening_revision_id
    GROUP BY p.revision_id
), classified AS (
    SELECT b.release_id,b.as_of,b.round_key,b.package_key,b.actual_open_at,b.reporting_geography_key,
           b.reported_bidder_count,b.collection_status,b.successful_round,b.lifecycle_state,
           c.observed AS observed_bidder_count,
           CASE WHEN b.opening_state<>'OPENED' THEN 'NO_ACTUAL_OPEN'
                WHEN coalesce(b.collection_status,'')<>'complete'
                  OR b.financial_after_cutoff THEN 'INCOMPLETE_COLLECTION'
                WHEN c.unresolved>0 THEN 'UNRESOLVED_SUBMISSION'
                WHEN b.reported_bidder_count IS NULL THEN 'MISSING_REPORTED'
                WHEN b.reported_bidder_count=0 AND c.observed IS NULL AND p.explicit_zero THEN 'VERIFIED_ZERO'
                WHEN c.observed IS NULL THEN 'MISSING_OBSERVED'
                WHEN c.observed<>b.reported_bidder_count THEN 'COUNT_CONFLICT'
                ELSE 'MATCHED' END AS count_state
    FROM _v4_round b LEFT JOIN counts c USING(round_key)
    LEFT JOIN phase p ON p.revision_id=b.opening_revision_id
    WHERE b.opening_revision_id IS NOT NULL
)
SELECT *,CASE WHEN count_state IN ('MATCHED','VERIFIED_ZERO') THEN reported_bidder_count END AS bidder_count,
       count_state IN ('MATCHED','VERIFIED_ZERO') AND lifecycle_state='SUCCESS'
           AND package_key IS NOT NULL AS competition_eligible
FROM classified
"""
