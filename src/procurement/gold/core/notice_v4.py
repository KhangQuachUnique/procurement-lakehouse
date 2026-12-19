"""F03 shadow projection. Keep publication evidence separate from current revision attributes."""

from datetime import date

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from procurement.common.sql import identifier
from procurement.gold.core.geography import register_reporting_geography, reporting_location_sql
from procurement.gold.source import load_silver_views

NOTICE_INPUTS = ("notice_revision", "notice_location", "package_revision")


def read_notice_market(
    spark: SparkSession,
    *,
    snapshots: dict[str, int],
    as_of: date,
    release_id: str,
    boundary_version: str = "VN_34",
    catalog: str = "lake",
    silver_namespace: str = "silver_spark",
) -> DataFrame:
    if not release_id.strip() or any(not snapshots.get(name) for name in NOTICE_INPUTS):
        raise ValueError("F03 requires a release ID and all three snapshot IDs")
    load_silver_views(
        spark,
        catalog=identifier(catalog),
        silver_namespace=identifier(silver_namespace),
        tables=NOTICE_INPUTS,
        view_prefix="v4_",
        snapshot_ids={k: snapshots[k] for k in NOTICE_INPUTS},
    )
    return build_notice_market(
        spark, as_of=as_of, release_id=release_id, boundary_version=boundary_version
    )


def build_notice_market(
    spark: SparkSession, *, as_of: date, release_id: str, boundary_version: str = "VN_34"
) -> DataFrame:
    if spark.conf.get("spark.sql.session.timeZone") != "Asia/Ho_Chi_Minh":
        raise ValueError("F03 publication dates require Asia/Ho_Chi_Minh")
    register_reporting_geography(spark, boundary_version)
    facts = spark.sql(
        f"""
        WITH source AS (
            SELECT *,
                NULLIF(TRIM(CASE WHEN source_family='reoffer' THEN reoffer_no ELSE notify_no END),'') AS business_no,
                TRY_CAST(COALESCE(NULLIF(TRIM(CASE WHEN source_family='reoffer'
                    THEN reoffer_version ELSE notify_version END),''),source_version) AS BIGINT) AS ver
            FROM v4_notice_revision WHERE public_date <= :cutoff
        ), ranked AS (
            SELECT *,
                MIN(original_published_at) OVER history AS original_min,
                MAX(original_published_at) OVER history AS original_max,
                MIN(published_at) OVER history AS earliest_seen,
                MIN(CASE WHEN ver=0 THEN published_at END) OVER history AS version_zero_at,
                MIN(source_family) OVER (PARTITION BY business_no) <>
                    MAX(source_family) OVER (PARTITION BY business_no) AS family_conflict,
                COUNT(*) OVER history AS observed_revision_count,
                COUNT(*) OVER (PARTITION BY source_family,business_no,ver,published_at,ingested_at) AS ties,
                ROW_NUMBER() OVER (PARTITION BY source_family,business_no ORDER BY
                    ver DESC NULLS LAST, published_at DESC NULLS LAST, ingested_at DESC NULLS LAST,
                    revision_id DESC) AS rn
            FROM source WHERE business_no IS NOT NULL
            WINDOW history AS (PARTITION BY source_family,business_no)
        ), current_notice AS (
            SELECT *, COALESCE(original_min,version_zero_at) AS first_at
            FROM ranked WHERE rn=1
        ), classified AS (
            SELECT *,
                CASE WHEN source_family='reoffer' THEN 'REOFFER'
                     WHEN source_family NOT IN ('standard','vk_adb') OR COALESCE(notification_type,'')<>'TBMT'
                        THEN 'OTHER_TYPE'
                     WHEN family_conflict THEN 'FAMILY_CONFLICT'
                     WHEN ver IS NULL OR ver<0 THEN 'UNVERIFIED_VERSION'
                     WHEN ties>1 THEN 'REVISION_TIE'
                     WHEN original_min<>original_max THEN 'ORIGINAL_CONFLICT'
                     WHEN first_at IS NULL THEN 'NO_FIRST_PUBLICATION'
                     WHEN earliest_seen IS NULL OR published_at IS NULL
                          OR DATE(published_at)<>public_date OR DATE(first_at)>DATE(earliest_seen)
                        THEN 'DATE_CONFLICT'
                     ELSE 'ELIGIBLE' END AS eligibility_reason
            FROM current_notice
        ), packages AS (
            SELECT TRIM(source_id) AS source_id,
                   CASE WHEN MIN(entity_id)=MAX(entity_id) THEN MIN(entity_id) END AS entity_id
            FROM v4_package_revision
            WHERE public_date<=:cutoff AND NULLIF(TRIM(source_id),'') IS NOT NULL
            GROUP BY TRIM(source_id)
        ), locations AS (
            {reporting_location_sql("v4_notice_location")}
        )
        SELECT CONCAT('NOT:',n.source_family,':',n.business_no) AS notice_business_key,
               n.revision_id,n.source_family,n.notification_type,n.notify_no,n.reoffer_no,
               n.ver AS current_version,n.observed_revision_count,n.eligibility_reason,
               n.eligibility_reason='ELIGIBLE' AS is_notice_eligible,
               DATE(n.first_at) AS first_publication_date,
               CASE WHEN n.first_at<=n.earliest_seen AND (n.original_min <=> n.original_max)
                    THEN n.first_at END AS first_published_at,
               n.published_at AS latest_published_at,n.bid_close_date AS close_at,
               n.bid_open_date AS scheduled_open_at,
               CASE WHEN DATE(n.cancelled_at)<=:cutoff OR n.cancel_decision_date<=:cutoff THEN 'CANCELLED'
                    WHEN n.cancelled_at IS NULL AND n.cancel_decision_date IS NULL
                     AND (NULLIF(TRIM(n.cancel_reason),'') IS NOT NULL OR UPPER(TRIM(n.status_raw)) IN
                       ('CANCELED','CANCELLED','REVOKED','HUY_THAU','HUY','ĐÃ HỦY THẦU'))
                     THEN 'UNDATED_CANCELLATION' ELSE 'NO_CANCELLATION_OBSERVED' END AS cancellation_state,
               n.cancelled_at,n.cancel_decision_date,n.cancel_reason,
               CONCAT('PKG:',p.entity_id) AS package_key,n.package_id AS source_package_id,
               n.package_no,n.plan_no,
               CASE WHEN p.entity_id IS NOT NULL THEN 'EXACT_ID'
                    WHEN p.source_id IS NOT NULL THEN 'AMBIGUOUS_ID'
                    ELSE 'NO_EXACT_ID' END AS package_link_state,
               COALESCE(l.geo,'GEO_UNKNOWN') AS reporting_geography_key,
               n.status_raw AS notice_status_raw,n.is_multi_lot,n.bid_field,n.bid_form,n.investor_code,n.procuring_entity_code,
               CAST(n.bid_price AS DECIMAL(38,6)) AS notice_budget_amount,UPPER(TRIM(n.currency)) AS currency_key
        FROM classified n LEFT JOIN packages p ON TRIM(n.package_id)=p.source_id
        LEFT JOIN locations l ON n.revision_id=l.revision_id
    """,
        args={"cutoff": as_of},
    )
    return facts.withColumn("as_of", F.lit(as_of)).withColumn("release_id", F.lit(release_id))
