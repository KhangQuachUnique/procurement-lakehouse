"""F05 by result publication. Never union with the notice lifecycle cohort."""

from datetime import date

from pyspark.sql import DataFrame, SparkSession

from procurement.gold.core.geography import register_reporting_geography, reporting_location_sql

RESULT_INPUTS = (
    "result_revision",
    "award_lot",
    "award_contractor",
    "package_revision",
    "package_location",
    "notice_revision",
    "notice_location",
)


def build_result_awards(
    spark: SparkSession,
    *,
    start: date,
    as_of: date,
    release_id: str,
    boundary_version: str = "VN_34",
    recover_locations: bool = True,
) -> DataFrame:
    """Use pinned v4_* views with Silver result v2. Select current revisions before slicing."""
    if start > as_of or not release_id.strip():
        raise ValueError("Missing release or invalid award window")
    register_reporting_geography(spark, boundary_version)
    awards = spark.sql(
        f"""
        WITH ranked AS (
            SELECT *, row_number() OVER (PARTITION BY result_id ORDER BY
                try_cast(coalesce(result_version,source_version) AS bigint) DESC NULLS LAST,
                public_date DESC, ingested_at DESC NULLS LAST, revision_id DESC) AS rn,
                count(*) OVER (PARTITION BY result_id,try_cast(coalesce(result_version,source_version)
                    AS bigint),public_date,ingested_at) AS ties
            FROM v4_result_revision
            WHERE public_date<=:cutoff AND nullif(trim(result_id),'') IS NOT NULL
        ), current_results AS (
            SELECT *,count(*) OVER (PARTITION BY notify_no) AS candidates
            FROM ranked WHERE rn=1
        ), packages AS (
            SELECT *,count(*) OVER (PARTITION BY source_id) AS matches
            FROM v4_package_revision WHERE public_date<=:cutoff
        ), locations AS (
            {reporting_location_sql("v4_package_location")}
        ), lots AS (
            SELECT *, count(*) OVER (PARTITION BY revision_id,source_lot_id) AS ids,
                      count(*) OVER (PARTITION BY revision_id,lot_no) AS codes
            FROM v4_award_lot
        ), winners AS (
            SELECT revision_id,award_lot_id,
                CASE WHEN nullif(trim(venture_code),'') IS NOT NULL THEN concat('JV:',trim(venture_code))
                     WHEN NOT coalesce(is_consortium,false) AND nullif(trim(venture_name),'') IS NULL
                     THEN concat('ORG:',nullif(trim(contractor_code),'')) END AS bidder
            FROM v4_award_contractor WHERE bid_result=1
        ), recipients AS (
            SELECT revision_id,award_lot_id,
                CASE WHEN count(bidder)=count(*) AND min(bidder)=max(bidder) THEN min(bidder) END AS recipient_key
            FROM winners GROUP BY revision_id,award_lot_id
        ), classified AS (
            SELECT r.result_id,r.revision_id AS result_revision_id,r.public_date AS award_publication_date,
                r.decision_date,r.notify_id,r.notify_no,r.notify_version,r.package_no,r.plan_no,r.is_internet,r.bid_form,r.bid_id,
                concat('PKG:',p.entity_id) AS package_key,p.bid_field,
                coalesce(g.geo,'GEO_UNKNOWN') AS reporting_geography_key,
                l.award_lot_id,l.source_lot_id,l.lot_no,l.status AS lot_status,r.status_raw,
                w.recipient_key,upper(trim(l.currency)) AS currency,l.winning_price AS raw_award_amount,
                coalesce(l.lot_price>0 AND l.winning_price>2*l.lot_price,false) AS price_outlier,
                CASE WHEN r.ties>1 OR (r.notify_no IS NOT NULL AND r.candidates>1) THEN 'RESULT_CONFLICT'
                     WHEN upper(trim(r.status_raw)) IN ('CANCELED','CANCELLED','REVOKED') THEN 'CANCELLED'
                     WHEN coalesce(upper(trim(r.status_raw)),'') NOT IN ('IS_PUBLISH','PUBLISHED','EFFECTIVE')
                          THEN 'UNRESOLVED_STATUS'
                     WHEN l.award_lot_id IS NULL THEN 'NO_LOT'
                     WHEN nullif(trim(l.source_lot_id),'') IS NULL OR l.ids<>1 OR l.codes<>1 THEN 'AMBIGUOUS_SCOPE'
                     WHEN l.status IS NOT NULL AND l.status<>'1' THEN 'UNRESOLVED_LOT'
                     WHEN w.revision_id IS NULL THEN 'NO_WINNER_EVIDENCE'
                     ELSE 'AWARDED' END AS award_state
            FROM current_results r
            LEFT JOIN lots l ON r.revision_id=l.revision_id
            LEFT JOIN recipients w ON w.revision_id=r.revision_id AND w.award_lot_id=l.award_lot_id
            LEFT JOIN packages p ON r.bid_id=p.source_id AND p.matches=1 AND p.public_date<=r.public_date
                AND (p.package_no IS NULL OR r.package_no IS NULL OR p.package_no=r.package_no)
                AND (p.plan_no IS NULL OR r.plan_no IS NULL OR p.plan_no=r.plan_no)
            LEFT JOIN locations g ON p.revision_id=g.revision_id
            WHERE r.public_date>=:start
        )
        SELECT :release AS release_id,:cutoff AS as_of,:start AS coverage_start,*,
            CASE WHEN award_state='AWARDED' AND currency='VND' AND NOT price_outlier
                 AND raw_award_amount>0 AND raw_award_amount<=50000000000000
                 THEN raw_award_amount END AS award_amount_vnd
        FROM classified
        """,
        args={"start": start, "cutoff": as_of, "release": release_id},
    )

    if not recover_locations or boundary_version != "VN_34":
        return awards
    from procurement.gold.core.notice_v4 import build_notice_market

    notices = build_notice_market(
        spark, as_of=as_of, release_id=release_id, boundary_version=boundary_version
    )
    return recover_notice_locations(awards, notices)


def recover_notice_locations(awards: DataFrame, notices: DataFrame) -> DataFrame:
    """Preserve the original geography and never synthesize package identities."""
    from pyspark.sql import Window
    from pyspark.sql import functions as F

    # Count before filtering. An ambiguous number must never become unique by filtering.
    eligible = notices.withColumn(
        "matches", F.count("*").over(Window.partitionBy("release_id", "as_of", "notify_no"))
    ).where("""
        matches=1 AND observed_revision_count=1 AND is_notice_eligible
        AND cancellation_state='NO_CANCELLATION_OBSERVED'
        AND startswith(reporting_geography_key,'GEO_VN34_')
        AND trim(notify_no)<>'' AND trim(plan_no)<>'' AND trim(package_no)<>''
    """)
    return (
        awards.alias("a")
        .join(
            eligible.alias("n"),
            F.expr("""
                a.reporting_geography_key='GEO_UNKNOWN' AND a.package_key IS NULL
                AND a.award_amount_vnd IS NOT NULL
                AND a.release_id=n.release_id AND a.as_of=n.as_of AND a.notify_no=n.notify_no
                AND a.package_no=n.package_no AND a.plan_no=n.plan_no
                AND try_cast(a.notify_version AS bigint)=n.current_version
                AND date(n.latest_published_at)<=a.award_publication_date
                AND (a.bid_id IS NULL OR n.source_package_id IS NULL OR a.bid_id=n.source_package_id)
            """),
            "left",
        )
        .select("a.*", F.col("n.reporting_geography_key").alias("notice_geography_key"))
        .withColumnRenamed("reporting_geography_key", "original_geography_key")
        .withColumn(
            "geography_source",
            F.when(F.col("notice_geography_key").isNotNull(), "NOTICE")
            .when(F.col("original_geography_key") == "GEO_UNKNOWN", "UNKNOWN")
            .otherwise("PACKAGE"),
        )
        .withColumn(
            "reporting_geography_key", F.coalesce("notice_geography_key", "original_geography_key")
        )
        .drop("notice_geography_key")
    )
