"""Read-only V4 plan fact and F02 linkage on pinned Silver temporary views."""

from datetime import date

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from procurement.gold.core.geography import register_reporting_geography, reporting_location_sql


def build_plan_market(
    spark: SparkSession,
    *,
    as_of: date,
    release_id: str,
    boundary_version: str = "VN_34",
) -> dict[str, DataFrame]:
    """Use publication cutoff on the supplied snapshot, without inferring historical availability."""
    register_reporting_geography(spark, boundary_version)
    spark.sql(
        """
        WITH ranked AS (
            SELECT *, MIN(public_date) OVER (PARTITION BY entity_id) AS first_publication,
                   COUNT(*) OVER (PARTITION BY entity_id, public_date, ingested_at) AS ties,
                   ROW_NUMBER() OVER (PARTITION BY entity_id ORDER BY public_date DESC,
                                      ingested_at DESC NULLS LAST, revision_id DESC) AS rn
            FROM v4_plan_revision
            WHERE public_date <= :cutoff AND NULLIF(TRIM(entity_id),'') IS NOT NULL
        )
        SELECT *, CONCAT('PLAN:',entity_id) AS plan_key FROM ranked WHERE rn=1
    """,
        args={"cutoff": as_of},
    ).createOrReplaceTempView("_v4_plan")

    # Resolve only a unique exact source ID. A business number alone is not proof of identity.
    links = spark.sql(
        f"""
        WITH ranked AS (
            SELECT *, COUNT(*) OVER (PARTITION BY entity_id, public_date, ingested_at) AS ties,
                   ROW_NUMBER() OVER (PARTITION BY entity_id ORDER BY public_date DESC,
                                      ingested_at DESC NULLS LAST, revision_id DESC) AS rn
            FROM v4_package_revision
            WHERE public_date <= :cutoff AND NULLIF(TRIM(entity_id),'') IS NOT NULL
        ), refs AS (
            SELECT TRIM(source_id) AS source_id, MIN(plan_key) AS plan_key,
                   MIN(plan_no) AS plan_no, COUNT(*) AS matches, MAX(ties) AS ties
            FROM _v4_plan WHERE NULLIF(TRIM(source_id),'') IS NOT NULL
            GROUP BY TRIM(source_id)
        ), locations AS (
            {reporting_location_sql("v4_package_location")}
        ), matched AS (
            SELECT p.*, r.plan_key AS candidate_key, COALESCE(l.geo,'GEO_UNKNOWN') AS package_geo,
                CASE WHEN p.ties>1 THEN 'PACKAGE_TIE'
                     WHEN r.matches IS NULL THEN 'NO_EXACT_ID'
                     WHEN r.matches>1 OR r.ties>1 THEN 'AMBIGUOUS_PLAN'
                     WHEN NULLIF(TRIM(r.plan_no),'') <> NULLIF(TRIM(p.plan_no),'') THEN 'CODE_CONFLICT'
                     ELSE 'EXACT_ID' END AS link_state
            FROM ranked p LEFT JOIN refs r ON TRIM(p.plan_id)=r.source_id
            LEFT JOIN locations l ON l.revision_id=p.revision_id WHERE p.rn=1
        )
        SELECT CONCAT('PKG:',entity_id) AS package_key, revision_id AS package_revision_id,
               CASE WHEN link_state='EXACT_ID' THEN candidate_key END AS plan_key,
               link_state, package_geo, public_date AS package_publication_date,
               CASE WHEN link_state='EXACT_ID' AND UPPER(TRIM(currency))='VND' AND bid_price>0
                    THEN CAST(bid_price AS DECIMAL(38,6)) END AS eligible_package_amount_vnd
        FROM matched
    """,
        args={"cutoff": as_of},
    )
    links.createOrReplaceTempView("_v4_package_link")
    plans = spark.sql("""
        WITH observed AS (
            SELECT plan_key, COUNT(*) AS packages, COUNT(eligible_package_amount_vnd) AS eligible,
                   SUM(eligible_package_amount_vnd) AS amount,
                   CASE WHEN BOOL_OR(package_geo='GEO_MULTI_UNALLOCATED') THEN 'GEO_MULTI_UNALLOCATED'
                        WHEN BOOL_OR(package_geo='GEO_UNKNOWN') THEN 'GEO_UNKNOWN'
                        WHEN MIN(package_geo)=MAX(package_geo) THEN MIN(package_geo)
                        ELSE 'GEO_MULTI_UNALLOCATED' END AS geo
            FROM _v4_package_link WHERE plan_key IS NOT NULL GROUP BY plan_key
        )
        SELECT p.plan_key, p.plan_no, p.revision_id AS plan_revision_id,
               p.first_publication AS plan_publication_date, p.project_id, p.investor_name,
               p.plan_type, p.status_raw, p.ties=1 AS is_revision_resolved,
               CASE WHEN p.ties=1 THEN CAST(p.total_investment AS DECIMAL(38,6)) END
                   AS declared_total_investment_amount,
               UPPER(TRIM(p.currency)) AS declared_currency,
               CAST(NULL AS DECIMAL(38,6)) AS authoritative_plan_budget_vnd,
               p.bid_pack AS declared_package_count, COALESCE(o.packages,0) AS observed_package_count,
               COALESCE(o.eligible,0) AS eligible_package_count,
               o.amount AS observed_planned_package_amount_vnd,
               CASE WHEN p.ties>1 THEN 'PLAN_TIE'
                    WHEN o.packages IS NULL THEN 'NO_LINKED_PACKAGES'
                    WHEN o.eligible=0 THEN 'NO_ELIGIBLE_AMOUNT'
                    WHEN o.eligible<o.packages THEN 'PARTIAL'
                    WHEN p.bid_pack IS NULL THEN 'DECLARED_COUNT_UNKNOWN'
                    WHEN o.packages<>p.bid_pack THEN 'COUNT_MISMATCH'
                    ELSE 'COUNTS_MATCH' END AS amount_coverage,
               CASE WHEN o.packages=p.bid_pack THEN o.geo ELSE 'GEO_UNKNOWN' END
                   AS reporting_geography_key
        FROM _v4_plan p LEFT JOIN observed o ON p.plan_key=o.plan_key
    """)
    return {
        name: frame.withColumn("release_id", F.lit(release_id)).withColumn("as_of", F.lit(as_of))
        for name, frame in (("fact_procurement_plan", plans), ("package_plan_link", links))
    }


def read_plan_market(
    spark: SparkSession,
    *,
    snapshots: dict[str, int],
    as_of: date,
    release_id: str,
    boundary_version: str = "VN_34",
    catalog: str = "lake",
    silver_namespace: str = "silver_spark",
) -> dict[str, DataFrame]:
    """Read full history at three explicit refs. Filtering dates before ranking loses revisions."""
    from procurement.common.sql import identifier
    from procurement.gold.source import load_silver_views

    required = ("plan_revision", "package_revision", "package_location")
    if not release_id.strip() or any(not snapshots.get(name) for name in required):
        raise ValueError("Plan market requires a release ID and all three Silver snapshot IDs")
    load_silver_views(
        spark,
        catalog=identifier(catalog),
        silver_namespace=identifier(silver_namespace),
        view_prefix="v4_",
        tables=required,
        snapshot_ids={name: snapshots[name] for name in required},
    )
    return build_plan_market(
        spark, as_of=as_of, release_id=release_id, boundary_version=boundary_version
    )
