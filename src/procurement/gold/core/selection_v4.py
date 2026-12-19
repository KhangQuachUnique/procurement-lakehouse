"""Read-only, bounded V4 cohort. Consume the returned frames inside the context."""

from collections.abc import Iterator
from contextlib import contextmanager
from datetime import date

from pyspark import StorageLevel
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from procurement.common.sql import identifier
from procurement.gold.core import rounds_v4 as rounds
from procurement.gold.core import submissions_v4 as bids
from procurement.gold.core.notice_v4 import NOTICE_INPUTS, read_notice_market
from procurement.gold.source import load_silver_views

CHILDREN = (
    "notice_lot",
    "opening_revision",
    "opening_phase",
    "opening_submission",
    "opening_lot_submission",
    "result_revision",
    "award_lot",
    "award_contractor",
)
INPUTS = (*NOTICE_INPUTS, *CHILDREN)


def read_cohort(
    spark: SparkSession,
    *,
    snapshots: dict[str, int],
    start: date,
    as_of: date,
    release_id: str,
    boundary_version: str = "VN_34",
    catalog: str = "lake",
    silver_namespace: str = "silver_spark",
) -> DataFrame:
    if start > as_of or any(not snapshots.get(k) for k in INPUTS):
        raise ValueError("Require a valid period and all V4 snapshot IDs")
    notices = read_notice_market(
        spark,
        snapshots=snapshots,
        as_of=as_of,
        release_id=release_id,
        boundary_version=boundary_version,
        catalog=catalog,
        silver_namespace=silver_namespace,
    )
    load_silver_views(
        spark,
        catalog=identifier(catalog),
        silver_namespace=identifier(silver_namespace),
        tables=CHILDREN,
        view_prefix="v4_",
        snapshot_ids={k: snapshots[k] for k in CHILDREN},
    )
    return notices.where(
        F.col("is_notice_eligible") & F.col("first_publication_date").between(start, as_of)
    )


@contextmanager
def selection_facts(notices: DataFrame, *, as_of: date) -> Iterator[dict[str, DataFrame]]:
    """Use an isolated Spark session. Bound the shared SQL lineage with reusable stages."""
    spark = notices.sparkSession
    stages: dict[str, DataFrame] = {}

    def stage(name: str, frame: DataFrame) -> DataFrame:
        cached = frame.persist(StorageLevel.MEMORY_AND_DISK)
        stages[name] = cached
        cached.createOrReplaceTempView("_v4_" + name)
        return cached

    try:
        stage("notices", notices)
        stage("input", spark.sql(rounds.ROUND_INPUT, args={"cutoff": as_of}))
        stage("expected", spark.sql(rounds.EXPECTED))
        awards = stage("award", spark.sql(rounds.AWARDS))
        lifecycle = stage("round", spark.sql(rounds.ROUNDS))
        stage("submissions", spark.sql(bids.SUBMISSIONS))
        submissions = stage("bid", spark.sql(bids.BIDS))
        savings = stage("savings", spark.sql(rounds.SAVINGS))
        yield {
            "fact_selection_round": lifecycle,
            "fact_award": awards,
            "fact_bid_submission": submissions,
            "fact_bidding_competition": spark.sql(bids.COMPETITION),
            "fact_savings": savings,
            "vw_package_participation": spark.sql(bids.PARTICIPATION),
            "vw_savings_package_round": spark.sql(rounds.PACKAGE_SAVINGS),
            "vw_award_recipient": awards.where(
                "award_state='AWARDED' AND is_expected AND recipient_key IS NOT NULL"
            ).select("release_id", "award_key", "round_key", "scope_key", "recipient_key"),
        }
    finally:
        for name, frame in reversed(stages.items()):
            spark.catalog.dropTempView("_v4_" + name)
            frame.unpersist()
