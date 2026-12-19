"""Read-only six-month V4 selection replay on the frozen R0 Silver snapshots."""

import json
from datetime import date
from pathlib import Path

from procurement.gold.core.selection_v4 import INPUTS, read_cohort, selection_facts
from procurement.spark.config import SparkSilverSettings
from procurement.spark.spark_session import build_spark_session

CHECKS = {
    "fact_selection_round": (
        "round_key",
        """count_if(opening_state='OPENED') opened,
      count_if(result_link_state='MATCHED') matched, count_if(result_complete) complete,
      count_if(lifecycle_state='SUCCESS') success, count_if(lifecycle_state='RESULT_WITHOUT_OPEN') no_open,
      count_if(lifecycle_state='CONFLICT') conflicts,count_if(lifecycle_state='CANCELLED') cancelled,
      count_if(lifecycle_state='PARTIAL_RESULT') partial,count_if(lifecycle_state='UNKNOWN') unknown,
      count_if(lifecycle_state='OPENED') waiting,count_if(lifecycle_days<0) invalid""",
    ),
    "fact_award": (
        "round_key,scope_key",
        """count_if(award_state='AWARDED') won,count_if(price_outlier) outliers,
      count_if(not is_expected) unmatched_scope,count_if(scope_key is null) missing_scope,
      count_if(package_key is null) missing_package,
      count_if(award_amount_vnd is not null) priced,sum(award_amount_vnd) vnd,
      count_if(award_amount_vnd is not null and (currency<>'VND' or award_state<>'AWARDED')) invalid""",
    ),
    "fact_bid_submission": (
        "round_key,bidder_key,scope_key",
        """count_if(award_match_state='WON') won,
      count_if(award_match_state='LOST') lost,count_if(award_match_state='PENDING') pending,
      count_if(award_match_state='UNKNOWN') unknown,count_if(participation_date is null) invalid""",
    ),
    "vw_package_participation": (
        "package_key,round_key,bidder_key",
        "count_if(award_match_state='WON') won,count_if(award_match_state='LOST') lost",
    ),
    "fact_bidding_competition": (
        "round_key",
        """count_if(count_state='COUNT_CONFLICT') conflicts,
      count_if(count_state='INCOMPLETE_COLLECTION') incomplete,
      count_if(count_state='UNRESOLVED_SUBMISSION') unresolved,
      sum(case when competition_eligible then bidder_count end) total_bidders,
      count_if(bidder_count is null) unknown,count_if(competition_eligible) eligible,
      count_if(competition_eligible and bidder_count=1) single_bidder,
      count_if(competition_eligible and bidder_count is null) invalid""",
    ),
    "fact_savings": (
        "round_key,scope_key",
        """count_if(comparison_state='DESCRIPTIVE') comparable,
      count_if(comparison_state='UNPROVEN_CURRENCY') currency_missing,
      count_if(comparison_state='NO_PRIOR_BASELINE') missing_prior,
      count_if(verified_saving_amount is not null) invalid""",
    ),
    "vw_savings_package_round": (
        "package_key,round_key",
        """sum(baseline_vnd) baseline,
      sum(award_vnd) awarded,sum(difference_vnd) delta,count_if(difference_vnd<0) negative,
      count_if(baseline_vnd-award_vnd<>difference_vnd) invalid""",
    ),
    "vw_award_recipient": ("award_key,recipient_key", "count_if(recipient_key is null) invalid"),
}


def main():
    catalog = json.loads(Path("docs/refactor/runtime/runtime_catalog.json").read_text())
    refs = {
        name: int(catalog["tables"]["silver_spark"][name]["current-snapshot-id"]) for name in INPUTS
    }
    settings = SparkSilverSettings.from_environment(
        load_dotenv_file=True, spark_master="local[2]", spark_driver_memory="3g"
    ).model_copy(update={"spark_use_bundled_jars": True, "spark_shuffle_partitions": 32})
    spark = build_spark_session(settings)
    try:
        cutoff = date(2026, 10, 31)
        print(json.dumps(refs), flush=True)
        notices = read_cohort(
            spark,
            snapshots=refs,
            start=date(2026, 5, 1),
            as_of=cutoff,
            release_id="r4-selection-r0",
            catalog=settings.iceberg_catalog_name,
        )
        results = {}
        with selection_facts(notices, as_of=cutoff) as frames:
            for name, (key, measures) in CHECKS.items():
                frame = frames[name]
                frame.createOrReplaceTempView("_selection_check")
                row = (
                    spark.sql(
                        f"SELECT count(*) n, count(distinct struct({key})) unique_keys,{measures} FROM _selection_check"
                    )
                    .collect()[0]
                    .asDict()
                )
                results[name] = row
                print(json.dumps({name: row}, default=str), flush=True)
                assert row["unique_keys"] == row["n"] and not row.get("invalid")
        lifecycle = results["fact_selection_round"]
        assert lifecycle["n"] == 60194
        assert lifecycle["opened"] == 52703 and lifecycle["matched"] == 45993
        assert results["fact_award"]["n"] == 116910
        assert results["fact_award"]["missing_scope"] == 0
        assert results["fact_bidding_competition"]["n"] == 52703
        amounts = results["vw_savings_package_round"]
        assert amounts["baseline"] - amounts["awarded"] == amounts["delta"]
        assert results["fact_award"]["n"] == results["fact_savings"]["n"]
        assert results["vw_package_participation"]["n"] <= results["fact_bid_submission"]["n"]
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
