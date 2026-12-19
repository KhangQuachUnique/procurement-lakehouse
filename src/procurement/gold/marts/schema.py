"""Gold Mart columns, column roles, and write policies."""

from dataclasses import dataclass
from typing import Literal


@dataclass(frozen=True)
class MartTableSpec:
    name: str
    is_fact: bool
    partition_col: str | None
    incremental_write: Literal["overwrite_months", "replace", "keep"]
    fields: tuple[tuple[str, str, str | None], ...]

    def __post_init__(self) -> None:
        if sum(role == "PK" for _, _, role in self.fields) != 1:
            raise ValueError(f"Expected one primary key for {self.name}")
        if self.partition_col and self.partition_col not in dict(self.columns):
            raise ValueError(f"Missing partition column {self.partition_col!r} in {self.name}")

    @property
    def primary_key(self) -> str:
        return next(name for name, _, role in self.fields if role == "PK")

    @property
    def columns(self) -> tuple[tuple[str, str], ...]:
        return tuple((name, dtype) for name, dtype, _ in self.fields)


# Write policy is explicit. In particular, status is partitioned by report
# month and still replaces the entire snapshot on incremental runs.
_MART_TABLES = (
    MartTableSpec(
        name="fact_demand_daily",
        is_fact=True,
        partition_col="report_date",
        incremental_write="overwrite_months",
        fields=(
            ("group_key", "STRING", "PK"),
            ("report_date", "DATE", "FK"),
            ("geography_key", "STRING", "FK"),
            ("sector_key", "STRING", "FK"),
            ("value_band_key", "STRING", "FK"),
            ("currency_key", "STRING", "FK"),
            ("package_count", "BIGINT", None),
            ("eligible_amount_count", "BIGINT", None),
            ("planned_amount_sum", "DECIMAL(38,6)", None),
        ),
    ),
    MartTableSpec(
        name="dim_date",
        is_fact=False,
        partition_col=None,
        incremental_write="replace",
        fields=(
            ("date_key", "DATE", "PK"),
            ("year", "INT", None),
            ("quarter", "INT", None),
            ("month", "INT", None),
            ("day", "INT", None),
            ("day_of_week", "INT", None),
            ("is_weekend", "BOOLEAN", None),
            ("year_quarter", "STRING", None),
            ("year_month", "STRING", None),
            ("iso_year", "INT", None),
            ("iso_week", "INT", None),
            ("week_start_date", "DATE", None),
        ),
    ),
    MartTableSpec(
        name="dim_sector",
        is_fact=False,
        partition_col=None,
        incremental_write="replace",
        fields=(
            ("sector_key", "STRING", "PK"),
            ("taxonomy_version", "STRING", None),
            ("sector_code", "STRING", None),
            ("sector_name", "STRING", None),
            ("sector_group", "STRING", None),
        ),
    ),
    MartTableSpec(
        name="dim_geography",
        is_fact=False,
        partition_col=None,
        incremental_write="replace",
        fields=(
            ("geography_key", "STRING", "PK"),
            ("geography_version", "STRING", None),
            ("province_code", "STRING", None),
            ("province_name", "STRING", None),
            ("region_name", "STRING", None),
            ("is_multi_geography", "BOOLEAN", None),
            ("is_unknown", "BOOLEAN", None),
            ("valid_from", "DATE", None),
            ("valid_to", "DATE", None),
            ("is_current", "BOOLEAN", None),
        ),
    ),
    MartTableSpec(
        name="dim_value_band",
        is_fact=False,
        partition_col=None,
        incremental_write="keep",
        fields=(
            ("band_key", "STRING", "PK"),
            ("currency_key", "STRING", None),
            ("policy_version", "STRING", None),
            ("min_amount", "DECIMAL(38,6)", None),
            ("max_amount", "DECIMAL(38,6)", None),
            ("band_label", "STRING", None),
            ("band_order", "INT", None),
        ),
    ),
    MartTableSpec(
        name="dim_currency",
        is_fact=False,
        partition_col=None,
        incremental_write="replace",
        fields=(
            ("currency_key", "STRING", "PK"),
            ("currency_code", "STRING", None),
            ("is_supported", "BOOLEAN", None),
            ("is_unknown", "BOOLEAN", None),
        ),
    ),
    MartTableSpec(
        name="fact_notice_daily",
        is_fact=True,
        partition_col="report_date",
        incremental_write="overwrite_months",
        fields=(
            ("group_key", "STRING", "PK"),
            ("report_date", "DATE", "FK"),
            ("geography_key", "STRING", "FK"),
            ("sector_key", "STRING", "FK"),
            ("method_key", "STRING", "FK"),
            ("notice_family", "STRING", None),
            ("notice_count", "BIGINT", None),
            ("cancelled_notice_count", "BIGINT", None),
        ),
    ),
    MartTableSpec(
        name="dim_procurement_method",
        is_fact=False,
        partition_col=None,
        incremental_write="replace",
        fields=(
            ("method_key", "STRING", "PK"),
            ("mapping_version", "STRING", None),
            ("bid_form_raw", "STRING", None),
            ("bid_mode_raw", "STRING", None),
            ("is_domestic", "BOOLEAN", None),
            ("is_internet", "BOOLEAN", None),
            ("contract_type_raw", "STRING", None),
            ("method_category", "STRING", None),
        ),
    ),
    MartTableSpec(
        name="fact_award_daily",
        is_fact=True,
        partition_col="report_date",
        incremental_write="overwrite_months",
        fields=(
            ("group_key", "STRING", "PK"),
            ("report_date", "DATE", "FK"),
            ("geography_key", "STRING", "FK"),
            ("sector_key", "STRING", "FK"),
            ("method_key", "STRING", "FK"),
            ("currency_key", "STRING", "FK"),
            ("award_scope_count", "BIGINT", None),
            ("effective_award_scope_count", "BIGINT", None),
            ("eligible_amount_count", "BIGINT", None),
            ("award_amount_sum", "DECIMAL(38,6)", None),
        ),
    ),
    MartTableSpec(
        name="fact_savings_daily",
        is_fact=True,
        partition_col="report_date",
        incremental_write="overwrite_months",
        fields=(
            ("group_key", "STRING", "PK"),
            ("report_date", "DATE", "FK"),
            ("geography_key", "STRING", "FK"),
            ("sector_key", "STRING", "FK"),
            ("method_key", "STRING", "FK"),
            ("value_band_key", "STRING", "FK"),
            ("currency_key", "STRING", "FK"),
            ("scope_count", "BIGINT", None),
            ("descriptive_sample_count", "BIGINT", None),
            ("descriptive_baseline_sum", "DECIMAL(38,6)", None),
            ("descriptive_award_sum", "DECIMAL(38,6)", None),
            ("descriptive_difference_sum", "DECIMAL(38,6)", None),
            ("verified_sample_count", "BIGINT", None),
            ("verified_baseline_sum", "DECIMAL(38,6)", None),
            ("verified_award_sum", "DECIMAL(38,6)", None),
            ("verified_saving_sum", "DECIMAL(38,6)", None),
            ("contract_sample_count", "BIGINT", None),
            ("contract_amount_sum", "DECIMAL(38,6)", None),
            ("contract_saving_sum", "DECIMAL(38,6)", None),
        ),
    ),
    MartTableSpec(
        name="fact_duration_daily",
        is_fact=True,
        partition_col="report_date",
        incremental_write="overwrite_months",
        fields=(
            ("group_key", "STRING", "PK"),
            ("report_date", "DATE", "FK"),
            ("sector_key", "STRING", "FK"),
            ("method_key", "STRING", "FK"),
            ("metric_key", "STRING", "FK"),
            ("interval_count", "BIGINT", None),
            ("excluded_sample_count", "BIGINT", None),
            ("duration_sum", "DECIMAL(38,6)", None),
            ("sample_count", "BIGINT", None),
        ),
    ),
    MartTableSpec(
        name="dim_duration_metric",
        is_fact=False,
        partition_col=None,
        incremental_write="keep",
        fields=(
            ("metric_key", "STRING", "PK"),
            ("metric_name", "STRING", None),
            ("duration_unit", "STRING", None),
        ),
    ),
    MartTableSpec(
        name="fact_supplier_daily",
        is_fact=True,
        partition_col="report_date",
        incremental_write="overwrite_months",
        fields=(
            ("group_key", "STRING", "PK"),
            ("report_date", "DATE", "FK"),
            ("geography_key", "STRING", "FK"),
            ("sector_key", "STRING", "FK"),
            ("currency_key", "STRING", "FK"),
            ("party_key", "STRING", "FK"),
            ("recipient_allocation_state", "STRING", None),
            ("award_scope_count", "BIGINT", None),
            ("effective_award_scope_count", "BIGINT", None),
            ("eligible_amount_count", "BIGINT", None),
            ("award_amount_sum", "DECIMAL(38,6)", None),
        ),
    ),
    MartTableSpec(
        name="dim_party",
        is_fact=False,
        partition_col=None,
        incremental_write="replace",
        fields=(
            ("party_key", "STRING", "PK"),
            ("party_kind", "STRING", None),
            ("party_code", "STRING", None),
            ("party_name", "STRING", None),
            ("tax_code", "STRING", None),
            ("source_namespace", "STRING", None),
        ),
    ),
    MartTableSpec(
        name="fact_status_daily",
        is_fact=True,
        partition_col="report_date",
        incremental_write="replace",
        fields=(
            ("group_key", "STRING", "PK"),
            ("report_date", "DATE", "FK"),
            ("status_key", "STRING", "FK"),
            ("sector_key", "STRING", "FK"),
            ("package_count", "BIGINT", None),
        ),
    ),
    MartTableSpec(
        name="dim_progress_status",
        is_fact=False,
        partition_col=None,
        incremental_write="keep",
        fields=(
            ("status_key", "STRING", "PK"),
            ("notice_observation_state", "STRING", None),
            ("award_observation_state", "STRING", None),
        ),
    ),
    MartTableSpec(
        name="fact_bidding_competition_daily",
        is_fact=True,
        partition_col="report_date",
        incremental_write="overwrite_months",
        fields=(
            ("group_key", "STRING", "PK"),
            ("report_date", "DATE", "FK"),
            ("geography_key", "STRING", "FK"),
            ("sector_key", "STRING", "FK"),
            ("method_key", "STRING", "FK"),
            ("value_band_key", "STRING", "FK"),
            ("opening_count", "BIGINT", None),
            ("total_bidders", "BIGINT", None),
            ("single_bidder_count", "BIGINT", None),
            ("multi_bidder_count", "BIGINT", None),
            ("tech_passed_count", "BIGINT", None),
            ("tech_failed_count", "BIGINT", None),
            ("discounted_bidder_count", "BIGINT", None),
            ("total_bid_amount", "DECIMAL(38,6)", None),
            ("total_discount_amount", "DECIMAL(38,6)", None),
            ("total_final_bid_amount", "DECIMAL(38,6)", None),
        ),
    ),
)

MART_SPECS = {spec.name: spec for spec in _MART_TABLES}
MART_PRIMARY_KEYS = {name: spec.primary_key for name, spec in MART_SPECS.items()}
